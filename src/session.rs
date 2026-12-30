use crate::{
    config::{Action, Config},
    mqtt::{FrameCursor, legacy_connect},
    stats::Stats,
};
use anyhow::{Result, bail, ensure};
use bytes::{Buf, Bytes};
use flowsdk::{
    mqtt_client::{MqttEngine, MqttEvent, PublishCommand, SharedMqttEngine, SubscribeCommand},
    time::Timestamp,
};
use smoltcp::socket::tcp::{Socket, State};
use std::time::Duration;

pub const NEVER: u64 = u64::MAX;
const SECOND: u64 = 1_000_000;

fn stamp(us: u64) -> Timestamp {
    Timestamp::from_nanos(us * 1000)
}

// These phases describe benchmark work and transport shutdown. FlowSDK tracks
// the MQTT handshake, QoS exchanges, packet identifiers and protocol timers.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Tcp,
    AwaitConnect,
    AwaitSub,
    Active,
    Disconnecting,
    Fin,
    Done,
}

pub struct Session {
    mqtt: Box<SharedMqttEngine<Timestamp>>,
    phase: Phase,
    pub online: bool,
    out: Bytes,
    input: FrameCursor,
    // Identifiers awaiting PUBREL for our delivery-completion metric.
    deliveries: Vec<u16>,
    completed: u64,
    // Until CONNACK the first publish deadline is still the connection start.
    publish_at: u64,
    sent_at: u64,
    ping_at: u64,
    qos2_ack_due: u64,
    deadline: u64,
    wake: u64,
    operation_id: u16,
    writing_publish: bool,
    writing_ping: bool,
    no_match_counted: bool,
}

impl Session {
    pub fn new(c: &Config, id: usize, now: u64) -> Result<Self> {
        let a = &c.args;
        let mqtt = MqttEngine::try_new_shared_at(
            c.mqtt_options.clone(),
            format!("{}{id}", a.client_prefix),
            stamp(now),
        )?;
        Ok(Self {
            mqtt: Box::new(mqtt),
            phase: Phase::Tcp,
            online: false,
            out: Bytes::new(),
            input: FrameCursor::default(),
            deliveries: Vec::new(),
            completed: 0,
            publish_at: now,
            sent_at: NEVER,
            ping_at: NEVER,
            qos2_ack_due: NEVER,
            deadline: now + u64::from(a.timeout) * SECOND,
            wake: now,
            operation_id: 0,
            writing_publish: false,
            writing_ping: false,
            no_match_counted: false,
        })
    }

    pub fn schedule_publish(&mut self, at: u64) {
        self.publish_at = at;
        self.wake = self.wake.min(at);
    }

    pub fn finished(&self) -> bool {
        self.phase == Phase::Done
    }

    pub fn finish(&mut self, s: &mut Stats) {
        if self.finished() {
            return;
        }
        if self.online {
            s.online -= 1;
            self.online = false;
        }
        self.phase = Phase::Done;
        s.done += 1;
    }

    fn events(
        &mut self,
        events: Vec<MqttEvent>,
        c: &Config,
        id: usize,
        now: u64,
        s: &mut Stats,
    ) -> Result<()> {
        for event in events {
            match event {
                MqttEvent::Connected(r) => {
                    ensure!(
                        self.phase == Phase::AwaitConnect && r.is_success(),
                        "CONNACK reason {}",
                        r.reason_code
                    );
                    s.connect_latency
                        .add(Duration::from_micros(now - self.publish_at));
                    self.online = true;
                    s.connected += 1;
                    s.online += 1;
                    s.peak = s.peak.max(s.online);
                    self.deadline = NEVER;
                    // Mixed publishers wait for the full population before their first send.
                    if c.args.action != Action::Pub {
                        self.publish_at = NEVER;
                    }
                    self.phase = if c.args.action == Action::Sub {
                        self.operation_id = self.mqtt.subscribe_at(
                            SubscribeCommand::single(c.topic(id), c.args.qos),
                            stamp(now),
                        )?;
                        Phase::AwaitSub
                    } else {
                        Phase::Active
                    };
                }
                MqttEvent::Subscribed(r) => {
                    ensure!(
                        self.phase == Phase::AwaitSub
                            && r.packet_id == self.operation_id
                            && matches!(r.reason_codes.as_slice(), [0..=2]),
                        "SUBACK {:?}",
                        r.reason_codes
                    );
                    self.phase = Phase::Active;
                    self.operation_id = 0;
                    s.subscribed += 1;
                }
                MqttEvent::Published(r) if r.qos > 0 => {
                    ensure!(
                        self.sent_at != NEVER
                            && r.packet_id == Some(self.operation_id)
                            && r.is_success(),
                        "PUBLISH acknowledgement {:?}",
                        r.reason_code
                    );
                    s.no_match += u64::from(r.reason_code == Some(0x10) && !self.no_match_counted);
                    s.acked += 1;
                    self.completed += 1;
                    s.publish_latency
                        .add(Duration::from_micros(now - self.sent_at));
                    self.sent_at = NEVER;
                    self.operation_id = 0;
                    self.qos2_ack_due = NEVER;
                }
                MqttEvent::MessageReceived(m) => {
                    ensure!(
                        c.args.action == Action::Sub && self.phase == Phase::Active,
                        "unexpected PUBLISH"
                    );
                    if m.qos == 2 {
                        self.deliveries.push(
                            m.packet_id
                                .ok_or_else(|| anyhow::anyhow!("missing QoS 2 packet ID"))?,
                        );
                    } else {
                        s.received += 1;
                        self.completed += 1;
                    }
                }
                MqttEvent::PubRelReceived { packet_id, .. } => {
                    if let Some(i) = self.deliveries.iter().position(|p| *p == packet_id) {
                        self.deliveries.swap_remove(i);
                        s.received += 1;
                        self.completed += 1;
                    }
                }
                MqttEvent::PingResponse(r) => {
                    ensure!(r.success && self.ping_at != NEVER, "unexpected PINGRESP");
                    s.pongs += 1;
                    s.ping_latency
                        .add(Duration::from_micros(now - self.ping_at));
                    self.ping_at = NEVER;
                }
                MqttEvent::Error(e) | MqttEvent::OperationFailed { error: e, .. } => {
                    return Err(e.into());
                }
                MqttEvent::Published(_) | MqttEvent::PublishReceived { .. } => {}
                MqttEvent::Disconnected(_) if self.phase == Phase::Disconnecting => {}
                other => bail!("unexpected MQTT event: {other:?}"),
            }
        }
        Ok(())
    }

    fn receive(
        &mut self,
        bytes: &[u8],
        c: &Config,
        id: usize,
        now: u64,
        s: &mut Stats,
    ) -> Result<usize> {
        let (n, pubrec) = self.input.chunk(bytes, c.args.max_packet)?;
        let events = self.mqtt.handle_incoming_at(&bytes[..n], stamp(now))?;
        self.events(events, c, id, now, s)?;
        if let Some(rec) = pubrec {
            ensure!(
                self.sent_at != NEVER && c.args.qos == 2 && rec.id == self.operation_id,
                "unexpected PUBREC"
            );
            self.qos2_ack_due = now + u64::from(c.args.timeout) * SECOND;
            if rec.reason == 0x10 && c.args.mqtt_version == 5 && !self.no_match_counted {
                self.no_match_counted = true;
                s.no_match += 1;
            }
        }
        Ok(n)
    }

    pub fn drive(
        &mut self,
        tcp: &mut Socket,
        c: &Config,
        id: usize,
        now: u64,
        stop: bool,
        s: &mut Stats,
    ) -> Result<u64> {
        use Phase::*;
        if self.finished() {
            return Ok(NEVER);
        }
        if self.phase == Active
            && !stop
            && self.wake > now
            && self.out.is_empty()
            && !tcp.can_recv()
            && tcp.state() == State::Established
        {
            return Ok(self.wake);
        }
        if stop && !self.online {
            tcp.abort();
            self.finish(s);
            return Ok(NEVER);
        }
        let timeout = u64::from(c.args.timeout) * SECOND;
        let t = stamp(now);
        if self.phase == Tcp && tcp.state() == State::Established {
            tcp.set_timeout(None);
            self.mqtt.connect_at(t)?;
            let bytes = self.mqtt.take_outgoing_at(t)?;
            self.out = if c.args.mqtt_version == 3 {
                legacy_connect(self.mqtt.options().client_id.clone(), c.args.keep_alive)?
            } else {
                bytes
            }
            .into();
            self.phase = AwaitConnect;
            self.deadline = now + timeout;
        }
        if self.phase == Fin && matches!(tcp.state(), State::TimeWait | State::Closed) {
            self.finish(s);
            return Ok(NEVER);
        }
        ensure!(
            tcp.state() != State::Closed,
            "TCP closed before session completed"
        );
        ensure!(now < self.deadline, "TCP or CONNECT timeout");
        ensure!(now < self.qos2_ack_due, "QoS 2 acknowledgement timeout");
        if self.phase == Fin || self.phase == Tcp {
            return Ok(self.deadline);
        }

        for _ in 0..8 {
            if self.mqtt.has_pending_output() && self.out.is_empty() {
                self.out = self.mqtt.take_outgoing_at(t)?.into();
                let events = self.mqtt.take_events();
                self.events(events, c, id, now, s)?;
                self.writing_ping = self.out.as_ref() == [0xc0, 0];
            }
            let tick = self.mqtt.next_tick_at();
            if tick.is_some_and(|due| due <= t) {
                let events = self.mqtt.handle_tick_at(t)?;
                self.events(events, c, id, now, s)?;
                continue;
            }
            let mqtt_due = tick.map_or(NEVER, |at| at.as_nanos().div_ceil(1000));
            if !self.out.is_empty() {
                if self.deadline == NEVER {
                    self.deadline = now + timeout;
                }
                if tcp.can_send() {
                    let n = tcp.send_slice(&self.out)?;
                    self.out.advance(n);
                    if n > 0 && self.phase != AwaitConnect {
                        self.deadline = now + timeout;
                    }
                }
                if !self.out.is_empty() {
                    return Ok(self.deadline.min(mqtt_due).min(self.qos2_ack_due));
                }
                self.out = Bytes::new();
                if self.phase != AwaitConnect {
                    self.deadline = NEVER;
                }
                if std::mem::take(&mut self.writing_publish) {
                    s.sent += 1;
                    if c.args.qos == 0 {
                        self.completed += 1;
                    }
                }
                if std::mem::take(&mut self.writing_ping) {
                    self.ping_at = now;
                    s.pings += 1;
                }
            }
            if self.phase == Disconnecting {
                tcp.close();
                self.phase = Fin;
                self.deadline = now + timeout;
                return Ok(self.deadline);
            }
            if self.mqtt.has_pending_output() {
                continue;
            }
            let target_done = self.phase == Active
                && match c.args.action {
                    Action::Idle => false,
                    Action::Pub => self.completed >= c.args.messages,
                    Action::Sub => c.args.messages > 0 && self.completed >= c.args.messages,
                };
            if (stop || target_done) && self.ping_at == NEVER && self.sent_at == NEVER {
                self.mqtt.disconnect_at(t)?;
                self.phase = Disconnecting;
                continue;
            }
            if tcp.can_recv() {
                tcp.recv(|bytes| match self.receive(bytes, c, id, now, s) {
                    Ok(n) => (n, Ok(())),
                    Err(e) => (0, Err(e)),
                })??;
                continue;
            }
            ensure!(
                tcp.state() != State::CloseWait,
                "peer closed MQTT connection"
            );
            self.wake = self.deadline.min(mqtt_due).min(self.qos2_ack_due);
            if !stop
                && self.phase == Active
                && self.publish_at != NEVER
                && self.sent_at == NEVER
                && !target_done
            {
                if now >= self.publish_at {
                    let command = PublishCommand::builder()
                        .topic(c.topic(id))
                        .qos(c.args.qos)
                        .payload(vec![b'x'; c.args.payload_size])
                        .build()?;
                    self.operation_id = self.mqtt.publish_at(command, t)?.unwrap_or(0);
                    self.writing_publish = true;
                    self.no_match_counted = false;
                    if c.args.qos > 0 {
                        self.sent_at = now;
                    }
                    if c.args.qos == 2 {
                        self.qos2_ack_due = now + timeout;
                    }
                    let period = u64::from(c.args.interval) * 1000;
                    self.publish_at = if c.mixed_publishers > 0 {
                        // Preserve the publisher's slot and skip missed turns after a slow ACK.
                        now + (period - (now - self.publish_at) % period)
                    } else {
                        now + period
                    };
                    continue;
                }
                self.wake = self.wake.min(self.publish_at);
            }
            // With no operation or ping outstanding, the engine's only timer
            // here is the negotiated keep-alive. Allow the same 250 ms delivery
            // margin as the original client, including with a one-second interval.
            if !stop
                && self.phase == Active
                && self.sent_at == NEVER
                && self.ping_at == NEVER
                && mqtt_due != NEVER
            {
                let send_by = mqtt_due.saturating_sub(250_000);
                if now >= send_by {
                    self.mqtt.try_send_ping_at(t)?;
                    continue;
                }
                self.wake = self.wake.min(send_by);
            }
            return Ok(self.wake);
        }
        self.wake = now;
        Ok(now)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Args;
    use clap::Parser;

    fn client_config() -> Config {
        Config::new(Args::parse_from([
            "test",
            "--interface",
            "bench0",
            "--ifaddr",
            "10.0.0.2",
            "--host",
            "10.0.0.1",
            "--action",
            "pub",
            "--qos",
            "2",
            "--clients",
            "2",
            "--client-prefix",
            "test-",
        ]))
        .unwrap()
    }

    #[test]
    fn sessions_share_options_and_send_distinct_client_ids() {
        let config = client_config();
        let mut first = Session::new(&config, 0, 0).unwrap();
        let mut second = Session::new(&config, 1, 0).unwrap();
        assert!(std::ptr::eq(
            first.mqtt.options().template(),
            second.mqtt.options().template()
        ));
        for (session, id) in [(&mut first, "test-0"), (&mut second, "test-1")] {
            session.mqtt.connect_at(stamp(0)).unwrap();
            let connect = session.mqtt.take_outgoing_at(stamp(0)).unwrap();
            assert!(connect.ends_with(id.as_bytes()));
        }
    }

    fn connecting_client() -> (Config, Session, Stats) {
        let config = client_config();
        let mut session = Session::new(&config, 0, 0).unwrap();
        session.mqtt.connect_at(stamp(0)).unwrap();
        session.mqtt.take_outgoing_at(stamp(0)).unwrap();
        session.phase = Phase::AwaitConnect;
        (config, session, Stats::default())
    }

    #[test]
    fn sdk_negotiates_keepalive_and_times_out_an_unanswered_ping() {
        let (c, mut session, mut stats) = connecting_client();
        // MQTT 5 CONNACK with Server Keep Alive = 2 seconds.
        session
            .receive(&[0x20, 6, 0, 0, 3, 0x13, 0, 2], &c, 0, 0, &mut stats)
            .unwrap();
        assert_eq!(session.mqtt.next_tick_at(), Some(stamp(2 * SECOND)));
        session.mqtt.handle_tick_at(stamp(2 * SECOND)).unwrap();
        assert_eq!(
            session.mqtt.take_outgoing_at(stamp(2 * SECOND)).unwrap(),
            [0xc0, 0]
        );
        let events = session.mqtt.handle_tick_at(stamp(4 * SECOND)).unwrap();
        assert!(
            session
                .events(events, &c, 0, 4 * SECOND, &mut stats)
                .is_err()
        );
    }

    #[test]
    fn separate_pubrec_reason_and_pubcomp_completion_metrics() {
        let (c, mut session, mut stats) = connecting_client();
        session
            .receive(&[0x20, 3, 0, 0, 0], &c, 0, 0, &mut stats)
            .unwrap();
        let publish = PublishCommand::builder().topic("a").qos(2).build().unwrap();
        let pid = session
            .mqtt
            .publish_at(publish, stamp(1))
            .unwrap()
            .unwrap()
            .to_be_bytes();
        session.mqtt.take_outgoing_at(stamp(1)).unwrap();
        session.sent_at = 1;
        session.operation_id = u16::from_be_bytes(pid);
        let timeout = u64::from(c.args.timeout) * SECOND;
        session.qos2_ack_due = 1 + timeout;
        session
            .receive(&[0x50, 3, pid[0]], &c, 0, 2, &mut stats)
            .unwrap();
        session
            .receive(&[pid[1], 0x10], &c, 0, timeout - 1, &mut stats)
            .unwrap();
        assert_eq!(session.qos2_ack_due, 2 * timeout - 1);
        assert_eq!((stats.no_match, stats.acked), (1, 0));
        assert_eq!(
            session.mqtt.take_outgoing_at(stamp(timeout)).unwrap()[0],
            0x62
        );
        session
            .receive(&[0x70, 2, pid[0], pid[1]], &c, 0, timeout + 1, &mut stats)
            .unwrap();
        assert_eq!(session.qos2_ack_due, NEVER);
        assert_eq!((stats.no_match, stats.acked), (1, 1));
    }

    #[test]
    fn rejected_pubrel_does_not_count_a_delivery() {
        let (mut c, mut session, mut stats) = connecting_client();
        c.args.action = Action::Sub;
        session
            .receive(&[0x20, 3, 0, 0, 0], &c, 0, 0, &mut stats)
            .unwrap();
        session.mqtt.take_outgoing_at(stamp(0)).unwrap();
        let pid = session.operation_id.to_be_bytes();
        session
            .receive(&[0x90, 4, pid[0], pid[1], 0, 2], &c, 0, 0, &mut stats)
            .unwrap();
        session
            .receive(&[0x34, 7, 0, 1, b'a', 0, 7, 0, b'x'], &c, 0, 1, &mut stats)
            .unwrap();
        assert_eq!(session.mqtt.take_outgoing_at(stamp(1)).unwrap()[0], 0x50);
        assert_eq!(session.deliveries, [7]);
        assert!(
            session
                .receive(&[0x62, 3, 0, 7, 0x92], &c, 0, 2, &mut stats)
                .is_err()
        );
        assert_eq!(stats.received, 0);
    }

    #[test]
    fn rejected_connack_does_not_increment_online() {
        let (c, mut session, mut stats) = connecting_client();
        session
            .receive(&[0x20, 3, 0], &c, 0, 0, &mut stats)
            .unwrap();
        assert!(session.receive(&[0x87, 0], &c, 0, 1, &mut stats).is_err());
        assert_eq!((stats.connected, stats.online), (0, 0));
    }
}
