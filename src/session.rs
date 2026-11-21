use crate::{
    config::{Action, Config},
    mqtt::{self, Event},
    stats::Stats,
};
use anyhow::{Result, bail, ensure};
use bytes::{Buf, Bytes, BytesMut};
use smoltcp::socket::tcp::{Socket, State};
use std::time::Duration;

pub const NEVER: u64 = u64::MAX;
const SECOND: u64 = 1_000_000;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Tcp,
    ConnAck,
    Idle,
    Subscribe,
    Receive,
    Publish,
    PubAck,
    PubRec,
    PubComp,
    Closing,
    Fin,
    Done,
}

pub struct Session {
    phase: Phase,
    pub online: bool,
    out: Bytes,
    count_publish: bool,
    count_ping: bool,
    input: BytesMut,
    qos2: Vec<u16>,
    completed: u64,
    pkid: u16,
    keep_alive: u16,
    last_out: u64,
    ping_at: Option<u64>,
    deadline: u64,
    stalled_until: u64,
    publish_at: u64,
    sent_at: u64,
}
impl Session {
    pub fn new(cfg: &Config, now: u64) -> Self {
        Self {
            phase: Phase::Tcp,
            online: false,
            out: Bytes::new(),
            count_publish: false,
            count_ping: false,
            input: BytesMut::new(),
            qos2: Vec::new(),
            completed: 0,
            pkid: 0,
            keep_alive: cfg.args.keep_alive,
            last_out: now,
            ping_at: None,
            deadline: now + cfg.args.timeout as u64 * SECOND,
            stalled_until: NEVER,
            publish_at: now,
            sent_at: now,
        }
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
    fn received(&mut self, s: &mut Stats) {
        self.completed += 1;
        s.received += 1;
    }
    fn acknowledged(&mut self, now: u64, s: &mut Stats) {
        s.acked += 1;
        self.completed += 1;
        self.phase = Phase::Publish;
        self.deadline = NEVER;
        s.publish_latency
            .add(Duration::from_micros(now - self.sent_at));
    }
    fn event(
        &mut self,
        event: Event,
        c: &Config,
        id: usize,
        now: u64,
        s: &mut Stats,
    ) -> Result<()> {
        use Phase::*;
        let timeout = now + u64::from(c.args.timeout) * SECOND;
        match (self.phase, event) {
            (ConnAck, Event::Connected(override_ka)) => {
                self.keep_alive = override_ka.unwrap_or(self.keep_alive);
                self.online = true;
                s.online += 1;
                s.connected += 1;
                s.peak = s.peak.max(s.online);
                self.deadline = NEVER;
                self.phase = match c.args.action {
                    Action::Idle => Idle,
                    Action::Pub => Publish,
                    Action::Sub => {
                        self.out = mqtt::subscribe(c, id);
                        self.deadline = timeout;
                        Subscribe
                    }
                };
            }
            (Subscribe, Event::Subscribed) => {
                self.phase = Receive;
                self.deadline = NEVER;
                s.subscribed += 1;
            }
            (Receive, Event::Received(qos, pid)) => {
                ensure!(qos == 0 || pid != 0, "zero identifier on QoS delivery");
                match qos {
                    0 => self.received(s),
                    1 => {
                        self.received(s);
                        self.out = mqtt::ack(0x40, pid);
                    }
                    2 => {
                        if !self.qos2.contains(&pid) {
                            self.qos2.push(pid);
                        }
                        self.out = mqtt::ack(0x50, pid);
                    }
                    _ => bail!("invalid delivery QoS"),
                }
            }
            (Receive, Event::PubRel(pid)) => {
                if let Some(i) = self.qos2.iter().position(|p| *p == pid) {
                    self.qos2.swap_remove(i);
                    self.received(s);
                }
                self.out = mqtt::ack(0x70, pid);
            }
            (PubAck, Event::PubAck(pid, no_match)) if pid == self.pkid => {
                s.no_match += u64::from(no_match);
                self.acknowledged(now, s);
            }
            (PubComp, Event::PubComp(pid)) if pid == self.pkid => {
                self.acknowledged(now, s);
            }
            (PubRec | PubComp, Event::PubRec(pid, no_match)) if pid == self.pkid => {
                if self.phase == PubRec {
                    s.no_match += u64::from(no_match);
                }
                self.out = mqtt::ack(0x62, pid);
                self.phase = PubComp;
                self.deadline = timeout;
            }
            (_, Event::Pong) if self.online => {
                let at = self
                    .ping_at
                    .take()
                    .ok_or_else(|| anyhow::anyhow!("unexpected PINGRESP"))?;
                s.pongs += 1;
                s.ping_latency.add(Duration::from_micros(now - at));
            }
            _ => bail!("unexpected broker packet or packet identifier"),
        }
        Ok(())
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
        let timeout = u64::from(c.args.timeout) * SECOND;
        if stop && !self.online && !matches!(self.phase, Closing | Fin) {
            tcp.abort();
            self.finish(s);
            return Ok(NEVER);
        }
        if self.phase == Tcp && tcp.state() == State::Established {
            tcp.set_timeout(None);
            self.phase = ConnAck;
            self.out = mqtt::connect(c, id);
            self.deadline = now + timeout;
        }
        if self.phase == Fin {
            if matches!(tcp.state(), State::TimeWait | State::Closed) {
                self.finish(s);
                return Ok(NEVER);
            }
            ensure!(now < self.deadline, "TCP close timeout");
            return Ok(self.deadline);
        }
        ensure!(
            tcp.state() != State::Closed,
            "TCP closed before session completed"
        );
        ensure!(
            now < self.deadline,
            "connection or MQTT acknowledgement timeout"
        );
        for _ in 0..8 {
            if !self.out.is_empty() {
                if self.stalled_until == NEVER {
                    self.stalled_until = now + timeout;
                }
                ensure!(now < self.stalled_until, "TCP send timeout");
                if tcp.can_send() {
                    let n = tcp.send_slice(&self.out)?;
                    self.out.advance(n);
                    if n > 0 {
                        self.stalled_until = now + timeout;
                    }
                }
                if !self.out.is_empty() {
                    return Ok(self.stalled_until.min(self.deadline));
                }
                if std::mem::take(&mut self.count_publish) {
                    s.sent += 1;
                    if c.args.qos == 0 {
                        self.completed += 1;
                    }
                }
                if std::mem::take(&mut self.count_ping) {
                    self.ping_at = Some(now);
                    s.pings += 1;
                }
                self.out = Bytes::new();
                self.last_out = now;
                self.stalled_until = NEVER;
            }
            if self.phase == Closing {
                tcp.close();
                self.phase = Fin;
                self.deadline = now + timeout;
                return Ok(self.deadline);
            }
            let target_done = match self.phase {
                Publish => self.completed == c.args.messages,
                Receive => c.args.messages > 0 && self.completed >= c.args.messages,
                _ => false,
            };
            let can_stop =
                self.ping_at.is_none() && !matches!(self.phase, PubAck | PubRec | PubComp);
            if (stop && can_stop) || target_done {
                self.phase = Closing;
                self.out = Bytes::from_static(&[0xe0, 0]);
                continue;
            }
            if !self.input.is_empty()
                && let Some(event) =
                    mqtt::decode(&mut self.input, c.args.mqtt_version, c.args.max_packet)?
            {
                if self.input.is_empty() {
                    self.input = BytesMut::new();
                }
                self.event(event, c, id, now, s)?;
                continue;
            }
            if tcp.can_recv() {
                let pong = tcp.recv(|bytes| {
                    if self.input.is_empty() && bytes.starts_with(&[0xd0, 0]) {
                        return (2, true);
                    }
                    let n = bytes.len().min(4096);
                    self.input.extend_from_slice(&bytes[..n]);
                    (n, false)
                })?;
                if pong {
                    self.event(Event::Pong, c, id, now, s)?;
                }
                continue;
            }
            ensure!(
                tcp.state() != State::CloseWait,
                "peer closed MQTT connection"
            );
            let mut next = self.deadline;
            if let Some(sent) = self.ping_at {
                let expires = sent + u64::from(self.keep_alive) * SECOND;
                ensure!(now < expires, "missing PINGRESP");
                next = next.min(expires);
            }
            if self.phase == Publish && !stop {
                if now >= self.publish_at {
                    self.pkid = self.pkid.wrapping_add(1).max(1);
                    self.sent_at = now;
                    self.out = mqtt::publish(c, id, self.pkid);
                    self.count_publish = true;
                    self.publish_at = now + u64::from(c.args.interval) * 1000;
                    match c.args.qos {
                        0 => (),
                        1 => {
                            self.phase = PubAck;
                            self.deadline = now + timeout;
                        }
                        _ => {
                            self.phase = PubRec;
                            self.deadline = now + timeout;
                        }
                    }
                    continue;
                }
                next = next.min(self.publish_at);
            }
            if self.online && !stop && self.keep_alive > 0 && self.ping_at.is_none() {
                let period = u64::from(self.keep_alive) * SECOND;
                // Reserve scheduling margin before the broker's keep-alive deadline.
                let at = self.last_out + period - (period / 4).min(250_000);
                if now >= at {
                    self.count_ping = true;
                    self.out = Bytes::from_static(&[0xc0, 0]);
                    continue;
                }
                next = next.min(at);
            }
            return Ok(next);
        }
        Ok(now)
    }
}
