//! MQTT wire operations. Decoding uses mqttbytes; session state lives in session.rs.
use crate::config::Config;
use anyhow::{Result, bail, ensure};
use bytes::{Bytes, BytesMut};
use mqttbytes::{v4, v5};

fn varint(mut n: usize, out: &mut Vec<u8>) {
    loop {
        let digit = (n % 128) as u8;
        n /= 128;
        out.push(digit | if n > 0 { 128 } else { 0 });
        if n == 0 {
            break;
        }
    }
}
fn string(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as u16).to_be_bytes());
    out.extend_from_slice(s.as_bytes());
}
fn frame(header: u8, body: Vec<u8>) -> Bytes {
    let mut out = Vec::with_capacity(body.len() + 5);
    out.push(header);
    varint(body.len(), &mut out);
    out.extend_from_slice(&body);
    out.into()
}
pub fn connect(cfg: &Config, id: usize) -> Bytes {
    let a = &cfg.args;
    let mut body = Vec::new();
    string(
        &mut body,
        if a.mqtt_version == 3 {
            "MQIsdp"
        } else {
            "MQTT"
        },
    );
    body.extend_from_slice(&[a.mqtt_version, 2]);
    body.extend_from_slice(&a.keep_alive.to_be_bytes());
    if a.mqtt_version == 5 {
        body.push(0);
    }
    string(&mut body, &format!("{}{id}", a.client_prefix));
    frame(0x10, body)
}
pub fn subscribe(cfg: &Config, id: usize) -> Bytes {
    let mut body = vec![0, 1];
    if cfg.args.mqtt_version == 5 {
        body.push(0);
    }
    string(&mut body, &cfg.topic(id));
    body.push(cfg.args.qos);
    frame(0x82, body)
}
pub fn publish(cfg: &Config, id: usize, pkid: u16) -> Bytes {
    let a = &cfg.args;
    let mut body = Vec::new();
    string(&mut body, &cfg.topic(id));
    if a.qos != 0 {
        body.extend_from_slice(&pkid.to_be_bytes());
    }
    if a.mqtt_version == 5 {
        body.push(0);
    }
    body.resize(body.len() + a.payload_size, b'x');
    frame(0x30 | (a.qos << 1), body)
}
pub fn ack(header: u8, id: u16) -> Bytes {
    Bytes::from(vec![header, 2, (id >> 8) as u8, id as u8])
}
pub enum Event {
    Connected(Option<u16>),
    Subscribed,
    Received(u8, u16),
    PubAck(u16, bool),
    PubRec(u16, bool),
    PubRel(u16),
    PubComp(u16),
    Pong,
}
pub fn decode(buf: &mut BytesMut, v: u8, max: usize) -> Result<Option<Event>> {
    let fh = match mqttbytes::check(buf.iter(), max) {
        Ok(h) => h,
        Err(mqttbytes::Error::InsufficientBytes(_)) => return Ok(None),
        Err(e) => bail!("invalid MQTT frame: {e:?}"),
    };
    // The fixed header determines the flags for all non-PUBLISH packets.
    let h = buf[0];
    ensure!(
        matches!(h, 0x20 | 0x40 | 0x50 | 0x62 | 0x70 | 0x90 | 0xd0 | 0xe0) || h >> 4 == 3,
        "unexpected MQTT header {h:#x}"
    );
    if h == 0xd0 {
        ensure!(fh.frame_length() == 2, "malformed PINGRESP");
        let _ = buf.split_to(fh.frame_length());
        return Ok(Some(Event::Pong));
    }
    let event = if v == 5 {
        match v5::read(buf, max).map_err(|e| anyhow::anyhow!("MQTT 5 decode: {e:?}"))? {
            v5::Packet::ConnAck(a) => {
                ensure!(
                    a.code == v5::ConnectReturnCode::Success,
                    "CONNACK {:?}",
                    a.code
                );
                Event::Connected(a.properties.and_then(|p| p.server_keep_alive))
            }
            v5::Packet::SubAck(s) => {
                ensure!(
                    s.pkid == 1 && s.return_codes.len() == 1 && (s.return_codes[0] as u8) <= 2,
                    "subscription rejected"
                );
                Event::Subscribed
            }
            v5::Packet::PubAck(p) => {
                ensure!((p.reason as u8) < 128, "PUBLISH rejected: {:?}", p.reason);
                Event::PubAck(p.pkid, p.reason as u8 == 16)
            }
            v5::Packet::PubRec(p) => {
                ensure!((p.reason as u8) < 128, "PUBLISH rejected: {:?}", p.reason);
                Event::PubRec(p.pkid, p.reason as u8 == 16)
            }
            v5::Packet::PubRel(p) => {
                ensure!((p.reason as u8) == 0, "PUBREL rejected: {:?}", p.reason);
                Event::PubRel(p.pkid)
            }
            v5::Packet::PubComp(p) => {
                ensure!((p.reason as u8) == 0, "PUBCOMP rejected: {:?}", p.reason);
                Event::PubComp(p.pkid)
            }
            v5::Packet::Publish(p) => Event::Received(p.qos as u8, p.pkid),
            _ => bail!("unexpected MQTT packet {h:#x}"),
        }
    } else {
        match v4::read(buf, max).map_err(|e| anyhow::anyhow!("MQTT decode: {e:?}"))? {
            v4::Packet::ConnAck(a) => {
                ensure!(
                    a.code == v4::ConnectReturnCode::Success,
                    "CONNACK {:?}",
                    a.code
                );
                Event::Connected(None)
            }
            v4::Packet::SubAck(s) => {
                ensure!(
                    s.pkid == 1
                        && matches!(
                            s.return_codes.as_slice(),
                            [v4::SubscribeReasonCode::Success(_)]
                        ),
                    "subscription rejected"
                );
                Event::Subscribed
            }
            v4::Packet::PubAck(p) => Event::PubAck(p.pkid, false),
            v4::Packet::PubRec(p) => Event::PubRec(p.pkid, false),
            v4::Packet::PubRel(p) => Event::PubRel(p.pkid),
            v4::Packet::PubComp(p) => Event::PubComp(p.pkid),
            v4::Packet::Publish(p) => Event::Received(p.qos as u8, p.pkid),
            _ => bail!("unexpected MQTT packet {h:#x}"),
        }
    };
    ensure!(
        !matches!(
            event,
            Event::PubAck(0, _) | Event::PubRec(0, _) | Event::PubRel(0) | Event::PubComp(0)
        ),
        "zero MQTT packet identifier"
    );
    Ok(Some(event))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fragmented_and_coalesced_control_packets() {
        let mut input = BytesMut::from(&[0x40, 3, 0][..]);
        assert!(decode(&mut input, 5, 64).unwrap().is_none());
        input.extend_from_slice(&[7, 16, 0xd0, 0]);
        assert!(matches!(
            decode(&mut input, 5, 64).unwrap(),
            Some(Event::PubAck(7, true))
        ));
        assert!(matches!(
            decode(&mut input, 5, 64).unwrap(),
            Some(Event::Pong)
        ));
        assert!(input.is_empty());
    }
    #[test]
    fn rejects_a_broker_failure_and_oversized_packet() {
        let mut rejected = BytesMut::from(&[0x40, 3, 0, 1, 0x87][..]);
        assert!(decode(&mut rejected, 5, 64).is_err());
        let mut too_big = BytesMut::from(&[0x30, 127][..]);
        assert!(decode(&mut too_big, 4, 64).is_err());
    }
}
