//! Transport framing for the benchmark's body limit and QoS 2 measurements.
//! FlowSDK owns the incremental parser and all MQTT protocol transitions.
use anyhow::{Result, ensure};
use flowsdk::mqtt_serde::{
    control_packet::MqttControlPacket,
    mqttv3::connect::MqttConnect,
    parser::{ParseError, parse_vbi},
};

pub fn legacy_connect(client_id: String, keep_alive: u16) -> Result<Vec<u8>> {
    // FlowSDK's v3 engine implements the common 3.x exchanges and emits a
    // level-4 CONNECT. MQTT 3.1 needs the original name and level on the wire.
    let mut packet = MqttConnect::new(client_id, keep_alive, true);
    packet.protocol_name = "MQIsdp".into();
    packet.protocol_version = 3;
    Ok(packet.to_bytes()?)
}

#[derive(Default)]
pub struct FrameCursor {
    offset: u32,
    // First byte, up to four remaining-length bytes, packet ID and reason.
    prefix: [u8; 8],
}

#[derive(Debug, PartialEq, Eq)]
pub struct PubRec {
    pub id: u16,
    pub reason: u8,
}

impl FrameCursor {
    /// Return the next slice length for the SDK and any completed PUBREC.
    pub fn chunk(&mut self, bytes: &[u8], max_body: usize) -> Result<(usize, Option<PubRec>)> {
        if bytes.is_empty() {
            return Ok((0, None));
        }
        let offset = self.offset as usize;
        let saved = offset.min(self.prefix.len());
        let extra = bytes.len().min(self.prefix.len() - saved);
        self.prefix[saved..saved + extra].copy_from_slice(&bytes[..extra]);
        let prefix = &self.prefix[..saved + extra];
        let (body, n) = match parse_vbi(&prefix[1..]) {
            Ok(header) => header,
            Err(ParseError::BufferTooShort | ParseError::More(..)) => {
                self.offset += bytes.len() as u32;
                return Ok((bytes.len(), None));
            }
            Err(e) => return Err(e.into()),
        };
        ensure!(
            body <= max_body,
            "incoming MQTT packet exceeds --max-packet"
        );
        let end = 1 + n + body;
        let consumed = bytes.len().min(end - offset);
        self.offset += consumed as u32;
        if self.offset as usize == end {
            self.offset = 0;
            let start = 1 + n;
            let reason = if body >= 3 && matches!(prefix[0], 0x50 | 0x62) {
                prefix[start + 2]
            } else {
                0
            };
            // FlowSDK's PubRelReceived event omits the delivery failure reason.
            ensure!(
                prefix[0] != 0x62 || reason == 0,
                "PUBREL rejected: {reason:#x}"
            );
            let pubrec = (prefix[0] == 0x50 && body >= 2).then(|| PubRec {
                id: u16::from_be_bytes([prefix[start], prefix[start + 1]]),
                reason,
            });
            return Ok((consumed, pubrec));
        }
        Ok((consumed, None))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn observes_fragmented_pubrec_without_consuming_the_next_frame() {
        let mut cursor = FrameCursor::default();
        assert_eq!(cursor.chunk(&[0x50], 64).unwrap(), (1, None));
        assert_eq!(cursor.chunk(&[3, 0], 64).unwrap(), (2, None));
        assert_eq!(
            cursor.chunk(&[7, 16, 0xd0, 0], 64).unwrap(),
            (2, Some(PubRec { id: 7, reason: 16 }))
        );
        assert_eq!(cursor.chunk(&[0xd0, 0], 64).unwrap(), (2, None));
        assert!(cursor.chunk(&[0x30, 127], 64).is_err());
    }

    #[test]
    fn preserves_level_three_connect() {
        let bytes = legacy_connect("bench".into(), 60).unwrap();
        assert_eq!(&bytes[2..11], b"\0\x06MQIsdp\x03");
    }
}
