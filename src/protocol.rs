use std::collections::BTreeMap;

use serde::Serialize;

use crate::{
    config::KeepaliveAck,
    error::{Error, Result},
};

#[derive(Clone, Debug, Serialize, PartialEq)]
pub struct ParsedPacket {
    #[serde(skip)]
    pub attributes: BTreeMap<String, String>,
    pub event: GoipEvent,
    pub raw: String,
}

#[derive(Clone, Debug, Serialize, PartialEq)]
#[serde(tag = "type", content = "attributes", rename_all = "snake_case")]
pub enum GoipEvent {
    Request(Box<RequestEvent>),
    State(StateEvent),
    Record(RecordEvent),
    Hangup(HangupEvent),
    Receive(ReceiveEvent),
    Deliver(DeliverEvent),
    Unsupported(UnsupportedEvent),
}

#[derive(Clone, Debug, Serialize, PartialEq)]
pub struct RequestEvent {
    pub sequence: Option<i64>,
    pub id: Option<String>,
    pub number: Option<String>,
    pub signal: Option<i64>,
    pub gsm_status: Option<String>,
    pub voip_status: Option<String>,
    pub voip_state: Option<String>,
    pub remain_time: Option<i64>,
    pub imei: Option<String>,
    pub imsi: Option<String>,
    pub iccid: Option<String>,
    pub protocol: Option<String>,
    pub idle: Option<i64>,
    pub disable_status: Option<i64>,
    pub sms_login: Option<String>,
    pub smb_login: Option<String>,
    pub cellinfo: Option<String>,
    pub cgatt: Option<String>,
}

#[derive(Clone, Debug, Serialize, PartialEq)]
pub struct StateEvent {
    pub sequence: Option<i64>,
    pub id: Option<String>,
    pub gsm_remain_state: Option<String>,
}
#[derive(Clone, Debug, Serialize, PartialEq)]
pub struct RecordEvent {
    pub sequence: Option<i64>,
    pub id: Option<String>,
    pub direction: Option<i64>,
    pub number: Option<String>,
}
#[derive(Clone, Debug, Serialize, PartialEq)]
pub struct HangupEvent {
    pub sequence: Option<i64>,
    pub id: Option<String>,
    pub number: Option<String>,
    pub cause: Option<String>,
}
#[derive(Clone, Debug, Serialize, PartialEq)]
pub struct ReceiveEvent {
    pub sequence: Option<i64>,
    pub id: Option<String>,
    pub source_number: Option<String>,
    pub message: Option<String>,
}
#[derive(Clone, Debug, Serialize, PartialEq)]
pub struct DeliverEvent {
    pub sequence: Option<i64>,
    pub id: Option<String>,
    pub sms_number: Option<i64>,
    pub state: Option<i64>,
    pub number: Option<String>,
}
#[derive(Clone, Debug, Serialize, PartialEq)]
pub struct UnsupportedEvent {
    pub first_field: String,
}

impl ParsedPacket {
    pub fn parse(bytes: &[u8]) -> Result<Self> {
        let buffer = std::str::from_utf8(bytes)
            .map_err(|_| Error::Protocol("packet is not valid UTF-8".into()))?;
        if buffer.len() > 65_535 {
            return Err(Error::Protocol("packet exceeds UDP payload limit".into()));
        }
        // The receive frame ends with the SMS body, which may contain delimiters.
        let (header, sms_body) = if buffer
            .split_once(':')
            .is_some_and(|(kind, _)| kind.eq_ignore_ascii_case("receive"))
        {
            buffer
                .split_once(";msg:")
                .map_or((buffer, None), |(header, body)| (header, Some(body)))
        } else {
            (buffer, None)
        };
        let mut attributes = BTreeMap::new();
        let mut first_field = None;
        for field in header.split(';') {
            let (key, value) = field.split_once(':').unwrap_or((field, ""));
            if key.is_empty() {
                continue;
            }
            let key = key.to_lowercase();
            if first_field.is_none() {
                first_field = Some(key.clone());
            }
            attributes.insert(key, value.to_string());
        }
        let first_field =
            first_field.ok_or_else(|| Error::Protocol("packet has no fields".into()))?;
        let text = |key: &str| attributes.get(key).cloned();
        let number = |key: &str| attributes.get(key).and_then(|v| v.parse::<i64>().ok());
        let id = || text("id");
        let event = match first_field.as_str() {
            "req" => GoipEvent::Request(Box::new(RequestEvent {
                sequence: number("req"),
                id: id(),
                number: text("num"),
                signal: number("signal"),
                gsm_status: text("gsm_status"),
                voip_status: text("voip_status"),
                voip_state: text("voip_state"),
                remain_time: number("remain_time"),
                imei: text("imei"),
                imsi: text("imsi"),
                iccid: text("iccid"),
                protocol: text("pro"),
                idle: number("idle"),
                disable_status: number("disable_status"),
                sms_login: text("sms_login"),
                smb_login: text("smb_login"),
                cellinfo: text("cellinfo"),
                cgatt: text("cgatt"),
            })),
            "state" => GoipEvent::State(StateEvent {
                sequence: number("state"),
                id: id(),
                gsm_remain_state: text("gsm_remain_state"),
            }),
            "record" => GoipEvent::Record(RecordEvent {
                sequence: number("record"),
                id: id(),
                direction: number("dir"),
                number: text("num"),
            }),
            "hangup" => GoipEvent::Hangup(HangupEvent {
                sequence: number("hangup"),
                id: id(),
                number: text("num"),
                cause: text("cause"),
            }),
            "receive" => GoipEvent::Receive(ReceiveEvent {
                sequence: number("receive"),
                id: id(),
                source_number: text("srcnum"),
                message: sms_body.map(str::to_owned),
            }),
            "deliver" => GoipEvent::Deliver(DeliverEvent {
                sequence: number("deliver"),
                id: id(),
                sms_number: number("sms_no"),
                state: number("state"),
                number: text("num"),
            }),
            _ => GoipEvent::Unsupported(UnsupportedEvent { first_field }),
        };
        Ok(Self {
            attributes,
            event,
            raw: match sms_body {
                Some(body) => format!("{};msg:{body}", sanitize(header)),
                None => sanitize(header),
            },
        })
    }

    pub fn gateway_id(&self) -> Option<&str> {
        self.attributes.get("id").map(String::as_str)
    }
    pub fn password(&self) -> Option<&str> {
        self.attributes
            .get("pass")
            .or_else(|| self.attributes.get("password"))
            .map(String::as_str)
    }

    pub fn ack(&self, keepalive: KeepaliveAck) -> Option<String> {
        match &self.event {
            GoipEvent::Request(e) => e.sequence.map(|v| match keepalive {
                KeepaliveAck::Legacy => format!("req:{v};status:200;"),
                KeepaliveAck::Register => format!("reg:{v};status:0;"),
            }),
            GoipEvent::State(e) => e.sequence.map(|v| format!("STATE {v} OK")),
            GoipEvent::Record(e) => e.sequence.map(|v| format!("RECORD {v} OK")),
            GoipEvent::Hangup(e) => e.sequence.map(|v| format!("HANGUP {v} OK")),
            GoipEvent::Receive(e) => e.sequence.map(|v| format!("RECEIVE {v} OK\n")),
            GoipEvent::Deliver(e) => e.sequence.map(|v| format!("DELIVER {v} OK")),
            GoipEvent::Unsupported(_) => None,
        }
    }

    pub fn event_type(&self) -> &'static str {
        match self.event {
            GoipEvent::Request(_) => "gateway.request",
            GoipEvent::State(_) => "gateway.state",
            GoipEvent::Record(_) => "gateway.record",
            GoipEvent::Hangup(_) => "gateway.hangup",
            GoipEvent::Receive(_) => "gateway.receive",
            GoipEvent::Deliver(_) => "gateway.deliver",
            GoipEvent::Unsupported(_) => "gateway.unsupported",
        }
    }
}

fn sanitize(buffer: &str) -> String {
    buffer
        .split(';')
        .filter(|s| !s.is_empty())
        .map(|field| {
            let (key, value) = field.split_once(':').unwrap_or((field, ""));
            if matches!(key.to_ascii_lowercase().as_str(), "pass" | "password") {
                format!("{key}:[REDACTED]")
            } else {
                format!("{key}:{value}")
            }
        })
        .collect::<Vec<_>>()
        .join(";")
}

#[cfg(test)]
mod tests {
    use super::*;

    const REQ: &str = "req:27;id:gateway_name;pass:gateway_password;num:;signal:29;gsm_status:LOGIN;voip_status:LOGOUT;voip_state:IDLE;remain_time:-1;imei:0867495023958030;imsi:260060172091324;iccid:89480611000720913242;pro:POL;idle:11;disable_status:0;SMS_LOGIN:N;SMB_LOGIN:;CELLINFO:LAC:7E5,CELL ID:5E5B;CGATT:Y;";

    #[test]
    fn parses_request_and_preserves_identifiers() {
        let packet = ParsedPacket::parse(REQ.as_bytes()).unwrap();
        let GoipEvent::Request(ref event) = packet.event else {
            panic!()
        };
        assert_eq!(event.imei.as_deref(), Some("0867495023958030"));
        assert_eq!(event.cellinfo.as_deref(), Some("LAC:7E5,CELL ID:5E5B"));
        assert_eq!(
            packet.ack(KeepaliveAck::Legacy).as_deref(),
            Some("req:27;status:200;")
        );
        assert_eq!(
            packet.ack(KeepaliveAck::Register).as_deref(),
            Some("reg:27;status:0;")
        );
        assert!(!packet.raw.contains("gateway_password"));
    }

    #[test]
    fn parses_receive_with_punctuation_and_cyrillic() {
        let packet = ParsedPacket::parse(
            "RECEIVE:4;id:g;password:p;srcnum:123;msg:Раз; два: три".as_bytes(),
        )
        .unwrap();
        let GoipEvent::Receive(receipt) = packet.event else {
            panic!()
        };
        assert_eq!(receipt.message.as_deref(), Some("Раз; два: три"));
    }

    #[test]
    fn parses_all_ack_types_byte_exactly() {
        for (packet, ack) in [
            (
                "STATE:446;id:c1;password:p;gsm_remain_state:DIALING:001",
                "STATE 446 OK",
            ),
            ("RECORD:445;id:c1;password:p;dir:2;num:001", "RECORD 445 OK"),
            (
                "HANGUP:442;id:c1;password:p;num:001;cause:Normal",
                "HANGUP 442 OK",
            ),
            (
                "RECEIVE:441;id:c1;password:p;srcnum:001;msg:hello:world",
                "RECEIVE 441 OK\n",
            ),
            (
                "DELIVER:429;id:c1;password:p;sms_no:3;state:0;num:001",
                "DELIVER 429 OK",
            ),
        ] {
            assert_eq!(
                ParsedPacket::parse(packet.as_bytes())
                    .unwrap()
                    .ack(KeepaliveAck::Legacy)
                    .unwrap(),
                ack
            );
        }
    }

    #[test]
    fn last_duplicate_wins_and_invalid_utf8_fails() {
        let packet = ParsedPacket::parse(b"STATE:1;STATE:2;id:x").unwrap();
        assert_eq!(
            packet.ack(KeepaliveAck::Legacy).as_deref(),
            Some("STATE 2 OK")
        );
        assert!(ParsedPacket::parse(&[0xff]).is_err());
    }

    #[test]
    fn unsupported_has_no_ack() {
        assert!(
            ParsedPacket::parse(b"other:value;id:x;password:p")
                .unwrap()
                .ack(KeepaliveAck::Legacy)
                .is_none()
        );
    }
}
