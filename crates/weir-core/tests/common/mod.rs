//! Helpers shared by the three conformance suites.
#![allow(dead_code)] // each suite uses a subset

use weir_core::{Durability, MessageType};

/// Decodes a lowercase-hex string to bytes. Hand-rolled to keep the test free of
/// a hex-crate dependency; the input is machine-generated so it is always valid.
pub fn from_hex(s: &str) -> Vec<u8> {
    assert!(
        s.len().is_multiple_of(2),
        "hex string must have even length: {s:?}"
    );
    fn nibble(c: u8) -> u8 {
        match c {
            b'0'..=b'9' => c - b'0',
            b'a'..=b'f' => c - b'a' + 10,
            _ => panic!("invalid hex digit: {:?}", c as char),
        }
    }
    s.as_bytes()
        .chunks(2)
        .map(|pair| (nibble(pair[0]) << 4) | nibble(pair[1]))
        .collect()
}

pub fn to_hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

pub fn message_type_name(mt: MessageType) -> &'static str {
    match mt {
        MessageType::Push => "Push",
        MessageType::Ack => "Ack",
        MessageType::Nack => "Nack",
        MessageType::HealthCheck => "HealthCheck",
        MessageType::HealthCheckResponse => "HealthCheckResponse",
        MessageType::PushTracked => "PushTracked",
        MessageType::AckTracked => "AckTracked",
        MessageType::PushBatch => "PushBatch",
        MessageType::AckBatch => "AckBatch",
        // MessageType is #[non_exhaustive] since 4.0, because a new message
        // type is additive on the wire (bytes 0x08-0xFF are reserved) and
        // should be additive in the API too. A vector naming a type this build
        // does not know is a real failure, not something to render as "unknown".
        other => panic!("conformance: unmapped MessageType variant {other:?}"),
    }
}

pub fn durability_name(d: Durability) -> &'static str {
    match d {
        Durability::Durable => "Durable",
        Durability::Buffered => "Buffered",
    }
}
