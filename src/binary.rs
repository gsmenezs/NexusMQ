//! Compact v2 event encoding; legacy v1 frames remain readable.
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{Map, Number, Value};
use std::io;

pub const MAX_FRAME: usize = 16 * 1024 * 1024;
// V1 tags are 0..=8, so this prefix cannot be confused with a v1 value.
pub(crate) const V2: u8 = 0xf2;
// Stable wire IDs: append only; never reorder or reuse entries.
const KEYS: &[&str] = &[
    "id",
    "change",
    "audit",
    "activity",
    "kind",
    "topic",
    "subscription",
    "policy",
    "message",
    "offset",
    "delivery",
    "next",
    "state",
    "attempt",
    "receipt",
    "owner",
    "until",
    "ready",
    "key",
    "payload",
    "published_ms",
    "mode",
    "max_attempts",
    "lease_ms",
    "retry_ms",
    "event_id",
    "at_ms",
    "actor",
    "application",
    "platform_registered",
    "peer_ip",
    "operation",
    "outcome",
    "detail",
    "principal",
    "count",
    "duplicate",
    "maintenance",
    "error",
    "expected",
    "messages",
    "lag",
    "dlq",
];
fn key_id(key: &str) -> u8 {
    match key {
        "id" => 1,
        "change" => 2,
        "audit" => 3,
        "activity" => 4,
        "kind" => 5,
        "topic" => 6,
        "subscription" => 7,
        "policy" => 8,
        "message" => 9,
        "offset" => 10,
        "delivery" => 11,
        "next" => 12,
        "state" => 13,
        "attempt" => 14,
        "receipt" => 15,
        "owner" => 16,
        "until" => 17,
        "ready" => 18,
        "key" => 19,
        "payload" => 20,
        "published_ms" => 21,
        "mode" => 22,
        "max_attempts" => 23,
        "lease_ms" => 24,
        "retry_ms" => 25,
        "event_id" => 26,
        "at_ms" => 27,
        "actor" => 28,
        "application" => 29,
        "platform_registered" => 30,
        "peer_ip" => 31,
        "operation" => 32,
        "outcome" => 33,
        "detail" => 34,
        "principal" => 35,
        "count" => 36,
        "duplicate" => 37,
        "maintenance" => 38,
        "error" => 39,
        "expected" => 40,
        "messages" => 41,
        "lag" => 42,
        "dlq" => 43,
        _ => 0,
    }
}
const MAX_DEPTH: usize = 256;
const MAX_NODES: usize = 2_100_000;
fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

struct Encoder {
    bytes: Vec<u8>,
    nodes: usize,
}
impl Encoder {
    fn put(&mut self, bytes: &[u8]) -> io::Result<()> {
        if bytes.len() > MAX_FRAME - self.bytes.len() {
            return Err(invalid("binary record exceeds limit"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(())
    }
    fn varint(&mut self, mut n: u64) -> io::Result<()> {
        let mut bytes = [0; 10];
        let mut i = 0;
        while n >= 128 {
            bytes[i] = (n as u8 & 0x7f) | 0x80;
            n >>= 7;
            i += 1;
        }
        bytes[i] = n as u8;
        self.put(&bytes[..=i])
    }
    fn len(&mut self, n: usize) -> io::Result<()> {
        self.varint(u64::try_from(n).map_err(io::Error::other)?)
    }
    fn key(&mut self, key: &str) -> io::Result<()> {
        let id = key_id(key);
        self.put(&[id])?;
        if id == 0 {
            self.string(key)?;
        }
        Ok(())
    }
    fn string(&mut self, s: &str) -> io::Result<()> {
        self.len(s.len())?;
        self.put(s.as_bytes())
    }
    fn value(&mut self, value: &Value, depth: usize) -> io::Result<()> {
        self.nodes += 1;
        if depth > MAX_DEPTH || self.nodes > MAX_NODES {
            return Err(invalid("binary value exceeds structural limits"));
        }
        match value {
            Value::Null => self.put(&[0]),
            Value::Bool(false) => self.put(&[1]),
            Value::Bool(true) => self.put(&[2]),
            Value::Number(n) => {
                if let Some(v) = n.as_u64() {
                    self.put(&[3])?;
                    self.varint(v)
                } else if let Some(v) = n.as_i64() {
                    self.put(&[4])?;
                    self.varint(v.unsigned_abs())
                } else {
                    self.put(&[5])?;
                    self.put(
                        &n.as_f64()
                            .ok_or_else(|| invalid("invalid number"))?
                            .to_bits()
                            .to_le_bytes(),
                    )
                }
            }
            Value::String(s) => {
                self.put(&[6])?;
                self.string(s)
            }
            Value::Array(items) => {
                self.put(&[7])?;
                self.len(items.len())?;
                for item in items {
                    self.value(item, depth + 1)?;
                }
                Ok(())
            }
            Value::Object(items) => {
                self.put(&[8])?;
                self.len(items.len())?;
                for (key, item) in items {
                    self.key(key)?;
                    self.value(item, depth + 1)?;
                }
                Ok(())
            }
        }
    }
}
struct Decoder<'a> {
    remaining: &'a [u8],
    nodes: usize,
    compact: bool,
}
impl<'a> Decoder<'a> {
    fn take(&mut self, n: usize) -> io::Result<&'a [u8]> {
        if n > self.remaining.len() {
            return Err(invalid("truncated binary value"));
        }
        let (head, tail) = self.remaining.split_at(n);
        self.remaining = tail;
        Ok(head)
    }
    fn varint(&mut self) -> io::Result<u64> {
        let mut value = 0u64;
        for shift in (0..=63).step_by(7) {
            let byte = self.take(1)?[0];
            if shift == 63 && byte > 1 {
                return Err(invalid("varint overflow"));
            }
            value |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                if shift != 0 && byte == 0 {
                    return Err(invalid("noncanonical varint"));
                }
                return Ok(value);
            }
        }
        Err(invalid("unterminated varint"))
    }
    fn len(&mut self) -> io::Result<usize> {
        if self.compact {
            usize::try_from(self.varint()?).map_err(io::Error::other)
        } else {
            Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()) as usize)
        }
    }
    fn key(&mut self) -> io::Result<String> {
        if !self.compact {
            return self.string();
        }
        let id = self.take(1)?[0];
        if id == 0 {
            return self.string();
        }
        KEYS.get(usize::from(id) - 1)
            .map(|key| (*key).to_owned())
            .ok_or_else(|| invalid("unknown field id"))
    }
    fn unsigned(&mut self) -> io::Result<u64> {
        if self.compact {
            self.varint()
        } else {
            Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
        }
    }
    fn signed(&mut self) -> io::Result<i64> {
        if !self.compact {
            return Ok(i64::from_le_bytes(self.take(8)?.try_into().unwrap()));
        }
        let magnitude = self.varint()?;
        let reduced = magnitude
            .checked_sub(1)
            .ok_or_else(|| invalid("zero negative magnitude"))?;
        let reduced = i64::try_from(reduced).map_err(io::Error::other)?;
        Ok(-1 - reduced)
    }
    fn string(&mut self) -> io::Result<String> {
        let n = self.len()?;
        String::from_utf8(self.take(n)?.to_vec()).map_err(io::Error::other)
    }
    fn value(&mut self, depth: usize) -> io::Result<Value> {
        self.nodes += 1;
        if depth > MAX_DEPTH || self.nodes > MAX_NODES {
            return Err(invalid("binary value exceeds structural limits"));
        }
        match self.take(1)?[0] {
            0 => Ok(Value::Null),
            1 => Ok(Value::Bool(false)),
            2 => Ok(Value::Bool(true)),
            3 => Ok(Value::from(self.unsigned()?)),
            4 => Ok(Value::from(self.signed()?)),
            5 => {
                let n = f64::from_bits(u64::from_le_bytes(self.take(8)?.try_into().unwrap()));
                Ok(Value::Number(
                    Number::from_f64(n).ok_or_else(|| invalid("nonfinite binary number"))?,
                ))
            }
            6 => Ok(Value::String(self.string()?)),
            7 => {
                let n = self.len()?;
                if n > self.remaining.len() || n > MAX_NODES - self.nodes {
                    return Err(invalid("invalid array length"));
                }
                let mut items = Vec::new();
                for _ in 0..n {
                    items.push(self.value(depth + 1)?);
                }
                Ok(Value::Array(items))
            }
            8 => {
                let n = self.len()?;
                let minimum = if self.compact { 2 } else { 5 };
                if n > self.remaining.len() / minimum || n > MAX_NODES - self.nodes {
                    return Err(invalid("invalid object length"));
                }
                let mut items = Map::new();
                for _ in 0..n {
                    let key = self.key()?;
                    let item = self.value(depth + 1)?;
                    if items.insert(key, item).is_some() {
                        return Err(invalid("duplicate binary key"));
                    }
                }
                Ok(Value::Object(items))
            }
            _ => Err(invalid("unknown binary value tag")),
        }
    }
}
pub fn encode<T: Serialize>(value: &T) -> io::Result<Vec<u8>> {
    let value = serde_json::to_value(value).map_err(io::Error::other)?;
    let mut encoder = Encoder {
        bytes: vec![V2],
        nodes: 0,
    };
    encoder.value(&value, 0)?;
    Ok(encoder.bytes)
}
pub fn decode<T: DeserializeOwned>(bytes: &[u8]) -> io::Result<T> {
    if bytes.is_empty() || bytes.len() > MAX_FRAME {
        return Err(invalid("invalid binary record length"));
    }
    let (compact, remaining) = match bytes.strip_prefix(&[V2]) {
        Some(body) => (true, body),
        None => (false, bytes),
    };
    let mut decoder = Decoder {
        remaining,
        nodes: 0,
        compact,
    };
    let value = decoder.value(0)?;
    if !decoder.remaining.is_empty() {
        return Err(invalid("trailing binary record bytes"));
    }
    serde_json::from_value(value).map_err(io::Error::other)
}
#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn compact_wire_golden_and_legacy_compatibility() {
        let v = json!({"id": 42, "payload": {"x": -1}});
        let legacy = [
            8, 2, 0, 0, 0, 2, 0, 0, 0, b'i', b'd', 3, 42, 0, 0, 0, 0, 0, 0, 0, 7, 0, 0, 0, b'p',
            b'a', b'y', b'l', b'o', b'a', b'd', 8, 1, 0, 0, 0, 1, 0, 0, 0, b'x', 4, 255, 255, 255,
            255, 255, 255, 255, 255,
        ];
        let compact = [V2, 8, 2, 1, 3, 42, 20, 8, 1, 0, 1, b'x', 4, 1];
        assert_eq!(decode::<Value>(&legacy).unwrap(), v);
        assert_eq!(decode::<Value>(&compact).unwrap(), v);
        assert_eq!(encode(&v).unwrap().as_slice(), compact.as_slice());
        for (index, key) in KEYS.iter().enumerate() {
            assert_eq!(usize::from(key_id(key)), index + 1);
        }
        let values = json!([0,127,128,16383,16384,u64::MAX,i64::MIN,-127,-128,1.5,
            {"":0,"id":1,"arbitrary_key":2,"日本語":3}]);
        assert_eq!(decode::<Value>(&encode(&values).unwrap()).unwrap(), values);
    }
    #[test]
    fn compact_rejects_malformed_varints_and_keys() {
        let invalid_frames: &[&[u8]] = &[
            &[V2],
            &[V2, 3, 128],
            &[V2, 3, 128, 0],
            &[V2, 3, 255, 255, 255, 255, 255, 255, 255, 255, 255, 2],
            &[V2, 4, 0],
            &[V2, 4, 255, 255, 255, 255, 255, 255, 255, 255, 255, 1],
            &[V2, 8, 1, 255, 0],
            &[V2, 8, 2, 1, 0, 0, 2, b'i', b'd', 0],
            &[V2, 6, 255, 255, 255, 255, 255, 255, 255, 255, 255, 1],
        ];
        for frame in invalid_frames {
            assert!(decode::<Value>(frame).is_err());
        }
    }
    #[test]
    fn binary_roundtrip_and_malformed_values() {
        let v = json!({"null":null,"bool":[true,false],"signed":i64::MIN,"unsigned":u64::MAX,"float":1.125,"text":"Nexus 日本語 🚀","nested":[{},[],{"x":-1}]});
        let bytes = encode(&v).unwrap();
        assert_eq!(decode::<Value>(&bytes).unwrap(), v);
        for n in 0..bytes.len() {
            assert!(decode::<Value>(&bytes[..n]).is_err());
        }
        let mut extra = bytes;
        extra.push(0);
        assert!(decode::<Value>(&extra).is_err());
        assert!(decode::<Value>(&[255]).is_err());
        assert!(decode::<Value>(&[7, 255, 255, 255, 255]).is_err());
        assert!(
            decode::<Value>(&[8, 2, 0, 0, 0, 1, 0, 0, 0, b'a', 0, 1, 0, 0, 0, b'a', 0]).is_err()
        );
    }
}
