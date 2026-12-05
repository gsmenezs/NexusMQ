//! Version 1 binary encoding of the persisted serde data model.
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{Map, Number, Value};
use std::io;

pub const MAX_FRAME: usize = 16 * 1024 * 1024;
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
    fn len(&mut self, n: usize) -> io::Result<()> {
        self.put(
            &u32::try_from(n)
                .map_err(|_| invalid("length overflow"))?
                .to_le_bytes(),
        )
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
                    self.put(&v.to_le_bytes())
                } else if let Some(v) = n.as_i64() {
                    self.put(&[4])?;
                    self.put(&v.to_le_bytes())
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
                    self.string(key)?;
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
    fn len(&mut self) -> io::Result<usize> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()) as usize)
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
            3 => Ok(Value::from(u64::from_le_bytes(
                self.take(8)?.try_into().unwrap(),
            ))),
            4 => Ok(Value::from(i64::from_le_bytes(
                self.take(8)?.try_into().unwrap(),
            ))),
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
                if n > self.remaining.len() / 5 || n > MAX_NODES - self.nodes {
                    return Err(invalid("invalid object length"));
                }
                let mut items = Map::new();
                for _ in 0..n {
                    let key = self.string()?;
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
        bytes: Vec::new(),
        nodes: 0,
    };
    encoder.value(&value, 0)?;
    Ok(encoder.bytes)
}
pub fn decode<T: DeserializeOwned>(bytes: &[u8]) -> io::Result<T> {
    if bytes.is_empty() || bytes.len() > MAX_FRAME {
        return Err(invalid("invalid binary record length"));
    }
    let mut decoder = Decoder {
        remaining: bytes,
        nodes: 0,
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
