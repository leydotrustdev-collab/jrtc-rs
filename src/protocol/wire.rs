use super::{Error, MAX_BYTES, MAX_DEPTH, Object, Result};
use serde::{
    Serialize,
    de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor},
};
use serde_json::Value;
use std::{fmt, io};

/// Sensitive serialized JSON. Debug output never shows its contents.
pub struct Wire(Vec<u8>);
redacted!(Wire);

impl Wire {
    pub(super) fn encode(value: &impl Serialize) -> Result<Self> {
        let mut wire = Self(Vec::new());
        serde_json::to_writer(&mut wire, value).map_err(|_| Error::Limit)?;
        Ok(wire)
    }

    /// Expose sensitive JSON bytes for transmission.
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl io::Write for Wire {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > MAX_BYTES - self.0.len() {
            return Err(io::ErrorKind::FileTooLarge.into());
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

// Stop at the configured depth before descending into a caller-supplied body.
pub(super) fn check_depth(value: &Value, remaining: usize) -> Result<()> {
    let next = || remaining.checked_sub(1).ok_or(Error::Limit);
    match value {
        Value::Array(items) => {
            let depth = next()?;
            for item in items {
                check_depth(item, depth)?;
            }
        }
        Value::Object(fields) => {
            let depth = next()?;
            for item in fields.values() {
                check_depth(item, depth)?;
            }
        }
        _ => {}
    }
    Ok(())
}

// A plain Value would silently replace duplicate keys, including escaped aliases.
#[derive(Clone, Copy)]
struct Checked(usize);

impl Checked {
    fn child<E: de::Error>(self) -> std::result::Result<Self, E> {
        self.0
            .checked_sub(1)
            .map(Checked)
            .ok_or_else(|| E::custom("depth limit"))
    }
}

impl<'de> DeserializeSeed<'de> for Checked {
    type Value = Value;

    fn deserialize<D: de::Deserializer<'de>>(self, d: D) -> std::result::Result<Value, D::Error> {
        d.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Checked {
    type Value = Value;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("JSON value")
    }
    fn visit_bool<E>(self, v: bool) -> std::result::Result<Value, E> {
        Ok(Value::Bool(v))
    }
    fn visit_unit<E>(self) -> std::result::Result<Value, E> {
        Ok(Value::Null)
    }
    fn visit_str<E>(self, v: &str) -> std::result::Result<Value, E> {
        Ok(Value::from(v))
    }
    fn visit_u64<E>(self, v: u64) -> std::result::Result<Value, E> {
        Ok(Value::from(v))
    }
    fn visit_i64<E>(self, v: i64) -> std::result::Result<Value, E> {
        Ok(Value::from(v))
    }
    fn visit_f64<E>(self, v: f64) -> std::result::Result<Value, E> {
        Ok(Value::from(v))
    }

    fn visit_map<M: MapAccess<'de>>(self, mut input: M) -> std::result::Result<Value, M::Error> {
        let child = self.child()?;
        let mut fields = Object::new();
        while let Some(key) = input.next_key::<String>()? {
            if fields.contains_key(&key) {
                return Err(de::Error::custom("duplicate field"));
            }
            fields.insert(key, input.next_value_seed(child)?);
        }
        Ok(Value::Object(fields))
    }

    fn visit_seq<S: SeqAccess<'de>>(self, mut input: S) -> std::result::Result<Value, S::Error> {
        let child = self.child()?;
        let mut items = Vec::new();
        while let Some(item) = input.next_element_seed(child)? {
            items.push(item);
        }
        Ok(Value::Array(items))
    }
}

pub(super) fn parse(bytes: &[u8]) -> Result<Value> {
    if bytes.len() > MAX_BYTES {
        return Err(Error::Limit);
    }
    let mut decoder = serde_json::Deserializer::from_slice(bytes);
    let value = Checked(MAX_DEPTH)
        .deserialize(&mut decoder)
        .map_err(|_| Error::InvalidMessage)?;
    decoder.end().map_err(|_| Error::InvalidMessage)?;
    Ok(value)
}
