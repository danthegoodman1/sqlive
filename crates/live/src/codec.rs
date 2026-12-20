//! The Rust and Node bindings share this format. Tags are explicit so
//! reordering a Rust enum or changing an in-memory optimization is harmless.
//! V1 uses little-endian numbers. Counts and byte lengths below 255 take one
//! byte, larger ones use 255 followed by a u64. Strings are UTF-8.

use crate::Value;

const CHECKSUM: usize = 8;

pub(crate) struct Encoder(pub Vec<u8>);

impl Encoder {
    pub fn new(header: &[u8]) -> Self {
        let mut bytes = Vec::with_capacity(128);
        bytes.extend_from_slice(header);
        Self(bytes)
    }

    // Detect accidental damage even when a changed byte is still a valid value.
    pub fn finish(mut self) -> Vec<u8> {
        let hash = blake3::hash(&self.0);
        self.0.extend_from_slice(&hash.as_bytes()[..CHECKSUM]);
        self.0
    }

    pub fn len(&mut self, n: usize) {
        if n < 255 {
            self.0.push(n as u8);
        } else {
            self.0.push(255);
            self.0.extend_from_slice(&(n as u64).to_le_bytes());
        }
    }

    pub fn bytes(&mut self, bytes: &[u8]) {
        self.len(bytes.len());
        self.0.extend_from_slice(bytes);
    }

    pub fn value(&mut self, value: &Value) {
        match value {
            Value::Null => self.0.push(0),
            Value::Integer(i) => {
                self.0.push(1);
                self.0.extend_from_slice(&i.to_le_bytes());
            }
            Value::Real(r) => {
                self.0.push(2);
                self.0.extend_from_slice(&r.to_le_bytes());
            }
            Value::Text(text) => {
                self.0.push(3);
                self.bytes(text.as_bytes());
            }
            Value::Blob(bytes) => {
                self.0.push(4);
                self.bytes(bytes);
            }
        }
    }
}

pub(crate) struct Decoder<'a>(&'a [u8]);

impl<'a> Decoder<'a> {
    pub fn new(bytes: &'a [u8], header: &[u8]) -> Option<Self> {
        let (data, checksum) = bytes.split_last_chunk::<CHECKSUM>()?;
        let payload = data.strip_prefix(header)?;
        (&blake3::hash(data).as_bytes()[..CHECKSUM] == checksum).then_some(Self(payload))
    }

    pub fn done(&self) -> bool {
        self.0.is_empty()
    }

    pub fn take<const N: usize>(&mut self) -> Option<[u8; N]> {
        let (head, rest) = self.0.split_first_chunk()?;
        self.0 = rest;
        Some(*head)
    }

    pub fn byte(&mut self) -> Option<u8> {
        Some(self.take::<1>()?[0])
    }

    pub fn flag(&mut self) -> Option<bool> {
        match self.byte()? {
            0 => Some(false),
            1 => Some(true),
            _ => None,
        }
    }

    pub fn len(&mut self) -> Option<usize> {
        match self.byte()? {
            255 => usize::try_from(u64::from_le_bytes(self.take()?))
                .ok()
                .filter(|&n| n >= 255),
            n => Some(n.into()),
        }
    }

    pub fn bytes(&mut self) -> Option<&'a [u8]> {
        let len = self.len()?;
        let (bytes, rest) = self.0.split_at_checked(len)?;
        self.0 = rest;
        Some(bytes)
    }

    pub fn text(&mut self) -> Option<&'a str> {
        std::str::from_utf8(self.bytes()?).ok()
    }

    pub fn list<T>(&mut self, mut item: impl FnMut(&mut Self) -> Option<T>) -> Option<Vec<T>> {
        // Each item uses at least one byte. Grow only as items decode so a
        // bogus count cannot drive a large allocation.
        let count = self.len()?;
        if count > self.0.len() {
            return None;
        }
        let mut items = Vec::new();
        for _ in 0..count {
            items.push(item(self)?);
        }
        Some(items)
    }

    pub fn value(&mut self) -> Option<Value> {
        Some(match self.byte()? {
            0 => Value::Null,
            1 => Value::Integer(i64::from_le_bytes(self.take()?)),
            2 => {
                let real = f64::from_le_bytes(self.take()?);
                if real.is_nan() {
                    return None;
                }
                Value::Real(real)
            }
            3 => Value::Text(self.text()?.to_owned()),
            4 => Value::Blob(self.bytes()?.to_vec()),
            _ => return None,
        })
    }
}
