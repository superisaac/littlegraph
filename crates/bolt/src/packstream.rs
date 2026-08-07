use std::collections::BTreeMap;

use crate::error::{BoltError, Result};

const NULL: u8 = 0xC0;
const FLOAT64: u8 = 0xC1;
const FALSE: u8 = 0xC2;
const TRUE: u8 = 0xC3;
const INT8: u8 = 0xC8;
const INT16: u8 = 0xC9;
const INT32: u8 = 0xCA;
const INT64: u8 = 0xCB;
const BYTES8: u8 = 0xCC;
const BYTES16: u8 = 0xCD;
const BYTES32: u8 = 0xCE;
const STRING8: u8 = 0xD0;
const STRING16: u8 = 0xD1;
const STRING32: u8 = 0xD2;
const LIST8: u8 = 0xD4;
const LIST16: u8 = 0xD5;
const LIST32: u8 = 0xD6;
const MAP8: u8 = 0xD8;
const MAP16: u8 = 0xD9;
const MAP32: u8 = 0xDA;
const STRUCT8: u8 = 0xDC;
const STRUCT16: u8 = 0xDD;

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum PackValue {
    Null,
    Boolean(bool),
    Integer(i64),
    Float(f64),
    Bytes(Vec<u8>),
    String(String),
    List(Vec<PackValue>),
    Map(BTreeMap<String, PackValue>),
    Structure { tag: u8, fields: Vec<PackValue> },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PackstreamLimits {
    pub max_input_bytes: usize,
    pub max_string_bytes: usize,
    pub max_byte_array_bytes: usize,
    pub max_collection_items: usize,
    pub max_nesting_depth: usize,
}

impl Default for PackstreamLimits {
    fn default() -> Self {
        Self {
            max_input_bytes: 8 * 1024 * 1024,
            max_string_bytes: 4 * 1024 * 1024,
            max_byte_array_bytes: 4 * 1024 * 1024,
            max_collection_items: 1_000_000,
            max_nesting_depth: 64,
        }
    }
}

pub(crate) fn decode(bytes: &[u8], limits: PackstreamLimits) -> Result<PackValue> {
    if bytes.len() > limits.max_input_bytes {
        return Err(BoltError::packstream(
            0,
            format!(
                "input exceeds the limit of {} bytes",
                limits.max_input_bytes
            ),
        ));
    }
    let mut reader = Reader {
        bytes,
        offset: 0,
        limits,
    };
    let value = reader.read_value(0)?;
    if reader.offset != bytes.len() {
        return Err(BoltError::packstream(
            reader.offset,
            "trailing bytes after PackStream value",
        ));
    }
    Ok(value)
}

pub(crate) fn encode(value: &PackValue, limits: PackstreamLimits) -> Result<Vec<u8>> {
    let mut writer = Writer {
        bytes: Vec::new(),
        limits,
    };
    writer.write_value(value, 0)?;
    Ok(writer.bytes)
}

struct Reader<'a> {
    bytes: &'a [u8],
    offset: usize,
    limits: PackstreamLimits,
}

impl Reader<'_> {
    fn read_value(&mut self, depth: usize) -> Result<PackValue> {
        let marker_offset = self.offset;
        let marker = self.read_u8()?;
        match marker {
            0x00..=0x7F | 0xF0..=0xFF => Ok(PackValue::Integer((marker as i8) as i64)),
            0x80..=0x8F => self.read_string((marker & 0x0F) as usize),
            0x90..=0x9F => self.read_list((marker & 0x0F) as usize, depth),
            0xA0..=0xAF => self.read_map((marker & 0x0F) as usize, depth),
            0xB0..=0xBF => self.read_structure((marker & 0x0F) as usize, depth),
            NULL => Ok(PackValue::Null),
            FALSE => Ok(PackValue::Boolean(false)),
            TRUE => Ok(PackValue::Boolean(true)),
            FLOAT64 => Ok(PackValue::Float(f64::from_bits(self.read_u64()?))),
            INT8 => Ok(PackValue::Integer(self.read_u8()? as i8 as i64)),
            INT16 => Ok(PackValue::Integer(self.read_u16()? as i16 as i64)),
            INT32 => Ok(PackValue::Integer(self.read_u32()? as i32 as i64)),
            INT64 => Ok(PackValue::Integer(self.read_u64()? as i64)),
            BYTES8 => {
                let length = self.read_u8()? as usize;
                self.read_bytes(length)
            }
            BYTES16 => {
                let length = self.read_u16()? as usize;
                self.read_bytes(length)
            }
            BYTES32 => {
                let length = self.length_u32()?;
                self.read_bytes(length)
            }
            STRING8 => {
                let length = self.read_u8()? as usize;
                self.read_string(length)
            }
            STRING16 => {
                let length = self.read_u16()? as usize;
                self.read_string(length)
            }
            STRING32 => {
                let length = self.length_u32()?;
                self.read_string(length)
            }
            LIST8 => {
                let length = self.read_u8()? as usize;
                self.read_list(length, depth)
            }
            LIST16 => {
                let length = self.read_u16()? as usize;
                self.read_list(length, depth)
            }
            LIST32 => {
                let length = self.length_u32()?;
                self.read_list(length, depth)
            }
            MAP8 => {
                let length = self.read_u8()? as usize;
                self.read_map(length, depth)
            }
            MAP16 => {
                let length = self.read_u16()? as usize;
                self.read_map(length, depth)
            }
            MAP32 => {
                let length = self.length_u32()?;
                self.read_map(length, depth)
            }
            STRUCT8 => {
                let length = self.read_u8()? as usize;
                self.read_structure(length, depth)
            }
            STRUCT16 => {
                let length = self.read_u16()? as usize;
                self.read_structure(length, depth)
            }
            _ => Err(BoltError::packstream(
                marker_offset,
                format!("unsupported marker 0x{marker:02X}"),
            )),
        }
    }

    fn read_string(&mut self, length: usize) -> Result<PackValue> {
        if length > self.limits.max_string_bytes {
            return Err(BoltError::packstream(
                self.offset,
                format!(
                    "string exceeds the limit of {} bytes",
                    self.limits.max_string_bytes
                ),
            ));
        }
        let start = self.offset;
        let bytes = self.take(length)?;
        let value = std::str::from_utf8(bytes)
            .map_err(|_| BoltError::packstream(start, "string is not valid UTF-8"))?;
        Ok(PackValue::String(value.to_owned()))
    }

    fn read_bytes(&mut self, length: usize) -> Result<PackValue> {
        if length > self.limits.max_byte_array_bytes {
            return Err(BoltError::packstream(
                self.offset,
                format!(
                    "byte array exceeds the limit of {} bytes",
                    self.limits.max_byte_array_bytes
                ),
            ));
        }
        Ok(PackValue::Bytes(self.take(length)?.to_vec()))
    }

    fn read_list(&mut self, length: usize, depth: usize) -> Result<PackValue> {
        self.check_collection(length, depth)?;
        let mut values = Vec::with_capacity(length.min(self.bytes.len() - self.offset));
        for _ in 0..length {
            values.push(self.read_value(depth + 1)?);
        }
        Ok(PackValue::List(values))
    }

    fn read_map(&mut self, length: usize, depth: usize) -> Result<PackValue> {
        self.check_collection(length, depth)?;
        let mut values = BTreeMap::new();
        for _ in 0..length {
            let key_offset = self.offset;
            let PackValue::String(key) = self.read_value(depth + 1)? else {
                return Err(BoltError::packstream(
                    key_offset,
                    "map key must be a string",
                ));
            };
            let value = self.read_value(depth + 1)?;
            if values.insert(key.clone(), value).is_some() {
                return Err(BoltError::packstream(
                    key_offset,
                    format!("duplicate map key {key:?}"),
                ));
            }
        }
        Ok(PackValue::Map(values))
    }

    fn read_structure(&mut self, length: usize, depth: usize) -> Result<PackValue> {
        self.check_collection(length, depth)?;
        let tag = self.read_u8()?;
        let mut fields = Vec::with_capacity(length.min(self.bytes.len() - self.offset));
        for _ in 0..length {
            fields.push(self.read_value(depth + 1)?);
        }
        Ok(PackValue::Structure { tag, fields })
    }

    fn check_collection(&self, length: usize, depth: usize) -> Result<()> {
        if depth >= self.limits.max_nesting_depth {
            return Err(BoltError::packstream(
                self.offset,
                format!(
                    "nesting exceeds the limit of {}",
                    self.limits.max_nesting_depth
                ),
            ));
        }
        if length > self.limits.max_collection_items {
            return Err(BoltError::packstream(
                self.offset,
                format!(
                    "collection exceeds the limit of {} items",
                    self.limits.max_collection_items
                ),
            ));
        }
        if length > self.bytes.len() - self.offset {
            return Err(BoltError::packstream(
                self.offset,
                "declared collection cannot fit in the remaining input",
            ));
        }
        Ok(())
    }

    fn length_u32(&mut self) -> Result<usize> {
        usize::try_from(self.read_u32()?)
            .map_err(|_| BoltError::packstream(self.offset, "declared length does not fit usize"))
    }

    fn read_u8(&mut self) -> Result<u8> {
        let byte = self.bytes.get(self.offset).copied().ok_or_else(|| {
            BoltError::packstream(self.offset, "unexpected end of PackStream input")
        })?;
        self.offset += 1;
        Ok(byte)
    }

    fn read_u16(&mut self) -> Result<u16> {
        Ok(u16::from_be_bytes(self.take(2)?.try_into().unwrap()))
    }

    fn read_u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn read_u64(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn take(&mut self, length: usize) -> Result<&[u8]> {
        let end = self.offset.checked_add(length).ok_or_else(|| {
            BoltError::packstream(self.offset, "declared length overflows address space")
        })?;
        let value = self.bytes.get(self.offset..end).ok_or_else(|| {
            BoltError::packstream(self.offset, "unexpected end of PackStream input")
        })?;
        self.offset = end;
        Ok(value)
    }
}

struct Writer {
    bytes: Vec<u8>,
    limits: PackstreamLimits,
}

impl Writer {
    fn write_value(&mut self, value: &PackValue, depth: usize) -> Result<()> {
        match value {
            PackValue::Null => self.push(NULL)?,
            PackValue::Boolean(false) => self.push(FALSE)?,
            PackValue::Boolean(true) => self.push(TRUE)?,
            PackValue::Integer(value) => self.write_integer(*value)?,
            PackValue::Float(value) => {
                self.push(FLOAT64)?;
                self.extend(&value.to_bits().to_be_bytes())?;
            }
            PackValue::Bytes(value) => self.write_bytes(value)?,
            PackValue::String(value) => self.write_string(value)?,
            PackValue::List(values) => {
                self.check_collection(values.len(), depth)?;
                self.write_header(values.len(), 0x90, LIST8, LIST16, LIST32)?;
                for value in values {
                    self.write_value(value, depth + 1)?;
                }
            }
            PackValue::Map(values) => {
                self.check_collection(values.len(), depth)?;
                self.write_header(values.len(), 0xA0, MAP8, MAP16, MAP32)?;
                for (key, value) in values {
                    self.write_string(key)?;
                    self.write_value(value, depth + 1)?;
                }
            }
            PackValue::Structure { tag, fields } => {
                self.check_collection(fields.len(), depth)?;
                self.write_struct_header(fields.len())?;
                self.push(*tag)?;
                for field in fields {
                    self.write_value(field, depth + 1)?;
                }
            }
        }
        Ok(())
    }

    fn write_integer(&mut self, value: i64) -> Result<()> {
        if (-16..=127).contains(&value) {
            self.push(value as i8 as u8)
        } else if i8::try_from(value).is_ok() {
            self.push(INT8)?;
            self.push(value as i8 as u8)
        } else if i16::try_from(value).is_ok() {
            self.push(INT16)?;
            self.extend(&(value as i16).to_be_bytes())
        } else if i32::try_from(value).is_ok() {
            self.push(INT32)?;
            self.extend(&(value as i32).to_be_bytes())
        } else {
            self.push(INT64)?;
            self.extend(&value.to_be_bytes())
        }
    }

    fn write_string(&mut self, value: &str) -> Result<()> {
        if value.len() > self.limits.max_string_bytes {
            return Err(BoltError::packstream(
                self.bytes.len(),
                format!(
                    "string exceeds the limit of {} bytes",
                    self.limits.max_string_bytes
                ),
            ));
        }
        self.write_header(value.len(), 0x80, STRING8, STRING16, STRING32)?;
        self.extend(value.as_bytes())
    }

    fn write_bytes(&mut self, value: &[u8]) -> Result<()> {
        if value.len() > self.limits.max_byte_array_bytes {
            return Err(BoltError::packstream(
                self.bytes.len(),
                format!(
                    "byte array exceeds the limit of {} bytes",
                    self.limits.max_byte_array_bytes
                ),
            ));
        }
        if let Ok(length) = u8::try_from(value.len()) {
            self.push(BYTES8)?;
            self.push(length)?;
        } else if let Ok(length) = u16::try_from(value.len()) {
            self.push(BYTES16)?;
            self.extend(&length.to_be_bytes())?;
        } else if let Ok(length) = u32::try_from(value.len()) {
            self.push(BYTES32)?;
            self.extend(&length.to_be_bytes())?;
        } else {
            return Err(BoltError::packstream(
                self.bytes.len(),
                "byte array is too large for a PackStream length",
            ));
        }
        self.extend(value)
    }

    fn write_header(
        &mut self,
        length: usize,
        tiny: u8,
        marker8: u8,
        marker16: u8,
        marker32: u8,
    ) -> Result<()> {
        if length <= 15 {
            self.push(tiny | length as u8)
        } else if let Ok(length) = u8::try_from(length) {
            self.push(marker8)?;
            self.push(length)
        } else if let Ok(length) = u16::try_from(length) {
            self.push(marker16)?;
            self.extend(&length.to_be_bytes())
        } else if let Ok(length) = u32::try_from(length) {
            self.push(marker32)?;
            self.extend(&length.to_be_bytes())
        } else {
            Err(BoltError::packstream(
                self.bytes.len(),
                "value is too large for a PackStream length",
            ))
        }
    }

    fn write_struct_header(&mut self, length: usize) -> Result<()> {
        if length <= 15 {
            self.push(0xB0 | length as u8)
        } else if let Ok(length) = u8::try_from(length) {
            self.push(STRUCT8)?;
            self.push(length)
        } else if let Ok(length) = u16::try_from(length) {
            self.push(STRUCT16)?;
            self.extend(&length.to_be_bytes())
        } else {
            Err(BoltError::packstream(
                self.bytes.len(),
                "structure has more than 65535 fields",
            ))
        }
    }

    fn check_collection(&self, length: usize, depth: usize) -> Result<()> {
        if depth >= self.limits.max_nesting_depth {
            return Err(BoltError::packstream(
                self.bytes.len(),
                format!(
                    "nesting exceeds the limit of {}",
                    self.limits.max_nesting_depth
                ),
            ));
        }
        if length > self.limits.max_collection_items {
            return Err(BoltError::packstream(
                self.bytes.len(),
                format!(
                    "collection exceeds the limit of {} items",
                    self.limits.max_collection_items
                ),
            ));
        }
        Ok(())
    }

    fn push(&mut self, byte: u8) -> Result<()> {
        self.ensure_output(1)?;
        self.bytes.push(byte);
        Ok(())
    }

    fn extend(&mut self, bytes: &[u8]) -> Result<()> {
        self.ensure_output(bytes.len())?;
        self.bytes.extend_from_slice(bytes);
        Ok(())
    }

    fn ensure_output(&self, additional: usize) -> Result<()> {
        let length = self.bytes.len().checked_add(additional).ok_or_else(|| {
            BoltError::packstream(self.bytes.len(), "encoded length overflows address space")
        })?;
        if length > self.limits.max_input_bytes {
            return Err(BoltError::packstream(
                self.bytes.len(),
                format!(
                    "encoded value exceeds the limit of {} bytes",
                    self.limits.max_input_bytes
                ),
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limits() -> PackstreamLimits {
        PackstreamLimits {
            max_input_bytes: 2 * 1024 * 1024,
            max_string_bytes: 100_000,
            max_byte_array_bytes: 100_000,
            max_collection_items: 100_000,
            max_nesting_depth: 8,
        }
    }

    fn round_trip(value: PackValue) {
        let encoded = encode(&value, limits()).unwrap();
        assert_eq!(decode(&encoded, limits()).unwrap(), value);
    }

    #[test]
    fn encodes_integer_marker_boundaries() {
        let cases = [
            (-17, vec![INT8, 0xEF]),
            (-16, vec![0xF0]),
            (127, vec![0x7F]),
            (128, vec![INT16, 0, 128]),
            (-129, vec![INT16, 0xFF, 0x7F]),
            (i16::MAX as i64, vec![INT16, 0x7F, 0xFF]),
            (i16::MAX as i64 + 1, vec![INT32, 0, 0, 0x80, 0]),
            (i32::MAX as i64 + 1, vec![INT64, 0, 0, 0, 0, 0x80, 0, 0, 0]),
        ];
        for (value, expected) in cases {
            assert_eq!(
                encode(&PackValue::Integer(value), limits()).unwrap(),
                expected
            );
            assert_eq!(
                decode(&expected, limits()).unwrap(),
                PackValue::Integer(value)
            );
        }
        round_trip(PackValue::Integer(i64::MIN));
        round_trip(PackValue::Integer(i64::MAX));
    }

    #[test]
    fn encodes_string_marker_boundaries() {
        for (length, prefix) in [
            (15, vec![0x8F]),
            (16, vec![STRING8, 16]),
            (255, vec![STRING8, 255]),
            (256, vec![STRING16, 1, 0]),
            (65_535, vec![STRING16, 0xFF, 0xFF]),
            (65_536, vec![STRING32, 0, 1, 0, 0]),
        ] {
            let value = PackValue::String("x".repeat(length));
            let encoded = encode(&value, limits()).unwrap();
            assert_eq!(&encoded[..prefix.len()], prefix);
            assert_eq!(decode(&encoded, limits()).unwrap(), value);
        }
    }

    #[test]
    fn encodes_byte_array_marker_boundaries() {
        for (length, prefix) in [
            (0, vec![BYTES8, 0]),
            (255, vec![BYTES8, 255]),
            (256, vec![BYTES16, 1, 0]),
            (65_535, vec![BYTES16, 0xFF, 0xFF]),
            (65_536, vec![BYTES32, 0, 1, 0, 0]),
        ] {
            let value = PackValue::Bytes(vec![0xA5; length]);
            let encoded = encode(&value, limits()).unwrap();
            assert_eq!(&encoded[..prefix.len()], prefix);
            assert_eq!(decode(&encoded, limits()).unwrap(), value);
        }
    }

    #[test]
    fn encodes_list_and_map_marker_boundaries() {
        for (length, prefix) in [
            (15, vec![0x9F]),
            (16, vec![LIST8, 16]),
            (255, vec![LIST8, 255]),
            (256, vec![LIST16, 1, 0]),
            (65_536, vec![LIST32, 0, 1, 0, 0]),
        ] {
            let value = PackValue::List(vec![PackValue::Null; length]);
            let encoded = encode(&value, limits()).unwrap();
            assert_eq!(&encoded[..prefix.len()], prefix);
            assert_eq!(decode(&encoded, limits()).unwrap(), value);
        }

        let mut map = BTreeMap::new();
        for index in 0..256 {
            map.insert(index.to_string(), PackValue::Integer(index));
        }
        let encoded = encode(&PackValue::Map(map.clone()), limits()).unwrap();
        assert_eq!(&encoded[..3], &[MAP16, 1, 0]);
        assert_eq!(decode(&encoded, limits()).unwrap(), PackValue::Map(map));
    }

    #[test]
    fn round_trips_primitives_and_structures() {
        let value = PackValue::Structure {
            tag: 0x10,
            fields: vec![
                PackValue::Null,
                PackValue::Boolean(true),
                PackValue::Boolean(false),
                PackValue::Float(1.25),
                PackValue::String("hello".into()),
                PackValue::List(vec![PackValue::Integer(42)]),
            ],
        };
        round_trip(value);
    }

    #[test]
    fn rejects_malformed_values() {
        for bytes in [
            vec![],
            vec![INT64, 0],
            vec![0x82, 0xFF, 0xFF],
            vec![0x91],
            vec![0xA1, 1, NULL],
            vec![0xC4],
            vec![NULL, NULL],
        ] {
            assert!(decode(&bytes, limits()).is_err(), "accepted {bytes:02X?}");
        }
    }

    #[test]
    fn rejects_duplicate_map_keys() {
        let error = decode(&[0xA2, 0x81, b'a', NULL, 0x81, b'a', TRUE], limits()).unwrap_err();
        assert!(error.to_string().contains("duplicate map key"));
    }

    #[test]
    fn checks_declared_lengths_before_allocation() {
        let constrained = PackstreamLimits {
            max_collection_items: 4,
            max_string_bytes: 4,
            max_byte_array_bytes: 4,
            ..limits()
        };
        assert!(decode(&[BYTES16, 0, 5], constrained).is_err());
        assert!(decode(&[STRING32, 0, 0, 1, 0], constrained).is_err());
        assert!(decode(&[LIST32, 0, 0, 1, 0], constrained).is_err());
        assert!(decode(&[MAP32, 0, 0, 1, 0], constrained).is_err());
    }

    #[test]
    fn rejects_excessive_nesting() {
        let constrained = PackstreamLimits {
            max_nesting_depth: 2,
            ..limits()
        };
        assert!(decode(&[0x91, 0x91, 0x91, NULL], constrained).is_err());
        let value = PackValue::List(vec![PackValue::List(vec![PackValue::List(vec![
            PackValue::Null,
        ])])]);
        assert!(encode(&value, constrained).is_err());
    }
}
