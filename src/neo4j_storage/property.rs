use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use crate::error::{Neo4jStoreError, Result};
use crate::value::{Properties, Value};

use super::dynamic::{read_u32, DynamicStore};
use super::node::NodeRecord;
use super::page::{PageLayout, RecordReader};
use super::relationship::RelationshipRecord;
use super::Neo4jStoreFormat;

const PROPERTY_RECORD_SIZE: usize = 41;
const PROPERTY_BLOCKS: usize = 4;

pub(super) fn load_node_properties(
    database_directory: &Path,
    format: Neo4jStoreFormat,
    property_key_tokens: &BTreeMap<u32, String>,
    nodes: &mut [NodeRecord],
) -> Result<()> {
    let mut loader = PropertyLoader::open(database_directory, format, property_key_tokens)?;
    for node in nodes {
        node.properties = loader.load_chain(
            node.next_property,
            &format!("node {} property chain", node.neo4j_id),
        )?;
    }
    Ok(())
}

pub(super) fn load_relationship_properties(
    database_directory: &Path,
    format: Neo4jStoreFormat,
    property_key_tokens: &BTreeMap<u32, String>,
    relationships: &mut [RelationshipRecord],
) -> Result<()> {
    let mut loader = PropertyLoader::open(database_directory, format, property_key_tokens)?;
    for relationship in relationships {
        relationship.properties = loader.load_chain(
            relationship.next_property,
            &format!("relationship {} property chain", relationship.neo4j_id),
        )?;
    }
    Ok(())
}

struct PropertyLoader<'a> {
    reader: RecordReader,
    keys: &'a BTreeMap<u32, String>,
    strings: DynamicStore,
    arrays: DynamicStore,
}

impl<'a> PropertyLoader<'a> {
    fn open(
        database_directory: &Path,
        format: Neo4jStoreFormat,
        keys: &'a BTreeMap<u32, String>,
    ) -> Result<Self> {
        let path = database_directory.join("neostore.propertystore.db");
        let layout = PageLayout::new(&path, format, PROPERTY_RECORD_SIZE)?;
        Ok(Self {
            reader: RecordReader::open(&path, "property", layout)?,
            keys,
            strings: DynamicStore::open(
                &database_directory.join("neostore.propertystore.db.strings"),
                format,
                "dynamic string property",
            )?,
            arrays: DynamicStore::open(
                &database_directory.join("neostore.propertystore.db.arrays"),
                format,
                "dynamic array property",
            )?,
        })
    }

    fn load_chain(&mut self, first_id: Option<u64>, context: &str) -> Result<Properties> {
        let mut properties = Properties::new();
        let mut seen_records = BTreeSet::new();
        let mut current = first_id;
        let mut expected_previous = None;

        while let Some(record_id) = current {
            if !seen_records.insert(record_id) {
                return Err(self.invalid(
                    record_id,
                    context,
                    format!("property chain cycle at record {record_id}"),
                ));
            }
            if record_id >= self.reader.record_count() {
                return Err(self.invalid(
                    record_id,
                    context,
                    "property chain points outside store",
                ));
            }
            let bytes = self.reader.read(record_id)?;
            let record = decode_record(&bytes, record_id, &self.reader, context)?;
            if record.previous != expected_previous {
                return Err(self.invalid(
                    record_id,
                    context,
                    format!(
                        "previous property reference {:?} does not match expected {:?}",
                        record.previous, expected_previous
                    ),
                ));
            }
            for block in record.blocks {
                let key = self.keys.get(&block.key_id).ok_or_else(|| {
                    self.invalid(
                        record_id,
                        context,
                        format!("unknown property key token ID {}", block.key_id),
                    )
                })?;
                if properties.contains_key(key) {
                    return Err(self.invalid(
                        record_id,
                        context,
                        format!("duplicate property key '{key}'"),
                    ));
                }
                let value = self.decode_value(record_id, context, &block)?;
                properties.insert(key.clone(), value);
            }
            expected_previous = Some(record_id);
            current = record.next;
        }
        Ok(properties)
    }

    fn decode_value(&mut self, record_id: u64, context: &str, block: &Block) -> Result<Value> {
        let first = block.values[0];
        let raw = first >> 28;
        match block.property_type {
            1 => Ok(Value::Boolean(raw & 1 != 0)),
            2 => Ok(Value::Integer((raw as u8 as i8) as i64)),
            3 => Ok(Value::Integer((raw as u16 as i16) as i64)),
            4 => {
                let value = raw as u16 as u32;
                let character = char::from_u32(value).ok_or_else(|| {
                    self.invalid(
                        record_id,
                        context,
                        format!("invalid char value 0x{value:04x}"),
                    )
                })?;
                Ok(Value::String(character.to_string()))
            }
            5 => Ok(Value::Integer((raw as u32 as i32) as i64)),
            6 => {
                let value = if first & 0x1000_0000 != 0 {
                    (raw >> 1) as i64
                } else {
                    block.values[1] as i64
                };
                Ok(Value::Integer(value))
            }
            7 => Ok(Value::Float(f32::from_bits(raw as u32) as f64)),
            8 => Ok(Value::Float(f64::from_bits(block.values[1]))),
            9 => {
                let first_dynamic_id = raw;
                let chain_context = format!(
                    "{context}, property record {record_id}, key {} dynamic string chain",
                    block.key_id
                );
                let bytes = self.strings.read_chain(first_dynamic_id, &chain_context)?;
                let value = String::from_utf8(bytes).map_err(|error| {
                    self.strings.invalid(
                        first_dynamic_id,
                        &chain_context,
                        format!("string property is not valid UTF-8: {error}"),
                    )
                })?;
                Ok(Value::String(value))
            }
            10 => {
                let first_dynamic_id = raw;
                let chain_context = format!(
                    "{context}, property record {record_id}, key {} dynamic array chain",
                    block.key_id
                );
                let bytes = self.arrays.read_chain(first_dynamic_id, &chain_context)?;
                decode_dynamic_array(&bytes).map_err(|message| {
                    self.arrays
                        .invalid(first_dynamic_id, &chain_context, message)
                })
            }
            11 => decode_short_string(&block.values)
                .map(Value::String)
                .map_err(|message| self.invalid(record_id, context, message)),
            12 => decode_short_array(&block.values)
                .map_err(|message| self.invalid(record_id, context, message)),
            13 => Err(self.unsupported(record_id, context, "point property")),
            14 => Err(self.unsupported(record_id, context, "temporal or duration property")),
            property_type => Err(self.invalid(
                record_id,
                context,
                format!("unknown property type {property_type}"),
            )),
        }
    }

    fn unsupported(&self, record_id: u64, context: &str, feature: &str) -> crate::Error {
        Neo4jStoreError::InvalidRecord {
            path: PathBuf::from(self.reader.path()),
            record_type: "property".to_owned(),
            record_id,
            offset: self.reader.offset(record_id).unwrap_or(u64::MAX),
            context: context.to_owned(),
            message: format!("unsupported {feature}"),
        }
        .into()
    }

    fn invalid(&self, record_id: u64, context: &str, message: impl Into<String>) -> crate::Error {
        invalid_property(&self.reader, record_id, context, message)
    }
}

struct PropertyRecord {
    previous: Option<u64>,
    next: Option<u64>,
    blocks: Vec<Block>,
}

struct Block {
    key_id: u32,
    property_type: u8,
    values: Vec<u64>,
}

fn decode_record(
    bytes: &[u8],
    record_id: u64,
    reader: &RecordReader,
    context: &str,
) -> Result<PropertyRecord> {
    let modifiers = bytes[0];
    let previous = decode_reference(read_u32(&bytes[1..5]), ((modifiers & 0xf0) as u64) << 28);
    let next = decode_reference(read_u32(&bytes[5..9]), ((modifiers & 0x0f) as u64) << 32);
    let mut payload = [0_u64; PROPERTY_BLOCKS];
    for (index, value) in payload.iter_mut().enumerate() {
        let offset = 9 + index * 8;
        *value = u64::from_be_bytes(bytes[offset..offset + 8].try_into().map_err(|_| {
            invalid_property(reader, record_id, context, "truncated property block")
        })?);
    }
    if payload[0] == 0 {
        return Err(invalid_property(
            reader,
            record_id,
            context,
            "referenced property record is not in use",
        ));
    }

    let mut blocks = Vec::new();
    let mut index = 0;
    while index < PROPERTY_BLOCKS && payload[index] != 0 {
        let first = payload[index];
        let property_type = ((first >> 24) & 0x0f) as u8;
        let count = block_count(first, property_type).ok_or_else(|| {
            invalid_property(
                reader,
                record_id,
                context,
                format!("invalid property type or encoding {property_type}"),
            )
        })?;
        if index + count > PROPERTY_BLOCKS {
            return Err(invalid_property(
                reader,
                record_id,
                context,
                format!(
                    "property block requires {count} slots but only {} remain",
                    PROPERTY_BLOCKS - index
                ),
            ));
        }
        blocks.push(Block {
            key_id: (first & 0x00ff_ffff) as u32,
            property_type,
            values: payload[index..index + count].to_vec(),
        });
        index += count;
    }
    Ok(PropertyRecord {
        previous,
        next,
        blocks,
    })
}

fn block_count(first: u64, property_type: u8) -> Option<usize> {
    match property_type {
        1..=5 | 7 | 9 | 10 => Some(1),
        6 => Some(if first & 0x1000_0000 != 0 { 1 } else { 2 }),
        8 => Some(2),
        11 => short_string_block_count(first),
        12 => short_array_block_count(first),
        13 | 14 => Some(1),
        _ => None,
    }
}

fn short_string_block_count(first: u64) -> Option<usize> {
    let encoding = ((first >> 28) & 0x1f) as usize;
    let length = ((first >> 33) & 0x3f) as usize;
    let bits = match encoding {
        0 | 10 => 8,
        1 | 2 | 11 | 12 => 4,
        3..=5 => 5,
        6..=8 => 6,
        9 => 7,
        _ => return None,
    };
    Some((39 + length * bits).div_ceil(64))
}

fn short_array_block_count(first: u64) -> Option<usize> {
    let length = ((first >> 32) & 0x3f) as usize;
    let encoded_bits = ((first >> 38) & 0x3f) as usize;
    let bits = if encoded_bits == 0 { 64 } else { encoded_bits };
    let count = (44 + length.checked_mul(bits)?).div_ceil(64);
    (count > 0).then_some(count)
}

fn decode_short_string(blocks: &[u64]) -> std::result::Result<String, String> {
    let first = blocks[0];
    let encoding = ((first >> 28) & 0x1f) as u8;
    let length = ((first >> 33) & 0x3f) as usize;
    let bits_per_character = short_string_bits(encoding)
        .ok_or_else(|| format!("unknown short string encoding {encoding}"))?;
    let mut raw = Vec::with_capacity(length);
    for index in 0..length {
        raw.push(
            read_block_bits(blocks, 39 + index * bits_per_character, bits_per_character) as u8,
        );
    }
    match encoding {
        0 => String::from_utf8(raw)
            .map_err(|error| format!("short UTF-8 string is invalid: {error}")),
        10 => Ok(raw.into_iter().map(char::from).collect()),
        _ => raw
            .into_iter()
            .map(|code| decode_short_character(encoding, code))
            .collect(),
    }
}

fn short_string_bits(encoding: u8) -> Option<usize> {
    match encoding {
        0 | 10 => Some(8),
        1 | 2 | 11 | 12 => Some(4),
        3..=5 => Some(5),
        6..=8 => Some(6),
        9 => Some(7),
        _ => None,
    }
}

fn decode_short_character(encoding: u8, code: u8) -> std::result::Result<char, String> {
    const PUNCTUATION: &[u8] = b" _.-:/ .-+,'@|;*?&%#()$<>=";
    let punctuation = |index: usize| {
        PUNCTUATION
            .get(index)
            .copied()
            .map(char::from)
            .ok_or_else(|| {
                format!("invalid punctuation code {index} for short string encoding {encoding}")
            })
    };
    let ascii = match encoding {
        1 => {
            if code < 10 {
                char::from(b'0' + code)
            } else {
                return punctuation(code as usize - 4);
            }
        }
        2 => match code {
            0..=9 => char::from(b'0' + code),
            10 => ' ',
            11 => '-',
            12 => ':',
            13 => '/',
            14 => '+',
            15 => ',',
            _ => return Err(format!("invalid DATE code {code}")),
        },
        3 | 4 => {
            if code == 0 {
                ' '
            } else if code <= 26 {
                char::from(if encoding == 3 { b'A' } else { b'a' } + code - 1)
            } else {
                return punctuation(code as usize - 26);
            }
        }
        5 => {
            if code == 0 {
                ','
            } else if code <= 26 {
                char::from(b'a' + code - 1)
            } else if code == 30 {
                '+'
            } else if code == 31 {
                '@'
            } else {
                return punctuation(code as usize - 26);
            }
        }
        6 => {
            if code == 0 {
                ' '
            } else if code <= 26 {
                char::from(b'a' + code - 1)
            } else if code <= 41 {
                char::from_u32((code as i32 - 0x20 + b'0' as i32) as u32)
                    .ok_or_else(|| format!("invalid URI code {code}"))?
            } else if code <= 46 {
                return punctuation(code as usize - 41);
            } else {
                return punctuation(code as usize - 47 + 9);
            }
        }
        7 => {
            if code == 0 {
                ' '
            } else if code <= 26 {
                char::from(b'A' + code - 1)
            } else if code <= 31 {
                char::from(b'0' + code - 27)
            } else if code == 32 {
                '_'
            } else if code <= 58 {
                char::from(b'a' + code - 33)
            } else {
                char::from(b'5' + code - 59)
            }
        }
        8 => match code {
            0 => ' ',
            1..=26 => char::from(b'A' + code - 1),
            27..=31 => return punctuation(code as usize - 26),
            32 => ';',
            33..=58 => char::from(b'a' + code - 33),
            59..=63 => return punctuation(code as usize - 59 + 9),
            _ => return Err(format!("invalid ALPHASYM code {code}")),
        },
        9 => {
            if code < 0x40 {
                if code == 0x17 {
                    '.'
                } else if code == 0x37 {
                    '-'
                } else {
                    char::from_u32(code as u32 + 0xc0)
                        .ok_or_else(|| format!("invalid European code {code}"))?
                }
            } else if code == 0x40 {
                ' '
            } else if code == 0x60 {
                '_'
            } else if (0x5b..0x60).contains(&code) {
                char::from(b'0' + code - 0x5b)
            } else if (0x7b..0x80).contains(&code) {
                char::from(b'5' + code - 0x7b)
            } else {
                char::from(code)
            }
        }
        11 | 12 => {
            if code < 10 {
                char::from(b'0' + code)
            } else {
                char::from(if encoding == 11 { b'a' } else { b'A' } + code - 10)
            }
        }
        _ => return Err(format!("unknown short string encoding {encoding}")),
    };
    Ok(ascii)
}

fn decode_short_array(blocks: &[u64]) -> std::result::Result<Value, String> {
    let first = blocks[0];
    let item_type = ((first >> 28) & 0x0f) as u8;
    let length = ((first >> 32) & 0x3f) as usize;
    let encoded_bits = ((first >> 38) & 0x3f) as usize;
    let bits_per_value = if encoded_bits == 0 { 64 } else { encoded_bits };
    decode_numeric_values(item_type, length, bits_per_value, |index| {
        read_block_bits(blocks, 44 + index * bits_per_value, bits_per_value)
    })
}

fn decode_dynamic_array(bytes: &[u8]) -> std::result::Result<Value, String> {
    let item_type = *bytes
        .first()
        .ok_or_else(|| "dynamic array is empty".to_owned())?;
    if item_type == 9 {
        if bytes.len() < 5 {
            return Err("dynamic string array has a truncated header".to_owned());
        }
        let count = read_u32(&bytes[1..5]) as usize;
        let mut offset = 5;
        let mut values = Vec::with_capacity(count);
        for _ in 0..count {
            let length_bytes = bytes
                .get(offset..offset + 4)
                .ok_or_else(|| "dynamic string array has a truncated item length".to_owned())?;
            let length = read_u32(length_bytes) as usize;
            offset += 4;
            let string = bytes
                .get(offset..offset + length)
                .ok_or_else(|| "dynamic string array has a truncated item".to_owned())?;
            values.push(Value::String(String::from_utf8(string.to_vec()).map_err(
                |error| format!("dynamic string array item is invalid UTF-8: {error}"),
            )?));
            offset += length;
        }
        if offset != bytes.len() {
            return Err("dynamic string array has trailing bytes".to_owned());
        }
        return Ok(Value::List(values));
    }
    if item_type > 8 {
        return Err(format!("unsupported dynamic array item type {item_type}"));
    }
    if bytes.len() < 3 {
        return Err("dynamic numeric array has a truncated header".to_owned());
    }
    let bits_in_last_byte = bytes[1] as usize;
    let bits_per_value = bytes[2] as usize;
    if bits_per_value == 0 {
        return Ok(Value::List(Vec::new()));
    }
    if !(1..=8).contains(&bits_in_last_byte) || bits_per_value > 64 {
        return Err("dynamic numeric array has an invalid bit header".to_owned());
    }
    let body = &bytes[3..];
    if body.is_empty() {
        return Err("dynamic numeric array body is empty".to_owned());
    }
    let total_bits = body.len() * 8 - (8 - bits_in_last_byte);
    if !total_bits.is_multiple_of(bits_per_value) {
        return Err("dynamic numeric array ends with a partial item".to_owned());
    }
    decode_numeric_values(
        item_type,
        total_bits / bits_per_value,
        bits_per_value,
        |index| read_byte_bits(body, index * bits_per_value, bits_per_value),
    )
}

fn decode_numeric_values(
    item_type: u8,
    length: usize,
    bits_per_value: usize,
    mut read: impl FnMut(usize) -> u64,
) -> std::result::Result<Value, String> {
    let mut values = Vec::with_capacity(length);
    for index in 0..length {
        let raw = read(index);
        let value = match item_type {
            1 => Value::Boolean(raw != 0),
            2 => Value::Integer((raw as u8 as i8) as i64),
            3 => Value::Integer((raw as u16 as i16) as i64),
            4 => Value::String(
                char::from_u32(raw as u32)
                    .ok_or_else(|| format!("invalid char array value {raw}"))?
                    .to_string(),
            ),
            5 => Value::Integer((raw as u32 as i32) as i64),
            6 => Value::Integer(raw as i64),
            7 => Value::Float(f32::from_bits(raw as u32) as f64),
            8 => Value::Float(f64::from_bits(raw)),
            _ => return Err(format!("unsupported numeric array item type {item_type}")),
        };
        values.push(value);
    }
    if bits_per_value == 0 || bits_per_value > 64 {
        return Err(format!("invalid array item width {bits_per_value}"));
    }
    Ok(Value::List(values))
}

fn read_block_bits(blocks: &[u64], offset: usize, width: usize) -> u64 {
    let mut result = 0;
    for bit in 0..width {
        let source = offset + bit;
        result |= ((blocks[source / 64] >> (source % 64)) & 1) << bit;
    }
    result
}

fn read_byte_bits(bytes: &[u8], offset: usize, width: usize) -> u64 {
    let mut result = 0;
    for bit in 0..width {
        let source = offset + bit;
        result |= (((bytes[source / 8] >> (source % 8)) & 1) as u64) << bit;
    }
    result
}

fn decode_reference(low: u32, modifier: u64) -> Option<u64> {
    if modifier == 0 && low == u32::MAX {
        None
    } else {
        Some(modifier | low as u64)
    }
}

fn invalid_property(
    reader: &RecordReader,
    record_id: u64,
    context: &str,
    message: impl Into<String>,
) -> crate::Error {
    Neo4jStoreError::InvalidRecord {
        path: PathBuf::from(reader.path()),
        record_type: "property".to_owned(),
        record_id,
        offset: reader.offset(record_id).unwrap_or(u64::MAX),
        context: context.to_owned(),
        message: message.into(),
    }
    .into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn value_block(key: u32, property_type: u8, value: u64) -> u64 {
        key as u64 | (property_type as u64) << 24 | value << 28
    }

    fn property_record(previous: Option<u64>, next: Option<u64>, blocks: &[u64]) -> [u8; 41] {
        let previous = previous.unwrap_or(u32::MAX as u64);
        let next = next.unwrap_or(u32::MAX as u64);
        let mut bytes = [0_u8; 41];
        bytes[0] = ((previous >> 32) as u8) << 4 | (next >> 32) as u8;
        bytes[1..5].copy_from_slice(&(previous as u32).to_be_bytes());
        bytes[5..9].copy_from_slice(&(next as u32).to_be_bytes());
        for (index, block) in blocks.iter().enumerate() {
            bytes[9 + index * 8..17 + index * 8].copy_from_slice(&block.to_be_bytes());
        }
        bytes
    }

    #[test]
    fn decodes_record_references_and_scalar_block_counts() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("properties");
        std::fs::write(
            &path,
            property_record(Some(3), Some(0x0f_1234_5678), &[value_block(1, 1, 1)]),
        )
        .unwrap();
        let layout = PageLayout::new(&path, Neo4jStoreFormat::AlignedV5_0, 41).unwrap();
        let reader = RecordReader::open(&path, "property", layout).unwrap();
        let bytes = std::fs::read(&path).unwrap();
        let record = decode_record(&bytes, 0, &reader, "test").unwrap();
        assert_eq!(record.previous, Some(3));
        assert_eq!(record.next, Some(0x0f_1234_5678));
        assert_eq!(record.blocks[0].key_id, 1);
    }

    #[test]
    fn recognizes_multi_block_and_variable_length_encodings() {
        assert_eq!(block_count(value_block(0, 6, 0), 6), Some(2));
        assert_eq!(block_count(value_block(0, 6, 1), 6), Some(1));
        assert_eq!(block_count(value_block(0, 8, 0), 8), Some(2));
        let short = value_block(0, 11, 0) | (10 << 33);
        assert_eq!(block_count(short, 11), Some(2));
        let array = value_block(0, 12, 0) | (3 << 32) | (5 << 38);
        assert_eq!(block_count(array, 12), Some(1));
    }

    fn put_bits(target: &mut [u64], offset: usize, width: usize, value: u64) {
        for bit in 0..width {
            target[(offset + bit) / 64] |= ((value >> bit) & 1) << ((offset + bit) % 64);
        }
    }

    #[test]
    fn decodes_utf8_latin1_and_compact_short_strings() {
        let mut utf8 = [0_u64; 2];
        put_bits(&mut utf8, 24, 4, 11);
        put_bits(&mut utf8, 28, 5, 0);
        put_bits(&mut utf8, 33, 6, 5);
        for (index, byte) in b"hello".iter().enumerate() {
            put_bits(&mut utf8, 39 + index * 8, 8, *byte as u64);
        }
        assert_eq!(decode_short_string(&utf8).unwrap(), "hello");

        let mut latin = [0_u64; 2];
        put_bits(&mut latin, 24, 4, 11);
        put_bits(&mut latin, 28, 5, 10);
        put_bits(&mut latin, 33, 6, 2);
        put_bits(&mut latin, 39, 8, 0xe9);
        put_bits(&mut latin, 47, 8, b'!'.into());
        assert_eq!(decode_short_string(&latin).unwrap(), "é!");

        // ALPHANUM uses six-bit codes: space, A, ..., Z, 0, ...
        let mut compact = [0_u64; 1];
        put_bits(&mut compact, 24, 4, 11);
        put_bits(&mut compact, 28, 5, 7);
        put_bits(&mut compact, 33, 6, 3);
        put_bits(&mut compact, 39, 6, 1); // A
        put_bits(&mut compact, 45, 6, 2); // B
        put_bits(&mut compact, 51, 6, 0); // space
        assert_eq!(decode_short_string(&compact).unwrap(), "AB ");
    }

    #[test]
    fn decodes_short_and_dynamic_numeric_and_string_arrays() {
        let mut short = [0_u64; 2];
        put_bits(&mut short, 24, 4, 12); // SHORT_ARRAY
        put_bits(&mut short, 28, 4, 5); // INT
        put_bits(&mut short, 32, 6, 3);
        put_bits(&mut short, 38, 6, 4);
        put_bits(&mut short, 44, 4, 1);
        put_bits(&mut short, 48, 4, 2);
        put_bits(&mut short, 52, 4, 15);
        assert_eq!(
            decode_short_array(&short).unwrap(),
            Value::List(vec![
                Value::Integer(1),
                Value::Integer(2),
                Value::Integer(15)
            ])
        );

        let dynamic_numeric = [2_u8, 8, 8, 1, 2, 255];
        assert_eq!(
            decode_dynamic_array(&dynamic_numeric).unwrap(),
            Value::List(vec![
                Value::Integer(1),
                Value::Integer(2),
                Value::Integer(-1)
            ])
        );

        let mut dynamic_strings = vec![9, 0, 0, 0, 2];
        dynamic_strings.extend_from_slice(&[0, 0, 0, 1, b'a', 0, 0, 0, 2, b'b', b'c']);
        assert_eq!(
            decode_dynamic_array(&dynamic_strings).unwrap(),
            Value::List(vec![Value::String("a".into()), Value::String("bc".into())])
        );
    }
}
