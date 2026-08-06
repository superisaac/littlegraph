use std::collections::BTreeMap;

use crate::error::{BoltError, Result};
use crate::packstream::{self, PackValue, PackstreamLimits};

const HELLO: u8 = 0x01;
const GOODBYE: u8 = 0x02;
const RESET: u8 = 0x0F;
const RUN: u8 = 0x10;
const BEGIN: u8 = 0x11;
const COMMIT: u8 = 0x12;
const ROLLBACK: u8 = 0x13;
const DISCARD: u8 = 0x2F;
const PULL: u8 = 0x3F;
const TELEMETRY: u8 = 0x54;
const ROUTE: u8 = 0x66;
const LOGON: u8 = 0x6A;
const LOGOFF: u8 = 0x6B;

const SUCCESS: u8 = 0x70;
const RECORD: u8 = 0x71;
const IGNORED: u8 = 0x7E;
const FAILURE: u8 = 0x7F;

pub(crate) type Metadata = BTreeMap<String, PackValue>;

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct HelloMessage {
    pub user_agent: String,
    pub bolt_agent: BTreeMap<String, String>,
    pub metadata: Metadata,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct RunMessage {
    pub query: String,
    pub parameters: Metadata,
    pub metadata: Metadata,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct StreamMessage {
    pub n: i64,
    pub qid: Option<i64>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct RouteMessage {
    pub routing: Metadata,
    pub bookmarks: Vec<String>,
    pub metadata: Metadata,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum RequestMessage {
    Hello(HelloMessage),
    Logon(Metadata),
    Logoff,
    Goodbye,
    Reset,
    Run(RunMessage),
    Pull(StreamMessage),
    Discard(StreamMessage),
    Begin(Metadata),
    Commit,
    Rollback,
    Route(RouteMessage),
    Telemetry(i64),
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum ResponseMessage {
    Success(Metadata),
    Record(Vec<PackValue>),
    Ignored,
    Failure { code: String, message: String },
}

pub(crate) fn decode_request(bytes: &[u8], limits: PackstreamLimits) -> Result<RequestMessage> {
    let value = packstream::decode(bytes, limits)?;
    let PackValue::Structure { tag, fields } = value else {
        return Err(protocol("Bolt message must be a structure"));
    };

    match tag {
        HELLO => {
            let [metadata] = exact_fields::<1>("HELLO", fields)?;
            let metadata = into_map("HELLO metadata", metadata)?;
            let user_agent = required_string(&metadata, "user_agent")?.to_owned();
            let bolt_agent = string_map(
                metadata
                    .get("bolt_agent")
                    .ok_or_else(|| protocol("HELLO metadata is missing `bolt_agent`"))?,
                "HELLO bolt_agent",
            )?;
            if !bolt_agent.contains_key("product") {
                return Err(protocol("HELLO bolt_agent is missing `product`"));
            }
            Ok(RequestMessage::Hello(HelloMessage {
                user_agent,
                bolt_agent,
                metadata,
            }))
        }
        LOGON => {
            let [metadata] = exact_fields::<1>("LOGON", fields)?;
            Ok(RequestMessage::Logon(into_map(
                "LOGON auth token",
                metadata,
            )?))
        }
        LOGOFF => singleton("LOGOFF", fields, RequestMessage::Logoff),
        GOODBYE => singleton("GOODBYE", fields, RequestMessage::Goodbye),
        RESET => singleton("RESET", fields, RequestMessage::Reset),
        RUN => {
            let [query, parameters, metadata] = exact_fields::<3>("RUN", fields)?;
            Ok(RequestMessage::Run(RunMessage {
                query: into_string("RUN query", query)?,
                parameters: into_map("RUN parameters", parameters)?,
                metadata: into_map("RUN metadata", metadata)?,
            }))
        }
        PULL => decode_stream("PULL", fields).map(RequestMessage::Pull),
        DISCARD => decode_stream("DISCARD", fields).map(RequestMessage::Discard),
        BEGIN => {
            let [metadata] = exact_fields::<1>("BEGIN", fields)?;
            Ok(RequestMessage::Begin(into_map("BEGIN metadata", metadata)?))
        }
        COMMIT => singleton("COMMIT", fields, RequestMessage::Commit),
        ROLLBACK => singleton("ROLLBACK", fields, RequestMessage::Rollback),
        ROUTE => {
            let [routing, bookmarks, metadata] = exact_fields::<3>("ROUTE", fields)?;
            Ok(RequestMessage::Route(RouteMessage {
                routing: into_map("ROUTE routing context", routing)?,
                bookmarks: into_bookmarks(bookmarks)?,
                metadata: into_map("ROUTE metadata", metadata)?,
            }))
        }
        TELEMETRY => {
            let [api] = exact_fields::<1>("TELEMETRY", fields)?;
            let api = into_integer("TELEMETRY api", api)?;
            if !(0..=3).contains(&api) {
                return Err(protocol(format!(
                    "TELEMETRY api must be between 0 and 3, got {api}"
                )));
            }
            Ok(RequestMessage::Telemetry(api))
        }
        _ => Err(protocol(format!(
            "unknown Bolt message signature 0x{tag:02X}"
        ))),
    }
}

pub(crate) fn encode_response(
    message: &ResponseMessage,
    limits: PackstreamLimits,
) -> Result<Vec<u8>> {
    let (tag, fields) = match message {
        ResponseMessage::Success(metadata) => (SUCCESS, vec![PackValue::Map(metadata.clone())]),
        ResponseMessage::Record(values) => (RECORD, vec![PackValue::List(values.clone())]),
        ResponseMessage::Ignored => (IGNORED, Vec::new()),
        ResponseMessage::Failure { code, message } => {
            let metadata = BTreeMap::from([
                ("code".to_owned(), PackValue::String(code.clone())),
                ("message".to_owned(), PackValue::String(message.clone())),
            ]);
            (FAILURE, vec![PackValue::Map(metadata)])
        }
    };
    packstream::encode(&PackValue::Structure { tag, fields }, limits)
}

fn decode_stream(name: &str, fields: Vec<PackValue>) -> Result<StreamMessage> {
    let [metadata] = exact_fields::<1>(name, fields)?;
    let metadata = into_map(&format!("{name} metadata"), metadata)?;
    let n = into_integer(
        &format!("{name} n"),
        metadata
            .get("n")
            .cloned()
            .ok_or_else(|| protocol(format!("{name} metadata is missing `n`")))?,
    )?;
    if n != -1 && n < 1 {
        return Err(protocol(format!(
            "{name} n must be -1 or positive, got {n}"
        )));
    }
    let qid = metadata
        .get("qid")
        .cloned()
        .map(|value| into_integer(&format!("{name} qid"), value))
        .transpose()?;
    Ok(StreamMessage { n, qid })
}

fn into_bookmarks(value: PackValue) -> Result<Vec<String>> {
    let values = match value {
        PackValue::Null => return Ok(Vec::new()),
        PackValue::List(values) => values,
        _ => return Err(protocol("ROUTE bookmarks must be a list or null")),
    };
    values
        .into_iter()
        .filter(|value| !matches!(value, PackValue::Null))
        .map(|value| into_string("ROUTE bookmark", value))
        .collect()
}

fn singleton(
    name: &str,
    fields: Vec<PackValue>,
    message: RequestMessage,
) -> Result<RequestMessage> {
    let [] = exact_fields::<0>(name, fields)?;
    Ok(message)
}

fn exact_fields<const N: usize>(name: &str, fields: Vec<PackValue>) -> Result<[PackValue; N]> {
    let actual = fields.len();
    fields.try_into().map_err(|_| {
        protocol(format!(
            "{name} must contain {N} field{}, got {actual}",
            if N == 1 { "" } else { "s" }
        ))
    })
}

fn into_map(field: &str, value: PackValue) -> Result<Metadata> {
    match value {
        PackValue::Map(value) => Ok(value),
        _ => Err(protocol(format!("{field} must be a map"))),
    }
}

fn string_map(value: &PackValue, field: &str) -> Result<BTreeMap<String, String>> {
    let PackValue::Map(values) = value else {
        return Err(protocol(format!("{field} must be a map of strings")));
    };
    values
        .iter()
        .map(|(key, value)| match value {
            PackValue::String(value) => Ok((key.clone(), value.clone())),
            _ => Err(protocol(format!("{field}.{key} must be a string"))),
        })
        .collect()
}

fn required_string<'a>(metadata: &'a Metadata, key: &str) -> Result<&'a str> {
    match metadata.get(key) {
        Some(PackValue::String(value)) => Ok(value),
        Some(_) => Err(protocol(format!("metadata `{key}` must be a string"))),
        None => Err(protocol(format!("metadata is missing `{key}`"))),
    }
}

fn into_string(field: &str, value: PackValue) -> Result<String> {
    match value {
        PackValue::String(value) => Ok(value),
        _ => Err(protocol(format!("{field} must be a string"))),
    }
}

fn into_integer(field: &str, value: PackValue) -> Result<i64> {
    match value {
        PackValue::Integer(value) => Ok(value),
        _ => Err(protocol(format!("{field} must be an integer"))),
    }
}

fn protocol(message: impl Into<String>) -> BoltError {
    BoltError::Protocol(message.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limits() -> PackstreamLimits {
        PackstreamLimits::default()
    }

    fn encoded(tag: u8, fields: Vec<PackValue>) -> Vec<u8> {
        packstream::encode(&PackValue::Structure { tag, fields }, limits()).unwrap()
    }

    fn map(entries: impl IntoIterator<Item = (&'static str, PackValue)>) -> PackValue {
        PackValue::Map(
            entries
                .into_iter()
                .map(|(key, value)| (key.to_owned(), value))
                .collect(),
        )
    }

    #[test]
    fn decodes_hello_54_layout() {
        let bolt_agent = map([
            ("product", PackValue::String("neo4j-python/5.24".into())),
            ("language", PackValue::String("Python/3.12".into())),
        ]);
        let bytes = encoded(
            HELLO,
            vec![map([
                ("user_agent", PackValue::String("neo4j-python/5.24".into())),
                ("bolt_agent", bolt_agent),
            ])],
        );
        let RequestMessage::Hello(message) = decode_request(&bytes, limits()).unwrap() else {
            panic!("expected HELLO");
        };
        assert_eq!(message.user_agent, "neo4j-python/5.24");
        assert_eq!(message.bolt_agent["language"], "Python/3.12");
    }

    #[test]
    fn decodes_every_request_signature_and_arity() {
        let empty = map([]);
        let cases = [
            (LOGON, vec![empty.clone()]),
            (LOGOFF, vec![]),
            (GOODBYE, vec![]),
            (RESET, vec![]),
            (
                RUN,
                vec![
                    PackValue::String("RETURN 1".into()),
                    empty.clone(),
                    empty.clone(),
                ],
            ),
            (PULL, vec![map([("n", PackValue::Integer(-1))])]),
            (
                DISCARD,
                vec![map([
                    ("n", PackValue::Integer(1)),
                    ("qid", PackValue::Integer(7)),
                ])],
            ),
            (BEGIN, vec![empty.clone()]),
            (COMMIT, vec![]),
            (ROLLBACK, vec![]),
            (ROUTE, vec![empty.clone(), PackValue::Null, empty]),
            (TELEMETRY, vec![PackValue::Integer(2)]),
        ];
        for (tag, fields) in cases {
            decode_request(&encoded(tag, fields), limits()).unwrap();
        }
    }

    #[test]
    fn rejects_unknown_signatures_wrong_arities_and_field_types() {
        for bytes in [
            encoded(0x55, vec![]),
            encoded(RESET, vec![PackValue::Null]),
            encoded(RUN, vec![PackValue::Integer(1), map([]), map([])]),
            encoded(PULL, vec![map([("n", PackValue::Integer(0))])]),
            encoded(TELEMETRY, vec![PackValue::Integer(4)]),
        ] {
            assert!(matches!(
                decode_request(&bytes, limits()),
                Err(BoltError::Protocol(_))
            ));
        }
    }

    #[test]
    fn encodes_response_golden_bytes() {
        assert_eq!(
            encode_response(&ResponseMessage::Success(BTreeMap::new()), limits()).unwrap(),
            vec![0xB1, SUCCESS, 0xA0]
        );
        assert_eq!(
            encode_response(
                &ResponseMessage::Record(vec![PackValue::Integer(1)]),
                limits()
            )
            .unwrap(),
            vec![0xB1, RECORD, 0x91, 0x01]
        );
        assert_eq!(
            encode_response(&ResponseMessage::Ignored, limits()).unwrap(),
            vec![0xB0, IGNORED]
        );
        let failure = encode_response(
            &ResponseMessage::Failure {
                code: "Neo.ClientError.Request.Invalid".into(),
                message: "invalid request".into(),
            },
            limits(),
        )
        .unwrap();
        assert!(matches!(
            packstream::decode(&failure, limits()).unwrap(),
            PackValue::Structure { tag: FAILURE, fields } if fields.len() == 1
        ));
    }
}
