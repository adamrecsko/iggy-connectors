// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Wraps the messages of one `consume` call in OTLP log records.
//!
//! Every message becomes one log record: the payload is the body and the headers are
//! attributes. The records of a request share one resource and one scope, which are built
//! once from the config.
//!
//! Records are packed whole, as messages are in `batch`. A request grows until the next
//! record would take it past `max_request_bytes`. A single record larger than that is sent
//! on its own.

use crate::batch::{Packed, Prepared};
use iggy_common::{HeaderKind, HeaderValue};
use iggy_connector_sdk::headers::HeaderData;
use iggy_connector_sdk::{ConsumedMessage, HeaderName, MessagesMetadata, Payload, TopicMetadata};
use opentelemetry_proto::tonic::common::v1::{
    AnyValue, ArrayValue, InstrumentationScope, KeyValue, KeyValueList, any_value,
};
use opentelemetry_proto::tonic::logs::v1::LogRecord;
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost::Message;
// prost marks `encoding` as internal. A prost version that changes it fails the build, or
// the test that compares each request with the bytes prost encodes for it.
use prost::encoding::{self, WireType};
use simd_json::prelude::Writable;
use simd_json::{OwnedValue, StaticNode};
use std::collections::BTreeMap;
use tracing::debug;

/// The scope every record is exported under names this connector, which created the record.
const SCOPE_NAME: &str = "iggy_connector_otlp_sink";
/// The fields that lead from an export request to its log records, as the OTLP logs proto
/// numbers them: `ExportLogsServiceRequest.resource_logs`, `ResourceLogs.resource` and
/// `.scope_logs`, `ScopeLogs.scope` and `.log_records`.
const RESOURCE_LOGS: u32 = 1;
const RESOURCE: u32 = 1;
const SCOPE_LOGS: u32 = 2;
const SCOPE: u32 = 1;
const LOG_RECORDS: u32 = 2;
/// How many attributes `include_metadata` adds to a record.
const METADATA_ATTRIBUTES: usize = 5;
/// How many levels of a JSON body stay structured. A level nests up to three protobuf
/// messages and the body sits four deep in its request, so 30 levels reach at most 94 of the
/// 100 that protobuf decoders other than Go's accept. The limit also bounds the encoding
/// work, which prost repeats at every level for each message below it. A deeper value becomes
/// its JSON text.
const MAX_BODY_DEPTH: usize = 30;

/// The resource and the scope that the log records of this sink are exported under.
///
/// Both are encoded once, as the fields of the entries that hold them. Every request repeats
/// them, so a request copies these bytes in front of its records, and neither is cloned or
/// encoded again.
#[derive(Debug)]
pub struct LogRecordTemplate {
    resource: Vec<u8>,
    scope: Vec<u8>,
    pub include_metadata: bool,
}

impl LogRecordTemplate {
    pub fn new<'a>(
        resource_attributes: impl IntoIterator<Item = (&'a String, &'a String)>,
        include_metadata: bool,
    ) -> Self {
        let resource = Resource {
            attributes: resource_attributes
                .into_iter()
                .map(|(key, value)| {
                    key_value(key.clone(), any_value::Value::StringValue(value.clone()))
                })
                .collect(),
            ..Default::default()
        };
        let scope = InstrumentationScope {
            name: SCOPE_NAME.to_owned(),
            version: env!("CARGO_PKG_VERSION").to_owned(),
            ..Default::default()
        };
        Self {
            resource: encoded_field(RESOURCE, &resource),
            scope: encoded_field(SCOPE, &scope),
            include_metadata,
        }
    }

    /// The size of a request whose records take `records_len` bytes with their framing. It
    /// is exact, because the length prefixes of the resource entry and of its scope entry
    /// are counted at the width they have for these records.
    pub fn request_len(&self, records_len: usize) -> usize {
        delimited_len(RESOURCE_LOGS, self.resource_logs_len(records_len))
    }

    fn pack(&self, chunk: &Chunk, max_request_bytes: usize) -> Packed {
        let count = chunk.log_records.len() as u64;
        let body = self.encode(chunk);
        Packed {
            // Only a request of one record can be over the limit.
            oversized: body.len() > max_request_bytes,
            body,
            messages: count,
            log_records: count,
            first_offset: chunk.first_offset,
            last_offset: chunk.last_offset,
        }
    }

    /// Writes the request as prost writes an `ExportLogsServiceRequest` with one resource
    /// entry and one scope entry.
    fn encode(&self, chunk: &Chunk) -> Vec<u8> {
        let mut body = Vec::with_capacity(self.request_len(chunk.size));
        encoding::encode_key(RESOURCE_LOGS, WireType::LengthDelimited, &mut body);
        encoding::encode_varint(self.resource_logs_len(chunk.size) as u64, &mut body);
        body.extend_from_slice(&self.resource);
        encoding::encode_key(SCOPE_LOGS, WireType::LengthDelimited, &mut body);
        encoding::encode_varint(self.scope_logs_len(chunk.size) as u64, &mut body);
        body.extend_from_slice(&self.scope);
        for record in &chunk.log_records {
            encoding::message::encode(LOG_RECORDS, record, &mut body);
        }
        body
    }

    fn resource_logs_len(&self, records_len: usize) -> usize {
        self.resource.len() + delimited_len(SCOPE_LOGS, self.scope_logs_len(records_len))
    }

    const fn scope_logs_len(&self, records_len: usize) -> usize {
        self.scope.len() + records_len
    }
}

/// The log records of one request, before they are encoded.
#[derive(Default)]
struct Chunk {
    log_records: Vec<LogRecord>,
    /// The encoded size of the records, each with its field key and length prefix.
    size: usize,
    first_offset: u64,
    last_offset: u64,
}

impl Chunk {
    fn push(&mut self, framed: Framed) {
        if self.log_records.is_empty() {
            self.first_offset = framed.offset;
        }
        self.last_offset = framed.offset;
        self.size += framed.size;
        self.log_records.push(framed.record);
    }
}

/// A log record with the offset of its message.
struct Framed {
    record: LogRecord,
    offset: u64,
    /// The encoded size of the record, with its field key and length prefix.
    size: usize,
}

/// The requests of one `consume` call. A request is encoded only when it is asked for,
/// because every request repeats the resource. With a large resource and a limit close to
/// it, each request holds few records, and the requests encoded ahead of their export would
/// take many times the bytes of the messages.
pub struct LogRecordRequests<'a> {
    id: u32,
    template: &'a LogRecordTemplate,
    coordinates: Option<[KeyValue; 3]>,
    messages: std::vec::IntoIter<ConsumedMessage>,
    /// The record that did not fit in the last request. It opens the next one.
    carried: Option<Framed>,
    max_request_bytes: usize,
}

impl Iterator for LogRecordRequests<'_> {
    type Item = Packed;

    fn next(&mut self) -> Option<Packed> {
        let mut chunk = Chunk::default();
        if let Some(carried) = self.carried.take() {
            chunk.push(carried);
        }
        for message in self.messages.by_ref() {
            let offset = message.offset;
            let record = log_record(self.id, self.coordinates.as_ref(), message);
            let framed = Framed {
                size: framed_len(&record),
                record,
                offset,
            };
            if !chunk.log_records.is_empty()
                && self.template.request_len(chunk.size + framed.size) > self.max_request_bytes
            {
                self.carried = Some(framed);
                break;
            }
            chunk.push(framed);
        }
        (!chunk.log_records.is_empty()).then(|| self.template.pack(&chunk, self.max_request_bytes))
    }
}

/// Wrap each message in a log record, and pack the records into requests as they are sent.
pub fn pack_log_records<'a>(
    id: u32,
    template: &'a LogRecordTemplate,
    topic_metadata: &TopicMetadata,
    messages_metadata: &MessagesMetadata,
    messages: Vec<ConsumedMessage>,
    max_request_bytes: usize,
) -> Prepared<LogRecordRequests<'a>> {
    let requests = LogRecordRequests {
        id,
        template,
        coordinates: template
            .include_metadata
            .then(|| coordinates(topic_metadata, messages_metadata)),
        messages: messages.into_iter(),
        carried: None,
        max_request_bytes,
    };

    // Every payload has a log record body, so no message is dropped.
    Prepared {
        requests,
        dropped: 0,
        first_dropped: None,
    }
}

/// The metadata attributes that are the same for every message of a `consume` call. Each
/// record still gets its own copy, because a `LogRecord` owns its attributes.
fn coordinates(
    topic_metadata: &TopicMetadata,
    messages_metadata: &MessagesMetadata,
) -> [KeyValue; 3] {
    [
        key_value(
            "iggy.stream",
            any_value::Value::StringValue(topic_metadata.stream.clone()),
        ),
        key_value(
            "iggy.topic",
            any_value::Value::StringValue(topic_metadata.topic.clone()),
        ),
        key_value(
            "iggy.partition_id",
            any_value::Value::IntValue(i64::from(messages_metadata.partition_id)),
        ),
    ]
}

fn log_record(id: u32, coordinates: Option<&[KeyValue; 3]>, message: ConsumedMessage) -> LogRecord {
    let header_count = message.headers.as_ref().map_or(0, BTreeMap::len);
    let metadata_count = coordinates.map_or(0, |_| METADATA_ATTRIBUTES);
    let mut attributes = Vec::with_capacity(metadata_count + header_count);
    if let Some(coordinates) = coordinates {
        attributes.extend_from_slice(coordinates);
        attributes.push(key_value("iggy.offset", int_or_text(message.offset)));
        // A message ID is 128 bits wide, and an OTLP integer holds 64.
        attributes.push(key_value(
            "iggy.message_id",
            any_value::Value::StringValue(message.id.to_string()),
        ));
    }
    let metadata_attributes = attributes.len();
    let mut dropped_attributes_count = 0;
    for (key, value) in message.headers.iter().flatten() {
        let name = HeaderName(key).to_string();
        // OTLP requires unique attribute keys. Header names are unique among themselves, so
        // only a header named like a metadata attribute repeats a key. The metadata wins,
        // because it comes from Iggy and not from the producer. The record reports the
        // header as a dropped attribute, so the receiver can tell that it is incomplete.
        if attributes[..metadata_attributes]
            .iter()
            .any(|attribute| attribute.key == name)
        {
            debug!(
                "OTLP sink ID: {id} does not export header \"{name}\" of the message at offset {}, because a metadata attribute has that name",
                message.offset
            );
            dropped_attributes_count += 1;
            continue;
        }
        attributes.push(key_value(name, header_value(value)));
    }

    // A producer that sets no origin timestamp leaves it at zero.
    let occurred = if message.origin_timestamp > 0 {
        message.origin_timestamp
    } else {
        message.timestamp
    };
    LogRecord {
        time_unix_nano: micros_to_nanos(occurred),
        observed_time_unix_nano: micros_to_nanos(message.timestamp),
        body: Some(AnyValue {
            value: payload_value(message.payload),
        }),
        attributes,
        dropped_attributes_count,
        ..Default::default()
    }
}

fn payload_value(payload: Payload) -> Option<any_value::Value> {
    match payload.into_json_document() {
        Payload::Json(document) => json_value(document, 0),
        Payload::Text(text) | Payload::Proto(text) => Some(any_value::Value::StringValue(text)),
        Payload::Raw(bytes) | Payload::FlatBuffer(bytes) | Payload::Avro(bytes) => {
            Some(any_value::Value::BytesValue(bytes))
        }
    }
}

/// A JSON null is an `AnyValue` without a value. `depth` counts the objects and arrays
/// around `value`.
fn json_value(value: OwnedValue, depth: usize) -> Option<any_value::Value> {
    Some(match value {
        OwnedValue::Static(StaticNode::Null) => return None,
        OwnedValue::Static(StaticNode::Bool(flag)) => any_value::Value::BoolValue(flag),
        OwnedValue::Static(StaticNode::I64(number)) => any_value::Value::IntValue(number),
        OwnedValue::Static(StaticNode::U64(number)) => int_or_text(number),
        OwnedValue::Static(StaticNode::F64(number)) => any_value::Value::DoubleValue(number),
        OwnedValue::String(text) => any_value::Value::StringValue(text),
        OwnedValue::Array(_) | OwnedValue::Object(_) if depth >= MAX_BODY_DEPTH => {
            any_value::Value::StringValue(value.encode())
        }
        OwnedValue::Array(items) => any_value::Value::ArrayValue(ArrayValue {
            values: items
                .into_iter()
                .map(|item| AnyValue {
                    value: json_value(item, depth + 1),
                })
                .collect(),
        }),
        OwnedValue::Object(fields) => any_value::Value::KvlistValue(KeyValueList {
            values: fields
                .into_iter()
                .map(|(key, field)| KeyValue {
                    key,
                    value: Some(AnyValue {
                        value: json_value(field, depth + 1),
                    }),
                    ..Default::default()
                })
                .collect(),
        }),
    })
}

/// A header keeps its type where OTLP has one for it.
fn header_value(value: &HeaderValue) -> any_value::Value {
    let typed = match value.kind() {
        HeaderKind::Raw => Some(any_value::Value::BytesValue(value.as_bytes().to_vec())),
        // An OTLP string is UTF-8, which a string header does not have to be.
        HeaderKind::String => Some(value.as_str().map_or_else(
            |_| any_value::Value::BytesValue(value.as_bytes().to_vec()),
            |text| any_value::Value::StringValue(text.to_owned()),
        )),
        HeaderKind::Bool => value.as_bool().ok().map(any_value::Value::BoolValue),
        HeaderKind::Int8 => value.as_int8().ok().map(integer),
        HeaderKind::Int16 => value.as_int16().ok().map(integer),
        HeaderKind::Int32 => value.as_int32().ok().map(integer),
        HeaderKind::Int64 => value.as_int64().ok().map(integer),
        HeaderKind::Uint8 => value.as_uint8().ok().map(integer),
        HeaderKind::Uint16 => value.as_uint16().ok().map(integer),
        HeaderKind::Uint32 => value.as_uint32().ok().map(integer),
        // These kinds hold values that an OTLP integer does not. They are always text, so a
        // header keeps one type in every record, and a backend that types a field by its
        // first value accepts the others.
        HeaderKind::Int128 => value.as_int128().ok().map(decimal),
        HeaderKind::Uint64 => value.as_uint64().ok().map(decimal),
        HeaderKind::Uint128 => value.as_uint128().ok().map(decimal),
        HeaderKind::Float32 => value
            .as_float32()
            .ok()
            .map(|number| any_value::Value::DoubleValue(f64::from(number))),
        HeaderKind::Float64 => value.as_float64().ok().map(any_value::Value::DoubleValue),
    };
    // A value whose bytes do not fit its kind keeps the text that every sink writes for it.
    typed.unwrap_or_else(|| any_value::Value::StringValue(HeaderData(value).to_string()))
}

/// An OTLP integer is 64 bits wide and signed. A number outside of it keeps every digit as
/// text, because a double would round it.
fn int_or_text<N>(number: N) -> any_value::Value
where
    N: Copy + ToString,
    i64: TryFrom<N>,
{
    i64::try_from(number).map_or_else(|_| decimal(number), any_value::Value::IntValue)
}

fn integer(number: impl Into<i64>) -> any_value::Value {
    any_value::Value::IntValue(number.into())
}

fn decimal(number: impl Copy + ToString) -> any_value::Value {
    any_value::Value::StringValue(number.to_string())
}

fn key_value(key: impl Into<String>, value: any_value::Value) -> KeyValue {
    KeyValue {
        key: key.into(),
        value: Some(AnyValue { value: Some(value) }),
        ..Default::default()
    }
}

/// Iggy timestamps are microseconds since the Unix epoch.
const fn micros_to_nanos(micros: u64) -> u64 {
    micros.saturating_mul(1_000)
}

/// The bytes a record takes in its request: the field key, the length prefix and the record.
fn framed_len(record: &LogRecord) -> usize {
    encoding::message::encoded_len(LOG_RECORDS, record)
}

/// A message as the field `tag` of the message that holds it.
fn encoded_field(tag: u32, field: &impl Message) -> Vec<u8> {
    let mut encoded = Vec::with_capacity(encoding::message::encoded_len(tag, field));
    encoding::message::encode(tag, field, &mut encoded);
    encoded
}

/// The bytes of a field that holds a message of `len` bytes: the field key, the length prefix
/// and the message.
fn delimited_len(tag: u32, len: usize) -> usize {
    encoding::key_len(tag) + prost::length_delimiter_len(len) + len
}

#[cfg(test)]
mod tests {
    use super::*;
    use iggy_common::HeaderKey;
    use iggy_connector_sdk::Schema;
    use iggy_connector_testing::headers::{header_case_map, header_cases};
    use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;

    const NO_LIMIT: usize = usize::MAX;
    const CONNECTOR_ID: u32 = 1;

    fn topic() -> TopicMetadata {
        TopicMetadata {
            stream: "otel".to_owned(),
            topic: "logs".to_owned(),
        }
    }

    fn metadata() -> MessagesMetadata {
        MessagesMetadata {
            partition_id: 1,
            current_offset: 10,
            schema: Schema::Json,
        }
    }

    fn message(payload: Payload) -> ConsumedMessage {
        message_at(7, payload)
    }

    fn message_at(offset: u64, payload: Payload) -> ConsumedMessage {
        ConsumedMessage {
            id: 42,
            offset,
            checksum: 0,
            timestamp: 2_000,
            origin_timestamp: 1_000,
            headers: None,
            payload,
        }
    }

    fn message_with_header(key: &str, value: HeaderValue) -> ConsumedMessage {
        let mut consumed = message(Payload::Text("x".to_owned()));
        consumed.headers = Some(BTreeMap::from([(
            HeaderKey::try_from(key).expect("valid key"),
            value,
        )]));
        consumed
    }

    /// One resource attribute, and the Iggy coordinates on every record.
    fn template() -> LogRecordTemplate {
        let attributes = BTreeMap::from([("service.name".to_owned(), "checkout".to_owned())]);
        LogRecordTemplate::new(&attributes, true)
    }

    /// No resource attribute and no Iggy coordinates, so a record holds only its message.
    fn bare_template() -> LogRecordTemplate {
        LogRecordTemplate::new(&BTreeMap::new(), false)
    }

    fn text(value: &str) -> any_value::Value {
        any_value::Value::StringValue(value.to_owned())
    }

    fn attribute<'a>(record: &'a LogRecord, key: &str) -> Option<&'a any_value::Value> {
        record
            .attributes
            .iter()
            .find(|kv| kv.key == key)
            .and_then(|kv| kv.value.as_ref())
            .and_then(|value| value.value.as_ref())
    }

    fn decoded(packed: &Packed) -> ExportLogsServiceRequest {
        ExportLogsServiceRequest::decode(packed.body.as_slice())
            .expect("a packed body is one export request")
    }

    /// Every request of the messages, as `consume` would send them.
    fn packed(
        template: &LogRecordTemplate,
        messages: Vec<ConsumedMessage>,
        max_request_bytes: usize,
    ) -> Vec<Packed> {
        pack_log_records(
            CONNECTOR_ID,
            template,
            &topic(),
            &metadata(),
            messages,
            max_request_bytes,
        )
        .requests
        .collect()
    }

    fn record_of(template: &LogRecordTemplate, consumed: ConsumedMessage) -> LogRecord {
        let requests = packed(template, vec![consumed], NO_LIMIT);
        decoded(&requests[0]).resource_logs[0].scope_logs[0].log_records[0].clone()
    }

    fn body(record: &LogRecord) -> Option<&any_value::Value> {
        record.body.as_ref().and_then(|body| body.value.as_ref())
    }

    #[test]
    fn given_text_message_should_become_log_record_body() {
        let record = record_of(
            &template(),
            message(Payload::Text("user signed in".to_owned())),
        );

        assert_eq!(body(&record), Some(&text("user signed in")));
        assert_eq!(record.time_unix_nano, 1_000_000);
        assert_eq!(record.observed_time_unix_nano, 2_000_000);
    }

    #[test]
    fn given_missing_origin_timestamp_should_use_append_time() {
        let mut consumed = message(Payload::Text("x".to_owned()));
        consumed.origin_timestamp = 0;

        let record = record_of(&template(), consumed);

        assert_eq!(record.time_unix_nano, 2_000_000);
    }

    #[test]
    fn given_json_message_should_become_structured_body() {
        let payload = Payload::Json(simd_json::json!({
            "level": "warn",
            "retries": 3,
            "ratio": 0.5,
            "ok": false,
            "tags": ["a", "b"],
            "missing": null
        }));

        let record = record_of(&template(), message(payload));

        let Some(any_value::Value::KvlistValue(fields)) = body(&record) else {
            panic!("expected a key-value body, got {:?}", record.body);
        };
        let field = |name: &str| {
            fields
                .values
                .iter()
                .find(|kv| kv.key == name)
                .and_then(|kv| kv.value.as_ref())
                .map(|value| value.value.clone())
        };
        assert_eq!(field("level"), Some(Some(text("warn"))));
        assert_eq!(field("retries"), Some(Some(any_value::Value::IntValue(3))));
        assert_eq!(
            field("ratio"),
            Some(Some(any_value::Value::DoubleValue(0.5)))
        );
        assert_eq!(field("ok"), Some(Some(any_value::Value::BoolValue(false))));
        assert_eq!(field("missing"), Some(None));
        assert_eq!(
            field("tags"),
            Some(Some(any_value::Value::ArrayValue(ArrayValue {
                values: vec![
                    AnyValue {
                        value: Some(text("a"))
                    },
                    AnyValue {
                        value: Some(text("b"))
                    },
                ],
            })))
        );
    }

    #[test]
    fn given_u64_above_i64_max_should_keep_exact_value_as_string() {
        let value = json_value(simd_json::json!(u64::MAX), 0);

        assert_eq!(value, Some(text(&u64::MAX.to_string())));
    }

    const NESTINGS: [(&str, &str); 2] = [(r#"{"a":"#, "}"), ("[", "]")];

    /// `depth` objects or arrays inside each other, around the number 1.
    fn nested_json(open: &str, close: &str, depth: usize) -> String {
        format!("{}1{}", open.repeat(depth), close.repeat(depth))
    }

    fn json_payload(text: &str) -> Payload {
        let mut bytes = text.as_bytes().to_vec();
        Payload::Json(iggy_connector_sdk::json::to_owned_value(&mut bytes).expect("valid JSON"))
    }

    /// Follow the first entry of each list or array down from `value`. Return how many it
    /// passed, and the value it stopped at.
    fn descend(mut value: &any_value::Value) -> (usize, &any_value::Value) {
        let mut levels = 0;
        loop {
            let inner = if let any_value::Value::KvlistValue(list) = value {
                list.values[0].value.as_ref()
            } else if let any_value::Value::ArrayValue(array) = value {
                array.values.first()
            } else {
                return (levels, value);
            };
            levels += 1;
            value = inner
                .and_then(|any| any.value.as_ref())
                .expect("a nested value");
        }
    }

    #[test]
    fn given_json_nested_up_to_the_depth_limit_should_stay_structured() {
        for (open, close) in NESTINGS {
            let payload = json_payload(&nested_json(open, close, MAX_BODY_DEPTH));

            let record = record_of(&bare_template(), message(payload));

            let (levels, leaf) = descend(body(&record).expect("a body"));
            assert_eq!(levels, MAX_BODY_DEPTH, "{open}");
            assert_eq!(leaf, &any_value::Value::IntValue(1), "{open}");
        }
    }

    // `record_of` decodes the request with prost, which refuses more than 100 nested messages.
    #[test]
    fn given_json_nested_deeper_than_the_depth_limit_should_keep_the_rest_as_json_text() {
        let depth = 1_000;
        for (open, close) in NESTINGS {
            let payload = json_payload(&nested_json(open, close, depth));

            let record = record_of(&bare_template(), message(payload));

            let (levels, leaf) = descend(body(&record).expect("a body"));
            assert_eq!(levels, MAX_BODY_DEPTH, "{open}");
            assert_eq!(
                leaf,
                &text(&nested_json(open, close, depth - MAX_BODY_DEPTH)),
                "{open}"
            );
        }
    }

    #[test]
    fn given_proto_text_should_become_structured_body_only_when_it_is_json() {
        let document = record_of(
            &template(),
            message(Payload::Proto(r#"{"level":"warn"}"#.to_owned())),
        );
        let plain = record_of(
            &template(),
            message(Payload::Proto("level: warn".to_owned())),
        );

        assert!(
            matches!(body(&document), Some(any_value::Value::KvlistValue(_))),
            "{:?}",
            document.body
        );
        assert_eq!(body(&plain), Some(&text("level: warn")));
    }

    // The OTLP proto requires the keys of a key-value list to be unique.
    #[test]
    fn given_json_with_a_repeated_key_should_keep_one_entry_with_the_last_value() {
        let repeated = r#"{"a":1,"a":2}"#;
        for payload in [json_payload(repeated), Payload::Proto(repeated.to_owned())] {
            let record = record_of(&bare_template(), message(payload));

            let Some(any_value::Value::KvlistValue(fields)) = body(&record) else {
                panic!("expected a key-value body, got {:?}", record.body);
            };
            assert_eq!(
                fields.values,
                [key_value("a", any_value::Value::IntValue(2))]
            );
        }
    }

    #[test]
    fn given_raw_message_should_become_bytes_body() {
        let record = record_of(&template(), message(Payload::Raw(vec![1, 2, 3])));

        assert_eq!(
            body(&record),
            Some(&any_value::Value::BytesValue(vec![1, 2, 3]))
        );
    }

    #[test]
    fn given_include_metadata_should_attach_iggy_coordinates() {
        let record = record_of(&template(), message(Payload::Text("x".to_owned())));

        assert_eq!(record.attributes.len(), METADATA_ATTRIBUTES);
        assert_eq!(attribute(&record, "iggy.stream"), Some(&text("otel")));
        assert_eq!(attribute(&record, "iggy.topic"), Some(&text("logs")));
        assert_eq!(
            attribute(&record, "iggy.partition_id"),
            Some(&any_value::Value::IntValue(1))
        );
        assert_eq!(
            attribute(&record, "iggy.offset"),
            Some(&any_value::Value::IntValue(7))
        );
        assert_eq!(attribute(&record, "iggy.message_id"), Some(&text("42")));
    }

    #[test]
    fn given_offset_above_i64_max_should_keep_exact_value_as_string() {
        let record = record_of(
            &template(),
            message_at(u64::MAX, Payload::Text("x".to_owned())),
        );

        assert_eq!(
            attribute(&record, "iggy.offset"),
            Some(&text(&u64::MAX.to_string()))
        );
    }

    #[test]
    fn given_metadata_disabled_should_attach_only_headers() {
        let consumed = message_with_header(
            "tenant",
            HeaderValue::try_from("acme").expect("valid value"),
        );

        let record = record_of(&bare_template(), consumed);

        assert_eq!(record.attributes.len(), 1);
        assert_eq!(attribute(&record, "tenant"), Some(&text("acme")));
    }

    #[test]
    fn given_header_named_like_metadata_should_keep_the_metadata_attribute() {
        let consumed = message_with_header(
            "iggy.offset",
            HeaderValue::try_from("spoofed").expect("valid value"),
        );

        let record = record_of(&template(), consumed);

        let offsets = record
            .attributes
            .iter()
            .filter(|kv| kv.key == "iggy.offset")
            .count();
        assert_eq!(offsets, 1, "OTLP forbids a repeated attribute key");
        assert_eq!(
            attribute(&record, "iggy.offset"),
            Some(&any_value::Value::IntValue(7))
        );
        assert_eq!(record.dropped_attributes_count, 1);
    }

    #[test]
    fn given_header_named_like_metadata_should_keep_the_header_without_metadata() {
        let consumed = message_with_header(
            "iggy.offset",
            HeaderValue::try_from("from-producer").expect("valid value"),
        );

        let record = record_of(&bare_template(), consumed);

        assert_eq!(
            attribute(&record, "iggy.offset"),
            Some(&text("from-producer"))
        );
        assert_eq!(record.dropped_attributes_count, 0);
    }

    #[test]
    fn given_headers_named_like_metadata_should_count_each_as_a_dropped_attribute() {
        let headers = || {
            let mut consumed = message(Payload::Text("x".to_owned()));
            consumed.headers = Some(
                ["iggy.stream", "iggy.message_id", "tenant"]
                    .into_iter()
                    .map(|key| {
                        (
                            HeaderKey::try_from(key).expect("valid key"),
                            HeaderValue::try_from("acme").expect("valid value"),
                        )
                    })
                    .collect(),
            );
            consumed
        };

        let with_metadata = record_of(&template(), headers());
        let without_metadata = record_of(&bare_template(), headers());

        assert_eq!(with_metadata.dropped_attributes_count, 2);
        assert_eq!(with_metadata.attributes.len(), METADATA_ATTRIBUTES + 1);
        assert_eq!(attribute(&with_metadata, "tenant"), Some(&text("acme")));
        assert_eq!(without_metadata.dropped_attributes_count, 0);
        assert_eq!(without_metadata.attributes.len(), 3);
    }

    #[test]
    fn given_shared_header_cases_should_name_attributes_by_header_name() {
        let cases = header_cases();
        let mut consumed = message(Payload::Text("x".to_owned()));
        consumed.headers = Some(header_case_map());

        let record = record_of(&bare_template(), consumed);

        assert_eq!(record.attributes.len(), cases.len());
        for case in &cases {
            assert_eq!(
                attribute(&record, &case.expected_name),
                Some(&text(case.label)),
                "case {}",
                case.label
            );
        }
    }

    #[test]
    fn given_typed_headers_should_keep_their_otlp_types() {
        assert_eq!(
            header_value(&HeaderValue::from(7i32)),
            any_value::Value::IntValue(7)
        );
        assert_eq!(
            header_value(&HeaderValue::from(i64::MIN)),
            any_value::Value::IntValue(i64::MIN)
        );
        assert_eq!(
            header_value(&HeaderValue::from(u32::MAX)),
            any_value::Value::IntValue(i64::from(u32::MAX))
        );
        assert_eq!(
            header_value(&HeaderValue::from(true)),
            any_value::Value::BoolValue(true)
        );
        assert_eq!(
            header_value(&HeaderValue::from(1.5f32)),
            any_value::Value::DoubleValue(1.5)
        );
        assert_eq!(
            header_value(&HeaderValue::from(2.5f64)),
            any_value::Value::DoubleValue(2.5)
        );
        assert_eq!(
            header_value(&HeaderValue::try_from(vec![9u8, 8]).expect("valid value")),
            any_value::Value::BytesValue(vec![9, 8])
        );
    }

    // A small value of a wide kind is text too, so the type of a header does not depend on
    // its value.
    #[test]
    fn given_wide_integer_header_should_be_text_for_every_value() {
        for (value, expected) in [
            (HeaderValue::from(7u64), "7"),
            (HeaderValue::from(u64::MAX), "18446744073709551615"),
            (HeaderValue::from(-7i128), "-7"),
            (
                HeaderValue::from(i128::MIN),
                "-170141183460469231731687303715884105728",
            ),
            (HeaderValue::from(7u128), "7"),
            (
                HeaderValue::from(u128::MAX),
                "340282366920938463463374607431768211455",
            ),
        ] {
            assert_eq!(header_value(&value), text(expected), "{expected}");
        }
    }

    #[test]
    fn given_string_header_that_is_not_utf8_should_become_bytes() {
        let value = HeaderValue::from_raw(HeaderKind::String, &[0xff, 0xfe]).expect("valid value");

        assert_eq!(
            header_value(&value),
            any_value::Value::BytesValue(vec![0xff, 0xfe])
        );
    }

    #[test]
    fn given_resource_attributes_should_stamp_every_request() {
        let messages = (0..4)
            .map(|offset| message_at(offset, Payload::Text("x".repeat(50))))
            .collect();

        let requests = packed(&template(), messages, 400);

        assert!(requests.len() > 1);
        for packed in &requests {
            let request = decoded(packed);
            assert_eq!(request.resource_logs.len(), 1);
            let resource_logs = &request.resource_logs[0];
            let resource = resource_logs.resource.as_ref().expect("resource is set");
            assert_eq!(resource.attributes.len(), 1);
            assert_eq!(resource.attributes[0].key, "service.name");
            assert_eq!(
                resource.attributes[0]
                    .value
                    .as_ref()
                    .and_then(|value| value.value.as_ref()),
                Some(&text("checkout"))
            );
            assert_eq!(resource_logs.scope_logs.len(), 1);
            let scope = resource_logs.scope_logs[0]
                .scope
                .as_ref()
                .expect("scope is set");
            assert_eq!(scope.name, SCOPE_NAME);
            assert_eq!(scope.version, env!("CARGO_PKG_VERSION"));
        }
    }

    #[test]
    fn given_messages_within_limit_should_share_one_request() {
        let messages = (3..6)
            .map(|offset| message_at(offset, Payload::Text(format!("record {offset}"))))
            .collect();

        let template = template();
        let prepared = pack_log_records(
            CONNECTOR_ID,
            &template,
            &topic(),
            &metadata(),
            messages,
            NO_LIMIT,
        );

        assert_eq!(prepared.dropped, 0);
        assert!(prepared.first_dropped.is_none());
        let requests: Vec<_> = prepared.requests.collect();
        assert_eq!(requests.len(), 1);
        let packed = &requests[0];
        assert_eq!((packed.messages, packed.log_records), (3, 3));
        assert_eq!((packed.first_offset, packed.last_offset), (3, 5));
        assert!(!packed.oversized);
        let bodies: Vec<_> = decoded(packed).resource_logs[0].scope_logs[0]
            .log_records
            .iter()
            .map(|record| body(record).cloned())
            .collect();
        assert_eq!(
            bodies,
            [
                Some(text("record 3")),
                Some(text("record 4")),
                Some(text("record 5"))
            ]
        );
    }

    // The limits cover every remainder of the record size, so some of them leave room for
    // exactly the records of a request and none for its length prefixes to grow.
    #[test]
    fn given_any_limit_should_keep_requests_of_several_records_within_it() {
        let template = bare_template();
        for limit in 300..500 {
            let messages = (0..10)
                .map(|offset| message_at(offset, Payload::Text("x".repeat(50))))
                .collect();

            let requests = packed(&template, messages, limit);

            assert!(requests[0].messages > 1, "limit {limit}");
            let total: u64 = requests.iter().map(|packed| packed.messages).sum();
            assert_eq!(total, 10, "limit {limit}");
            for packed in &requests {
                assert!(
                    packed.body.len() <= limit,
                    "{} bytes with limit {limit}",
                    packed.body.len()
                );
                assert!(!packed.oversized, "limit {limit}");
            }
        }
    }

    // The limit is the size of the request that holds both records, to the byte.
    #[test]
    fn given_limit_equal_to_the_request_size_should_fill_the_request() {
        let template = bare_template();
        let messages = || {
            (0..2)
                .map(|offset| message_at(offset, Payload::Text("x".repeat(80))))
                .collect()
        };
        let request_len = packed(&template, messages(), NO_LIMIT)[0].body.len();

        let at_limit = packed(&template, messages(), request_len);
        let below_limit = packed(&template, messages(), request_len - 1);

        assert_eq!(at_limit.len(), 1);
        assert_eq!(at_limit[0].messages, 2);
        assert_eq!(at_limit[0].body.len(), request_len);
        assert!(!at_limit[0].oversized);
        let split: Vec<_> = below_limit.iter().map(|packed| packed.messages).collect();
        assert_eq!(split, [1, 1]);
    }

    // The size prost reports for the whole request decides what fits. The limits are around
    // the size of each request of 2 to 20 records, and on the way the length prefixes of the
    // resource entry and of its scope entry grow: from one byte to two in the first case, and
    // from two bytes to three in the second.
    #[test]
    fn given_any_limit_should_pack_every_record_that_fits() {
        for (template, payload_len, prefix_lens) in
            [(bare_template(), 1, [1, 2]), (template(), 1_000, [2, 3])]
        {
            let messages = || -> Vec<_> {
                (0..20)
                    .map(|offset| message_at(offset, Payload::Text("x".repeat(payload_len))))
                    .collect()
            };
            let mut request = decoded(&packed(&template, messages(), NO_LIMIT)[0]);
            let records = std::mem::take(&mut request.resource_logs[0].scope_logs[0].log_records);
            let mut entries = |candidate: &[LogRecord]| {
                request.resource_logs[0].scope_logs[0].log_records = candidate.to_vec();
                let resource_entry = &request.resource_logs[0];
                let entry_lens = [
                    resource_entry.encoded_len(),
                    resource_entry.scope_logs[0].encoded_len(),
                ];
                (
                    request.encoded_len(),
                    entry_lens.map(prost::length_delimiter_len),
                )
            };
            assert_eq!(entries(&records[..1]).1, [prefix_lens[0]; 2]);
            assert_eq!(entries(&records).1, [prefix_lens[1]; 2]);
            let request_lens: Vec<_> = (2..=records.len())
                .map(|count| entries(&records[..count]).0)
                .collect();

            for limit in request_lens.iter().flat_map(|len| len - 3..=len + 3) {
                let mut expected = Vec::new();
                let mut start = 0;
                for end in 1..=records.len() {
                    if end - start > 1 && entries(&records[start..end]).0 > limit {
                        expected.push((end - 1 - start) as u64);
                        start = end - 1;
                    }
                }
                expected.push((records.len() - start) as u64);

                let counts: Vec<_> = packed(&template, messages(), limit)
                    .iter()
                    .map(|packed| packed.messages)
                    .collect();

                assert_eq!(counts, expected, "limit {limit}");
            }
        }
    }

    #[test]
    fn given_any_request_should_hold_the_bytes_prost_encodes_for_it() {
        let consumed = || {
            let mut consumed = message_with_header(
                "tenant",
                HeaderValue::try_from("acme").expect("valid value"),
            );
            consumed.payload = json_payload(r#"{"event":"login","attempts":[1,2]}"#);
            vec![consumed, message_at(8, Payload::Raw(vec![1, 2, 3]))]
        };

        for template in [template(), bare_template()] {
            for limit in [NO_LIMIT, 1] {
                for packed in packed(&template, consumed(), limit) {
                    let request = decoded(&packed);

                    assert_eq!(request.encode_to_vec(), packed.body);
                    assert_eq!(request.resource_logs.len(), 1);
                    assert_eq!(request.resource_logs[0].scope_logs.len(), 1);
                    assert_eq!(
                        request.resource_logs[0].scope_logs[0].log_records.len() as u64,
                        packed.log_records
                    );
                }
            }
        }
    }

    #[test]
    fn given_record_larger_than_limit_should_be_sent_alone_and_flagged() {
        let small = || Payload::Text("small".to_owned());
        let large = || Payload::Text("x".repeat(500));
        let messages = vec![
            message_at(1, large()),
            message_at(2, small()),
            message_at(3, small()),
            message_at(4, large()),
            message_at(5, small()),
        ];

        let requests: Vec<_> = packed(&bare_template(), messages, 200)
            .iter()
            .map(|packed| (packed.first_offset, packed.last_offset, packed.oversized))
            .collect();
        assert_eq!(
            requests,
            [(1, 1, true), (2, 3, false), (4, 4, true), (5, 5, false)]
        );
    }

    // A request repeats the resource, so the requests of a batch are not encoded ahead of
    // their export.
    #[test]
    fn given_several_requests_should_encode_each_only_when_it_is_taken() {
        let messages = (0..5)
            .map(|offset| message_at(offset, Payload::Text("x".repeat(500))))
            .collect();
        let template = bare_template();
        let mut requests = pack_log_records(
            CONNECTOR_ID,
            &template,
            &topic(),
            &metadata(),
            messages,
            200,
        )
        .requests;
        assert_eq!(requests.messages.len(), 5);

        let first = requests.next().expect("the first request");

        assert_eq!((first.first_offset, first.last_offset), (0, 0));
        // The second message was read to learn that it does not fit.
        assert_eq!(requests.messages.len(), 3);
        let rest: Vec<_> = requests.map(|packed| packed.first_offset).collect();
        assert_eq!(rest, [1, 2, 3, 4]);
    }

    #[test]
    fn given_no_metadata_and_no_headers_should_not_allocate_attributes() {
        let record = log_record(CONNECTOR_ID, None, message(Payload::Text("x".to_owned())));

        assert_eq!(record.attributes.capacity(), 0);
    }
}
