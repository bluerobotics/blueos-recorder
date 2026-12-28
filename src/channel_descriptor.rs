use std::{borrow::Cow, collections::BTreeMap, fmt, path::PathBuf};

use anyhow::Result;
use serde_json::{Value, json};
use tracing::*;
use zenoh::bytes::{Encoding, ZBytes};

pub struct ChannelDescriptor {
    pub topic: String,
    pub schema: Option<SchemaDescriptor>,
    pub message_encoding: MessageEncoding,
}

pub struct SchemaDescriptor {
    pub encoding: SchemaEncoding,
    pub content: Option<SchemaDescriptorContent>,
}

pub struct SchemaDescriptorContent {
    pub name: String,
    pub data: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchemaEncoding {
    Ros2Msg,
    JsonSchema,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageEncoding {
    Cdr,
    Json,
    OctetStream,
}

impl ChannelDescriptor {
    #[instrument(skip_all)]
    pub fn new(
        topic: &str,
        encoding: &Encoding,
        payload: &ZBytes,
        schema_path: Option<&PathBuf>,
    ) -> Option<Self> {
        let encoding = Cow::from(encoding);
        let (encoding, schema) = {
            let mut encoding_split = encoding.split(';');
            let Some(encoding) = encoding_split.next() else {
                warn!("No encoding string");
                return None;
            };
            let schema = encoding_split.next();

            (encoding, schema)
        };

        let cdr = Cow::from(Encoding::APPLICATION_CDR);
        let json = Cow::from(Encoding::APPLICATION_JSON);
        let octet = Cow::from(Encoding::APPLICATION_OCTET_STREAM);

        // For more information: https://mcap.dev/spec/registry#well-known-schema-encodings
        match (encoding, schema) {
            (encoding, Some(schema_name)) if encoding == cdr => {
                let schema_data = match load_cdr_schema(schema_name, schema_path) {
                    Ok(schema_data) => schema_data,
                    Err(error) => {
                        error!(%error, "Failed to load schema");
                        return None;
                    }
                };
                Some(Self {
                    topic: topic.to_owned(),
                    schema: Some(SchemaDescriptor {
                        encoding: SchemaEncoding::Ros2Msg,
                        content: Some(SchemaDescriptorContent {
                            name: schema_name.to_owned(),
                            data: schema_data,
                        }),
                    }),
                    message_encoding: MessageEncoding::Cdr,
                })
            }
            (encoding, schema) if encoding == json => {
                let Ok(string) = payload.try_to_string() else {
                    warn!("Failed to decode payload as UTF-8 string");
                    return None;
                };
                let Ok(value) = serde_json5::from_str::<Value>(&string) else {
                    warn!(payload = %string, "Failed to parse payload as JSON5");
                    return None;
                };
                let value = match value {
                    Value::Object(_) => value,
                    // No type to describe yet
                    Value::Null => return None,
                    // One topic per message field, already in the topic of the whole message
                    _ if topic.starts_with(MAVLINK_TOPIC) => return None,
                    value => json!({ WRAPPER_KEY: value }),
                };
                let schema_name = match schema {
                    Some(name) => name.to_owned(),
                    None => topic.replace('/', "."),
                };
                let schema_data = create_schema(&value).to_string();
                Some(Self {
                    topic: topic.to_owned(),
                    schema: Some(SchemaDescriptor {
                        encoding: SchemaEncoding::JsonSchema,
                        content: Some(SchemaDescriptorContent {
                            name: schema_name,
                            data: schema_data,
                        }),
                    }),
                    message_encoding: MessageEncoding::Json,
                })
            }
            (encoding, _schema) if encoding == octet => Some(Self {
                topic: topic.to_owned(),
                schema: None,
                message_encoding: MessageEncoding::OctetStream,
            }),
            _ => {
                warn!(encoding = %encoding, "Received unknown encoding");
                None
            }
        }
    }
}

impl SchemaEncoding {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ros2Msg => "ros2msg",
            Self::JsonSchema => "jsonschema",
        }
    }
}

impl MessageEncoding {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Cdr => "cdr",
            Self::Json => "json",
            Self::OctetStream => "application/octet-stream",
        }
    }
}

impl fmt::Display for SchemaEncoding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl fmt::Display for MessageEncoding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

const MAVLINK_TOPIC: &str = "mavlink/";
const WRAPPER_KEY: &str = "value";

/// Whether the encoding is JSON, with or without a schema name after it.
pub fn is_json(encoding: &Encoding) -> bool {
    let encoding = Cow::from(encoding);
    encoding.split(';').next() == Some(&*Cow::from(Encoding::APPLICATION_JSON))
}

/// Foxglove only supports JSON messages that are objects, so any other value is stored as `{"value": <payload>}`.
pub fn wrap_non_object_json(payload: Cow<'_, [u8]>) -> Cow<'_, [u8]> {
    if payload.trim_ascii_start().starts_with(b"{") {
        return payload;
    }
    let value = std::str::from_utf8(&payload)
        .ok()
        .and_then(|string| serde_json5::from_str::<Value>(string).ok());
    match value {
        None | Some(Value::Object(_)) => payload,
        Some(value) => Cow::Owned(json!({ WRAPPER_KEY: value }).to_string().into_bytes()),
    }
}

const MSGS_DIR: include_dir::Dir = include_dir::include_dir!("src/external/zBlueberry/msgs");

#[instrument(skip_all)]
fn load_cdr_schema(schema: &str, schema_path: Option<&PathBuf>) -> Result<String> {
    let mut schema_splitted = schema.split(".");
    let schema_package = schema_splitted.next().ok_or(anyhow::anyhow!(
        "Failed to get schema package from {schema}"
    ))?;
    let schema_name = schema_splitted
        .next()
        .ok_or(anyhow::anyhow!("Failed to get schema name from {schema}"))?;

    if let Some(schema_path) = schema_path {
        let schema_path = schema_path.join(format!("{schema_package}/{schema_name}.msg"));
        std::fs::read_to_string(&schema_path)
            .map_err(|error| anyhow::anyhow!("Failed to read schema: {error}, ({schema_path:?})"))
    } else {
        let schema_path = format!("{schema_package}/{schema_name}.msg");
        let schema = MSGS_DIR.get_file(&schema_path).ok_or(anyhow::anyhow!(
            "Failed to get schema file from {schema_path}"
        ))?;
        let schema = schema.contents_utf8().ok_or(anyhow::anyhow!(
            "Failed to get schema contents from {schema_path}"
        ))?;
        Ok(schema.to_string())
    }
}

fn create_schema(value: &Value) -> Value {
    match value {
        Value::Null => json!({ "type": "null" }),
        Value::Bool(_) => json!({ "type": "boolean" }),
        Value::Number(n) if n.is_i64() => json!({ "type": "integer" }),
        Value::Number(_) => json!({ "type": "number" }),
        Value::String(_) => json!({ "type": "string" }),
        Value::Array(arr) => {
            let items = if let Some(first) = arr.first() {
                create_schema(first)
            } else {
                json!({})
            };
            json!({ "type": "array", "items": items })
        }
        Value::Object(map) => {
            let properties: BTreeMap<_, _> = map
                .iter()
                .map(|(k, v)| (k.clone(), create_schema(v)))
                .collect();
            json!({ "type": "object", "properties": properties })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn json_schema(topic: &str, payload: &str) -> Option<Value> {
        let payload = ZBytes::from(payload);
        let descriptor =
            ChannelDescriptor::new(topic, &Encoding::APPLICATION_JSON, &payload, None)?;
        assert_eq!(descriptor.message_encoding, MessageEncoding::Json);
        let schema = descriptor.schema?.content?.data;
        Some(serde_json::from_str(&schema).unwrap())
    }

    fn wrap(payload: &str) -> String {
        String::from_utf8(wrap_non_object_json(payload.as_bytes().into()).into_owned()).unwrap()
    }

    #[test]
    fn object_is_described_and_stored_as_it_is() {
        let payload = r#" {"usage": 1.5}"#;
        assert_eq!(
            json_schema("services/a", payload).unwrap(),
            json!({ "type": "object", "properties": { "usage": { "type": "number" } } })
        );
        assert_eq!(wrap(payload), payload);
        assert_eq!(wrap("/* json5 */ {a: 1}"), "/* json5 */ {a: 1}");
    }

    #[test]
    fn non_object_is_described_and_stored_in_a_wrapper() {
        let cases = [
            (
                r#"[{"usage": 1.5}]"#,
                json!({ "type": "array", "items": { "type": "object", "properties": { "usage": { "type": "number" } } } }),
            ),
            ("[]", json!({ "type": "array", "items": {} })),
            ("1767000000", json!({ "type": "integer" })),
            ("1.5", json!({ "type": "number" })),
            ("true", json!({ "type": "boolean" })),
            (r#""text""#, json!({ "type": "string" })),
        ];
        for (payload, schema) in cases {
            assert_eq!(
                json_schema("services/a", payload).unwrap(),
                json!({ "type": "object", "properties": { "value": schema } })
            );
            let stored: Value = serde_json::from_str(&wrap(payload)).unwrap();
            let original: Value = serde_json::from_str(payload).unwrap();
            assert_eq!(stored, json!({ "value": original }));
        }
    }

    #[test]
    fn mavlink_field_and_null_do_not_create_a_channel() {
        assert!(json_schema("mavlink/1/1/ATTITUDE/roll", "0.5").is_none());
        assert!(json_schema("mavlink/1/1/HEARTBEAT/type", r#"{"type": "A"}"#).is_some());
        assert!(json_schema("services/a", "null").is_none());
    }

    #[test]
    fn json_is_recognized_with_a_schema_name() {
        assert!(is_json(&Encoding::APPLICATION_JSON));
        assert!(is_json(&Encoding::APPLICATION_JSON.with_schema("Disks")));
        assert!(!is_json(&Encoding::APPLICATION_CDR));
        assert!(!is_json(&Encoding::APPLICATION_OCTET_STREAM));
    }

    #[test]
    fn invalid_json_is_stored_as_it_is() {
        assert_eq!(wrap("[1, "), "[1, ");
    }
}
