//! The contract documents of a message type: its version and the JSON Schema (draft 2020-12) of
//! its payload and of its response, generated from the type by `#[derive(MessageSchema)]` unless a
//! checked-in schema overrides it.
//!
//! The rules are the published ones for library authors (message contracts). In short, the
//! document of a type named `N` is
//! `{"$schema":…,"title":"N","type":"object","properties":{…},"required":[…]}`; property names are
//! what `serde_json` writes; `required` is sorted and lists the fields that are neither
//! `Option<_>` nor `#[serde(default)]` nor `#[serde(skip_serializing_if = …)]`.
//!
//! | The field is | Its schema |
//! |---|---|
//! | `String`, `&str`, `char` | `{"type":"string"}` |
//! | every integer width | `{"type":"integer"}` |
//! | `f32`, `f64` | `{"type":"number"}` |
//! | `bool` | `{"type":"boolean"}` |
//! | `chrono::DateTime<Tz>` | `{"type":"string","format":"date-time"}` |
//! | `uuid::Uuid` | `{"type":"string","format":"uuid"}` |
//! | `Vec<u8>` | an array of integers, as serde writes it |
//! | `#[serde(with = "snodra_messaging::schema::bytes_base64")] Vec<u8>` | `{"type":"string","contentEncoding":"base64"}` |
//! | `Vec<X>`, `VecDeque<X>`, `[X; N]` | `{"type":"array","items":X}` |
//! | `HashSet<X>`, `BTreeSet<X>` | the same with `"uniqueItems":true` |
//! | `HashMap<String, X>`, `BTreeMap<String, X>` | `{"type":"object","additionalProperties":X}` |
//! | an enum of unit variants | `{"type":"string","enum":[…]}`: the wire names, in declaration order |
//! | `serde_json::Value` | `{}` |
//! | `Option<X>` | `{"anyOf":[X,{"type":"null"}]}`, and the field is optional |
//! | a struct | `{"type":"object","properties":…,"required":…}` |
//! | `#[serde(transparent)]` and newtype structs | the schema of the wrapped type |
//!
//! Refused, when the schema is asked for (at registration, before the library connects): recursive
//! types, enums with data and `#[serde(tag)]`/`untagged` (polymorphic), maps whose keys are not
//! strings, every date, time or duration type but `chrono::DateTime` (`NaiveDate`, `Duration`,
//! `std::time::*`), and attributes the schema cannot follow. The error names the type, the
//! dotted field path and the reason, and says where the checked-in schema goes: the
//! `schema = include_str!(…)` argument of [`message_type!`](crate::message_type) (or its
//! `response_schema` on the request type, for a response without a message type name).
//!
//! `Vec<u8>` is an array of integers because that is what serde writes; a `serde_json` document
//! has no bytes. Annotate a field with `#[serde(with = "snodra_messaging::schema::bytes_base64")]`
//! to write it as base64 text, which is then described as such.
//!
//! The derive's output names this crate as `snodra_messaging`, so a dependent crate uses it under
//! that name (a renamed dependency is not supported).
//!
//! The derive needs the types of its fields to implement [`MessageSchema`] too; a type this crate
//! has no implementation for (a foreign type) is described by implementing the trait by hand, or
//! the whole message by a checked-in schema.

use std::any::TypeId;
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::marker::PhantomData;
use std::rc::Rc;
use std::sync::Arc;

use serde_json::{Map, Value, json};

use crate::error::MessagingError;
use crate::types::{Command, Event, MessageType, Query, StreamingQuery, SubscriptionQuery};

pub use snodra_messaging_macros::MessageSchema;

/// The hub's limits on a schema document, checked before the library connects.
pub const MAX_SCHEMA_BYTES: usize = 64 * 1024;
/// Levels of nesting at most, counting each `{` and `[` outside strings, the root object being 1.
pub const MAX_SCHEMA_DEPTH: usize = 100;

const DIALECT: &str = "https://json-schema.org/draft/2020-12/schema";

/// A type the JSON Schema generator can describe. Derive it (`#[derive(MessageSchema)]`) on every
/// message type and on every type used in a message.
///
/// Types of messages are `'static` (they are decoded from owned bytes).
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot be described by the schema generator",
    label = "no JSON Schema is known for this type",
    note = "derive `MessageSchema` for it, implement the trait by hand, or describe the whole message with a checked-in schema: `message_type!(T, \"name\", schema = include_str!(\"…\"))`"
)]
pub trait MessageSchema: 'static {
    /// Describes the type under the context's current position; see [`SchemaContext`].
    fn describe(cx: &mut SchemaContext) -> Result<Described, Refusal>;

    /// The identity of the type when it implements [`MessageType`]: its name, version and
    /// checked-in schemas. The derive fills it in; **a hand-written impl on a message type must
    /// implement it** (`Some(schema::message_type_info::<Self>())`), or the type is taken for a
    /// plain one when it is a reply, an item, an initial or an update type: its document would be
    /// titled `<request type>.Response` at version 1 instead of carrying its own name and
    /// version. `Option<T>`, `Box<T>`, `Arc<T>` and `Rc<T>` forward it to `T`.
    fn named() -> Option<MessageTypeInfo> {
        None
    }
}

/// What the generator knows of a type that has a message type name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MessageTypeInfo {
    pub name: &'static str,
    pub version: u32,
    /// The type's checked-in schema (`schema = …` in `message_type!`).
    pub schema_override: Option<&'static str>,
    /// The request type's checked-in schema of its whole response (`response_schema = …`).
    pub response_schema_override: Option<&'static str>,
}

/// The identity of the message type `T`: its name, version and checked-in schemas, for a
/// hand-written [`MessageSchema::named`] on a message type.
///
/// ```ignore
/// impl MessageSchema for Reply {
///     fn describe(cx: &mut SchemaContext) -> Result<Described, Refusal> { /* … */ }
///     fn named() -> Option<MessageTypeInfo> {
///         Some(schema::message_type_info::<Self>())
///     }
/// }
/// ```
pub fn message_type_info<T: MessageType>() -> MessageTypeInfo {
    MessageTypeInfo {
        name: T::TYPE,
        version: T::VERSION,
        schema_override: T::SCHEMA_OVERRIDE,
        response_schema_override: T::RESPONSE_SCHEMA_OVERRIDE,
    }
}

/// Why a type cannot be described: the dotted path of the field (empty for the message type
/// itself) and the reason. [`Refusal::into_error`] makes the error a registration reports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    pub path: String,
    pub reason: String,
}

/// The schema of one type: the schema of its non-null value, and what the parent needs to place it.
#[derive(Debug, Clone)]
pub struct Described {
    schema: Value,
    nullable: bool,
    any: bool,
    handwritten: bool,
    props: Option<Vec<Prop>>,
}

#[derive(Debug, Clone)]
struct Prop {
    wire: String,
    schema: Value,
    required: bool,
}

impl Described {
    /// A hand-written description: `schema` is the schema of the type's non-null value, nested
    /// (no `$schema`, no `title`). For a type the derive cannot follow, in an `impl MessageSchema`.
    ///
    /// The schema is outside the generated subset, so a contract document that contains it is
    /// reported as an override (`schema_override = true`): it was written by hand, not derived.
    pub fn from_schema(schema: Value) -> Self {
        Self {
            handwritten: true,
            ..Self::new(schema)
        }
    }

    fn new(schema: Value) -> Self {
        Self {
            schema,
            nullable: false,
            any: false,
            handwritten: false,
            props: None,
        }
    }

    /// The schema as a nested one: nullable `X` is `{"anyOf":[X,{"type":"null"}]}`.
    fn nested(self) -> Value {
        if self.nullable {
            json!({"anyOf": [self.schema, {"type": "null"}]})
        } else {
            self.schema
        }
    }
}

/// The walk of one document: where the walk is (field path, nesting),
/// and the types being described (recursion).
pub struct SchemaContext {
    path: Vec<String>,
    stack: Vec<TypeId>,
    level: usize,
    top: bool,
    handwritten: bool,
    option_parent: bool,
}

impl SchemaContext {
    fn new(level: usize) -> Self {
        Self {
            path: Vec::new(),
            stack: Vec::new(),
            level,
            top: true,
            handwritten: false,
            option_parent: false,
        }
    }

    /// A refusal at the current field.
    pub fn refuse(&self, reason: impl AsRef<str>) -> Refusal {
        Refusal {
            path: self.path.join("."),
            reason: reason.as_ref().to_string(),
        }
    }

    /// Describes a struct or an enum: refuses recursion, and counts it against the nesting limit.
    pub fn enter<T: 'static, F>(&mut self, f: F) -> Result<Described, Refusal>
    where
        F: FnOnce(&mut SchemaContext) -> Result<Described, Refusal>,
    {
        let id = TypeId::of::<T>();
        if self.stack.contains(&id) {
            return Err(self.refuse(format!(
                "is recursive: {} contains itself, and a recursive type has no finite schema",
                std::any::type_name::<T>()
            )));
        }
        self.option_parent = false;
        self.stack.push(id);
        let described = f(self);
        self.stack.pop();
        described
    }

    /// The nested schema of `T` placed `delta` levels deeper than the current position, for a
    /// hand-written [`MessageSchema`] that composes other types.
    pub fn child<T: MessageSchema>(&mut self, delta: usize) -> Result<Value, Refusal> {
        self.nested(delta, T::describe).map(Described::nested)
    }

    /// Describes something `delta` levels deeper than the current position.
    fn nested(
        &mut self,
        delta: usize,
        f: impl FnOnce(&mut SchemaContext) -> Result<Described, Refusal>,
    ) -> Result<Described, Refusal> {
        if self.level + delta > MAX_SCHEMA_DEPTH {
            return Err(self.too_deep(format!("is more than {MAX_SCHEMA_DEPTH} levels deep")));
        }
        let top = std::mem::replace(&mut self.top, false);
        let option_parent = std::mem::replace(&mut self.option_parent, false);
        self.level += delta;
        let result = f(self);
        self.level -= delta;
        self.top = top;
        self.option_parent = option_parent;
        if let Ok(d) = &result {
            self.handwritten |= d.handwritten;
        }
        result
    }

    fn too_deep(&self, detail: String) -> Refusal {
        self.refuse(format!(
            "is nested too deeply or expands without end: the generated schema {detail}"
        ))
    }

    /// `{"type":"string","enum":[…]}` for the wire names of the unit variants of an enum, in
    /// declaration order; a name written twice is refused.
    pub fn string_enum(&self, values: &[&str]) -> Result<Described, Refusal> {
        for (i, v) in values.iter().enumerate() {
            if values[..i].contains(v) {
                return Err(self.refuse(format!(
                    "has the enum value {v:?} twice, so the values are not distinct"
                )));
            }
        }
        Ok(Described::new(json!({"type": "string", "enum": values})))
    }
}

/// Builds the schema of a struct, field by field.
#[derive(Default)]
pub struct ObjectBuilder {
    props: Vec<Prop>,
}

impl ObjectBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    fn add(&mut self, cx: &SchemaContext, prop: Prop) -> Result<(), Refusal> {
        if self.props.iter().any(|p| p.wire == prop.wire) {
            return Err(cx.refuse(format!("has two properties named {:?}", prop.wire)));
        }
        self.props.push(prop);
        Ok(())
    }

    /// A field written as `wire`, found in the source as `source`.
    pub fn property<F>(
        &mut self,
        cx: &mut SchemaContext,
        source: &str,
        wire: &str,
        optional: bool,
        f: F,
    ) -> Result<(), Refusal>
    where
        F: FnOnce(&mut SchemaContext) -> Result<Described, Refusal>,
    {
        cx.path.push(source.to_string());
        let described = cx.nested(2, f);
        let described = match described {
            Ok(d) => d,
            Err(e) => {
                cx.path.pop();
                return Err(e);
            }
        };
        cx.path.pop();
        let required = !described.nullable && !optional;
        let prop = Prop {
            wire: wire.to_string(),
            schema: described.nested(),
            required,
        };
        self.add(cx, prop)
    }

    /// A `#[serde(flatten)]` field: the properties of a struct join this one's.
    pub fn flatten<F>(&mut self, cx: &mut SchemaContext, source: &str, f: F) -> Result<(), Refusal>
    where
        F: FnOnce(&mut SchemaContext) -> Result<Described, Refusal>,
    {
        cx.path.push(source.to_string());
        let result = self.flatten_props(cx, f);
        cx.path.pop();
        result
    }

    fn flatten_props<F>(&mut self, cx: &mut SchemaContext, f: F) -> Result<(), Refusal>
    where
        F: FnOnce(&mut SchemaContext) -> Result<Described, Refusal>,
    {
        let described = f(cx)?;
        cx.handwritten |= described.handwritten;
        let Some(props) = described.props else {
            return Err(cx.refuse(
                "is flattened (`#[serde(flatten)]`), which the schema supports for structs only",
            ));
        };
        for mut prop in props {
            prop.required &= !described.nullable;
            self.add(cx, prop)?;
        }
        Ok(())
    }

    /// The object schema; refuses a schema over the hub's size limit as soon as it is built, so a
    /// type that expands without end fails fast.
    pub fn finish(self, cx: &SchemaContext) -> Result<Described, Refusal> {
        if !self.props.is_empty() && cx.level + 1 > MAX_SCHEMA_DEPTH {
            return Err(cx.too_deep(format!("is more than {MAX_SCHEMA_DEPTH} levels deep")));
        }
        let mut schema = Map::new();
        schema.insert("type".into(), json!("object"));
        if !self.props.is_empty() {
            let properties: Map<String, Value> = self
                .props
                .iter()
                .map(|p| (p.wire.clone(), p.schema.clone()))
                .collect();
            schema.insert("properties".into(), Value::Object(properties));
        }
        let mut required: Vec<&str> = self
            .props
            .iter()
            .filter(|p| p.required)
            .map(|p| p.wire.as_str())
            .collect();
        required.sort_unstable();
        if !required.is_empty() {
            schema.insert("required".into(), json!(required));
        }
        let schema = Value::Object(schema);
        let size = schema.to_string().len();
        if size > MAX_SCHEMA_BYTES {
            return Err(cx.too_deep(format!(
                "is over the limit of {MAX_SCHEMA_BYTES} bytes (64 KiB)"
            )));
        }
        let mut described = Described::new(schema);
        described.props = Some(self.props);
        Ok(described)
    }
}

/// `{"type":"string","contentEncoding":"base64"}`: a field marked
/// `#[serde(with = "snodra_messaging::schema::bytes_base64")]`.
pub fn bytes(_cx: &mut SchemaContext) -> Result<Described, Refusal> {
    Ok(Described::new(
        json!({"type": "string", "contentEncoding": "base64"}),
    ))
}

/// serde's `with` module that writes bytes (`Vec<u8>`, `&[u8]`) as standard base64 text; the
/// derive then describes the field as `{"type":"string","contentEncoding":"base64"}`.
///
/// ```ignore
/// #[derive(Serialize, Deserialize, MessageSchema)]
/// struct Upload {
///     #[serde(with = "snodra_messaging::schema::bytes_base64")]
///     content: Vec<u8>,
/// }
/// ```
pub mod bytes_base64 {
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer, B: AsRef<[u8]>>(bytes: &B, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&STANDARD.encode(bytes.as_ref()))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        let text = String::deserialize(d)?;
        STANDARD.decode(text).map_err(serde::de::Error::custom)
    }
}

/// The schema of `T`'s value as the codec checks a payload against it (`uniqueItems` and the
/// `date-time` strings), generated once per type; `None` when it has nothing to check or `T`'s
/// schema is refused (a type described by a checked-in schema only).
pub(crate) fn decode_checks<T: MessageSchema>() -> Option<Arc<Value>> {
    use std::sync::{Mutex, OnceLock};
    static CACHE: OnceLock<Mutex<HashMap<TypeId, Option<Arc<Value>>>>> = OnceLock::new();
    let cache = CACHE.get_or_init(Mutex::default);
    let id = TypeId::of::<T>();
    if let Some(found) = cache.lock().unwrap_or_else(|p| p.into_inner()).get(&id) {
        return found.clone();
    }
    let mut cx = SchemaContext::new(1);
    let checks = T::describe(&mut cx)
        .ok()
        .map(Described::nested)
        .filter(has_checks)
        .map(Arc::new);
    cache
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .insert(id, checks.clone());
    checks
}

fn has_checks(schema: &Value) -> bool {
    match schema {
        Value::Object(map) => {
            map.get("uniqueItems") == Some(&Value::Bool(true))
                || map.get("format").and_then(Value::as_str) == Some("date-time")
                || map.values().any(has_checks)
        }
        Value::Array(items) => items.iter().any(has_checks),
        _ => false,
    }
}

#[doc(hidden)]
pub mod __private {
    //! What the derive uses to read a type's message type name without a trait bound.
    use super::*;

    pub struct Probe<T>(PhantomData<T>);

    impl<T> Probe<T> {
        pub const fn new() -> Self {
            Probe(PhantomData)
        }
    }

    impl<T> Default for Probe<T> {
        fn default() -> Self {
            Self::new()
        }
    }

    pub trait ViaMessageType {
        fn info(&self) -> Option<MessageTypeInfo>;
    }

    impl<T: MessageType> ViaMessageType for Probe<T> {
        fn info(&self) -> Option<MessageTypeInfo> {
            Some(super::message_type_info::<T>())
        }
    }

    pub trait ViaNothing {
        fn info(&self) -> Option<MessageTypeInfo>;
    }

    impl<T> ViaNothing for &Probe<T> {
        fn info(&self) -> Option<MessageTypeInfo> {
            None
        }
    }
}

// ---- implementations for the types a message is made of -------------------------------------

macro_rules! scalar {
    ($schema:expr => $($t:ty),+ $(,)?) => {$(
        impl MessageSchema for $t {
            fn describe(_cx: &mut SchemaContext) -> Result<Described, Refusal> {
                Ok(Described::new($schema))
            }
        }
    )+};
}

scalar!(json!({"type": "string"}) => String, str, char, &'static str, Cow<'static, str>);
scalar!(json!({"type": "integer"}) => i8, i16, i32, i64, i128, isize, u8, u16, u32, u64, u128, usize);
scalar!(json!({"type": "number"}) => f32, f64);
scalar!(json!({"type": "boolean"}) => bool);
scalar!(json!({"type": "string", "format": "uuid"}) => uuid::Uuid);

impl<Tz: chrono::TimeZone + 'static> MessageSchema for chrono::DateTime<Tz> {
    fn describe(_cx: &mut SchemaContext) -> Result<Described, Refusal> {
        Ok(Described::new(
            json!({"type": "string", "format": "date-time"}),
        ))
    }
}

macro_rules! refused_time {
    ($($t:ty => $what:literal),+ $(,)?) => {$(
        impl MessageSchema for $t {
            fn describe(cx: &mut SchemaContext) -> Result<Described, Refusal> {
                Err(cx.refuse(concat!(
                    "has the type ", $what, ", which has no schema in the supported subset (only ",
                    "chrono::DateTime is a timestamp; durations, local dates and times and system ",
                    "clocks are refused)"
                )))
            }
        }
    )+};
}

refused_time!(
    std::time::Duration => "std::time::Duration",
    std::time::SystemTime => "std::time::SystemTime",
    std::time::Instant => "std::time::Instant",
    chrono::TimeDelta => "chrono::Duration",
    chrono::NaiveDate => "chrono::NaiveDate",
    chrono::NaiveTime => "chrono::NaiveTime",
    chrono::NaiveDateTime => "chrono::NaiveDateTime",
);

impl MessageSchema for Value {
    fn describe(_cx: &mut SchemaContext) -> Result<Described, Refusal> {
        let mut d = Described::new(json!({}));
        d.any = true;
        Ok(d)
    }
}

/// `()` is a reply with no content: an object, at the top of a document only (nested, serde
/// writes it as `null`).
impl MessageSchema for () {
    fn describe(cx: &mut SchemaContext) -> Result<Described, Refusal> {
        if cx.top {
            Ok(Described::new(json!({"type": "object"})))
        } else {
            Err(cx.refuse("has the type (), which serde writes as null inside a message"))
        }
    }
}

impl<T: MessageSchema> MessageSchema for Option<T> {
    fn describe(cx: &mut SchemaContext) -> Result<Described, Refusal> {
        // Nested, the wrapped schema sits in the `anyOf` array: two levels down. At the top of a
        // document the nullability is dropped, so the wrapped schema keeps the document's position;
        // an `Option` directly inside another is the same single `anyOf`, counted once.
        let mut d = if cx.top || std::mem::take(&mut cx.option_parent) {
            T::describe(cx)?
        } else {
            cx.nested(2, |cx| {
                cx.option_parent = true;
                T::describe(cx)
            })?
        };
        d.nullable = true;
        Ok(d)
    }

    fn named() -> Option<MessageTypeInfo> {
        T::named()
    }
}

macro_rules! pointer {
    ($($p:ident),+) => {$(
        impl<T: MessageSchema + ?Sized> MessageSchema for $p<T> {
            fn describe(cx: &mut SchemaContext) -> Result<Described, Refusal> {
                T::describe(cx)
            }

            fn named() -> Option<MessageTypeInfo> {
                T::named()
            }
        }
    )+};
}

pointer!(Box, Arc, Rc);

fn array(
    cx: &mut SchemaContext,
    item: fn(&mut SchemaContext) -> Result<Described, Refusal>,
    unique: bool,
) -> Result<Described, Refusal> {
    let item = cx.nested(1, item)?.nested();
    let mut schema = json!({"type": "array", "items": item});
    if unique {
        schema["uniqueItems"] = json!(true);
    }
    Ok(Described::new(schema))
}

impl<T: MessageSchema> MessageSchema for Vec<T> {
    fn describe(cx: &mut SchemaContext) -> Result<Described, Refusal> {
        array(cx, T::describe, false)
    }
}

impl<T: MessageSchema> MessageSchema for VecDeque<T> {
    fn describe(cx: &mut SchemaContext) -> Result<Described, Refusal> {
        array(cx, T::describe, false)
    }
}

impl<T: MessageSchema, const N: usize> MessageSchema for [T; N] {
    fn describe(cx: &mut SchemaContext) -> Result<Described, Refusal> {
        array(cx, T::describe, false)
    }
}

impl<T: MessageSchema, S: 'static> MessageSchema for HashSet<T, S> {
    fn describe(cx: &mut SchemaContext) -> Result<Described, Refusal> {
        array(cx, T::describe, true)
    }
}

impl<T: MessageSchema> MessageSchema for BTreeSet<T> {
    fn describe(cx: &mut SchemaContext) -> Result<Described, Refusal> {
        array(cx, T::describe, true)
    }
}

fn map<K: 'static>(
    cx: &mut SchemaContext,
    value: fn(&mut SchemaContext) -> Result<Described, Refusal>,
) -> Result<Described, Refusal> {
    let key = TypeId::of::<K>();
    let string_keys = [
        TypeId::of::<String>(),
        TypeId::of::<&'static str>(),
        TypeId::of::<Box<str>>(),
        TypeId::of::<Rc<str>>(),
        TypeId::of::<Arc<str>>(),
        TypeId::of::<Cow<'static, str>>(),
    ];
    if !string_keys.contains(&key) {
        return Err(cx.refuse(format!(
            "has a map with keys of type {}; maps must have string keys (String or &str), and a map keyed by an enum or an integer is refused",
            std::any::type_name::<K>()
        )));
    }
    let value = cx.nested(1, value)?.nested();
    Ok(Described::new(
        json!({"type": "object", "additionalProperties": value}),
    ))
}

/// A JSON object of any content: `{"type":"object","additionalProperties":{}}`.
impl MessageSchema for Map<String, Value> {
    fn describe(cx: &mut SchemaContext) -> Result<Described, Refusal> {
        map::<String>(cx, Value::describe)
    }
}

impl<K: 'static, V: MessageSchema, S: 'static> MessageSchema for HashMap<K, V, S> {
    fn describe(cx: &mut SchemaContext) -> Result<Described, Refusal> {
        map::<K>(cx, V::describe)
    }
}

impl<K: 'static, V: MessageSchema> MessageSchema for BTreeMap<K, V> {
    fn describe(cx: &mut SchemaContext) -> Result<Described, Refusal> {
        map::<K>(cx, V::describe)
    }
}

// ---- the documents -------------------------------------------------------------------------

/// One side of a contract: the version, the schema exactly as it is sent, and whether it is an
/// override: a checked-in schema, or a generated one that contains a hand-written description
/// ([`Described::from_schema`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Document {
    pub version: u32,
    pub schema: String,
    pub schema_override: bool,
}

impl Refusal {
    /// The error a registration reports: the title of the document, the field, the reason and the
    /// way out.
    pub fn into_error(self, title: &str, hint: &str) -> MessagingError {
        let subject = if self.path.is_empty() {
            "the message type".to_string()
        } else {
            format!("field '{}'", self.path)
        };
        MessagingError::InvalidContract(format!(
            "Cannot generate a JSON Schema for message type '{title}': {subject} {}. Describe it with a checked-in JSON Schema: {hint}",
            self.reason
        ))
    }
}

fn override_hint(type_name: &str, version: u32) -> String {
    format!(
        "`message_type!(<the type>, \"{type_name}\", version = {version}, schema = include_str!(\"…\"))`"
    )
}

fn response_hint(request: &str, version: u32) -> String {
    format!(
        "`response_schema = include_str!(\"…\")` in the `message_type!` of the request type '{request}' (version {version}), which overrides the whole response document"
    )
}

pub(crate) fn check_version(type_name: &str, version: u32) -> Result<(), MessagingError> {
    if version < 1 {
        return Err(MessagingError::InvalidContract(format!(
            "The message type '{type_name}' has version {version}; a version is a positive integer (1 by default)"
        )));
    }
    Ok(())
}

fn envelope(title: &str, described: Described) -> String {
    let mut doc = Map::new();
    doc.insert("$schema".into(), json!(DIALECT));
    doc.insert("title".into(), json!(title));
    if !described.any
        && let Value::Object(body) = described.schema
    {
        doc.extend(body);
    }
    canonical(&Value::Object(doc).to_string()).expect("a generated document is valid JSON")
}

/// The generated document, and whether it contains a hand-written description
/// ([`Described::from_schema`]), which is reported as an override.
fn generate(
    title: &str,
    hint: &str,
    describe: impl FnOnce(&mut SchemaContext) -> Result<Described, Refusal>,
) -> Result<(String, bool), MessagingError> {
    let mut cx = SchemaContext::new(1);
    let described = describe(&mut cx).map_err(|r| r.into_error(title, hint))?;
    let handwritten = cx.handwritten || described.handwritten;
    let schema = envelope(title, described);
    check_limits(title, schema.as_bytes(), "The JSON Schema")?;
    Ok((schema, handwritten))
}

fn checked_override(
    type_name: &str,
    text: &'static str,
    version: u32,
) -> Result<Document, MessagingError> {
    check_limits(type_name, text.as_bytes(), "The schema override")?;
    Ok(Document {
        version,
        schema: text.to_string(),
        schema_override: true,
    })
}

/// The payload document of a message type: its version and schema. Also the document of an event.
pub fn payload<T: MessageType + MessageSchema>() -> Result<Document, MessagingError> {
    check_version(T::TYPE, T::VERSION)?;
    if let Some(text) = T::SCHEMA_OVERRIDE {
        return checked_override(T::TYPE, text, T::VERSION);
    }
    let (schema, handwritten) =
        generate(T::TYPE, &override_hint(T::TYPE, T::VERSION), T::describe)?;
    Ok(Document {
        version: T::VERSION,
        schema,
        schema_override: handwritten,
    })
}

/// The response document of a command: its reply type.
pub fn command_response<C: Command>() -> Result<Document, MessagingError> {
    reply::<C, C::Reply>()
}

/// The response document of a query: its reply type.
pub fn query_response<Q: Query>() -> Result<Document, MessagingError> {
    reply::<Q, Q::Reply>()
}

/// The response document of a streaming query: its item type.
pub fn streaming_response<Q: StreamingQuery>() -> Result<Document, MessagingError> {
    reply::<Q, Q::Item>()
}

/// The event contract document of an event type; the same as its payload.
pub fn event<E: Event>() -> Result<Document, MessagingError> {
    if E::RESPONSE_SCHEMA_OVERRIDE.is_some() {
        return Err(MessagingError::InvalidContract(format!(
            "The event type '{}' has a response_schema, but an event has no response: remove it, or give the checked-in schema of the event to `schema = include_str!(…)`",
            E::TYPE
        )));
    }
    payload::<E>()
}

/// The version of the response document whose answer type is `T`: the version of a reply, item or
/// initial type that is a message type (also through `Option`, `Box`, `Arc` and `Rc`), else 1.
///
/// This is the one function that decides it: the contract of a handled type declares it as the
/// response version, and the request headers ([`crate::versions`]) carry it as
/// `snodra-response-schema-version`.
///
/// # Errors
/// [`MessagingError::InvalidContract`] naming the type when its version is below 1.
pub fn response_version<T: MessageSchema>() -> Result<u32, MessagingError> {
    match T::named() {
        Some(named) => {
            check_version(named.name, named.version)?;
            Ok(named.version)
        }
        None => Ok(1),
    }
}

fn reply<R: MessageType, T: MessageSchema>() -> Result<Document, MessagingError> {
    let title = format!("{}.Response", R::TYPE);
    check_version(R::TYPE, R::VERSION)?;
    let version = response_version::<T>()?;
    match T::named() {
        Some(named) => {
            if R::RESPONSE_SCHEMA_OVERRIDE.is_some() {
                return Err(MessagingError::InvalidContract(format!(
                    "The message type '{}' has a response_schema, but its reply type is the message type '{}', which has its own document: give the checked-in schema to that type with `schema = include_str!(…)` instead",
                    R::TYPE,
                    named.name
                )));
            }
            if named.response_schema_override.is_some() {
                return Err(MessagingError::InvalidContract(format!(
                    "The message type '{}' has a response_schema, but it is the reply (or item) type of '{}': a response_schema describes the response of a request, so it is unused here. Move it to the `message_type!` of the request, or describe '{}' with `schema = include_str!(…)`",
                    named.name,
                    R::TYPE,
                    named.name
                )));
            }
            if let Some(text) = named.schema_override {
                return checked_override(named.name, text, version);
            }
            let (schema, handwritten) = generate(
                named.name,
                &override_hint(named.name, named.version),
                T::describe,
            )?;
            Ok(Document {
                version,
                schema,
                schema_override: handwritten,
            })
        }
        None => {
            if let Some(text) = R::RESPONSE_SCHEMA_OVERRIDE {
                return checked_override(&title, text, version);
            }
            let (schema, handwritten) =
                generate(&title, &response_hint(R::TYPE, version), T::describe)?;
            Ok(Document {
                version,
                schema,
                schema_override: handwritten,
            })
        }
    }
}

/// The response document of a subscription query: `{"$schema","title","type":"object",
/// "$defs":{"initial":I,"update":U}}`, titled `<request type>.Response`, at the version of the
/// initial type (1 when it has no message type name).
pub fn subscription_response<Q: SubscriptionQuery>() -> Result<Document, MessagingError> {
    let title = format!("{}.Response", Q::TYPE);
    check_version(Q::TYPE, Q::VERSION)?;
    let initial = <Q::Initial as MessageSchema>::named();
    let update = <Q::Update as MessageSchema>::named();
    for (side, named) in [("initial", &initial), ("update", &update)] {
        if let Some(named) = named {
            check_version(named.name, named.version)?;
            if named.schema_override.is_some() {
                return Err(MessagingError::InvalidContract(format!(
                    "The {side} type '{}' of the subscription '{}' has a checked-in schema, but a subscription's {side} type is nested in the response document and cannot be overridden alone. Describe the whole response with `response_schema = include_str!(\"…\")` in the `message_type!` of '{}'",
                    named.name,
                    Q::TYPE,
                    Q::TYPE
                )));
            }
            if named.response_schema_override.is_some() {
                return Err(MessagingError::InvalidContract(format!(
                    "The {side} type '{}' of the subscription '{}' has a response_schema, but a response_schema describes the response of a request, so it is unused on a type nested in another's response. Move it to the `message_type!` of '{}'",
                    named.name,
                    Q::TYPE,
                    Q::TYPE
                )));
            }
        }
    }
    let version = response_version::<Q::Initial>()?;
    if let Some(text) = Q::RESPONSE_SCHEMA_OVERRIDE {
        return checked_override(&title, text, version);
    }
    let hint = response_hint(Q::TYPE, version);
    let (schema, handwritten) = generate(&title, &hint, |cx| {
        let mut defs = Map::new();
        type Describe = fn(&mut SchemaContext) -> Result<Described, Refusal>;
        for (name, describe) in [
            (
                "initial",
                <Q::Initial as MessageSchema>::describe as Describe,
            ),
            ("update", <Q::Update as MessageSchema>::describe as Describe),
        ] {
            cx.path.push(name.to_string());
            let described = describe_at(cx, 3, describe);
            cx.path.pop();
            defs.insert(name.to_string(), described?.schema);
        }
        Ok(Described::new(json!({"type": "object", "$defs": defs})))
    })?;
    Ok(Document {
        version,
        schema,
        schema_override: handwritten,
    })
}

/// Describes `describe` as a document of its own at `level` (a nested schema of a response).
fn describe_at(
    cx: &mut SchemaContext,
    level: usize,
    describe: fn(&mut SchemaContext) -> Result<Described, Refusal>,
) -> Result<Described, Refusal> {
    let saved = std::mem::replace(&mut cx.level, level);
    cx.top = true;
    let result = describe(cx);
    cx.level = saved;
    if let Ok(d) = &result {
        cx.handwritten |= d.handwritten;
    }
    result
}

// ---- limits and JSON checks -----------------------------------------------------------------

/// Checks a schema document of `type_name` against the hub's limits, in this order: a byte order
/// mark, valid UTF-8, at most 64 KiB of raw bytes, an object at the top, at most 100 levels of
/// nesting (each `{` and `[` outside strings counts, the root being level 1), then strict JSON: one
/// value, no repeated key, nothing after it. `what` starts the error text (`"The JSON Schema"`).
///
/// Returns the document as text.
pub fn check_limits<'a>(
    type_name: &str,
    document: &'a [u8],
    what: &str,
) -> Result<&'a str, MessagingError> {
    let fail = |why: &str| {
        Err(MessagingError::InvalidContract(format!(
            "{what} of '{type_name}' {why}"
        )))
    };
    if document.starts_with(&[0xEF, 0xBB, 0xBF]) {
        return fail("starts with a byte order mark; save it as UTF-8 without one");
    }
    let Ok(text) = std::str::from_utf8(document) else {
        return fail("is not valid UTF-8");
    };
    if document.len() > MAX_SCHEMA_BYTES {
        return fail(&format!(
            "is {} bytes, over the limit of {MAX_SCHEMA_BYTES} bytes (64 KiB)",
            document.len()
        ));
    }
    if document
        .iter()
        .find(|b| !matches!(b, b' ' | b'\t' | b'\n' | b'\r'))
        != Some(&b'{')
    {
        return fail("must be a JSON object");
    }
    let mut depth = 0usize;
    let mut deepest = 0usize;
    let mut in_string = false;
    let mut escaped = false;
    for &b in document {
        if in_string {
            match b {
                _ if escaped => escaped = false,
                b'\\' => escaped = true,
                b'"' => in_string = false,
                _ => {}
            }
            continue;
        }
        match b {
            b'"' => in_string = true,
            b'{' | b'[' => {
                depth += 1;
                deepest = deepest.max(depth);
            }
            b'}' | b']' => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    if deepest > MAX_SCHEMA_DEPTH {
        return fail(&format!(
            "is nested {deepest} levels deep, over the limit of {MAX_SCHEMA_DEPTH} levels"
        ));
    }
    if let Err(e) = canonical(text) {
        return fail(&format!("is not valid JSON: {e}"));
    }
    Ok(text)
}

/// Checks the checked-in schema `document` of `type_name` against the hub's limits (see
/// [`check_limits`]); the error names the type.
pub fn check_override<'a>(type_name: &str, document: &'a [u8]) -> Result<&'a str, MessagingError> {
    check_limits(type_name, document, "The schema override")
}

/// The local comparison form of a JSON document: every object's keys sorted by code point, no
/// whitespace between tokens, number text and string content kept as written (`1.50`, `1e2` and
/// `-0.0` stay). It serves the documents the generator writes and comparisons in tests; a schema an
/// override supplies is sent as written and never passes through it.
///
/// Fails when `json` is not exactly one JSON value, or repeats an object key.
pub fn canonical(json: &str) -> Result<String, String> {
    let mut parser = Parser {
        s: json.as_bytes(),
        i: 0,
        depth: 0,
    };
    let value = parser.value()?;
    parser.skip_ws();
    if parser.i != parser.s.len() {
        return Err(format!(
            "unexpected content after the JSON value at byte {}",
            parser.i
        ));
    }
    let mut out = String::with_capacity(json.len());
    write_json(&value, &mut out);
    Ok(out)
}

enum Json {
    Null,
    Bool(bool),
    Num(String),
    Str(String),
    Arr(Vec<Json>),
    Obj(Vec<(String, Json)>),
}

fn write_json(value: &Json, out: &mut String) {
    match value {
        Json::Null => out.push_str("null"),
        Json::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Json::Num(n) => out.push_str(n),
        Json::Str(s) => out.push_str(&Value::String(s.clone()).to_string()),
        Json::Arr(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_json(item, out);
            }
            out.push(']');
        }
        Json::Obj(members) => {
            let mut sorted: Vec<&(String, Json)> = members.iter().collect();
            sorted.sort_by(|a, b| a.0.cmp(&b.0));
            out.push('{');
            for (i, (key, item)) in sorted.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&Value::String(key.clone()).to_string());
                out.push(':');
                write_json(item, out);
            }
            out.push('}');
        }
    }
}

struct Parser<'a> {
    s: &'a [u8],
    i: usize,
    depth: usize,
}

impl Parser<'_> {
    fn skip_ws(&mut self) {
        while matches!(self.s.get(self.i), Some(b' ' | b'\t' | b'\n' | b'\r')) {
            self.i += 1;
        }
    }

    fn err<T>(&self, what: &str) -> Result<T, String> {
        Err(format!("{what} at byte {}", self.i))
    }

    fn eat(&mut self, literal: &str, value: Json) -> Result<Json, String> {
        if self.s[self.i..].starts_with(literal.as_bytes()) {
            self.i += literal.len();
            Ok(value)
        } else {
            self.err("an unexpected token")
        }
    }

    fn value(&mut self) -> Result<Json, String> {
        self.skip_ws();
        match self.s.get(self.i) {
            None => Err("the document is empty or ends early".to_string()),
            Some(b'{') => self.object(),
            Some(b'[') => self.array(),
            Some(b'"') => Ok(Json::Str(self.string()?)),
            Some(b't') => self.eat("true", Json::Bool(true)),
            Some(b'f') => self.eat("false", Json::Bool(false)),
            Some(b'n') => self.eat("null", Json::Null),
            Some(b'-' | b'0'..=b'9') => self.number(),
            Some(_) => self.err("an unexpected character"),
        }
    }

    fn open(&mut self) -> Result<(), String> {
        self.depth += 1;
        if self.depth > 128 {
            return self.err("nesting is too deep");
        }
        self.i += 1;
        Ok(())
    }

    fn object(&mut self) -> Result<Json, String> {
        self.open()?;
        let mut members: Vec<(String, Json)> = Vec::new();
        self.skip_ws();
        if self.s.get(self.i) == Some(&b'}') {
            self.i += 1;
            self.depth -= 1;
            return Ok(Json::Obj(members));
        }
        loop {
            self.skip_ws();
            if self.s.get(self.i) != Some(&b'"') {
                return self.err("an object key must be a string");
            }
            let key = self.string()?;
            if members.iter().any(|(k, _)| *k == key) {
                return Err(format!("the key {key:?} is repeated in an object"));
            }
            self.skip_ws();
            if self.s.get(self.i) != Some(&b':') {
                return self.err("expected ':'");
            }
            self.i += 1;
            let value = self.value()?;
            members.push((key, value));
            self.skip_ws();
            match self.s.get(self.i) {
                Some(b',') => self.i += 1,
                Some(b'}') => {
                    self.i += 1;
                    self.depth -= 1;
                    return Ok(Json::Obj(members));
                }
                _ => return self.err("expected ',' or '}'"),
            }
        }
    }

    fn array(&mut self) -> Result<Json, String> {
        self.open()?;
        let mut items = Vec::new();
        self.skip_ws();
        if self.s.get(self.i) == Some(&b']') {
            self.i += 1;
            self.depth -= 1;
            return Ok(Json::Arr(items));
        }
        loop {
            items.push(self.value()?);
            self.skip_ws();
            match self.s.get(self.i) {
                Some(b',') => self.i += 1,
                Some(b']') => {
                    self.i += 1;
                    self.depth -= 1;
                    return Ok(Json::Arr(items));
                }
                _ => return self.err("expected ',' or ']'"),
            }
        }
    }

    fn hex4(&mut self) -> Result<u32, String> {
        let digits = self
            .s
            .get(self.i..self.i + 4)
            .filter(|d| d.iter().all(u8::is_ascii_hexdigit));
        let Some(digits) = digits else {
            return self.err("a \\u escape needs four hex digits");
        };
        self.i += 4;
        Ok(
            u32::from_str_radix(std::str::from_utf8(digits).expect("hex digits"), 16)
                .expect("hex digits"),
        )
    }

    fn string(&mut self) -> Result<String, String> {
        self.i += 1;
        let mut out: Vec<u8> = Vec::new();
        loop {
            let Some(&b) = self.s.get(self.i) else {
                return self.err("a string is not closed");
            };
            self.i += 1;
            match b {
                b'"' => {
                    return String::from_utf8(out).map_err(|_| "a string is not UTF-8".to_string());
                }
                0..=0x1f => {
                    self.i -= 1;
                    return self.err("a control character in a string");
                }
                b'\\' => {
                    let Some(&e) = self.s.get(self.i) else {
                        return self.err("a string is not closed");
                    };
                    self.i += 1;
                    let ch = match e {
                        b'"' => '"',
                        b'\\' => '\\',
                        b'/' => '/',
                        b'b' => '\u{8}',
                        b'f' => '\u{c}',
                        b'n' => '\n',
                        b'r' => '\r',
                        b't' => '\t',
                        b'u' => {
                            let first = self.hex4()?;
                            let code = if (0xD800..0xDC00).contains(&first)
                                && self.s[self.i..].starts_with(b"\\u")
                            {
                                self.i += 2;
                                let second = self.hex4()?;
                                if (0xDC00..0xE000).contains(&second) {
                                    0x10000 + ((first - 0xD800) << 10) + (second - 0xDC00)
                                } else {
                                    return self.err("an unpaired surrogate in a string");
                                }
                            } else {
                                first
                            };
                            match char::from_u32(code) {
                                Some(c) => c,
                                None => return self.err("an unpaired surrogate in a string"),
                            }
                        }
                        _ => {
                            self.i -= 1;
                            return self.err("an invalid escape in a string");
                        }
                    };
                    let mut buf = [0u8; 4];
                    out.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
                }
                _ => out.push(b),
            }
        }
    }

    fn number(&mut self) -> Result<Json, String> {
        let start = self.i;
        if self.s.get(self.i) == Some(&b'-') {
            self.i += 1;
        }
        match self.s.get(self.i) {
            Some(b'0') => self.i += 1,
            Some(b'1'..=b'9') => self.digits(),
            _ => return self.err("a number needs a digit"),
        }
        if self.s.get(self.i) == Some(&b'.') {
            self.i += 1;
            if !matches!(self.s.get(self.i), Some(b'0'..=b'9')) {
                return self.err("a fraction needs a digit");
            }
            self.digits();
        }
        if matches!(self.s.get(self.i), Some(b'e' | b'E')) {
            self.i += 1;
            if matches!(self.s.get(self.i), Some(b'+' | b'-')) {
                self.i += 1;
            }
            if !matches!(self.s.get(self.i), Some(b'0'..=b'9')) {
                return self.err("an exponent needs a digit");
            }
            self.digits();
        }
        let text = std::str::from_utf8(&self.s[start..self.i]).expect("number text is ASCII");
        Ok(Json::Num(text.to_string()))
    }

    fn digits(&mut self) {
        while matches!(self.s.get(self.i), Some(b'0'..=b'9')) {
            self.i += 1;
        }
    }
}
