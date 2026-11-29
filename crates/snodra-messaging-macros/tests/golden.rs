//! The schema derive against the golden fixture and the generator's rules.
#![allow(dead_code, unreachable_patterns, clippy::type_complexity)]

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use snodra_messaging::schema::{self, Document, canonical};
use snodra_messaging::{
    Command, MessageSchema, MessageType, MessagingError, Query, StreamingQuery, SubscriptionQuery,
    message_type,
};

const DIALECT: &str = "https://json-schema.org/draft/2020-12/schema";

/// The document, as a JSON value, compared the way the hub stores it: canonical text.
fn same(document: &Document, expected: Value) {
    assert_eq!(
        canonical(&document.schema).unwrap(),
        canonical(&expected.to_string()).unwrap(),
        "got {}",
        document.schema
    );
}

fn error_of(result: Result<Document, MessagingError>) -> String {
    match result {
        Err(MessagingError::InvalidContract(text)) => text,
        other => panic!("expected a refused contract, got {other:?}"),
    }
}

// ---- the golden fixture ----------------------------------------------------------------------

#[derive(Serialize, Deserialize, MessageSchema)]
#[serde(rename_all = "camelCase")]
struct Address {
    street: String,
    city: String,
    zip: Option<String>,
}

#[derive(Serialize, Deserialize, MessageSchema)]
#[serde(rename_all = "camelCase")]
struct PlaceOrder {
    order_id: String,
    quantity: i32,
    price: f64,
    #[serde(default)]
    express: bool,
    note: Option<String>,
    tags: Vec<String>,
    attributes: HashMap<String, String>,
    placed_at: DateTime<Utc>,
    address: Address,
    extra: Value,
}
message_type!(PlaceOrder, "fixtures.PlaceOrder", version = 2);

#[derive(Serialize, Deserialize, MessageSchema)]
#[serde(rename_all = "camelCase")]
struct OrderPlaced {
    order_id: String,
}
message_type!(OrderPlaced, "fixtures.OrderPlaced");

impl Command for PlaceOrder {
    type Reply = OrderPlaced;
}

fn golden_payload() -> Value {
    json!({"$schema":"https://json-schema.org/draft/2020-12/schema","title":"fixtures.PlaceOrder","type":"object",
     "properties":{"orderId":{"type":"string"},"quantity":{"type":"integer"},"price":{"type":"number"},
      "express":{"type":"boolean"},"note":{"anyOf":[{"type":"string"},{"type":"null"}]},
      "tags":{"type":"array","items":{"type":"string"}},
      "attributes":{"type":"object","additionalProperties":{"type":"string"}},
      "placedAt":{"type":"string","format":"date-time"},
      "address":{"type":"object","properties":{"street":{"type":"string"},"city":{"type":"string"},
       "zip":{"anyOf":[{"type":"string"},{"type":"null"}]}},"required":["city","street"]},
      "extra":{}},
     "required":["address","attributes","extra","orderId","placedAt","price","quantity","tags"]})
}

#[test]
fn the_golden_payload() {
    let d = schema::payload::<PlaceOrder>().unwrap();
    assert_eq!((d.version, d.schema_override), (2, false));
    same(&d, golden_payload());
}

#[test]
fn the_golden_reply() {
    let d = schema::command_response::<PlaceOrder>().unwrap();
    assert_eq!((d.version, d.schema_override), (1, false));
    same(
        &d,
        json!({"$schema":DIALECT,"title":"fixtures.OrderPlaced","type":"object",
               "properties":{"orderId":{"type":"string"}},"required":["orderId"]}),
    );
}

/// The properties of the documents are the keys serde_json writes.
#[test]
fn the_properties_are_the_keys_the_codec_writes() {
    let order = PlaceOrder {
        order_id: "o".into(),
        quantity: 1,
        price: 1.5,
        express: true,
        note: Some("n".into()),
        tags: vec![],
        attributes: HashMap::new(),
        placed_at: Utc::now(),
        address: Address {
            street: "s".into(),
            city: "c".into(),
            zip: None,
        },
        extra: Value::Null,
    };
    let written = serde_json::to_value(&order).unwrap();
    let doc: Value =
        serde_json::from_str(&schema::payload::<PlaceOrder>().unwrap().schema).unwrap();
    let keys = |v: &Value| -> BTreeSet<String> { v.as_object().unwrap().keys().cloned().collect() };
    assert_eq!(keys(&written), keys(&doc["properties"]));
    assert_eq!(
        keys(&written["address"]),
        keys(&doc["properties"]["address"]["properties"])
    );
}

// ---- replies, items, titles and versions -----------------------------------------------------

#[derive(Serialize, Deserialize, MessageSchema)]
struct Ping {}
message_type!(Ping, "t.Ping");
impl Command for Ping {
    type Reply = ();
}

#[test]
fn a_unit_reply_is_an_empty_object_titled_response() {
    let d = schema::command_response::<Ping>().unwrap();
    assert_eq!(d.version, 1);
    same(
        &d,
        json!({"$schema":DIALECT,"title":"t.Ping.Response","type":"object"}),
    );
    // a struct with no fields is `{"type":"object"}` as well
    same(
        &schema::payload::<Ping>().unwrap(),
        json!({"$schema":DIALECT,"title":"t.Ping","type":"object"}),
    );
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct Plain {
    n: u64,
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct Lookup {}
message_type!(Lookup, "t.Lookup");
impl Query for Lookup {
    type Reply = Plain;
}

#[test]
fn a_plain_reply_takes_the_request_title_and_version_one() {
    same(
        &schema::query_response::<Lookup>().unwrap(),
        json!({"$schema":DIALECT,"title":"t.Lookup.Response","type":"object",
               "properties":{"n":{"type":"integer"}},"required":["n"]}),
    );
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct ListAll {}
message_type!(ListAll, "t.ListAll");
impl Query for ListAll {
    type Reply = Vec<String>;
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct MaybeOne {}
message_type!(MaybeOne, "t.MaybeOne");
impl Query for MaybeOne {
    type Reply = Option<Plain>;
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct AnyReply {}
message_type!(AnyReply, "t.AnyReply");
impl Query for AnyReply {
    type Reply = Value;
}

#[test]
fn a_top_level_list_keeps_its_body_nullable_drops_and_any_json_is_bare() {
    same(
        &schema::query_response::<ListAll>().unwrap(),
        json!({"$schema":DIALECT,"title":"t.ListAll.Response","type":"array","items":{"type":"string"}}),
    );
    same(
        &schema::query_response::<MaybeOne>().unwrap(),
        json!({"$schema":DIALECT,"title":"t.MaybeOne.Response","type":"object",
               "properties":{"n":{"type":"integer"}},"required":["n"]}),
    );
    same(
        &schema::query_response::<AnyReply>().unwrap(),
        json!({"$schema":DIALECT,"title":"t.AnyReply.Response"}),
    );
}

#[derive(Serialize, Deserialize, MessageSchema)]
#[serde(transparent)]
struct AnyPayload(Value);
message_type!(AnyPayload, "t.AnyPayload");

#[test]
fn a_top_level_any_json_payload_is_only_the_schema_and_the_title() {
    same(
        &schema::payload::<AnyPayload>().unwrap(),
        json!({"$schema":DIALECT,"title":"t.AnyPayload"}),
    );
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct Row {
    i: u32,
}
message_type!(Row, "t.Row", version = 3);

#[derive(Serialize, Deserialize, MessageSchema)]
struct Export {}
message_type!(Export, "t.Export");
impl StreamingQuery for Export {
    type Item = Row;
}

#[test]
fn a_streaming_response_is_the_item_type_with_its_own_name_and_version() {
    let d = schema::streaming_response::<Export>().unwrap();
    assert_eq!(d.version, 3);
    same(
        &d,
        json!({"$schema":DIALECT,"title":"t.Row","type":"object","properties":{"i":{"type":"integer"}},"required":["i"]}),
    );
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct Update {
    price: f64,
}
message_type!(Update, "t.Update", version = 7);

#[derive(Serialize, Deserialize, MessageSchema)]
struct Watch {}
message_type!(Watch, "t.Watch");
impl SubscriptionQuery for Watch {
    type Initial = Row;
    type Update = Update;
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct WatchList {}
message_type!(WatchList, "t.WatchList");
impl SubscriptionQuery for WatchList {
    type Initial = Vec<Row>;
    type Update = Option<Row>;
}

#[test]
fn a_subscription_response_holds_initial_and_update_under_defs() {
    let d = schema::subscription_response::<Watch>().unwrap();
    assert_eq!((d.version, d.schema_override), (3, false));
    same(
        &d,
        json!({"$schema":DIALECT,"title":"t.Watch.Response","type":"object",
               "$defs":{"initial":{"type":"object","properties":{"i":{"type":"integer"}},"required":["i"]},
                        "update":{"type":"object","properties":{"price":{"type":"number"}},"required":["price"]}}}),
    );
}

#[test]
fn a_list_initial_is_version_one_and_defs_are_never_null() {
    let d = schema::subscription_response::<WatchList>().unwrap();
    assert_eq!(d.version, 1);
    same(
        &d,
        json!({"$schema":DIALECT,"title":"t.WatchList.Response","type":"object",
               "$defs":{"initial":{"type":"array","items":{"type":"object","properties":{"i":{"type":"integer"}},"required":["i"]}},
                        "update":{"type":"object","properties":{"i":{"type":"integer"}},"required":["i"]}}}),
    );
}

// ---- field schemas ---------------------------------------------------------------------------

#[derive(Serialize, Deserialize, MessageSchema, Clone, Copy)]
#[serde(rename_all = "kebab-case")]
enum Priority {
    Low,
    #[serde(rename = "NORMAL!")]
    Normal,
    VeryHigh,
}

#[derive(Serialize, Deserialize, MessageSchema)]
#[serde(rename_all = "camelCase")]
struct Fields {
    a_str: &'static str,
    a_char: char,
    wide: u128,
    small: i8,
    size: usize,
    single: f32,
    set: BTreeSet<String>,
    hash_set: HashSet<i64>,
    sorted: BTreeMap<String, Vec<u8>>,
    id: uuid::Uuid,
    priority: Priority,
    maybe_list: Option<Vec<Option<String>>>,
    #[serde(rename = "Odd Name")]
    odd: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    skipped_if: Vec<String>,
    #[serde(skip)]
    never: String,
    boxed: Box<Address>,
    fixed: [u8; 4],
    #[serde(with = "snodra_messaging::schema::bytes_base64")]
    blob: Vec<u8>,
    opt_any: Option<Value>,
}
message_type!(Fields, "t.Fields");

#[test]
fn the_field_table() {
    let d = schema::payload::<Fields>().unwrap();
    let doc: Value = serde_json::from_str(&d.schema).unwrap();
    let p = &doc["properties"];
    let string = json!({"type":"string"});
    assert_eq!(p["aStr"], string);
    assert_eq!(p["aChar"], string);
    assert_eq!(p["wide"], json!({"type":"integer"}));
    assert_eq!(p["small"], json!({"type":"integer"}));
    assert_eq!(p["size"], json!({"type":"integer"}));
    assert_eq!(p["single"], json!({"type":"number"}));
    assert_eq!(
        p["set"],
        json!({"type":"array","items":string,"uniqueItems":true})
    );
    assert_eq!(
        p["hashSet"],
        json!({"type":"array","items":{"type":"integer"},"uniqueItems":true})
    );
    // serde writes Vec<u8> as an array of integers
    assert_eq!(
        p["sorted"],
        json!({"type":"object","additionalProperties":{"type":"array","items":{"type":"integer"}}})
    );
    assert_eq!(p["id"], json!({"type":"string","format":"uuid"}));
    assert_eq!(
        p["priority"],
        json!({"type":"string","enum":["low","NORMAL!","very-high"]})
    );
    assert_eq!(
        p["maybeList"],
        json!({"anyOf":[{"type":"array","items":{"anyOf":[string,{"type":"null"}]}},{"type":"null"}]})
    );
    assert_eq!(p["Odd Name"], json!({"type":"boolean"}));
    assert!(p.get("never").is_none() && p.get("skippedIf").is_some());
    assert_eq!(
        p["boxed"]["properties"]["zip"],
        json!({"anyOf":[string,{"type":"null"}]})
    );
    assert_eq!(
        p["fixed"],
        json!({"type":"array","items":{"type":"integer"}})
    );
    assert_eq!(
        p["blob"],
        json!({"type":"string","contentEncoding":"base64"})
    );
    assert_eq!(p["optAny"], json!({"anyOf":[{},{"type":"null"}]}));
    // optional: the nullable ones, skip_serializing_if; required is sorted
    let required: Vec<&str> = doc["required"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert!(
        !required.contains(&"maybeList")
            && !required.contains(&"skippedIf")
            && !required.contains(&"optAny")
    );
    let mut sorted = required.clone();
    sorted.sort_unstable();
    assert_eq!(required, sorted);
}

#[test]
fn the_wire_names_are_what_serde_writes_for_every_rename_rule() {
    macro_rules! rule {
        ($rule:literal, $name:ident, $wire:literal) => {
            #[derive(Serialize, Deserialize, MessageSchema, Default)]
            #[serde(rename_all = $rule)]
            struct $name {
                first_field: u8,
                second: u8,
            }
            message_type!($name, $wire);
            let doc: Value =
                serde_json::from_str(&schema::payload::<$name>().unwrap().schema).unwrap();
            let got: BTreeSet<String> = doc["properties"]
                .as_object()
                .unwrap()
                .keys()
                .cloned()
                .collect();
            let written = serde_json::to_value($name::default()).unwrap();
            let want: BTreeSet<String> = written.as_object().unwrap().keys().cloned().collect();
            assert_eq!(got, want, $rule);
        };
    }
    rule!("lowercase", R1, "rules.R1");
    rule!("UPPERCASE", R2, "rules.R2");
    rule!("PascalCase", R3, "rules.R3");
    rule!("camelCase", R4, "rules.R4");
    rule!("snake_case", R5, "rules.R5");
    rule!("SCREAMING_SNAKE_CASE", R6, "rules.R6");
    rule!("kebab-case", R7, "rules.R7");
    rule!("SCREAMING-KEBAB-CASE", R8, "rules.R8");
}

#[test]
fn enum_values_follow_every_rename_rule() {
    macro_rules! rule {
        ($rule:literal, $name:ident, $holder:ident, $wire:literal) => {
            #[derive(Serialize, Deserialize, MessageSchema)]
            #[serde(rename_all = $rule)]
            enum $name {
                FirstValue,
                Second,
            }
            #[derive(Serialize, Deserialize, MessageSchema)]
            struct $holder {
                v: $name,
            }
            message_type!($holder, $wire);
            let doc: Value =
                serde_json::from_str(&schema::payload::<$holder>().unwrap().schema).unwrap();
            let got: Vec<Value> = doc["properties"]["v"]["enum"].as_array().unwrap().clone();
            let want = vec![
                serde_json::to_value($name::FirstValue).unwrap(),
                serde_json::to_value($name::Second).unwrap(),
            ];
            assert_eq!(got, want, $rule);
        };
    }
    rule!("lowercase", E1, H1, "rules.H1");
    rule!("UPPERCASE", E2, H2, "rules.H2");
    rule!("PascalCase", E3, H3, "rules.H3");
    rule!("camelCase", E4, H4, "rules.H4");
    rule!("snake_case", E5, H5, "rules.H5");
    rule!("SCREAMING_SNAKE_CASE", E6, H6, "rules.H6");
    rule!("kebab-case", E7, H7, "rules.H7");
    rule!("SCREAMING-KEBAB-CASE", E8, H8, "rules.H8");
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct Base {
    id: String,
    note: Option<String>,
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct Flat {
    #[serde(flatten)]
    base: Base,
    extra_count: u8,
}
message_type!(Flat, "t.Flat");

#[derive(Serialize, Deserialize, MessageSchema)]
#[serde(transparent)]
struct Name(String);

#[derive(Serialize, Deserialize, MessageSchema)]
struct Wrapped {
    name: Name,
    maybe: Option<Name>,
    id: OrderId,
}
message_type!(Wrapped, "t.Wrapped");

#[derive(Serialize, Deserialize, MessageSchema)]
struct OrderId(u64);

#[test]
fn flatten_merges_and_transparent_and_newtypes_take_the_inner_schema() {
    let d = schema::payload::<Flat>().unwrap();
    same(
        &d,
        json!({"$schema":DIALECT,"title":"t.Flat","type":"object",
               "properties":{"id":{"type":"string"},"note":{"anyOf":[{"type":"string"},{"type":"null"}]},"extra_count":{"type":"integer"}},
               "required":["extra_count","id"]}),
    );
    let w: Value = serde_json::from_str(&schema::payload::<Wrapped>().unwrap().schema).unwrap();
    assert_eq!(w["properties"]["name"], json!({"type":"string"}));
    assert_eq!(
        w["properties"]["maybe"],
        json!({"anyOf":[{"type":"string"},{"type":"null"}]})
    );
    assert_eq!(w["properties"]["id"], json!({"type":"integer"}));
    assert_eq!(w["required"], json!(["id", "name"]));
}

// ---- refusals --------------------------------------------------------------------------------

macro_rules! refused {
    ($name:ident, $wire:literal, { $($body:tt)* }, $($needle:literal),+) => {
        #[test]
        fn $name() {
            $($body)*
            message_type!(Refused, $wire);
            let text = error_of(schema::payload::<Refused>());
            assert!(
                text.starts_with(concat!("Cannot generate a JSON Schema for message type '", $wire, "': ")),
                "{text}"
            );
            assert!(text.contains("Describe it with a checked-in JSON Schema"), "{text}");
            assert!(text.contains("schema = include_str!"), "{text}");
            $(assert!(text.contains($needle), "{text}");)+
        }
    };
}

refused!(
    a_recursive_type,
    "r.Rec",
    {
        #[derive(Serialize, Deserialize, MessageSchema)]
        struct Refused {
            child: Option<Box<Refused>>,
        }
    },
    "field 'child'",
    "recursive"
);

refused!(
    recursion_through_a_list_names_the_path,
    "r.List",
    {
        #[derive(Serialize, Deserialize, MessageSchema)]
        struct Node {
            kids: Vec<Node>,
        }
        #[derive(Serialize, Deserialize, MessageSchema)]
        struct Refused {
            tree: Node,
        }
    },
    "field 'tree.kids'",
    "recursive"
);

refused!(
    an_enum_with_data_is_polymorphic,
    "r.Poly",
    {
        #[derive(Serialize, Deserialize, MessageSchema)]
        enum Shape {
            Circle(f64),
            Square { side: f64 },
        }
        #[derive(Serialize, Deserialize, MessageSchema)]
        struct Refused {
            shape: Shape,
        }
    },
    "field 'shape'",
    "polymorphic"
);

refused!(
    a_tagged_enum_is_polymorphic,
    "r.Tagged",
    {
        #[derive(Serialize, Deserialize, MessageSchema)]
        #[serde(tag = "kind")]
        enum Shape {
            A,
            B,
        }
        #[derive(Serialize, Deserialize, MessageSchema)]
        struct Refused {
            shape: Shape,
        }
    },
    "field 'shape'",
    "polymorphic"
);

refused!(
    an_untagged_enum_is_polymorphic,
    "r.Untagged",
    {
        #[derive(Serialize, Deserialize, MessageSchema)]
        #[serde(untagged)]
        enum Either {
            A(String),
            B(u8),
        }
        #[derive(Serialize, Deserialize, MessageSchema)]
        struct Refused {
            either: Either,
        }
    },
    "field 'either'",
    "polymorphic"
);

refused!(
    an_unknown_attribute,
    "r.Attr",
    {
        #[derive(Serialize, Deserialize, MessageSchema)]
        struct Refused {
            #[serde(serialize_with = "ser")]
            n: String,
        }
        fn ser<S: serde::Serializer>(v: &str, s: S) -> Result<S::Ok, S::Error> {
            s.serialize_str(v)
        }
    },
    "field 'n'",
    "serialize_with"
);

refused!(
    a_with_that_is_not_the_base64_helper,
    "r.With",
    {
        #[derive(Serialize, Deserialize, MessageSchema)]
        struct Refused {
            #[serde(with = "wrap")]
            n: String,
        }
        mod wrap {
            pub fn serialize<S: serde::Serializer>(v: &str, s: S) -> Result<S::Ok, S::Error> {
                s.serialize_str(v)
            }
            pub fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> Result<String, D::Error> {
                serde::Deserialize::deserialize(d)
            }
        }
    },
    "field 'n'",
    "with ="
);

refused!(
    a_map_keyed_by_an_integer,
    "r.IntKey",
    {
        #[derive(Serialize, Deserialize, MessageSchema)]
        struct Refused {
            m: HashMap<u32, String>,
        }
    },
    "field 'm'",
    "string keys"
);

refused!(
    a_map_keyed_by_an_enum,
    "r.EnumKey",
    {
        #[derive(Serialize, Deserialize, MessageSchema, PartialEq, Eq, Hash, PartialOrd, Ord)]
        enum Key {
            A,
            B,
        }
        #[derive(Serialize, Deserialize, MessageSchema)]
        struct Refused {
            m: BTreeMap<Key, String>,
        }
    },
    "field 'm'",
    "string keys",
    "enum"
);

refused!(
    a_naive_date,
    "r.Naive",
    {
        #[derive(Serialize, Deserialize, MessageSchema)]
        struct Refused {
            d: chrono::NaiveDate,
        }
    },
    "field 'd'",
    "chrono::NaiveDate"
);

refused!(
    a_std_duration,
    "r.Dur",
    {
        #[derive(Serialize, Deserialize, MessageSchema)]
        struct Refused {
            d: std::time::Duration,
        }
    },
    "field 'd'",
    "std::time::Duration"
);

refused!(
    a_chrono_duration,
    "r.CDur",
    {
        #[derive(Serialize, Deserialize, MessageSchema)]
        struct Refused {
            d: chrono::Duration,
        }
    },
    "field 'd'",
    "chrono::Duration"
);

refused!(
    containers_of_durations,
    "r.Durs",
    {
        #[derive(Serialize, Deserialize, MessageSchema)]
        struct Refused {
            d: Vec<Option<std::time::Duration>>,
        }
    },
    "field 'd'",
    "std::time::Duration"
);

refused!(
    a_newtype_over_a_duration,
    "r.NewDur",
    {
        #[derive(Serialize, Deserialize, MessageSchema)]
        struct Timeout(std::time::Duration);
        #[derive(Serialize, Deserialize, MessageSchema)]
        #[serde(transparent)]
        struct Wrapped {
            t: chrono::TimeDelta,
        }
        #[derive(Serialize, Deserialize, MessageSchema)]
        struct Refused {
            a: Wrapped,
            b: Timeout,
        }
    },
    "field 'a'",
    "chrono::Duration"
);

refused!(
    a_newtype_over_a_std_duration,
    "r.NewStd",
    {
        #[derive(Serialize, Deserialize, MessageSchema)]
        struct Timeout(std::time::Duration);
        #[derive(Serialize, Deserialize, MessageSchema)]
        struct Refused {
            b: Timeout,
        }
    },
    "field 'b'",
    "std::time::Duration"
);

refused!(
    a_system_time,
    "r.Sys",
    {
        #[derive(Serialize, Deserialize, MessageSchema)]
        struct Refused {
            t: std::time::SystemTime,
        }
    },
    "field 't'",
    "std::time::SystemTime"
);

refused!(
    a_tuple_in_a_struct,
    "r.Tuple",
    {
        #[derive(Serialize, Deserialize, MessageSchema)]
        struct Pair(u8, u8);
        #[derive(Serialize, Deserialize, MessageSchema)]
        struct Refused {
            p: Pair,
        }
    },
    "field 'p'",
    "tuple"
);

refused!(
    a_duplicate_enum_value,
    "r.DupEnum",
    {
        #[derive(Serialize, Deserialize, MessageSchema)]
        enum Dup {
            A,
            #[serde(rename = "A")]
            B,
        }
        #[derive(Serialize, Deserialize, MessageSchema)]
        struct Refused {
            d: Dup,
        }
    },
    "field 'd'",
    "twice"
);

refused!(
    a_unit_inside_a_message,
    "r.UnitField",
    {
        #[derive(Serialize, Deserialize, MessageSchema)]
        struct Refused {
            u: (),
        }
    },
    "field 'u'",
    "null"
);

refused!(
    a_nested_unit_in_a_list,
    "r.UnitList",
    {
        #[derive(Serialize, Deserialize, MessageSchema)]
        struct Refused {
            u: Vec<()>,
        }
    },
    "field 'u'",
    "null"
);

refused!(
    two_flattened_fields_with_the_same_name,
    "r.Dup",
    {
        #[derive(Serialize, Deserialize, MessageSchema)]
        struct A {
            x: u8,
        }
        #[derive(Serialize, Deserialize, MessageSchema)]
        struct Refused {
            #[serde(flatten)]
            a: A,
            x: u8,
        }
    },
    "two properties",
    "\"x\""
);

refused!(
    flatten_of_a_map,
    "r.FlatMap",
    {
        #[derive(Serialize, Deserialize, MessageSchema)]
        struct Refused {
            #[serde(flatten)]
            rest: HashMap<String, String>,
        }
    },
    "flatten"
);

// ---- limits: nesting and size during generation -----------------------------------------------

#[derive(Serialize, Deserialize, MessageSchema)]
struct Wrap<T> {
    inner: T,
}
mod wide {
    use super::*;
    #[derive(Serialize, Deserialize, MessageSchema)]
    pub struct Leaf {
        pub f0: Option<String>,
        pub f1: Option<String>,
        pub f2: Option<String>,
        pub f3: Option<String>,
        pub f4: Option<String>,
        pub f5: Option<String>,
        pub f6: Option<String>,
        pub f7: Option<String>,
        pub f8: Option<String>,
        pub f9: Option<String>,
        pub f10: Option<String>,
        pub f11: Option<String>,
        pub f12: Option<String>,
        pub f13: Option<String>,
        pub f14: Option<String>,
        pub f15: Option<String>,
        pub f16: Option<String>,
        pub f17: Option<String>,
        pub f18: Option<String>,
        pub f19: Option<String>,
        pub f20: Option<String>,
        pub f21: Option<String>,
        pub f22: Option<String>,
        pub f23: Option<String>,
        pub f24: Option<String>,
        pub f25: Option<String>,
        pub f26: Option<String>,
        pub f27: Option<String>,
        pub f28: Option<String>,
        pub f29: Option<String>,
        pub f30: Option<String>,
        pub f31: Option<String>,
        pub f32: Option<String>,
        pub f33: Option<String>,
        pub f34: Option<String>,
        pub f35: Option<String>,
        pub f36: Option<String>,
        pub f37: Option<String>,
        pub f38: Option<String>,
        pub f39: Option<String>,
    }
    #[derive(Serialize, Deserialize, MessageSchema)]
    pub struct Mid {
        pub m0: Leaf,
        pub m1: Leaf,
        pub m2: Leaf,
        pub m3: Leaf,
        pub m4: Leaf,
        pub m5: Leaf,
        pub m6: Leaf,
        pub m7: Leaf,
        pub m8: Leaf,
        pub m9: Leaf,
        pub m10: Leaf,
        pub m11: Leaf,
        pub m12: Leaf,
        pub m13: Leaf,
        pub m14: Leaf,
        pub m15: Leaf,
        pub m16: Leaf,
        pub m17: Leaf,
        pub m18: Leaf,
        pub m19: Leaf,
        pub m20: Leaf,
        pub m21: Leaf,
        pub m22: Leaf,
        pub m23: Leaf,
        pub m24: Leaf,
        pub m25: Leaf,
        pub m26: Leaf,
        pub m27: Leaf,
        pub m28: Leaf,
        pub m29: Leaf,
        pub m30: Leaf,
        pub m31: Leaf,
        pub m32: Leaf,
        pub m33: Leaf,
        pub m34: Leaf,
        pub m35: Leaf,
        pub m36: Leaf,
        pub m37: Leaf,
        pub m38: Leaf,
        pub m39: Leaf,
    }
    #[derive(Serialize, Deserialize, MessageSchema)]
    pub struct Top {
        pub t0: Mid,
        pub t1: Mid,
        pub t2: Mid,
        pub t3: Mid,
        pub t4: Mid,
        pub t5: Mid,
        pub t6: Mid,
        pub t7: Mid,
        pub t8: Mid,
        pub t9: Mid,
        pub t10: Mid,
        pub t11: Mid,
        pub t12: Mid,
        pub t13: Mid,
        pub t14: Mid,
        pub t15: Mid,
        pub t16: Mid,
        pub t17: Mid,
        pub t18: Mid,
        pub t19: Mid,
        pub t20: Mid,
        pub t21: Mid,
        pub t22: Mid,
        pub t23: Mid,
        pub t24: Mid,
        pub t25: Mid,
        pub t26: Mid,
        pub t27: Mid,
        pub t28: Mid,
        pub t29: Mid,
        pub t30: Mid,
        pub t31: Mid,
        pub t32: Mid,
        pub t33: Mid,
        pub t34: Mid,
        pub t35: Mid,
        pub t36: Mid,
        pub t37: Mid,
        pub t38: Mid,
        pub t39: Mid,
    }
    message_type!(Top, "wide.Top");
}
#[derive(Serialize, Deserialize, MessageSchema)]
struct DeepStruct {
    v: Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<Vec<String>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>,
}
message_type!(DeepStruct, "deep.Struct");

#[test]
fn a_type_nested_over_100_levels_fails_naming_the_type() {
    let text = error_of(schema::payload::<DeepStruct>());
    assert!(
        text.contains("'deep.Struct'") && text.contains("nested too deeply or expands without end"),
        "{text}"
    );
    assert!(text.contains("field 'v'"), "{text}");
}

#[test]
fn a_deeply_nested_struct_chain_fails_fast() {
    #[derive(Serialize, Deserialize, MessageSchema)]
    struct Refused {
        a: Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<Wrap<String>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>,
    }
    message_type!(Refused, "deep.Chain");
    let text = error_of(schema::payload::<Refused>());
    assert!(
        text.contains("nested too deeply or expands without end"),
        "{text}"
    );
}

#[test]
fn a_wide_nested_type_over_64_kib_fails_during_generation() {
    let started = std::time::Instant::now();
    let text = error_of(schema::payload::<wide::Top>());
    assert!(text.contains("'wide.Top'"), "{text}");
    assert!(
        text.contains("nested too deeply or expands without end"),
        "{text}"
    );
    assert!(text.contains("64 KiB"), "{text}");
    assert!(started.elapsed() < std::time::Duration::from_secs(5));
}

// ---- versions and overrides ------------------------------------------------------------------

#[derive(Serialize, Deserialize, MessageSchema)]
struct Versioned {}
message_type!(Versioned, "t.Versioned", version = 4);

#[test]
fn a_type_declares_its_version_and_defaults_to_one() {
    assert_eq!(<Versioned as MessageType>::VERSION, 4);
    assert_eq!(<Ping as MessageType>::VERSION, 1);
    assert_eq!(schema::payload::<Versioned>().unwrap().version, 4);
}

/// A version below 1 does not compile when the macro sees a literal; a value it cannot evaluate
/// at compile time is refused at registration.
#[derive(Serialize, Deserialize, MessageSchema)]
struct Zero {}
impl MessageType for Zero {
    const TYPE: &'static str = "t.Zero";
    const VERSION: u32 = 0;
}

#[test]
fn version_zero_is_a_registration_error_naming_the_type() {
    let text = error_of(schema::payload::<Zero>());
    assert!(
        text.contains("'t.Zero'") && text.contains("version 0"),
        "{text}"
    );
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct Overridden {
    n: u8,
}
message_type!(
    Overridden,
    "fixtures.PlaceOrder",
    version = 2,
    schema = include_str!("schemas/fixtures.PlaceOrder.v2.schema.json")
);

#[test]
fn an_override_is_sent_as_written_and_flagged() {
    let d = schema::payload::<Overridden>().unwrap();
    assert_eq!((d.version, d.schema_override), (2, true));
    assert_eq!(
        d.schema,
        include_str!("schemas/fixtures.PlaceOrder.v2.schema.json")
    );
    assert!(d.schema.contains("1.50") && d.schema.contains("-0.0") && d.schema.contains("1e2"));
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct OverriddenReply {
    n: u8,
}
message_type!(
    OverriddenReply,
    "t.OverriddenReply",
    schema = r#"{"title":"t.OverriddenReply","type":"object"}"#
);

#[derive(Serialize, Deserialize, MessageSchema)]
struct AsksOverridden {}
message_type!(AsksOverridden, "t.AsksOverridden");
impl Query for AsksOverridden {
    type Reply = OverriddenReply;
}

#[test]
fn a_reply_type_with_its_own_schema_override_describes_the_response() {
    let d = schema::query_response::<AsksOverridden>().unwrap();
    assert!(d.schema_override);
    assert_eq!(d.schema, r#"{"title":"t.OverriddenReply","type":"object"}"#);
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct WholeResponse {}
message_type!(
    WholeResponse,
    "t.WholeResponse",
    response_schema = r#"{"title":"t.WholeResponse.Response","type":"object"}"#
);
impl Command for WholeResponse {
    type Reply = ();
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct WholeSub {}
message_type!(
    WholeSub,
    "t.WholeSub",
    response_schema = r#"{"title":"t.WholeSub.Response","type":"object","$defs":{}}"#
);
impl SubscriptionQuery for WholeSub {
    type Initial = Row;
    type Update = Update;
}

#[test]
fn a_response_schema_on_the_request_overrides_the_whole_response() {
    let d = schema::command_response::<WholeResponse>().unwrap();
    assert_eq!((d.version, d.schema_override), (1, true));
    assert_eq!(
        d.schema,
        r#"{"title":"t.WholeResponse.Response","type":"object"}"#
    );
    let s = schema::subscription_response::<WholeSub>().unwrap();
    assert_eq!((s.version, s.schema_override), (3, true));
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct ResponseOnNamedReply {}
message_type!(
    ResponseOnNamedReply,
    "t.ResponseOnNamedReply",
    response_schema = r#"{"type":"object"}"#
);
impl Query for ResponseOnNamedReply {
    type Reply = Row;
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct ResponseOnNamedItem {}
message_type!(
    ResponseOnNamedItem,
    "t.ResponseOnNamedItem",
    response_schema = r#"{"type":"object"}"#
);
impl StreamingQuery for ResponseOnNamedItem {
    type Item = Row;
}

#[test]
fn a_response_schema_is_refused_when_the_reply_is_a_message_type_of_its_own() {
    for text in [
        error_of(schema::query_response::<ResponseOnNamedReply>()),
        error_of(schema::streaming_response::<ResponseOnNamedItem>()),
    ] {
        assert!(
            text.contains("response_schema") && text.contains("'t.Row'"),
            "{text}"
        );
        assert!(text.contains("ResponseOn"), "{text}");
    }
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct InitialOverridden {}
message_type!(
    InitialOverridden,
    "t.InitialOverridden",
    schema = r#"{"type":"object"}"#
);

#[derive(Serialize, Deserialize, MessageSchema)]
struct SubWithOverriddenInitial {}
message_type!(SubWithOverriddenInitial, "t.SubInit");
impl SubscriptionQuery for SubWithOverriddenInitial {
    type Initial = InitialOverridden;
    type Update = Update;
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct SubWithOverriddenUpdate {}
message_type!(SubWithOverriddenUpdate, "t.SubUpd");
impl SubscriptionQuery for SubWithOverriddenUpdate {
    type Initial = Row;
    type Update = InitialOverridden;
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct SubBoth {}
message_type!(
    SubBoth,
    "t.SubBoth",
    response_schema = r#"{"type":"object"}"#
);
impl SubscriptionQuery for SubBoth {
    type Initial = InitialOverridden;
    type Update = Update;
}

#[test]
fn a_subscription_initial_or_update_override_is_refused_pointing_at_response_schema() {
    for text in [
        error_of(schema::subscription_response::<SubWithOverriddenInitial>()),
        error_of(schema::subscription_response::<SubWithOverriddenUpdate>()),
        error_of(schema::subscription_response::<SubBoth>()),
    ] {
        assert!(
            text.contains("'t.InitialOverridden'") && text.contains("response_schema"),
            "{text}"
        );
    }
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct EventWithResponse {}
message_type!(
    EventWithResponse,
    "t.EvResp",
    response_schema = r#"{"type":"object"}"#
);
impl snodra_messaging::Event for EventWithResponse {}

#[test]
fn an_event_with_a_response_schema_is_refused() {
    let text = error_of(schema::event::<EventWithResponse>());
    assert!(
        text.contains("'t.EvResp'") && text.contains("response_schema"),
        "{text}"
    );
}

#[test]
fn a_schema_on_a_nested_field_type_does_not_apply() {
    // `Overridden` carries an override; as a field it is described by its structure
    #[derive(Serialize, Deserialize, MessageSchema)]
    struct Parent {
        child: Overridden,
    }
    message_type!(Parent, "t.Parent");
    let d = schema::payload::<Parent>().unwrap();
    assert!(!d.schema_override);
    same(
        &d,
        json!({"$schema":DIALECT,"title":"t.Parent","type":"object",
               "properties":{"child":{"type":"object","properties":{"n":{"type":"integer"}},"required":["n"]}},
               "required":["child"]}),
    );
}

fn override_error(text: &'static str) -> String {
    schema::check_override("t.Over", text.as_bytes())
        .unwrap_err()
        .to_string()
}

#[test]
fn an_override_outside_the_limits_is_refused_naming_the_type() {
    let big = format!("{{\"a\":\"{}\"}}", "x".repeat(65 * 1024));
    let big: &'static str = Box::leak(big.into_boxed_str());
    assert!(override_error(big).contains("'t.Over'") && override_error(big).contains("64 KiB"));
    let deep: &'static str =
        Box::leak(format!("{}{}", "{\"a\":[".repeat(51), "]}".repeat(51)).into_boxed_str());
    assert!(override_error(deep).contains("levels deep"));
    assert!(override_error("[1]").contains("must be a JSON object"));
    assert!(override_error("{\"a\":1,\"a\":2}").contains("repeated"));
    assert!(override_error("{} {}").contains("unexpected content"));
    assert!(override_error("\u{feff}{}").contains("byte order mark"));
    // brackets inside strings do not count
    assert!(
        schema::check_override(
            "t.Over",
            format!("{{\"a\":\"{}\"}}", "[".repeat(500)).as_bytes()
        )
        .is_ok()
    );
    assert!(
        schema::check_override("t.Over", b"\xff{}")
            .unwrap_err()
            .to_string()
            .contains("UTF-8")
    );
}

#[test]
fn exactly_64_kib_and_100_levels_are_accepted() {
    let body = "x".repeat(64 * 1024 - "{\"a\":\"\"}".len());
    let at_limit = format!("{{\"a\":\"{body}\"}}");
    assert_eq!(at_limit.len(), 64 * 1024);
    assert!(schema::check_override("t.Over", at_limit.as_bytes()).is_ok());
    assert!(schema::check_override("t.Over", format!("{at_limit} ").as_bytes()).is_err());
    let level_100 = format!("{}0{}", "[".repeat(99), "]".repeat(99));
    assert!(schema::check_override("t.Over", format!("{{\"a\":{level_100}}}").as_bytes()).is_ok());
    let level_101 = format!("{}0{}", "[".repeat(100), "]".repeat(100));
    assert!(schema::check_override("t.Over", format!("{{\"a\":{level_101}}}").as_bytes()).is_err());
}

#[test]
fn canonical_sorts_keys_keeps_numbers_and_rejects_bad_json() {
    assert_eq!(
        canonical("{ \"b\" : 1.50, \"a\": [ 1e2, -0.0, \"\\u00e9\" ] }").unwrap(),
        "{\"a\":[1e2,-0.0,\"é\"],\"b\":1.50}"
    );
    assert!(canonical("{\"a\":1,\"a\":2}").is_err());
    assert!(canonical("{} x").is_err());
    assert!(canonical("").is_err());
    assert!(canonical("{\"a\":01}").is_err());
}

// ---- review round 1 -------------------------------------------------------------------------

use std::rc::Rc;
use std::sync::Arc;

#[derive(Serialize, Deserialize, MessageSchema)]
struct Named {
    n: u8,
}
message_type!(Named, "t.Named", version = 5);

#[derive(Serialize, Deserialize, MessageSchema)]
struct NamedOver {
    n: u8,
}
message_type!(
    NamedOver,
    "t.NamedOver",
    version = 6,
    schema = r#"{"title":"t.NamedOver"}"#
);

macro_rules! wrapped_reply {
    ($req:ident, $wire:literal, $reply:ty) => {
        #[derive(Serialize, Deserialize, MessageSchema)]
        struct $req {}
        message_type!($req, $wire);
        impl Query for $req {
            type Reply = $reply;
        }
    };
}

wrapped_reply!(AskOption, "w.Option", Option<Named>);
wrapped_reply!(AskBox, "w.Box", Box<Named>);
wrapped_reply!(AskNested, "w.Nested", Option<Box<Option<Named>>>);
wrapped_reply!(AskOptionOver, "w.OptionOver", Option<NamedOver>);
wrapped_reply!(AskBoxOver, "w.BoxOver", Box<NamedOver>);

#[test]
fn wrapped_replies_keep_their_message_identity() {
    let want = json!({"$schema":DIALECT,"title":"t.Named","type":"object",
                      "properties":{"n":{"type":"integer"}},"required":["n"]});
    for d in [
        schema::query_response::<AskOption>().unwrap(),
        schema::query_response::<AskBox>().unwrap(),
        schema::query_response::<AskNested>().unwrap(),
    ] {
        assert_eq!((d.version, d.schema_override), (5, false));
        same(&d, want.clone());
    }
    for d in [
        schema::query_response::<AskOptionOver>().unwrap(),
        schema::query_response::<AskBoxOver>().unwrap(),
    ] {
        assert_eq!((d.version, d.schema_override), (6, true));
        assert_eq!(d.schema, r#"{"title":"t.NamedOver"}"#);
    }
}

/// `Arc` and `Rc` cannot be reply types (serde needs its `rc` feature, and `Rc` is not `Send`), but
/// a hand-written message that holds one forwards the identity the same way.
#[test]
fn arc_and_rc_forward_the_identity_of_what_they_hold() {
    let info = <Named as MessageSchema>::named().unwrap();
    assert_eq!(info.name, "t.Named");
    for forwarded in [
        <Arc<Named> as MessageSchema>::named(),
        <Rc<Named> as MessageSchema>::named(),
        <Option<Arc<Named>> as MessageSchema>::named(),
        <Box<Rc<Named>> as MessageSchema>::named(),
    ] {
        assert_eq!(forwarded, Some(info));
    }
    assert_eq!(<Arc<Plain> as MessageSchema>::named(), None);
    assert_eq!(<Option<Vec<Named>> as MessageSchema>::named(), None);
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct ExportBox {}
message_type!(ExportBox, "w.ExportBox");
impl StreamingQuery for ExportBox {
    type Item = Box<Named>;
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct ExportOption {}
message_type!(ExportOption, "w.ExportOption");
impl StreamingQuery for ExportOption {
    type Item = Option<NamedOver>;
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct WatchOption {}
message_type!(WatchOption, "w.WatchOption");
impl SubscriptionQuery for WatchOption {
    type Initial = Option<Named>;
    type Update = Box<Update>;
}

#[test]
fn wrapped_items_and_initials_keep_their_identity() {
    let d = schema::streaming_response::<ExportBox>().unwrap();
    assert_eq!((d.version, d.schema_override), (5, false));
    assert!(d.schema.contains(r#""title":"t.Named""#), "{}", d.schema);
    let d = schema::streaming_response::<ExportOption>().unwrap();
    assert_eq!((d.version, d.schema_override), (6, true));
    // the initial's version, though it is an Option
    let d = schema::subscription_response::<WatchOption>().unwrap();
    assert_eq!((d.version, d.schema_override), (5, false));
    assert!(
        d.schema.contains(r#""title":"w.WatchOption.Response""#),
        "{}",
        d.schema
    );
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct WrapOverridden {}
message_type!(WrapOverridden, "w.SubOver");
impl SubscriptionQuery for WrapOverridden {
    type Initial = Option<NamedOver>;
    type Update = Update;
}

#[test]
fn a_wrapped_initial_with_an_override_is_refused_like_a_bare_one() {
    let text = error_of(schema::subscription_response::<WrapOverridden>());
    assert!(
        text.contains("'t.NamedOver'") && text.contains("response_schema"),
        "{text}"
    );
}

// a response_schema on a type that is only a reply, an item, an initial or an update

#[derive(Serialize, Deserialize, MessageSchema)]
struct ReplyWithResponse {
    n: u8,
}
message_type!(
    ReplyWithResponse,
    "w.ReplyResp",
    response_schema = r#"{"type":"object"}"#
);
wrapped_reply!(UsesReplyWithResponse, "w.UsesReplyResp", ReplyWithResponse);

#[derive(Serialize, Deserialize, MessageSchema)]
struct ExportsReplyWithResponse {}
message_type!(ExportsReplyWithResponse, "w.ExportsReplyResp");
impl StreamingQuery for ExportsReplyWithResponse {
    type Item = Option<ReplyWithResponse>;
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct WatchesReplyWithResponse {}
message_type!(WatchesReplyWithResponse, "w.WatchesReplyResp");
impl SubscriptionQuery for WatchesReplyWithResponse {
    type Initial = Row;
    type Update = ReplyWithResponse;
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct WatchesInitialWithResponse {}
message_type!(WatchesInitialWithResponse, "w.WatchesInitialResp");
impl SubscriptionQuery for WatchesInitialWithResponse {
    type Initial = Box<ReplyWithResponse>;
    type Update = Update;
}

#[test]
fn a_response_schema_on_a_reply_only_type_is_refused_naming_both_types() {
    for (text, request) in [
        (
            error_of(schema::query_response::<UsesReplyWithResponse>()),
            "w.UsesReplyResp",
        ),
        (
            error_of(schema::streaming_response::<ExportsReplyWithResponse>()),
            "w.ExportsReplyResp",
        ),
        (
            error_of(schema::subscription_response::<WatchesReplyWithResponse>()),
            "w.WatchesReplyResp",
        ),
        (
            error_of(schema::subscription_response::<WatchesInitialWithResponse>()),
            "w.WatchesInitialResp",
        ),
    ] {
        assert!(
            text.contains("'w.ReplyResp'")
                && text.contains(request)
                && text.contains("response_schema"),
            "{text}"
        );
    }
}

// a hand-written impl on a message type returns its identity

#[derive(Serialize, Deserialize)]
struct ByHand {
    n: u8,
}
message_type!(ByHand, "w.ByHand", version = 9);
impl MessageSchema for ByHand {
    fn describe(_: &mut schema::SchemaContext) -> Result<schema::Described, schema::Refusal> {
        Ok(schema::Described::from_schema(
            json!({"type":"object","properties":{"n":{"type":"integer"}}}),
        ))
    }
    fn named() -> Option<schema::MessageTypeInfo> {
        Some(schema::message_type_info::<Self>())
    }
}
wrapped_reply!(AsksByHand, "w.AsksByHand", ByHand);

#[test]
fn a_hand_written_impl_returns_its_identity_and_is_reported_as_an_override() {
    let info = schema::message_type_info::<ByHand>();
    assert_eq!(
        (info.name, info.version, info.schema_override),
        ("w.ByHand", 9, None)
    );
    let d = schema::query_response::<AsksByHand>().unwrap();
    assert_eq!(d.version, 9);
    assert!(d.schema_override, "hand-written descriptions are overrides");
    assert!(d.schema.contains(r#""title":"w.ByHand""#), "{}", d.schema);
    // a type that holds one, as a field, is a hand-written document too
    #[derive(Serialize, Deserialize, MessageSchema)]
    struct Holds {
        by_hand: Option<Vec<ByHand>>,
    }
    message_type!(Holds, "w.Holds");
    assert!(schema::payload::<Holds>().unwrap().schema_override);
    // derived documents are not
    assert!(!schema::payload::<Named>().unwrap().schema_override);
}

// flatten refusals carry the field path

refused!(
    flatten_of_a_map_names_the_field,
    "r.FlatPath",
    {
        #[derive(Serialize, Deserialize, MessageSchema)]
        struct Inner {
            #[serde(flatten)]
            rest: HashMap<String, String>,
        }
        #[derive(Serialize, Deserialize, MessageSchema)]
        struct Refused {
            wrapper: Inner,
        }
    },
    "field 'wrapper.rest'",
    "flatten"
);

// serde_json::Map is an object with any content

#[derive(Serialize, Deserialize, MessageSchema)]
struct WithMap {
    free: serde_json::Map<String, Value>,
    maybe: Option<serde_json::Map<String, Value>>,
}
message_type!(WithMap, "w.WithMap");

#[test]
fn a_json_map_is_an_object_with_any_values() {
    let doc: Value = serde_json::from_str(&schema::payload::<WithMap>().unwrap().schema).unwrap();
    let object = json!({"type":"object","additionalProperties":{}});
    assert_eq!(doc["properties"]["free"], object);
    assert_eq!(
        doc["properties"]["maybe"],
        json!({"anyOf":[object,{"type":"null"}]})
    );
    assert_eq!(doc["required"], json!(["free"]));
}

// Option<Option<T>> is one anyOf and counts its depth once

fn depth_of(text: &str) -> usize {
    let (mut depth, mut deepest, mut in_string, mut escaped) = (0usize, 0usize, false, false);
    for c in text.chars() {
        if in_string {
            match c {
                _ if escaped => escaped = false,
                '\\' => escaped = true,
                '"' => in_string = false,
                _ => {}
            }
        } else {
            match c {
                '"' => in_string = true,
                '{' | '[' => {
                    depth += 1;
                    deepest = deepest.max(depth);
                }
                '}' | ']' => depth -= 1,
                _ => {}
            }
        }
    }
    deepest
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct OneOption {
    v: Option<String>,
}
message_type!(OneOption, "w.OneOption");

#[derive(Serialize, Deserialize, MessageSchema)]
struct TwoOptions {
    v: Option<Option<String>>,
}
message_type!(TwoOptions, "w.TwoOptions");

#[test]
fn an_option_of_an_option_is_one_any_of_and_counts_depth_once() {
    let one = schema::payload::<OneOption>().unwrap().schema;
    let two = schema::payload::<TwoOptions>().unwrap().schema;
    let prop = |text: &str| serde_json::from_str::<Value>(text).unwrap()["properties"]["v"].clone();
    assert_eq!(
        prop(&one),
        json!({"anyOf":[{"type":"string"},{"type":"null"}]})
    );
    assert_eq!(prop(&two), prop(&one));
    assert_eq!(depth_of(&one), depth_of(&two));
}

/// The generation limit is never tighter than the real depth: a chain that fits generates, and
/// the document passes the hub's depth check.
#[test]
fn generation_depth_matches_the_document_depth() {
    #[derive(Serialize, Deserialize, MessageSchema)]
    struct Chain {
        v: Option<Option<Vec<Option<Option<Vec<Option<Option<String>>>>>>>>,
    }
    message_type!(Chain, "w.Chain");
    let doc = schema::payload::<Chain>().unwrap().schema;
    assert!(depth_of(&doc) <= 100);
    assert_eq!(depth_of(&doc), 11, "{doc}");
}

// #[serde(other)] is accepted on a unit variant

#[derive(Serialize, Deserialize, MessageSchema)]
enum Level {
    Low,
    High,
    #[serde(other)]
    Unknown,
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct HasLevel {
    level: Level,
}
message_type!(HasLevel, "w.HasLevel");

#[test]
fn serde_other_on_a_unit_variant_is_accepted() {
    let doc: Value = serde_json::from_str(&schema::payload::<HasLevel>().unwrap().schema).unwrap();
    let written: Vec<Value> = [Level::Low, Level::High, Level::Unknown]
        .iter()
        .map(|l| serde_json::to_value(l).unwrap())
        .collect();
    assert_eq!(doc["properties"]["level"]["enum"], Value::Array(written));
}

// the bytes helper is recognised by its full path only

mod bytes_base64 {
    pub fn serialize<S: serde::Serializer>(v: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_bytes(v)
    }
    pub fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        serde::Deserialize::deserialize(d)
    }
}

refused!(
    a_look_alike_bytes_base64_module,
    "r.Lookalike",
    {
        #[derive(Serialize, Deserialize, MessageSchema)]
        struct Refused {
            #[serde(with = "crate::bytes_base64")]
            blob: Vec<u8>,
        }
    },
    "field 'blob'",
    "with ="
);

#[test]
fn the_full_helper_path_is_accepted_with_or_without_leading_colons() {
    #[derive(Serialize, Deserialize, MessageSchema)]
    struct Blobs {
        #[serde(with = "snodra_messaging::schema::bytes_base64")]
        a: Vec<u8>,
        #[serde(with = "::snodra_messaging::schema::bytes_base64")]
        b: Vec<u8>,
    }
    message_type!(Blobs, "w.Blobs");
    let doc: Value = serde_json::from_str(&schema::payload::<Blobs>().unwrap().schema).unwrap();
    let base64 = json!({"type":"string","contentEncoding":"base64"});
    assert_eq!(
        (&doc["properties"]["a"], &doc["properties"]["b"]),
        (&base64, &base64)
    );
}
