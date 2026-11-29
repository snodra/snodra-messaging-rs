//! Message traits. Every message type names its wire type explicitly with [`message_type!`], and
//! describes its JSON Schema with `#[derive(MessageSchema)]` ([`crate::schema`]).

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::schema::MessageSchema;

/// Stable wire type name, for example `examples.SendGreeting`: the name every service that sends
/// or handles the type uses for it.
///
/// A message type also has a **version**, a positive integer (1 by default): a promise about its
/// schema. A changed schema needs a new version, because a hub with the schema catalogue on refuses
/// a contract that is live with another schema. A checked-in JSON Schema replaces the generated one
/// ([`SCHEMA_OVERRIDE`](Self::SCHEMA_OVERRIDE)); on a request type,
/// [`RESPONSE_SCHEMA_OVERRIDE`](Self::RESPONSE_SCHEMA_OVERRIDE) replaces the document of the whole
/// response when it has no message type name of its own.
pub trait MessageType {
    const TYPE: &'static str;
    /// The version of the type, at least 1.
    const VERSION: u32 = 1;
    /// The checked-in JSON Schema of the type, sent as written instead of the generated one.
    const SCHEMA_OVERRIDE: Option<&'static str> = None;
    /// On a request type: the checked-in JSON Schema of the whole response document, titled
    /// `<request type>.Response` (a reply with no content, a reply or item type without a message
    /// type name, a subscription's initial and update types together).
    const RESPONSE_SCHEMA_OVERRIDE: Option<&'static str> = None;
}

/// An intent handled by exactly one service; routed through the hub. `Reply` is the response type
/// (`()` for commands without a result, encoded as `{}`).
pub trait Command:
    MessageType + MessageSchema + Serialize + DeserializeOwned + Send + Sync + 'static
{
    type Reply: MessageSchema + Serialize + DeserializeOwned + Send + 'static;
}

/// A read request handled by one service; routed through the hub.
pub trait Query:
    MessageType + MessageSchema + Serialize + DeserializeOwned + Send + Sync + 'static
{
    type Reply: MessageSchema + Serialize + DeserializeOwned + Send + 'static;
}

/// A read request whose result is a flow of `Item`s from one instance of one owning service,
/// under the caller's back-pressure (`Request.mode = STREAMING`, credits). Routed
/// through the hub to an instance whose library negotiated `streaming`.
pub trait StreamingQuery:
    MessageType + MessageSchema + Serialize + DeserializeOwned + Send + Sync + 'static
{
    type Item: MessageSchema + Serialize + DeserializeOwned + Send + 'static;
}

/// A read request whose result is an initial value followed by the updates every owner instance
/// pushes, until the subscriber cancels or the emitters complete (`Request.mode =
/// SUBSCRIPTION`). Routed through the hub to every instance whose library negotiated
/// `subscription` and lists the type; one of them also answers the initial result.
pub trait SubscriptionQuery:
    MessageType + MessageSchema + Serialize + DeserializeOwned + Send + Sync + 'static
{
    type Initial: MessageSchema + Serialize + DeserializeOwned + Send + 'static;
    type Update: MessageSchema + Serialize + DeserializeOwned + Send + 'static;
}

/// A fact that happened; published to the event store (source `snodra.events` by default).
pub trait Event:
    MessageType + MessageSchema + Serialize + DeserializeOwned + Send + Sync + 'static
{
}

/// Declares the wire type name of a message struct, and optionally its version and checked-in
/// schemas.
///
/// ```ignore
/// message_type!(SendGreeting, "examples.SendGreeting");
/// message_type!(PlaceOrder, "orders.PlaceOrder", version = 2);
///
/// // with a checked-in schema instead of the generated one
/// message_type!(
///     PlaceOrder, "orders.PlaceOrder", version = 2,
///     schema = include_str!("../schemas/orders.PlaceOrder.v2.schema.json")
/// );
/// // on a request type: the whole response document (a reply with no message type name)
/// message_type!(
///     Report, "orders.Report",
///     response_schema = include_str!("../schemas/orders.Report.Response.v1.schema.json")
/// );
/// ```
///
/// A checked-in schema applies to the message type it is declared on, and to the response of a
/// request through `response_schema`; it is never silently ignored. A `schema` on a type that is
/// only a *field* of another message does not apply (the parent's schema describes the field by
/// its type), and a registration refuses what would leave an override unused:
/// `response_schema` on a request whose reply (or item) type is a message type of its own (that
/// type's `schema` describes the response), a `response_schema` on a type that is only a reply,
/// an item, an initial or an update type (it describes the response of a request, so it is unused
/// there), and a `schema` on a subscription's initial or update type (they are nested in one
/// response document: use `response_schema` on the request). A reply declared as `Option<T>`,
/// `Box<T>`, `Arc<T>` or `Rc<T>` keeps the identity of `T`.
///
/// A version below 1 does not compile:
///
/// ```compile_fail
/// # use snodra_messaging::message_type;
/// struct T;
/// message_type!(T, "t.T", version = 0);
/// ```
#[macro_export]
macro_rules! message_type {
    ($t:ty, $name:literal $(, $key:ident = $value:expr)* $(,)?) => {
        impl $crate::MessageType for $t {
            const TYPE: &'static str = $name;
            $( $crate::__message_type_const!($key $value); )*
        }
        $crate::__message_type_check!($name; $( $key $value ),*);
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __message_type_const {
    (version $v:expr) => {
        const VERSION: u32 = $v;
    };
    (schema $v:expr) => {
        const SCHEMA_OVERRIDE: ::core::option::Option<&'static str> =
            ::core::option::Option::Some($v);
    };
    (response_schema $v:expr) => {
        const RESPONSE_SCHEMA_OVERRIDE: ::core::option::Option<&'static str> =
            ::core::option::Option::Some($v);
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __message_type_check {
    ($name:literal;) => {};
    ($name:literal; version $v:expr $(, $k:ident $val:expr)*) => {
        const _: () = assert!(
            $v >= 1,
            concat!(
                "the message type ",
                $name,
                " has a version below 1; a version is a positive integer"
            )
        );
        $crate::__message_type_check!($name; $( $k $val ),*);
    };
    ($name:literal; $k:ident $val:expr $(, $k2:ident $val2:expr)*) => {
        $crate::__message_type_check!($name; $( $k2 $val2 ),*);
    };
}
