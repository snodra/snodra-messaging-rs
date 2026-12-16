<p align="center">
  <img alt="Snodra Messaging for Rust mascot" src="https://raw.githubusercontent.com/snodra/snodra-messaging-rs/main/docs/assets/brand/svg/snodra-messaging.svg" width="120">
</p>

<h1 align="center">snodra-messaging-macros</h1>

<p align="center">
  The derive of a Snodra message type's JSON Schema, re-exported by snodra-messaging.
</p>

<p align="center">
  <a href="https://crates.io/crates/snodra-messaging-macros"><img alt="crates.io" src="https://img.shields.io/crates/v/snodra-messaging-macros"></a>
  <a href="https://snodra.damoreira.com/docs/messaging/rust/api/#contracts-and-versions"><img alt="docs" src="https://img.shields.io/badge/docs-snodra.damoreira.com-0B5FFF"></a>
  <a href="https://github.com/snodra/snodra-messaging-rs/blob/main/LICENSE"><img alt="license" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
</p>

---

## What it is

`#[derive(MessageSchema)]`, the procedural macro that writes the JSON Schema of a Snodra message type, which
`snodra-messaging` declares to the hub's schema catalogue. `snodra-messaging` depends on this crate and re-exports the
derive as `snodra_messaging::MessageSchema`, next to the trait of the same name: a service uses it through that crate
and never depends on this one.

## Install

```toml
[dependencies]
snodra-messaging = "0.17"   # brings the derive; do not depend on snodra-messaging-macros
```

The derive's output names the core crate as `snodra_messaging`, so a service depends on `snodra-messaging` under that
name (a renamed dependency is not supported). Both crates carry one version.

## Usage

```rust
use serde::{Deserialize, Serialize};
use snodra_messaging::{MessageSchema, MessageType, message_type};

#[derive(Serialize, Deserialize, MessageSchema)]
#[serde(rename_all = "camelCase")]
struct PlaceOrder {
    order_id: String, // "orderId" in the JSON and in the schema
    quantity: i32,
    #[serde(default)]
    express: bool, // not required
    note: Option<String>,
}
message_type!(PlaceOrder, "orders.PlaceOrder", version = 2);

let document = snodra_messaging::schema::payload::<PlaceOrder>().unwrap();
assert_eq!(document.version, PlaceOrder::VERSION);
assert!(document.schema.contains("\"orderId\""));
```

The derive reads the serde attributes the way `serde_json` writes a value, so the properties of the schema are the
keys of the JSON: `rename`, `rename_all`, `default`, `skip`, `skip_serializing`, `skip_serializing_if`, `flatten` (of
a struct), `transparent`, and `with = "snodra_messaging::schema::bytes_base64"` for bytes (that exact path only). A
field the schema cannot follow (`with`, `serialize_with`, a foreign type) is described as the type serde writes with
`#[message_schema(as = Type)]`.

A shape or an attribute the schema cannot describe (a recursive type, an enum with data, a duration) does not stop
the build: the type is refused when its schema is asked for, at registration, with an error that names the type, the
field and the checked-in schema that describes it instead (`schema = include_str!("…")` in `message_type!`).

## Documentation

Message contracts and versions: <https://snodra.damoreira.com/docs/messaging/rust/api/#contracts-and-versions>; the
contract rules every library follows: <https://snodra.damoreira.com/docs/library-authors/contracts/>; the library's
pages: <https://snodra.damoreira.com/docs/messaging/rust/>; the crate's API: <https://docs.rs/snodra-messaging-macros>.

## Contributing

Branches off `main`, conventional commits, a pull request with a green workflow.

The tests run the derive against the core crate and a golden fixture of schemas:

```sh
cargo test -p snodra-messaging-macros
```

## Releases

Released with every crate of the repository, under one version: [Releases](https://github.com/snodra/snodra-messaging-rs#releases).

## License

[Apache-2.0](https://github.com/snodra/snodra-messaging-rs/blob/main/LICENSE) © 2026 Guilherme D'Amoreira.
