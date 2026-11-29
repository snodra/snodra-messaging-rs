//! One minimal contract (version 1 of payload and response, an empty object schema) for each type a
//! test announces by name: what a hub with its catalogue on requires of a `Register`. A test that
//! announces raw type names declares them with [`with_contracts`] (or [`raw_types`]) instead of
//! turning the catalogue off; a test that serves real handlers declares the contracts the library
//! generates (`snodra_messaging::hub::contracts_of`, which `start()` does).

use snodra_messaging::hub::RegisteredTypes;
use snodra_messaging::proto::{ContractKind, MessageContract};

const EMPTY_OBJECT: &[u8] = br#"{"type":"object"}"#;

/// The minimal contract of every type of `types`, kind and flags as its lists say.
pub fn contracts_for(types: &RegisteredTypes) -> Vec<MessageContract> {
    let mut all: Vec<(&String, bool)> = types
        .commands
        .iter()
        .map(|t| (t, true))
        .chain(
            types
                .queries
                .iter()
                .chain(&types.streaming_queries)
                .chain(&types.subscription_queries)
                .chain(&types.shared_queries)
                .map(|t| (t, false)),
        )
        .collect();
    all.sort();
    all.dedup();
    all.into_iter()
        .map(|(name, command)| MessageContract {
            r#type: name.clone(),
            kind: if command {
                ContractKind::Command
            } else {
                ContractKind::Query
            } as i32,
            shared: types.shared_queries.contains(name),
            subscription: types.subscription_queries.contains(name)
                || types.shared_subscription_queries.contains(name),
            payload_version: 1,
            response_version: 1,
            payload_schema: EMPTY_OBJECT.to_vec(),
            response_schema: EMPTY_OBJECT.to_vec(),
            schema_override: false,
        })
        .collect()
}

/// `types` with the minimal contract of each of its types.
pub fn with_contracts(mut types: RegisteredTypes) -> RegisteredTypes {
    types.contracts = contracts_for(&types);
    types
}

/// The types of the given command and query names, each with its minimal contract.
pub fn raw_types(commands: &[&str], queries: &[&str]) -> RegisteredTypes {
    with_contracts(RegisteredTypes {
        commands: commands.iter().map(|t| t.to_string()).collect(),
        queries: queries.iter().map(|t| t.to_string()).collect(),
        ..RegisteredTypes::default()
    })
}
