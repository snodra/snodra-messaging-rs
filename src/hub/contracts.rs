//! The contracts a `Register` declares: one [`MessageContract`] per command or query type the
//! instance handles and one [`EventContract`] per event type its processors and sagas consume.
//!
//! Each handler's contract is built when the handler is registered (a type no schema can describe,
//! a version below 1 or a document over the hub's limits is kept as the registration's error), and
//! [`SnodraMessagingBuilder::start`](crate::SnodraMessagingBuilder::start) returns the first such
//! error before any hub is dialled. Every `Register` that has types carries the whole set; an
//! empty one (a drain, a rollover, a shutdown) carries none.
//!
//! The rules are the published ones for library authors (message contracts).

use std::collections::{BTreeMap, HashMap};

use crate::error::MessagingError;
use crate::events::SagaStage;
use crate::proto::{ContractKind, EventContract, MessageContract};
use crate::saga::SagaCommandFailed;
use crate::schema::{self, Document, MessageSchema, canonical};
use crate::types::{Event, MessageType};

use super::registry::HandlerRegistry;

/// One handler of an event type, in a processor or a saga, with the document of the event type it
/// decodes to (or why that document cannot be built).
#[derive(Clone, Debug)]
pub struct EventConsumer {
    pub event_type: String,
    /// Names the handler in the errors about its contract.
    pub label: String,
    pub document: Result<Document, String>,
}

impl EventConsumer {
    /// The consumer `label` of the event type `E`.
    pub fn of<E: Event>(label: impl Into<String>) -> EventConsumer {
        EventConsumer {
            event_type: E::TYPE.to_string(),
            label: label.into(),
            document: schema::event::<E>().map_err(|e| e.to_string()),
        }
    }
}

/// The contract of one handled command or query type, built when it was registered.
#[derive(Clone, Debug)]
pub(crate) struct RequestContract {
    kind: ContractKind,
    shared: bool,
    subscription: bool,
    documents: Result<(Document, Document), String>,
}

impl RequestContract {
    /// `what` names the handler in an error ("command", "streaming query", ...).
    pub(crate) fn new<M: MessageType + MessageSchema>(
        what: &str,
        kind: ContractKind,
        shared: bool,
        subscription: bool,
        response: Result<Document, MessagingError>,
    ) -> RequestContract {
        let documents = schema::payload::<M>()
            .and_then(|payload| Ok((payload, response?)))
            .map_err(|e| format!("The contract of the {what} '{}': {e}", M::TYPE));
        RequestContract {
            kind,
            shared,
            subscription,
            documents,
        }
    }

    pub(crate) fn proto(&self, type_name: &str) -> Result<MessageContract, MessagingError> {
        let (payload, response) = self
            .documents
            .as_ref()
            .map_err(|e| MessagingError::InvalidContract(e.clone()))?;
        Ok(MessageContract {
            r#type: type_name.to_string(),
            kind: self.kind as i32,
            shared: self.shared,
            subscription: self.subscription,
            payload_version: payload.version,
            response_version: response.version,
            payload_schema: payload.schema.clone().into_bytes(),
            response_schema: response.schema.clone().into_bytes(),
            schema_override: payload.schema_override || response.schema_override,
        })
    }
}

/// What a `Register` declares besides its type lists: the contracts of exactly those types, and the
/// event contracts of the consumed event types.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Declared {
    pub contracts: Vec<MessageContract>,
    pub event_contracts: Vec<EventContract>,
}

/// The contracts a `Register` declares: the command and query contracts of `registry` and the
/// event contracts of the event handlers of `registry` (the processor `default`), of the named
/// `processors`, and of the `sagas` stages.
///
/// The saga failure notice [`SagaCommandFailed`] is dispatched inside the instance and never
/// published, so it has no event contract. Two handlers of one event type, in any processors and
/// sagas, that disagree on the version or on the schema are an error naming both.
///
/// # Errors
/// [`MessagingError::InvalidContract`] when a schema cannot be generated or breaks the hub's
/// limits, a version is below 1, a `response_schema` sits on a type that is not a request, two
/// handlers of one event type disagree, or a saga stage names an event type without saying which
/// type it decodes it to.
pub fn contracts_of(
    registry: &HandlerRegistry,
    processors: &BTreeMap<String, HandlerRegistry>,
    sagas: &[&dyn SagaStage],
) -> Result<Declared, MessagingError> {
    let mut consumers = Vec::new();
    for stage in sagas {
        let described = stage.event_consumers();
        if let Some(t) = stage
            .event_types()
            .into_iter()
            .find(|t| t != SagaCommandFailed::TYPE && !described.iter().any(|c| c.event_type == *t))
        {
            return Err(MessagingError::InvalidContract(format!(
                "A saga stage consumes the event type '{t}' but does not say which type it decodes it to, so no contract can be declared for it"
            )));
        }
        consumers.extend(described);
    }
    declare(registry, processors, consumers)
}

/// [`contracts_of`] with the consumers of the sagas already listed.
pub(crate) fn declare(
    registry: &HandlerRegistry,
    processors: &BTreeMap<String, HandlerRegistry>,
    saga_consumers: Vec<EventConsumer>,
) -> Result<Declared, MessagingError> {
    let contracts = registry.message_contracts()?;
    let mut consumers: Vec<EventConsumer> = Vec::new();
    let named = std::iter::once(("default", registry))
        .chain(processors.iter().map(|(name, r)| (name.as_str(), r)));
    for (processor, r) in named {
        for mut c in r.event_consumers() {
            c.label = format!("{} in processor '{processor}'", c.label);
            consumers.push(c);
        }
    }
    consumers.extend(saga_consumers);

    let mut by_type: BTreeMap<&str, Vec<&EventConsumer>> = BTreeMap::new();
    for c in &consumers {
        if c.event_type != SagaCommandFailed::TYPE {
            by_type.entry(&c.event_type).or_default().push(c);
        }
    }
    let mut event_contracts = Vec::with_capacity(by_type.len());
    for (event_type, list) in by_type {
        let mut documents: Vec<(&EventConsumer, &Document)> = Vec::with_capacity(list.len());
        for c in &list {
            let document = c.document.as_ref().map_err(|e| {
                MessagingError::InvalidContract(format!(
                    "{} consumes the event type '{event_type}': {e}",
                    c.label
                ))
            })?;
            documents.push((c, document));
        }
        let (first, document) = documents[0];
        for (other, other_document) in &documents[1..] {
            let same_version = other_document.version == document.version;
            if !same_version || !same_schema(&other_document.schema, &document.schema) {
                return Err(MessagingError::InvalidContract(format!(
                    "The event type '{event_type}' is consumed by {} (version {}) and {} (version {}) with {}: every handler of one event type must declare the same version and schema",
                    first.label,
                    document.version,
                    other.label,
                    other_document.version,
                    if same_version {
                        "different schemas"
                    } else {
                        "different versions"
                    },
                )));
            }
        }
        event_contracts.push(EventContract {
            r#type: event_type.to_string(),
            payload_version: document.version,
            payload_schema: document.schema.clone().into_bytes(),
            schema_override: documents.iter().any(|(_, d)| d.schema_override),
        });
    }
    Ok(Declared {
        contracts,
        event_contracts,
    })
}

/// Two documents as the hub compares them: by their canonical form.
pub(crate) fn same_schema(a: &str, b: &str) -> bool {
    a == b
        || match (canonical(a), canonical(b)) {
            (Ok(a), Ok(b)) => a == b,
            _ => false,
        }
}

/// The registered contracts by type name.
pub(crate) type RequestContracts = HashMap<&'static str, RequestContract>;
