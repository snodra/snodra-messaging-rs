//! Named event processors: each processor is its own subscription of the event
//! store, with its own markers, dead letters and status.
//!
//! - Every processor's subscription is `<service>.<name>` (on Kafka its consumer group, the name
//!   it always had) and its markers `processor:<name>:<eventId>`, `default` included.
//! - The unnamed processor `default` holds the handlers registered with
//!   [`event_handler`](crate::SnodraMessagingBuilder::event_handler) and the sagas.
//! - A named processor holds the handlers registered with
//!   [`event_handler_with`](crate::SnodraMessagingBuilder::event_handler_with) and a processing group. It runs stage 1 only (no sagas).
//!
//! Processor control: a processor is paused and resumed on every instance, and
//! reset to a position as a leased operation (its range replayed), through its state in the
//! message store ([`ProcessorControlStore`](crate::store::ProcessorControlStore)); the hub sends
//! the requests ([`ProcessorControl`]).

use crate::error::MessagingError;

mod admin;
mod control;
pub mod dead_letters;
pub mod monitor;
pub mod reset;
pub mod runner;

pub use admin::{DEFAULT_LIST_LIMIT, DeadLetters, RetryAllResult, RetryResult};
pub use control::{MAX_CONTROL_TEXT_BYTES, MAX_LIST_LIMIT, PAUSED_LOCALLY, ProcessorControl};
pub use monitor::ProcessorMonitor;
pub use reset::ResetContext;
pub use runner::ProcessorRunner;

/// How an event handler is registered
/// ([`event_handler_with`](crate::SnodraMessagingBuilder::event_handler_with)): the processor it belongs to
/// (`default` unless named) and whether it runs again when that processor replays a
/// range after a reset.
///
/// ```ignore
/// builder.event_handler_with::<OrderPlaced, _, _>(
///     EventOptions::new().processing_group("mail").disallow_replay(),
///     |e, ctx| async move { send_confirmation(&e).await },
/// )
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EventOptions {
    processor: Option<String>,
    disallow_replay: bool,
}

impl EventOptions {
    /// Processor `default`, replayed.
    pub fn new() -> EventOptions {
        EventOptions::default()
    }

    /// The processing group (a named event processor) the handler belongs to; without one it
    /// runs in `default` ([`event_handler_with`](crate::SnodraMessagingBuilder::event_handler_with)).
    pub fn processing_group(mut self, name: &str) -> EventOptions {
        self.processor = Some(name.to_string());
        self
    }

    /// The handler does not run for a record its processor replays (a handler with an effect
    /// outside the service that must happen once per record); its marker is still written.
    pub fn disallow_replay(mut self) -> EventOptions {
        self.disallow_replay = true;
        self
    }

    pub fn processing_group_name(&self) -> Option<&str> {
        self.processor.as_deref()
    }

    pub fn disallows_replay(&self) -> bool {
        self.disallow_replay
    }
}

/// The unnamed processor's name.
pub const DEFAULT_PROCESSOR: &str = "default";
/// The prefix of every processor's markers in `processed_events`.
pub const PROCESSOR_MARKER_PREFIX: &str = "processor:";

/// Checks a processor processing group: `^[a-z0-9][a-z0-9-]{0,47}$`, and not `default`.
/// The error names the handler (`what`, e.g. "event handler for orders.OrderPlaced").
pub fn validate_processor_name(name: &str, what: &str) -> Result<(), MessagingError> {
    if name == DEFAULT_PROCESSOR {
        return Err(MessagingError::InvalidMessage(format!(
            "{what}: processor name 'default' is the unnamed processor; register the handler without a processing group instead"
        )));
    }
    let bytes = name.as_bytes();
    let head = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    let valid = !bytes.is_empty()
        && bytes.len() <= 48
        && head(bytes[0])
        && bytes[1..].iter().all(|&b| head(b) || b == b'-');
    if valid {
        Ok(())
    } else {
        Err(MessagingError::InvalidMessage(format!(
            "{what}: processor name '{name}' must match ^[a-z0-9][a-z0-9-]{{0,47}}$"
        )))
    }
}

/// The subscription of processor `name`, `default` included: `<prefix>.<name>`, where `prefix` is
/// [`Config::subscription_prefix`](crate::Config::subscription_prefix)
/// (`SNODRA_EVENTS_SUBSCRIPTION_PREFIX`, else the service name, so a deployed service keeps its
/// consumer groups). On Kafka it is the consumer group.
pub fn subscription_name(prefix: &str, name: &str) -> String {
    format!("{prefix}.{name}")
}

/// The prefix of processor `name`'s markers: `processor:<name>:`.
pub fn marker_prefix(name: &str) -> String {
    format!("{PROCESSOR_MARKER_PREFIX}{name}:")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn valid_names() {
        for name in ["orders", "a", "0", "read-model-2", &"a".repeat(48), "9-x-"] {
            assert!(
                validate_processor_name(name, "event handler for t.E").is_ok(),
                "{name}"
            );
        }
    }

    #[test]
    fn invalid_names_are_an_error_naming_the_handler_and_the_rule() {
        for name in [
            "",
            "-orders",
            "Orders",
            "orders_1",
            "orders.x",
            "ørders",
            " orders",
            &"a".repeat(49),
        ] {
            let e = validate_processor_name(name, "event handler for t.OrderPlaced")
                .unwrap_err()
                .to_string();
            assert!(e.contains("event handler for t.OrderPlaced"), "{name}: {e}");
            assert!(e.contains("^[a-z0-9][a-z0-9-]{0,47}$"), "{name}: {e}");
        }
        let e = validate_processor_name("default", "event handler for t.OrderPlaced")
            .unwrap_err()
            .to_string();
        assert!(e.contains("event handler for t.OrderPlaced"), "{e}");
        assert!(e.contains("'default'"), "{e}");
    }

    #[test]
    fn subscription_names_are_the_prefix_and_the_processor_default_included() {
        assert_eq!(
            subscription_name("orders-v2", "default"),
            "orders-v2.default"
        );
        assert_eq!(
            subscription_name("orders-v2", "billing"),
            "orders-v2.billing"
        );
    }

    #[test]
    fn subscription_names_are_todays_consumer_groups_default_included() {
        assert_eq!(
            subscription_name("service-c", "default"),
            "service-c.default"
        );
        assert_eq!(subscription_name("service-c", "orders"), "service-c.orders");
        assert_eq!(marker_prefix("default"), "processor:default:");
        assert_eq!(marker_prefix("orders"), "processor:orders:");
    }
}
