//! The contract rules of a hub with its catalogue on (the reference hub's default), for the
//! in-process fake hub: every type of `command_types`, `query_types` and `shared_query_types` has
//! exactly one `MessageContract` and no contract names another type; its kind and its shared and
//! subscription flags agree with the lists; a schema is a UTF-8 JSON object of at most 64 KiB
//! nested at most 100 levels; an event contract names its type once (all `INVALID_ARGUMENT`); and a
//! contract whose (type, payload version, response version) is live with another schema, declared
//! by any instance of any service (the same instance's earlier registration included), is
//! `FAILED_PRECONDITION`: a changed schema needs a new version. Schemas are compared in their
//! canonical form. A contract is live while a registered stream declares it: a later accepted
//! `Register` of the stream or of the same instance replaces its contracts (one with none strips
//! them) and the end of the stream strips them. A version of 0 reads as 1.
//!
//! `FakeHub::without_catalogue` switches it off, as a hub started with the catalogue off: contracts
//! are neither judged nor kept, so a `Register` with types and no contracts is accepted. It is for
//! tests that script raw `Register`s.

use std::collections::HashMap;

use snodra_messaging::proto::{self, ContractKind};
use snodra_messaging::schema::{canonical, check_limits};
use tonic::Status;

fn version(v: u32) -> u32 {
    v.max(1)
}

/// What one registered stream declares: its contracts and events in canonical form, as declared.
#[derive(Default, Clone)]
struct Live {
    stream: usize,
    instance: String,
    contracts: HashMap<(String, u32, u32), (String, String)>,
    events: HashMap<(String, u32), String>,
    declared: Vec<proto::MessageContract>,
    declared_events: Vec<proto::EventContract>,
}

#[derive(Default)]
pub struct Catalogue {
    off: bool,
    lives: Vec<Live>,
}

fn canonical_schema(label: &str, doc: &[u8]) -> Result<String, Status> {
    let refused = |why: String| Status::invalid_argument(format!("{label}: {why}"));
    let text = check_limits("schema document", doc, "The schema document")
        .map_err(|e| refused(e.to_string()))?;
    canonical(text).map_err(|e| refused(format!("schema document is not valid JSON: {e}")))
}

impl Catalogue {
    pub fn switch_off(&mut self) {
        self.off = true;
        self.lives.clear();
    }

    /// Judges the `Register` `r` of `stream` as a hub with its catalogue on does and, when it is
    /// accepted, makes its contracts live in place of those of the stream's (and the instance's)
    /// earlier `Register`.
    pub fn admit(&mut self, stream: usize, r: &proto::Register) -> Result<(), Status> {
        if self.off {
            return Ok(());
        }
        let mut live = Live {
            stream,
            instance: r.instance_id.clone(),
            ..Live::default()
        };
        for c in &r.contracts {
            let label = format!(
                "{} (payload {}, response {})",
                c.r#type,
                version(c.payload_version),
                version(c.response_version)
            );
            if !matches!(
                ContractKind::try_from(c.kind),
                Ok(ContractKind::Command | ContractKind::Query)
            ) {
                return Err(Status::invalid_argument(format!(
                    "{label} has no kind: a contract is a command or a query"
                )));
            }
            let payload = canonical_schema(&label, &c.payload_schema)?;
            let response = canonical_schema(&label, &c.response_schema)?;
            if live.declared.iter().any(|o| o.r#type == c.r#type) {
                return Err(Status::invalid_argument(format!(
                    "{label} is declared more than once: a type has one contract"
                )));
            }
            live.contracts.insert(
                (
                    c.r#type.clone(),
                    version(c.payload_version),
                    version(c.response_version),
                ),
                (payload, response),
            );
            live.declared.push(c.clone());
        }
        for e in &r.event_contracts {
            if e.r#type.is_empty() {
                return Err(Status::invalid_argument(
                    "event contract has no type: a consumer must name the event type it registers",
                ));
            }
            let label = format!(
                "event {} (payload {})",
                e.r#type,
                version(e.payload_version)
            );
            let schema = canonical_schema(&label, &e.payload_schema)?;
            if live.declared_events.iter().any(|o| o.r#type == e.r#type) {
                return Err(Status::invalid_argument(format!(
                    "{label} is declared more than once: an event type has one contract"
                )));
            }
            live.events
                .insert((e.r#type.clone(), version(e.payload_version)), schema);
            live.declared_events.push(e.clone());
        }
        self.lists_agree(r, &live)?;
        // Judged against everything live, the instance's own earlier declaration included, as the
        // reference hub checks before it removes the instance's old registration: a changed schema
        // at the same version is refused even when the instance registers again alone.
        for (key, (payload, response)) in &live.contracts {
            for other in &self.lives {
                if let Some((p, q)) = other.contracts.get(key)
                    && (p != payload || q != response)
                {
                    return Err(Status::failed_precondition(format!(
                        "{} (payload {}, response {}) already has a live definition with a different schema; a changed schema needs a new version",
                        key.0, key.1, key.2
                    )));
                }
            }
        }
        for (key, schema) in &live.events {
            for other in &self.lives {
                if other.events.get(key).is_some_and(|s| s != schema) {
                    return Err(Status::failed_precondition(format!(
                        "event {} (payload {}) already has a live definition with a different schema; a changed schema needs a new version",
                        key.0, key.1
                    )));
                }
            }
        }
        self.lives
            .retain(|l| l.stream != stream && l.instance != r.instance_id);
        if !live.contracts.is_empty() || !live.events.is_empty() {
            self.lives.push(live);
        }
        Ok(())
    }

    /// The contracts of `r` against its lists: exactly one contract per listed type, none for
    /// another type, and the kind, shared and subscription flags of each as its lists say.
    fn lists_agree(&self, r: &proto::Register, live: &Live) -> Result<(), Status> {
        // A subscription type is a query type: in `query_types` or `shared_query_types`.
        if let Some(t) = r
            .subscription_query_types
            .iter()
            .find(|t| !r.query_types.contains(t) && !r.shared_query_types.contains(t))
        {
            return Err(Status::invalid_argument(format!(
                "type {t} listed as a subscription type but not as a query type"
            )));
        }
        let listed = |t: &str| {
            r.command_types
                .iter()
                .chain(&r.query_types)
                .chain(&r.shared_query_types)
                .any(|l| l == t)
        };
        for c in &live.declared {
            let label = format!(
                "{} (payload {}, response {})",
                c.r#type,
                version(c.payload_version),
                version(c.response_version)
            );
            if !listed(&c.r#type) {
                return Err(Status::invalid_argument(format!(
                    "{label} names a type that is not declared as a command or query"
                )));
            }
            let command = r.command_types.contains(&c.r#type);
            let is_command = ContractKind::try_from(c.kind) == Ok(ContractKind::Command);
            if is_command != command
                || c.shared != r.shared_query_types.contains(&c.r#type)
                || c.subscription != r.subscription_query_types.contains(&c.r#type)
            {
                return Err(Status::invalid_argument(format!(
                    "{label} disagrees with its declared kind, shared or subscription flag"
                )));
            }
        }
        for t in r
            .command_types
            .iter()
            .chain(&r.query_types)
            .chain(&r.shared_query_types)
        {
            if !live.declared.iter().any(|c| &c.r#type == t) {
                return Err(Status::invalid_argument(format!(
                    "type {t} is declared without a contract; this hub's catalogue requires one contract per handled type"
                )));
            }
        }
        Ok(())
    }

    /// The contracts of `stream` stop being live: the stream ended.
    pub fn strip(&mut self, stream: usize) {
        self.lives.retain(|l| l.stream != stream);
    }

    /// Every live command and query contract as declared, sorted by type, then versions; one entry
    /// per (type, versions), the first declaration of it.
    pub fn contracts(&self) -> Vec<proto::MessageContract> {
        let mut seen = std::collections::HashSet::new();
        let mut out: Vec<proto::MessageContract> = self
            .lives
            .iter()
            .flat_map(|l| l.declared.iter())
            .filter(|c| {
                seen.insert((
                    c.r#type.clone(),
                    version(c.payload_version),
                    version(c.response_version),
                ))
            })
            .cloned()
            .collect();
        out.sort_by(|a, b| {
            (
                &a.r#type,
                version(a.payload_version),
                version(a.response_version),
            )
                .cmp(&(
                    &b.r#type,
                    version(b.payload_version),
                    version(b.response_version),
                ))
        });
        out
    }

    /// Every live event contract as declared, sorted by type, then payload version.
    pub fn event_contracts(&self) -> Vec<proto::EventContract> {
        let mut seen = std::collections::HashSet::new();
        let mut out: Vec<proto::EventContract> = self
            .lives
            .iter()
            .flat_map(|l| l.declared_events.iter())
            .filter(|e| seen.insert((e.r#type.clone(), version(e.payload_version))))
            .cloned()
            .collect();
        out.sort_by(|a, b| {
            (&a.r#type, version(a.payload_version)).cmp(&(&b.r#type, version(b.payload_version)))
        });
        out
    }
}
