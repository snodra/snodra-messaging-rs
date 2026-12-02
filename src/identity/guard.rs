//! Opt-in authorization for a handler: an anonymous caller is refused before the payload is
//! decoded, the handler's rule is applied once it is.

use std::any::{Any, TypeId};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use super::Identity;
use crate::context::MessageContext;
use crate::error::MessagingError;
use crate::types::MessageType;

type Predicate = dyn Fn(&Identity, &MessageContext) -> bool + Send + Sync;
type MessagePredicate = dyn Fn(&Identity, &MessageContext, &dyn Any) -> bool + Send + Sync;

#[derive(Clone)]
enum Rule {
    /// Reads the caller and the context.
    Caller(Arc<Predicate>),
    /// Reads the decoded message too ([`Guard::message`]).
    Message {
        type_id: TypeId,
        type_name: &'static str,
        rule: Arc<MessagePredicate>,
    },
}

/// Opt-in authorization of a command or query: an anonymous caller is rejected
/// with `UNAUTHENTICATED` before the payload is decoded (so it cannot probe payload shapes), a
/// caller the rule refuses with `PERMISSION_DENIED` once the payload is decoded (a payload
/// that does not decode is `INVALID_REQUEST` for any authenticated caller); the handler does not
/// run. A rule that panics refuses the caller too.
#[derive(Clone)]
pub struct Guard(Rule);

impl Guard {
    /// `isAuthenticated()`.
    pub fn authenticated() -> Guard {
        Guard::custom(|_, _| true)
    }

    /// `hasRole('role')`.
    pub fn role(role: &str) -> Guard {
        let role = role.to_string();
        Guard::custom(move |id, _| id.has_role(&role))
    }

    /// `hasAnyRole(...)`.
    pub fn any_role<I, S>(roles: I) -> Guard
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let roles: Vec<String> = roles.into_iter().map(Into::into).collect();
        Guard::custom(move |id, _| roles.iter().any(|r| id.has_role(r)))
    }

    pub fn custom(f: impl Fn(&Identity, &MessageContext) -> bool + Send + Sync + 'static) -> Guard {
        Guard(Rule::Caller(Arc::new(f)))
    }

    /// A rule that reads the decoded message as well as the caller, e.g. only the owner of an
    /// order may cancel it: `Guard::message::<CancelOrder>(|id, _, cmd| id.user_id.as_deref() ==
    /// Some(cmd.owner.as_str()))`. It guards `M` only: registered for another type
    /// (`requires::<Other>`) the registration panics.
    pub fn message<M: MessageType + Send + Sync + 'static>(
        rule: impl Fn(&Identity, &MessageContext, &M) -> bool + Send + Sync + 'static,
    ) -> Guard {
        Guard(Rule::Message {
            type_id: TypeId::of::<M>(),
            type_name: M::TYPE,
            rule: Arc::new(move |id, ctx, message| {
                message
                    .downcast_ref::<M>()
                    .is_some_and(|message| rule(id, ctx, message))
            }),
        })
    }

    /// The type a [`message`](Self::message) guard reads (its Rust type and wire name); `None`
    /// for a rule on the caller only.
    pub(crate) fn message_type(&self) -> Option<(TypeId, &'static str)> {
        match &self.0 {
            Rule::Caller(_) => None,
            Rule::Message {
                type_id, type_name, ..
            } => Some((*type_id, type_name)),
        }
    }

    /// The part of [`check`](Self::check) applied before the payload is decoded: an anonymous
    /// caller is `UNAUTHENTICATED`.
    pub(crate) fn check_caller(identity: Option<&Identity>) -> Result<(), MessagingError> {
        match identity {
            None => Err(MessagingError::Unauthenticated(
                "handler requires authentication".into(),
            )),
            Some(_) => Ok(()),
        }
    }

    /// The guard without the message: a [`message`](Self::message) guard refuses every caller
    /// here (it has nothing to read); see [`check_message`](Self::check_message).
    pub fn check(
        &self,
        identity: Option<&Identity>,
        ctx: &MessageContext,
    ) -> Result<(), MessagingError> {
        self.check_any(identity, ctx, None)
    }

    /// The guard with the decoded message, as the library applies it before a handler runs.
    pub fn check_message<M: Any>(
        &self,
        identity: Option<&Identity>,
        ctx: &MessageContext,
        message: &M,
    ) -> Result<(), MessagingError> {
        self.check_any(identity, ctx, Some(message))
    }

    pub(crate) fn check_any(
        &self,
        identity: Option<&Identity>,
        ctx: &MessageContext,
        message: Option<&dyn Any>,
    ) -> Result<(), MessagingError> {
        let Some(id) = identity else {
            return Self::check_caller(None);
        };
        let granted = catch_unwind(AssertUnwindSafe(|| match (&self.0, message) {
            (Rule::Caller(rule), _) => rule(id, ctx),
            (Rule::Message { rule, .. }, Some(message)) => rule(id, ctx, message),
            (Rule::Message { .. }, None) => false,
        }));
        match granted {
            Ok(true) => Ok(()),
            Ok(false) => Err(MessagingError::AccessDenied("access denied".into())),
            Err(_) => Err(MessagingError::AccessDenied(
                "access denied (the rule panicked)".into(),
            )),
        }
    }
}

impl std::fmt::Debug for Guard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.0 {
            Rule::Caller(_) => f.write_str("Guard"),
            Rule::Message { type_name, .. } => write!(f, "Guard(message {type_name})"),
        }
    }
}
