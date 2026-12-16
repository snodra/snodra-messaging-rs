//! The telemetry of a handled hub request, through the OpenTelemetry trace API: one server span
//! named after the message type (`orders.PlaceOrder`), under the instrumentation scope
//! [`SCOPE`], a child of the request's valid `traceparent` (a root span without one). While the
//! handler runs the span is the current OpenTelemetry context, and the handled message's
//! `traceparent` is the span's, so the requests and events the handler sends carry it. The
//! application installs the tracer provider; with none (the API's no-op tracer) no span is
//! recorded and the incoming `traceparent` is forwarded unchanged.

use std::collections::HashMap;
use std::sync::Arc;

use opentelemetry::global::BoxedTracer;
use opentelemetry::trace::{
    Span as _, SpanContext, SpanId, SpanKind, Status, TraceContextExt, TraceFlags, TraceId,
    TraceState, Tracer,
};
use opentelemetry::{Context, global};

use crate::context::{hub_headers, valid_traceparent};

/// The instrumentation scope of the library's tracer and meter.
pub const SCOPE: &str = "snodra";

/// What starts the request spans.
#[derive(Clone)]
pub(crate) struct RequestSpans {
    tracer: Arc<BoxedTracer>,
}

impl std::fmt::Debug for RequestSpans {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RequestSpans")
    }
}

impl RequestSpans {
    /// On the global tracer provider as it is now, scope [`SCOPE`].
    pub(crate) fn global() -> RequestSpans {
        RequestSpans {
            tracer: Arc::new(global::tracer(SCOPE)),
        }
    }

    pub(crate) fn of<T>(tracer: T) -> RequestSpans
    where
        T: Tracer + Send + Sync + 'static,
        T::Span: Send + Sync + 'static,
    {
        RequestSpans {
            tracer: Arc::new(BoxedTracer::new(Box::new(tracer))),
        }
    }

    /// Starts the span of a request of `type_name`; `headers`' `traceparent` becomes the span's
    /// (left as it is when no span is recorded).
    pub(crate) fn start(
        &self,
        type_name: &str,
        headers: &mut HashMap<String, String>,
    ) -> RequestSpan {
        let parent = headers
            .get(hub_headers::TRACEPARENT)
            .and_then(|tp| valid_traceparent(tp))
            .and_then(remote);
        let parent_cx = match &parent {
            Some(sc) => Context::new().with_remote_span_context(sc.clone()),
            None => Context::new(),
        };
        let span = self
            .tracer
            .span_builder(type_name.to_string())
            .with_kind(SpanKind::Server)
            .start_with_context(&*self.tracer, &parent_cx);
        let own = span.span_context().clone();
        let recorded =
            own.is_valid() && parent.as_ref().is_none_or(|p| p.span_id() != own.span_id());
        if recorded {
            headers.insert(
                hub_headers::TRACEPARENT.to_string(),
                format!(
                    "00-{:032x}-{:016x}-{:02x}",
                    own.trace_id(),
                    own.span_id(),
                    own.trace_flags().to_u8()
                ),
            );
        }
        RequestSpan {
            cx: parent_cx.with_span(span),
        }
    }
}

/// The span of one handled request, ended when dropped.
pub(crate) struct RequestSpan {
    cx: Context,
}

impl RequestSpan {
    /// The context in which the handler runs (the span current).
    pub(crate) fn context(&self) -> Context {
        self.cx.clone()
    }

    /// Marks the span as failed with the `Error.message` the caller gets.
    pub(crate) fn failed(&self, message: &str) {
        self.cx
            .span()
            .set_status(Status::error(message.to_string()));
    }
}

impl Drop for RequestSpan {
    fn drop(&mut self) {
        self.cx.span().end();
    }
}

/// A valid `traceparent` as a remote span context.
fn remote(traceparent: &str) -> Option<SpanContext> {
    let mut parts = traceparent.split('-').skip(1);
    let trace = TraceId::from_hex(parts.next()?).ok()?;
    let span = SpanId::from_hex(parts.next()?).ok()?;
    let flags = u8::from_str_radix(parts.next()?, 16).ok()?;
    Some(SpanContext::new(
        trace,
        span,
        TraceFlags::new(flags),
        true,
        TraceState::default(),
    ))
}
