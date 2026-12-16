//! The telemetry of a handled hub request: one server span, scope `snodra`, named after the
//! message type, a child of the request's valid `traceparent` (a root span without one); what the
//! handler sends carries that span's context as its `traceparent`.

use std::collections::HashMap;
use std::sync::Arc;

use opentelemetry::trace::{SpanKind, Status, TracerProvider as _};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
use serde::{Deserialize, Serialize};
use snodra_messaging::hub::{Dispatcher, HandlerRegistry};
use snodra_messaging::identity::IdentityResolver;
use snodra_messaging::proto::{Request, RequestKind, reply};
use snodra_messaging::{Command, MessageContext, MessageSchema, MessagingError, message_type};

#[derive(Serialize, Deserialize, MessageSchema)]
struct Place {}
#[derive(Serialize, Deserialize, MessageSchema)]
struct Seen {
    traceparent: Option<String>,
}
message_type!(Place, "orders.PlaceOrder");
impl Command for Place {
    type Reply = Seen;
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct Fail {}
message_type!(Fail, "orders.Fail");
impl Command for Fail {
    type Reply = ();
}

const PARENT: &str = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

fn dispatcher(provider: &SdkTracerProvider) -> Dispatcher {
    let mut registry = HandlerRegistry::new();
    registry.command_handler::<Place, _, _>(|_, _| async move {
        Ok(Seen {
            traceparent: MessageContext::current()
                .and_then(|c| c.traceparent().map(str::to_string)),
        })
    });
    registry.command_handler::<Fail, _, _>(|_, _| async move {
        Err(MessagingError::handler_failed("no stock"))
    });
    Dispatcher::new(Arc::new(registry), Arc::new(IdentityResolver::new(None)), 4)
        .with_tracer(provider.tracer("snodra"))
}

fn request(type_name: &str, traceparent: Option<&str>) -> Request {
    Request {
        id: "req-1".into(),
        kind: RequestKind::Command as i32,
        r#type: type_name.into(),
        payload: b"{}".to_vec(),
        headers: traceparent
            .map(|tp| HashMap::from([("traceparent".to_string(), tp.to_string())]))
            .unwrap_or_default(),
        ..Request::default()
    }
}

fn provider() -> (SdkTracerProvider, InMemorySpanExporter) {
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    (provider, exporter)
}

fn seen(reply: &snodra_messaging::proto::Reply) -> Option<String> {
    match &reply.result {
        Some(reply::Result::Payload(p)) => serde_json::from_slice::<Seen>(p).unwrap().traceparent,
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn one_server_span_per_request_child_of_its_traceparent_and_sends_carry_it() {
    let (provider, exporter) = provider();
    let reply = dispatcher(&provider)
        .handle(request("orders.PlaceOrder", Some(PARENT)))
        .await;
    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 1, "{spans:#?}");
    let span = &spans[0];
    assert_eq!(span.name, "orders.PlaceOrder");
    assert_eq!(span.span_kind, SpanKind::Server);
    assert_eq!(span.instrumentation_scope.name(), "snodra");
    assert_eq!(
        format!("{:032x}", span.span_context.trace_id()),
        "0af7651916cd43dd8448eb211c80319c"
    );
    assert_eq!(format!("{:016x}", span.parent_span_id), "b7ad6b7169203331");
    assert_eq!(
        seen(&reply).as_deref(),
        Some(
            format!(
                "00-0af7651916cd43dd8448eb211c80319c-{:016x}-01",
                span.span_context.span_id()
            )
            .as_str()
        ),
        "what the handler sends carries the span's context"
    );
}

#[tokio::test]
async fn a_request_without_a_valid_traceparent_is_a_root_span() {
    let (provider, exporter) = provider();
    dispatcher(&provider)
        .handle(request("orders.PlaceOrder", Some("00-zz-yy-01")))
        .await;
    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 1);
    assert_eq!(
        spans[0].parent_span_id,
        opentelemetry::trace::SpanId::INVALID
    );
}

#[tokio::test]
async fn a_failed_request_marks_its_span_as_an_error() {
    let (provider, exporter) = provider();
    dispatcher(&provider)
        .handle(request("orders.Fail", None))
        .await;
    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 1);
    assert!(
        matches!(&spans[0].status, Status::Error { description } if description.contains("no stock")),
        "{:?}",
        spans[0].status
    );
}
