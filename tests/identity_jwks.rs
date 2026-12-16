mod support;

use snodra_messaging::MessagingError;
use snodra_messaging::identity::{IdentityResolver, JwksVerifier};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

async fn server_with(expected_calls: Option<u64>) -> MockServer {
    let server = MockServer::start().await;
    let mut mock = Mock::given(method("GET"))
        .and(path("/certs"))
        .respond_with(ResponseTemplate::new(200).set_body_string(support::JWKS_JSON));
    if let Some(n) = expected_calls {
        mock = mock.expect(n);
    }
    mock.mount(&server).await;
    server
}

fn resolver(server: &MockServer) -> IdentityResolver {
    IdentityResolver::new(Some(JwksVerifier::new(
        format!("{}/certs", server.uri()),
        support::ISSUER.to_string(),
    )))
}

#[tokio::test]
async fn valid_token_is_verified_identity() {
    let server = server_with(None).await;
    let token = support::token(
        "u-1",
        &["snodra-user"],
        support::ISSUER,
        support::now() + 300,
    );
    let id = resolver(&server)
        .resolve(Some(&format!("Bearer {token}")))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(id.user_id.as_deref(), Some("u-1"));
    assert_eq!(id.roles, vec!["snodra-user"]);
    assert!(id.verified);
}

#[tokio::test]
async fn roles_empty_when_the_claim_is_missing_in_a_verified_token() {
    let server = server_with(None).await;
    let token = support::token_without_roles("u-2");
    let id = resolver(&server)
        .resolve(Some(&format!("Bearer {token}")))
        .await
        .unwrap()
        .unwrap();
    assert!(id.roles.is_empty());
    assert!(id.verified);
}

#[tokio::test]
async fn expired_token_is_unauthenticated() {
    let server = server_with(None).await;
    let token = support::token("u-1", &[], support::ISSUER, support::now() - 120);
    assert!(matches!(
        resolver(&server)
            .resolve(Some(&format!("Bearer {token}")))
            .await,
        Err(MessagingError::Unauthenticated(_))
    ));
}

#[tokio::test]
async fn wrong_issuer_is_unauthenticated() {
    let server = server_with(None).await;
    let token = support::token(
        "u-1",
        &[],
        "https://other.test/realms/snodra",
        support::now() + 300,
    );
    assert!(matches!(
        resolver(&server)
            .resolve(Some(&format!("Bearer {token}")))
            .await,
        Err(MessagingError::Unauthenticated(_))
    ));
}

#[tokio::test]
async fn token_signed_by_other_key_is_unauthenticated() {
    let server = server_with(None).await;
    let token = support::sign(
        support::OTHER_KEY_PEM,
        Some("k1"),
        "u-1",
        &[],
        support::ISSUER,
        support::now() + 300,
    );
    assert!(matches!(
        resolver(&server)
            .resolve(Some(&format!("Bearer {token}")))
            .await,
        Err(MessagingError::Unauthenticated(_))
    ));
}

#[tokio::test]
async fn unknown_kid_refreshes_once_then_fails() {
    // First call primes the cache (valid token), the unknown kid forces exactly one refresh, then fails.
    let server = server_with(Some(2)).await;
    let r = resolver(&server);
    let good = support::token("u-1", &[], support::ISSUER, support::now() + 300);
    r.resolve(Some(&format!("Bearer {good}"))).await.unwrap();
    let unknown = support::sign(
        support::TEST_KEY_PEM,
        Some("k-unknown"),
        "u-1",
        &[],
        support::ISSUER,
        support::now() + 300,
    );
    assert!(matches!(
        r.resolve(Some(&format!("Bearer {unknown}"))).await,
        Err(MessagingError::Unauthenticated(_))
    ));
    // A second unknown kid within the refresh window must not hit the server again (expect(2) verifies on drop).
    assert!(matches!(
        r.resolve(Some(&format!("Bearer {unknown}"))).await,
        Err(MessagingError::Unauthenticated(_))
    ));
}

#[tokio::test]
async fn token_with_audience_is_verified() {
    // Some providers' access tokens carry `aud` ("account", client ids); it is not validated.
    let server = server_with(None).await;
    let token = support::token_with_audience("u-3", &["snodra-user"], &["account", "service-a"]);
    let id = resolver(&server)
        .resolve(Some(&format!("Bearer {token}")))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(id.user_id.as_deref(), Some("u-3"));
    assert!(id.verified);
}

#[tokio::test]
async fn jwks_unavailable_is_unauthenticated_not_handler_error() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/certs"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&server)
        .await;
    let token = support::token("u-1", &[], support::ISSUER, support::now() + 300);
    let err = resolver(&server)
        .resolve(Some(&format!("Bearer {token}")))
        .await
        .unwrap_err();
    assert!(
        matches!(err, MessagingError::Unauthenticated(ref m) if !m.contains("http")),
        "{err:?}"
    );
}

/// C2: a JWKS fetch follows no redirect: the keys a redirect points at are never fetched.
#[tokio::test]
async fn a_jwks_redirect_is_not_followed() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/certs"))
        .respond_with(
            ResponseTemplate::new(302).insert_header("location", format!("{}/moved", server.uri())),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/moved"))
        .respond_with(ResponseTemplate::new(200).set_body_string(support::JWKS_JSON))
        .expect(0)
        .mount(&server)
        .await;
    let token = support::token("u-1", &[], support::ISSUER, support::now() + 300);
    let err = resolver(&server)
        .resolve(Some(&format!("Bearer {token}")))
        .await
        .unwrap_err();
    assert!(matches!(err, MessagingError::Unauthenticated(_)), "{err:?}");
}

/// C2: a first load that failed is tried again on the reconnect backoff (500 ms doubling up to
/// 5 s): a token sooner fails without a fetch; one after the wait fetches and is verified.
#[tokio::test]
async fn a_failed_first_load_is_tried_again_after_the_backoff() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/certs"))
        .respond_with(ResponseTemplate::new(500))
        .up_to_n_times(1)
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/certs"))
        .respond_with(ResponseTemplate::new(200).set_body_string(support::JWKS_JSON))
        .expect(1)
        .mount(&server)
        .await;
    let resolver = resolver(&server);
    let token = support::token("u-1", &[], support::ISSUER, support::now() + 300);
    let bearer = format!("Bearer {token}");
    assert!(
        resolver.resolve(Some(&bearer)).await.is_err(),
        "the first load fails"
    );
    assert!(
        resolver.resolve(Some(&bearer)).await.is_err(),
        "within the backoff: no fetch, still refused"
    );
    tokio::time::sleep(std::time::Duration::from_millis(600)).await;
    let id = resolver.resolve(Some(&bearer)).await.unwrap().unwrap();
    assert!(id.verified);
}
