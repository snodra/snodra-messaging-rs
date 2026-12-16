//! RS256 verification against the issuer's JWKS, fetched as every official library fetches it
//! (protocol.md, The JWKS that verifies forwarded tokens): one fetch is bounded at 5 s and follows
//! no redirect; the keys are kept once loaded, and a token whose `kid` they do not hold fetches
//! again at most once per 30 s; a first load that failed is tried again on the reconnect backoff
//! (500 ms doubling up to 5 s), every token failing verification until a load succeeds.

use std::sync::Arc;
use std::time::{Duration, Instant};

use jsonwebtoken::jwk::JwkSet;
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode, decode_header};
use serde_json::{Map, Value};
use tokio::sync::RwLock;

use crate::error::MessagingError;

const MIN_REFRESH_INTERVAL: Duration = Duration::from_secs(30);
const FETCH_TIMEOUT: Duration = Duration::from_secs(5);
const RETRY_MIN: Duration = Duration::from_millis(500);
const RETRY_MAX: Duration = Duration::from_secs(5);

#[derive(Debug)]
struct Cache {
    fetched_at: Option<Instant>,
    /// When an unknown `kid` last forced a refetch; those refetches are throttled, the initial load is not.
    last_forced_refresh: Option<Instant>,
    /// When the last first load was tried, and how many failed in a row.
    last_load: Option<Instant>,
    failures: u32,
    keys: JwkSet,
}

impl Cache {
    /// The wait after `failures` first loads failed in a row: [`RETRY_MIN`] doubling up to
    /// [`RETRY_MAX`].
    fn backoff(&self) -> Duration {
        let mut wait = RETRY_MIN;
        for _ in 1..self.failures {
            wait = (wait * 2).min(RETRY_MAX);
        }
        wait.min(RETRY_MAX)
    }
}

/// Verifies forwarded tokens: signature against the JWKS, `exp`, and `iss`.
#[derive(Clone, Debug)]
pub struct JwksVerifier {
    jwks_url: String,
    issuer: String,
    http: reqwest::Client,
    cache: Arc<RwLock<Cache>>,
}

impl JwksVerifier {
    pub fn new(jwks_url: String, issuer: String) -> JwksVerifier {
        JwksVerifier {
            jwks_url,
            issuer,
            http: reqwest::Client::builder()
                .timeout(FETCH_TIMEOUT)
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap_or_default(),
            cache: Arc::new(RwLock::new(Cache {
                fetched_at: None,
                last_forced_refresh: None,
                last_load: None,
                failures: 0,
                keys: JwkSet { keys: vec![] },
            })),
        }
    }

    /// Verified claims, or `Unauthenticated` with a short reason (never the token).
    pub async fn verify(&self, token: &str) -> Result<Map<String, Value>, MessagingError> {
        let header = decode_header(token).map_err(|_| unauthenticated("unreadable token"))?;
        if header.alg != Algorithm::RS256 {
            return Err(unauthenticated("unsupported token algorithm"));
        }
        let kid = header
            .kid
            .ok_or_else(|| unauthenticated("token has no kid"))?;
        let key = match self.key_for(&kid).await? {
            Some(key) => key,
            None => {
                self.refresh(true).await?;
                self.key_for(&kid)
                    .await?
                    .ok_or_else(|| unauthenticated("unknown signing key"))?
            }
        };
        let mut validation = Validation::new(Algorithm::RS256);
        validation.set_issuer(&[&self.issuer]);
        validation.validate_exp = true;
        validation.validate_nbf = true;
        // Some providers' tokens carry `aud` ("account", client ids); it is not validated.
        validation.validate_aud = false;
        validation.set_required_spec_claims(&["exp", "iss"]);
        let data = decode::<Map<String, Value>>(token, &key, &validation).map_err(|e| {
            tracing::debug!(error = %e, "forwarded token rejected");
            unauthenticated("invalid token")
        })?;
        Ok(data.claims)
    }

    async fn key_for(&self, kid: &str) -> Result<Option<DecodingKey>, MessagingError> {
        if self.cache.read().await.fetched_at.is_none() {
            self.refresh(false).await?;
        }
        let cache = self.cache.read().await;
        match cache.keys.find(kid) {
            Some(jwk) => Ok(Some(
                DecodingKey::from_jwk(jwk).map_err(|_| unauthenticated("unusable signing key"))?,
            )),
            None => Ok(None),
        }
    }

    /// Fetches the JWKS outside the lock. A `throttled` refresh (unknown kid) runs at most once per
    /// 30 s; a first load waits out the backoff after a failure; a fetch failure (a redirect
    /// included) is `Unauthenticated` for the caller (the detail is logged, never sent).
    async fn refresh(&self, throttled: bool) -> Result<(), MessagingError> {
        {
            let mut cache = self.cache.write().await;
            if throttled {
                if cache
                    .last_forced_refresh
                    .is_some_and(|t| t.elapsed() < MIN_REFRESH_INTERVAL)
                {
                    return Ok(());
                }
                cache.last_forced_refresh = Some(Instant::now());
            } else if cache.fetched_at.is_some() {
                return Ok(()); // another task loaded the keys while we waited for the lock
            } else {
                if cache.failures > 0
                    && cache
                        .last_load
                        .is_some_and(|t| t.elapsed() < cache.backoff())
                {
                    return Err(unauthenticated("signing keys unavailable"));
                }
                cache.last_load = Some(Instant::now());
            }
        }
        let fetched = self
            .http
            .get(&self.jwks_url)
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(|e| e.to_string())
            .and_then(|response| {
                if response.status().is_redirection() {
                    Err(format!(
                        "HTTP {} (a redirect is not followed)",
                        response.status()
                    ))
                } else {
                    Ok(response)
                }
            });
        let keys: Result<JwkSet, String> = match fetched {
            Ok(response) => response.json().await.map_err(|e| e.to_string()),
            Err(e) => Err(e),
        };
        let mut cache = self.cache.write().await;
        match keys {
            Ok(keys) => {
                cache.keys = keys;
                cache.fetched_at = Some(Instant::now());
                cache.failures = 0;
                Ok(())
            }
            Err(e) if cache.fetched_at.is_some() => {
                tracing::warn!(jwks = %self.jwks_url, "the JWKS could not be refreshed: keeping the keys loaded before ({e})");
                Ok(())
            }
            Err(e) => {
                cache.failures += 1;
                tracing::warn!(jwks = %self.jwks_url, "the JWKS could not be fetched: forwarded tokens are refused, trying again in {} ({e})", crate::time::duration_text(cache.backoff()));
                Err(unauthenticated("signing keys unavailable"))
            }
        }
    }
}

fn unauthenticated(reason: &str) -> MessagingError {
    MessagingError::Unauthenticated(reason.to_string())
}
