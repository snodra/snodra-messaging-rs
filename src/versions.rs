//! The schema versions a request and an event carry
//! (<https://snodra.damoreira.com/docs/library-authors/contracts/>, Request headers and Event
//! versions).
//!
//! Every request the library sends carries both [`PAYLOAD_VERSION_HEADER`] (the version of the
//! request type) and [`RESPONSE_VERSION_HEADER`] (the version of the response the caller expects),
//! always explicit, also for version 1, in every mode (unary, scatter-gather, streaming,
//! subscription), on the in-process path and in the saga relay. Every event it publishes carries
//! [`PAYLOAD_VERSION_HEADER`]. The two names are reserved: a call that sets either through
//! `SendOptions::headers`, in any letter case, is refused before anything is sent.
//!
//! The response version is decided in one place, [`schema::response_version`], which the contract
//! of a handled type ([`crate::schema`]) uses too: the version of a reply, item or initial type
//! that is a message type (also through `Option`, `Box`, `Arc` and `Rc`), else 1.
//!
//! A version is read by one parser, [`parse_version`], for requests, events and the entries a saga
//! stored: ASCII `[1-9][0-9]*` that fits an unsigned 32-bit integer. An absent header reads as 1
//! ([`header_version`]), a malformed one is not a version.

use std::collections::HashMap;

use crate::error::MessagingError;
use crate::schema::{self, MessageSchema};
use crate::types::MessageType;

/// The version of the request type (and, on an event, of the event type).
pub const PAYLOAD_VERSION_HEADER: &str = "snodra-schema-version";
/// The version of the response the caller of a request expects.
pub const RESPONSE_VERSION_HEADER: &str = "snodra-response-schema-version";

/// The two versions a request carries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RequestVersions {
    /// The version of the request type.
    pub payload: u32,
    /// The version of the response the caller expects.
    pub response: u32,
}

impl Default for RequestVersions {
    /// Version 1 of both: what a message known only by its wire type carries when nothing says
    /// otherwise.
    fn default() -> Self {
        RequestVersions {
            payload: 1,
            response: 1,
        }
    }
}

impl RequestVersions {
    /// The versions of a request of type `M` that expects an answer of type `R`: the reply of a
    /// command or query, the item of a streaming query, the initial type of a subscription.
    ///
    /// # Errors
    /// [`MessagingError::InvalidContract`] naming the type when a version is below 1.
    pub fn of<M: MessageType, R: MessageSchema>() -> Result<RequestVersions, MessagingError> {
        schema::check_version(M::TYPE, M::VERSION)?;
        Ok(RequestVersions {
            payload: M::VERSION,
            response: schema::response_version::<R>()?,
        })
    }

    /// Writes both headers into `headers`, replacing any value there.
    pub fn set(&self, headers: &mut HashMap<String, String>) {
        headers.insert(PAYLOAD_VERSION_HEADER.to_string(), self.payload.to_string());
        headers.insert(
            RESPONSE_VERSION_HEADER.to_string(),
            self.response.to_string(),
        );
    }

    /// The versions a saga recorded with a command, read from the headers of its stored entry:
    /// each header on its own (an entry stored before they were recorded has none and reads as
    /// version 1).
    ///
    /// # Errors
    /// The name of the first header that is present and not a version.
    pub fn recorded(headers: &HashMap<String, String>) -> Result<RequestVersions, &'static str> {
        Ok(RequestVersions {
            payload: header_version(headers.get(PAYLOAD_VERSION_HEADER).map(String::as_str))
                .ok_or(PAYLOAD_VERSION_HEADER)?,
            response: header_version(headers.get(RESPONSE_VERSION_HEADER).map(String::as_str))
                .ok_or(RESPONSE_VERSION_HEADER)?,
        })
    }
}

/// Reads a version: ASCII digits without a sign, a leading zero or white space (`[1-9][0-9]*`)
/// that fit an unsigned 32-bit integer.
pub fn parse_version(value: &str) -> Option<u32> {
    let bytes = value.as_bytes();
    if !matches!(bytes.first(), Some(b'1'..=b'9')) || !bytes.iter().all(u8::is_ascii_digit) {
        return None;
    }
    value.parse().ok()
}

/// The version a header names: 1 when it is absent (`None`), `None` when it is present and not a
/// version.
pub fn header_version(value: Option<&str>) -> Option<u32> {
    match value {
        None => Some(1),
        Some(v) => parse_version(v),
    }
}

/// Whether `name` is one of the two reserved request headers, in any letter case.
pub(crate) fn is_reserved_version_header(name: &str) -> bool {
    name.eq_ignore_ascii_case(PAYLOAD_VERSION_HEADER)
        || name.eq_ignore_ascii_case(RESPONSE_VERSION_HEADER)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_version_is_ascii_digits_without_a_zero_a_sign_or_space_that_fit_32_bits() {
        for good in ["1", "2", "10", "4294967295"] {
            assert!(parse_version(good).is_some(), "{good}");
        }
        for bad in [
            "",
            "0",
            "01",
            "+1",
            "-1",
            " 1",
            "1 ",
            "1.0",
            "1e3",
            "４",
            "4294967296",
            "x",
            "99999999999999999999",
        ] {
            assert_eq!(parse_version(bad), None, "{bad:?}");
        }
        assert_eq!(parse_version("4294967295"), Some(u32::MAX));
    }

    #[test]
    fn an_absent_header_reads_one_and_a_malformed_one_is_not_a_version() {
        assert_eq!(header_version(None), Some(1));
        assert_eq!(header_version(Some("7")), Some(7));
        assert_eq!(header_version(Some("0")), None);
    }

    #[test]
    fn the_recorded_versions_are_read_one_header_at_a_time() {
        let mut headers = HashMap::new();
        assert_eq!(
            RequestVersions::recorded(&headers),
            Ok(RequestVersions::default())
        );
        headers.insert(RESPONSE_VERSION_HEADER.to_string(), "3".to_string());
        assert_eq!(
            RequestVersions::recorded(&headers),
            Ok(RequestVersions {
                payload: 1,
                response: 3
            })
        );
        headers.insert(PAYLOAD_VERSION_HEADER.to_string(), "x".to_string());
        assert_eq!(
            RequestVersions::recorded(&headers),
            Err(PAYLOAD_VERSION_HEADER)
        );
    }

    #[test]
    fn the_reserved_names_are_matched_in_any_letter_case() {
        assert!(is_reserved_version_header("Snodra-Schema-Version"));
        assert!(is_reserved_version_header("SNODRA-RESPONSE-SCHEMA-VERSION"));
        assert!(!is_reserved_version_header("snodra-schema"));
    }
}
