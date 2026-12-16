//! JSON on the wire: UTF-8 `serde_json` documents, timestamps as RFC 3339 (what Jackson writes).

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::error::MessagingError;
use crate::schema::{self, MessageSchema};

/// `value` as JSON. A NaN or an infinite number is an encoding failure (nothing is sent), never
/// the `null` serde_json writes for it (messages.md, Decoding a field).
pub fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>, MessagingError> {
    value
        .serialize(finite::Check)
        .map_err(|e| MessagingError::InvalidMessage(e.0))?;
    Ok(serde_json::to_vec(value)?)
}

/// `bytes` as a `T`, by the case table of messages.md (Decoding a field). Nothing is coerced; an
/// integer field also takes a whole number written with a fraction or an exponent (`1.0`, `1e2`),
/// read exactly (never through a float). What `T`'s schema says is checked too: a set (an array
/// with `uniqueItems`) refuses a repeated item, and a timestamp (`date-time`) refuses more than 9
/// fraction digits or a space for its `T`. Anything refused is a decoding failure.
pub fn decode<T: DeserializeOwned + MessageSchema>(bytes: &[u8]) -> Result<T, MessagingError> {
    let (value, read) = match serde_json::from_slice(bytes) {
        Ok(value) => (value, None),
        Err(error) => {
            // Again with every whole number written as an integer, when there is one to rewrite.
            let Some(rewritten) = whole_numbers_as_integers(bytes) else {
                return Err(error.into());
            };
            match serde_json::from_slice(&rewritten) {
                Ok(value) => (value, Some(rewritten)),
                Err(_) => return Err(error.into()),
            }
        }
    };
    if let Some(schema) = schema::decode_checks::<T>() {
        let json: serde_json::Value = serde_json::from_slice(read.as_deref().unwrap_or(bytes))?;
        if let Err(reason) = check(&schema, &json, &mut String::new()) {
            return Err(<serde_json::Error as serde::de::Error>::custom(reason).into());
        }
    }
    Ok(value)
}

/// What `T`'s schema asks of `value` beyond serde: the items of a `uniqueItems` array distinct,
/// a `date-time` string with at most 9 fraction digits and a `T` between the date and the time.
fn check(
    schema: &serde_json::Value,
    value: &serde_json::Value,
    path: &mut String,
) -> Result<(), String> {
    use serde_json::Value;
    let Value::Object(s) = schema else {
        return Ok(());
    };
    if value.is_null() {
        return Ok(());
    }
    if let Some(Value::Array(branches)) = s.get("anyOf") {
        for branch in branches {
            if branch.get("type").and_then(Value::as_str) != Some("null") {
                check(branch, value, path)?;
            }
        }
        return Ok(());
    }
    match value {
        Value::Array(items) => {
            if s.get("uniqueItems") == Some(&Value::Bool(true)) {
                for (i, item) in items.iter().enumerate() {
                    if items[..i].iter().any(|other| same(other, item)) {
                        return Err(format!(
                            "{} has the item {item} twice, which a set refuses",
                            at(path)
                        ));
                    }
                }
            }
            if let Some(item) = s.get("items") {
                for (i, v) in items.iter().enumerate() {
                    let len = path.len();
                    path.push_str(&format!("[{i}]"));
                    check(item, v, path)?;
                    path.truncate(len);
                }
            }
        }
        Value::Object(fields) => {
            let props = s.get("properties").and_then(Value::as_object);
            let extra = s.get("additionalProperties");
            for (name, v) in fields {
                let Some(field) = props.and_then(|p| p.get(name)).or(extra) else {
                    continue;
                };
                let len = path.len();
                if !path.is_empty() {
                    path.push('.');
                }
                path.push_str(name);
                check(field, v, path)?;
                path.truncate(len);
            }
        }
        Value::String(text) if s.get("format").and_then(Value::as_str) == Some("date-time") => {
            timestamp(text).map_err(|reason| format!("{} {reason}", at(path)))?;
        }
        _ => {}
    }
    Ok(())
}

fn at(path: &str) -> String {
    if path.is_empty() {
        "the value".to_string()
    } else {
        format!("the field {path}")
    }
}

/// Two items equal as JSON values, a number by its value (`1` and `1.0` are one item).
fn same(a: &serde_json::Value, b: &serde_json::Value) -> bool {
    use serde_json::Value;
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => {
            match (x.as_i64(), y.as_i64(), x.as_u64(), y.as_u64()) {
                (Some(x), Some(y), _, _) => x == y,
                (_, _, Some(x), Some(y)) => x == y,
                _ => x.as_f64() == y.as_f64(),
            }
        }
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(a, b)| same(a, b))
        }
        (Value::Object(x), Value::Object(y)) => {
            x.len() == y.len() && x.iter().all(|(k, v)| y.get(k).is_some_and(|w| same(v, w)))
        }
        _ => a == b,
    }
}

/// A timestamp's text beyond what chrono checks: a `T` between the date and the time (chrono also
/// takes a space) and at most 9 fraction digits (chrono drops the rest).
fn timestamp(text: &str) -> Result<(), String> {
    if text.as_bytes().get(10).is_some_and(|b| *b == b' ') {
        return Err(format!(
            "{text:?} is not an RFC 3339 timestamp: a space separates the date and the time"
        ));
    }
    if let Some(dot) = text.find('.') {
        let digits = text[dot + 1..]
            .bytes()
            .take_while(u8::is_ascii_digit)
            .count();
        if digits > 9 {
            return Err(format!(
                "{text:?} has {digits} fraction digits: a timestamp has at most 9"
            ));
        }
    }
    Ok(())
}

/// `bytes` with every JSON number that has a fraction or an exponent and is a whole number
/// rewritten as that integer, exactly (`1e2` is `100`, `9007199254740993.0` is
/// `9007199254740993`); `None` when there is none. A whole number of more than 40 digits is left
/// as it is (no integer type holds it).
fn whole_numbers_as_integers(bytes: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(bytes.len());
    let mut changed = false;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'"' {
            // A string, copied as it is.
            let start = i;
            i += 1;
            while i < bytes.len() && bytes[i] != b'"' {
                i += if bytes[i] == b'\\' { 2 } else { 1 };
            }
            i = (i + 1).min(bytes.len());
            out.extend_from_slice(&bytes[start..i]);
        } else if b == b'-' || b.is_ascii_digit() {
            let start = i;
            while i < bytes.len()
                && matches!(bytes[i], b'0'..=b'9' | b'-' | b'+' | b'.' | b'e' | b'E')
            {
                i += 1;
            }
            let token = &bytes[start..i];
            match std::str::from_utf8(token).ok().and_then(whole) {
                Some(integer) => {
                    out.extend_from_slice(integer.as_bytes());
                    changed = true;
                }
                None => out.extend_from_slice(token),
            }
        } else {
            out.push(b);
            i += 1;
        }
    }
    changed.then_some(out)
}

/// A JSON number with a fraction or an exponent whose value is whole, as an integer literal of at
/// most 40 digits; `None` otherwise (an integer literal, a fraction, not a JSON number).
fn whole(token: &str) -> Option<String> {
    let (negative, rest) = match token.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, token),
    };
    let (mantissa, exponent) = match rest.find(['e', 'E']) {
        Some(e) => (&rest[..e], Some(&rest[e + 1..])),
        None => (rest, None),
    };
    let (int, frac) = match mantissa.find('.') {
        Some(p) => (&mantissa[..p], Some(&mantissa[p + 1..])),
        None => (mantissa, None),
    };
    // The JSON grammar: -?(0|[1-9][0-9]*)(.[0-9]+)?([eE][+-]?[0-9]+)?, with a fraction or an exponent.
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    if !digits(int) || (int.len() > 1 && int.starts_with('0')) {
        return None;
    }
    if frac.is_some_and(|f| !digits(f)) || (frac.is_none() && exponent.is_none()) {
        return None;
    }
    let exponent: i64 = match exponent {
        Some(e) => {
            let unsigned = e.strip_prefix(['+', '-']).unwrap_or(e);
            if !digits(unsigned) || unsigned.len() > 6 {
                return None;
            }
            e.parse().ok()?
        }
        None => 0,
    };
    let frac = frac.unwrap_or("");
    let all = format!("{int}{frac}");
    let shift = exponent - frac.len() as i64;
    let significant = all.trim_start_matches('0');
    if significant.is_empty() {
        return Some("0".to_string());
    }
    let integer = if shift >= 0 {
        if significant.len() as i64 + shift > 40 {
            return None;
        }
        format!("{significant}{}", "0".repeat(shift as usize))
    } else {
        let cut = (-shift) as usize;
        if cut >= significant.len()
            || !significant[significant.len() - cut..]
                .bytes()
                .all(|b| b == b'0')
        {
            return None;
        }
        significant[..significant.len() - cut].to_string()
    };
    if integer.len() > 40 {
        return None;
    }
    Some(if negative {
        format!("-{integer}")
    } else {
        integer
    })
}

/// True when `bytes` parse as a JSON object (the only payload shape the consumer accepts).
pub fn is_json_object(bytes: &[u8]) -> bool {
    matches!(
        serde_json::from_slice::<serde_json::Value>(bytes),
        Ok(serde_json::Value::Object(_))
    )
}

fn is_unit<T: 'static>() -> bool {
    std::any::TypeId::of::<T>() == std::any::TypeId::of::<()>()
}

/// Encodes a handler's reply; the unit reply `()` (which serde writes as `null`) becomes `{}`, the
/// empty object Jackson writes for commands without a result. Other `null`s (an `Option::None`) stay `null`.
pub fn encode_reply<T: Serialize + 'static>(value: &T) -> Result<Vec<u8>, MessagingError> {
    if is_unit::<T>() {
        return Ok(b"{}".to_vec());
    }
    encode(value)
}

/// Decodes a reply; for the unit type `()` an empty object (or an empty body) is accepted.
pub fn decode_reply<T: DeserializeOwned + MessageSchema + 'static>(
    bytes: &[u8],
) -> Result<T, MessagingError> {
    if is_unit::<T>() {
        let trimmed = String::from_utf8_lossy(bytes);
        let trimmed = trimmed.trim();
        if trimmed == "{}" || trimmed.is_empty() {
            return decode::<T>(b"null");
        }
    }
    decode::<T>(bytes)
}

/// A serializer that writes nothing and fails on the first NaN or infinite number.
mod finite {
    use serde::ser::{self, Serialize};

    #[derive(Debug)]
    pub(super) struct Refused(pub(super) String);

    impl std::fmt::Display for Refused {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(&self.0)
        }
    }

    impl std::error::Error for Refused {}

    impl ser::Error for Refused {
        fn custom<T: std::fmt::Display>(msg: T) -> Self {
            Refused(msg.to_string())
        }
    }

    pub(super) struct Check;

    fn float(x: f64) -> Result<(), Refused> {
        if x.is_finite() {
            Ok(())
        } else {
            Err(Refused(format!(
                "{x} cannot be encoded: JSON has no NaN or infinite number"
            )))
        }
    }

    macro_rules! accept {
        ($($name:ident: $ty:ty),*) => {
            $(fn $name(self, _: $ty) -> Result<(), Refused> { Ok(()) })*
        };
    }

    impl ser::Serializer for Check {
        type Ok = ();
        type Error = Refused;
        type SerializeSeq = Check;
        type SerializeTuple = Check;
        type SerializeTupleStruct = Check;
        type SerializeTupleVariant = Check;
        type SerializeMap = Check;
        type SerializeStruct = Check;
        type SerializeStructVariant = Check;

        accept!(serialize_bool: bool, serialize_i8: i8, serialize_i16: i16, serialize_i32: i32,
            serialize_i64: i64, serialize_i128: i128, serialize_u8: u8, serialize_u16: u16,
            serialize_u32: u32, serialize_u64: u64, serialize_u128: u128, serialize_char: char,
            serialize_str: &str, serialize_bytes: &[u8], serialize_unit_struct: &'static str);

        fn serialize_f32(self, v: f32) -> Result<(), Refused> {
            float(f64::from(v))
        }
        fn serialize_f64(self, v: f64) -> Result<(), Refused> {
            float(v)
        }
        fn serialize_none(self) -> Result<(), Refused> {
            Ok(())
        }
        fn serialize_some<T: ?Sized + Serialize>(self, v: &T) -> Result<(), Refused> {
            v.serialize(Check)
        }
        fn serialize_unit(self) -> Result<(), Refused> {
            Ok(())
        }
        fn serialize_unit_variant(
            self,
            _: &'static str,
            _: u32,
            _: &'static str,
        ) -> Result<(), Refused> {
            Ok(())
        }
        fn serialize_newtype_struct<T: ?Sized + Serialize>(
            self,
            _: &'static str,
            v: &T,
        ) -> Result<(), Refused> {
            v.serialize(Check)
        }
        fn serialize_newtype_variant<T: ?Sized + Serialize>(
            self,
            _: &'static str,
            _: u32,
            _: &'static str,
            v: &T,
        ) -> Result<(), Refused> {
            v.serialize(Check)
        }
        fn serialize_seq(self, _: Option<usize>) -> Result<Check, Refused> {
            Ok(Check)
        }
        fn serialize_tuple(self, _: usize) -> Result<Check, Refused> {
            Ok(Check)
        }
        fn serialize_tuple_struct(self, _: &'static str, _: usize) -> Result<Check, Refused> {
            Ok(Check)
        }
        fn serialize_tuple_variant(
            self,
            _: &'static str,
            _: u32,
            _: &'static str,
            _: usize,
        ) -> Result<Check, Refused> {
            Ok(Check)
        }
        fn serialize_map(self, _: Option<usize>) -> Result<Check, Refused> {
            Ok(Check)
        }
        fn serialize_struct(self, _: &'static str, _: usize) -> Result<Check, Refused> {
            Ok(Check)
        }
        fn serialize_struct_variant(
            self,
            _: &'static str,
            _: u32,
            _: &'static str,
            _: usize,
        ) -> Result<Check, Refused> {
            Ok(Check)
        }
    }

    macro_rules! compound {
        ($($trait:ident :: $method:ident),*) => {
            $(impl ser::$trait for Check {
                type Ok = ();
                type Error = Refused;
                fn $method<T: ?Sized + Serialize>(&mut self, v: &T) -> Result<(), Refused> {
                    v.serialize(Check)
                }
                fn end(self) -> Result<(), Refused> {
                    Ok(())
                }
            })*
        };
    }

    compound!(
        SerializeSeq::serialize_element,
        SerializeTuple::serialize_element,
        SerializeTupleStruct::serialize_field,
        SerializeTupleVariant::serialize_field
    );

    impl ser::SerializeMap for Check {
        type Ok = ();
        type Error = Refused;
        fn serialize_key<T: ?Sized + Serialize>(&mut self, k: &T) -> Result<(), Refused> {
            k.serialize(Check)
        }
        fn serialize_value<T: ?Sized + Serialize>(&mut self, v: &T) -> Result<(), Refused> {
            v.serialize(Check)
        }
        fn end(self) -> Result<(), Refused> {
            Ok(())
        }
    }

    impl ser::SerializeStruct for Check {
        type Ok = ();
        type Error = Refused;
        fn serialize_field<T: ?Sized + Serialize>(
            &mut self,
            _: &'static str,
            v: &T,
        ) -> Result<(), Refused> {
            v.serialize(Check)
        }
        fn end(self) -> Result<(), Refused> {
            Ok(())
        }
    }

    impl ser::SerializeStructVariant for Check {
        type Ok = ();
        type Error = Refused;
        fn serialize_field<T: ?Sized + Serialize>(
            &mut self,
            _: &'static str,
            v: &T,
        ) -> Result<(), Refused> {
            v.serialize(Check)
        }
        fn end(self) -> Result<(), Refused> {
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeSet, HashSet};

    use chrono::{DateTime, Utc};
    use serde::{Deserialize, Serialize};

    use super::*;
    use crate::MessageSchema;

    #[derive(Debug, Deserialize, MessageSchema)]
    struct Ints {
        n: i64,
        small: Option<i32>,
    }

    #[derive(Debug, Deserialize, Serialize, MessageSchema)]
    struct Floats {
        x: f64,
    }

    #[derive(Debug, Deserialize, MessageSchema)]
    struct Tags {
        tags: BTreeSet<String>,
    }

    #[derive(Debug, Deserialize, MessageSchema)]
    struct Numbers {
        s: HashSet<i32>,
    }

    #[derive(Debug, Deserialize, MessageSchema)]
    struct Nested {
        #[allow(dead_code)]
        inner: Option<Vec<Tags>>,
    }

    #[derive(Debug, Deserialize, MessageSchema)]
    struct Stamp {
        at: DateTime<Utc>,
    }

    fn ints(json: &str) -> Result<Ints, MessagingError> {
        decode(json.as_bytes())
    }

    /// messages.md, Decoding a field: a whole number with a fraction or an exponent is an integer.
    #[test]
    fn a_whole_number_with_a_fraction_or_an_exponent_is_an_integer() {
        assert_eq!(ints(r#"{"n":1.0}"#).unwrap().n, 1);
        assert_eq!(ints(r#"{"n":1e2}"#).unwrap().n, 100);
        assert_eq!(ints(r#"{"n":1.20e1}"#).unwrap().n, 12);
        assert_eq!(ints(r#"{"n":-3.0e0}"#).unwrap().n, -3);
        assert_eq!(ints(r#"{"n":1,"small":2.0}"#).unwrap().small, Some(2));
        assert_eq!(ints(r#"{"n":9223372036854775807}"#).unwrap().n, i64::MAX);
        assert_eq!(ints(r#"{"n":-9223372036854775808}"#).unwrap().n, i64::MIN);
    }

    /// A whole number beyond 2^53 written with a fraction is read exactly, never rounded through a
    /// float (Kotlin reads it as a BigDecimal).
    #[test]
    fn a_whole_number_beyond_2_pow_53_with_a_fraction_is_read_exactly() {
        assert_eq!(
            ints(r#"{"n":9007199254740993.0}"#).unwrap().n,
            9_007_199_254_740_993
        );
        assert_eq!(
            ints(r#"{"n":9.007199254740993e15}"#).unwrap().n,
            9_007_199_254_740_993
        );
        assert_eq!(ints(r#"{"n":9223372036854775807.0}"#).unwrap().n, i64::MAX);
        assert!(ints(r#"{"n":9223372036854775808.0}"#).is_err());
        assert!(ints(r#"{"n":9007199254740993.5}"#).is_err());
    }

    #[test]
    fn a_fraction_a_string_or_a_value_out_of_range_is_a_decoding_failure() {
        for json in [
            r#"{"n":1.5}"#,
            r#"{"n":1.5e0}"#,
            r#"{"n":"3"}"#,
            r#"{"n":true}"#,
            r#"{"n":null}"#,
            r#"{"n":9223372036854775808}"#,
            r#"{"n":-9223372036854775809}"#,
            r#"{"n":1e20}"#,
            r#"{"n":1,"small":2147483648}"#,
            r#"{"n":1,"small":2147483648.0}"#,
            r#"{"n":1,"small":2.147483648e9}"#,
            r#"{}"#,
            "null",
        ] {
            assert!(ints(json).is_err(), "{json} decoded");
        }
    }

    #[test]
    fn a_float_field_takes_an_integer_and_not_a_string() {
        assert_eq!(decode::<Floats>(br#"{"x":2}"#).unwrap().x, 2.0);
        assert_eq!(decode::<Floats>(br#"{"x":1.5}"#).unwrap().x, 1.5);
        for text in [
            r#""NaN""#,
            r#""Infinity""#,
            r#""-Infinity""#,
            "NaN",
            "Infinity",
            r#""1.5""#,
        ] {
            let json = format!(r#"{{"x":{text}}}"#);
            assert!(decode::<Floats>(json.as_bytes()).is_err(), "{json}");
        }
    }

    /// NaN and the infinities are an encoding failure: nothing is sent (serde_json writes `null`).
    #[test]
    fn nan_and_the_infinities_are_an_encoding_failure() {
        for x in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(encode(&Floats { x }).is_err(), "{x} encoded");
        }
        assert_eq!(encode(&Floats { x: 1.5 }).unwrap(), br#"{"x":1.5}"#);
    }

    /// A set reads an array in any order; a repeated item is a decoding failure (`uniqueItems`),
    /// never dropped, also when the repeat is the same number written another way, and inside a
    /// nested optional list.
    #[test]
    fn a_set_refuses_a_repeated_item() {
        assert_eq!(
            decode::<Tags>(br#"{"tags":["b","a"]}"#).unwrap().tags.len(),
            2
        );
        assert_eq!(decode::<Numbers>(br#"{"s":[2,1]}"#).unwrap().s.len(), 2);
        assert!(decode::<Tags>(br#"{"tags":["a","b","a"]}"#).is_err());
        for json in [r#"{"s":[1,2,1]}"#, r#"{"s":[1,1.0]}"#] {
            assert!(decode::<Numbers>(json.as_bytes()).is_err(), "{json}");
        }
        assert!(decode::<Nested>(br#"{"inner":[{"tags":["x"]},{"tags":["y","y"]}]}"#).is_err());
        assert!(decode::<Nested>(br#"{"inner":[{"tags":["x"]},{"tags":["x"]}]}"#).is_ok());
        assert!(decode::<Nested>(br#"{"inner":null}"#).is_ok());
    }

    /// A timestamp takes 0 to 9 fraction digits; more is a decoding failure, never truncated.
    #[test]
    fn a_timestamp_with_more_than_nine_fraction_digits_is_a_decoding_failure() {
        let at = |s: &str| decode::<Stamp>(format!(r#"{{"at":"{s}"}}"#).as_bytes());
        assert_eq!(
            at("2026-10-28T14:03:22.123456789Z")
                .unwrap()
                .at
                .timestamp_subsec_nanos(),
            123_456_789
        );
        assert!(at("2026-10-28T14:03:22+02:00").is_ok());
        assert!(at("2026-10-28T14:03:22.1234567891Z").is_err());
        assert!(at("2026-10-28T14:03:22.1234567890+02:00").is_err());
        assert!(at("2026-10-28T14:03:22").is_err());
        assert!(decode::<Stamp>(br#"{"at":1761660202}"#).is_err());
    }
}
