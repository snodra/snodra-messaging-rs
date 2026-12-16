//! JSON on the wire: UTF-8 `serde_json` documents, timestamps as RFC 3339 (what Jackson writes).

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::error::MessagingError;

/// `value` as JSON. A NaN or an infinite number is an encoding failure (nothing is sent), never
/// the `null` serde_json writes for it (messages.md, Decoding a field).
pub fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>, MessagingError> {
    value
        .serialize(finite::Check)
        .map_err(|e| MessagingError::InvalidMessage(e.0))?;
    Ok(serde_json::to_vec(value)?)
}

/// `bytes` as a `T`. Nothing is coerced; an integer field also takes a whole number written with
/// a fraction or an exponent (`1.0`, `1e2`), as messages.md's table says.
pub fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, MessagingError> {
    match serde_json::from_slice(bytes) {
        Ok(value) => Ok(value),
        Err(error) => {
            // Again with every whole number written as an integer, when there is one to rewrite.
            let Ok(mut value) = serde_json::from_slice::<serde_json::Value>(bytes) else {
                return Err(error.into());
            };
            if !whole_numbers_as_integers(&mut value) {
                return Err(error.into());
            }
            serde_json::from_value(value).map_err(|_| error.into())
        }
    }
}

/// Rewrites each floating-point number of `value` that is a whole number in the 64-bit integer
/// range as that integer (exactly: a whole `f64` below 2^63 converts without loss); whether any was.
fn whole_numbers_as_integers(value: &mut serde_json::Value) -> bool {
    use serde_json::Value;
    match value {
        Value::Number(n) if n.is_f64() => {
            let Some(x) = n.as_f64() else { return false };
            // An integer literal beyond the 64-bit range parses as an f64 that may round into it
            // (-9223372036854775809 is -2^63 as an f64): exactly ±2^63 is never taken.
            let whole = x.is_finite() && x.fract() == 0.0 && x.abs() != 9_223_372_036_854_775_808.0;
            if whole && (-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&x) {
                *value = Value::from(x as i64);
                true
            } else if whole && (0.0..18_446_744_073_709_551_616.0).contains(&x) {
                *value = Value::from(x as u64);
                true
            } else {
                false
            }
        }
        Value::Array(items) => items
            .iter_mut()
            .map(whole_numbers_as_integers)
            .fold(false, |a, b| a | b),
        Value::Object(fields) => fields
            .values_mut()
            .map(whole_numbers_as_integers)
            .fold(false, |a, b| a | b),
        _ => false,
    }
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
pub fn decode_reply<T: DeserializeOwned + 'static>(bytes: &[u8]) -> Result<T, MessagingError> {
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
    use std::collections::BTreeSet;

    use serde::{Deserialize, Serialize};

    use super::*;

    #[derive(Debug, Deserialize, PartialEq)]
    struct Ints {
        n: i64,
        small: Option<i32>,
    }

    #[derive(Debug, Deserialize, Serialize, PartialEq)]
    struct Floats {
        x: f64,
    }

    #[derive(Debug, Deserialize, PartialEq)]
    struct Tags {
        tags: BTreeSet<String>,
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
            r#"{}"#,
            "null",
        ] {
            assert!(ints(json).is_err(), "{json} decoded");
        }
    }

    #[test]
    fn a_float_field_takes_an_integer_and_not_a_string() {
        assert_eq!(decode::<Floats>(br#"{"x":2}"#).unwrap().x, 2.0);
        assert!(decode::<Floats>(br#"{"x":"NaN"}"#).is_err());
        assert!(decode::<Floats>(br#"{"x":NaN}"#).is_err());
    }

    /// NaN and the infinities are an encoding failure: nothing is sent (serde_json writes `null`).
    #[test]
    fn nan_and_the_infinities_are_an_encoding_failure() {
        for x in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(encode(&Floats { x }).is_err(), "{x} encoded");
        }
        assert_eq!(encode(&Floats { x: 1.5 }).unwrap(), br#"{"x":1.5}"#);
    }

    /// A set reads an array in any order.
    #[test]
    fn a_set_reads_an_array_in_any_order() {
        assert_eq!(
            decode::<Tags>(br#"{"tags":["b","a"]}"#).unwrap().tags.len(),
            2
        );
    }
}
