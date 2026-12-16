//! Reading the shared `SNODRA_*` variables the way every Snodra library reads them
//! (<https://snodra.damoreira.com/docs/library-authors/configuration/>): the core's
//! [`Config::from_env`](crate::Config::from_env) and every add-on's `from_env` use these, so a
//! value means the same in each.
//!
//! - A variable whose value is empty or only white space is unset.
//! - A boolean is `true`/`false`, `on`/`off`, `yes`/`no` or `1`/`0`, in any case.
//! - A duration is `<NAME>_MS` (a whole number of milliseconds) or its unit form `<NAME>` (an
//!   integer and `ms`, `s`, `m`, `h` or `d`; a bare integer is milliseconds). Both set is refused
//!   naming both, even when they agree.
//! - An old name is refused naming its replacement, whatever the new name holds.
//!
//! Every refusal is a text naming the variable (never the value of a secret); the caller wraps it
//! in its own error type.

use std::time::Duration;

/// The value of `name`, trimmed, or `None` when it is unset or blank.
pub fn value(lookup: &dyn Fn(&str) -> Option<String>, name: &str) -> Option<String> {
    lookup(name)
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

/// A boolean value of `name`.
pub fn flag(name: &str, value: &str) -> Result<bool, String> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "on" | "yes" | "1" => Ok(true),
        "false" | "off" | "no" | "0" => Ok(false),
        _ => Err(format!(
            "{name} is '{value}': not a boolean (true/false, on/off, yes/no, 1/0)"
        )),
    }
}

/// The boolean `name`, `None` when unset.
pub fn read_flag(
    lookup: &dyn Fn(&str) -> Option<String>,
    name: &str,
) -> Result<Option<bool>, String> {
    value(lookup, name).map(|v| flag(name, &v)).transpose()
}

/// The non-negative integer `name`, `None` when unset.
pub fn read_number(
    lookup: &dyn Fn(&str) -> Option<String>,
    name: &str,
) -> Result<Option<u64>, String> {
    value(lookup, name)
        .map(|v| whole(&v).ok_or_else(|| format!("{name} is '{v}': not a whole number")))
        .transpose()
}

/// The duration of the row whose canonical name is `ms_name` (ending `_MS`), read from it or
/// from its unit form; `None` when neither is set.
pub fn read_duration(
    lookup: &dyn Fn(&str) -> Option<String>,
    ms_name: &str,
) -> Result<Option<Duration>, String> {
    let unit_name = unit_form(ms_name);
    match (value(lookup, ms_name), value(lookup, unit_name)) {
        (Some(_), Some(_)) => Err(format!(
            "{ms_name} and {unit_name} are both set: a duration is set once, in one of its forms"
        )),
        (Some(ms), None) => whole(&ms).map(|n| Some(Duration::from_millis(n))).ok_or_else(|| {
            format!(
                "{ms_name} is '{ms}': not a whole number of milliseconds (the unit form is {unit_name})"
            )
        }),
        (None, Some(v)) => unit_duration(&v).map(Some).ok_or_else(|| {
            format!(
                "{unit_name} is '{v}': not a duration: an integer with ms, s, m, h or d (a bare integer is milliseconds)"
            )
        }),
        (None, None) => Ok(None),
    }
}

/// The unit form of a duration's canonical `_MS` name: the name without `_MS`.
pub fn unit_form(ms_name: &str) -> &str {
    ms_name.strip_suffix("_MS").unwrap_or(ms_name)
}

/// Refuses every `(old, replacement)` whose old name is set (not blank), naming each and its
/// replacement in one text.
pub fn refuse_old_names(
    lookup: &dyn Fn(&str) -> Option<String>,
    old_names: &[(&str, &str)],
) -> Result<(), String> {
    let set: Vec<String> = old_names
        .iter()
        .filter(|(old, _)| value(lookup, old).is_some())
        .map(|(old, replacement)| format!("{old} is no longer read, use {replacement}"))
        .collect();
    if set.is_empty() {
        Ok(())
    } else {
        Err(set.join("; "))
    }
}

/// `text` as a whole non-negative number of base 10 digits.
fn whole(text: &str) -> Option<u64> {
    (!text.is_empty() && text.bytes().all(|b| b.is_ascii_digit()))
        .then(|| text.parse().ok())
        .flatten()
}

/// `<integer>[ms|s|m|h|d]`; a bare integer is milliseconds.
fn unit_duration(text: &str) -> Option<Duration> {
    let digits = text.bytes().take_while(u8::is_ascii_digit).count();
    let amount = whole(&text[..digits])?;
    let per_unit: u64 = match &text[digits..] {
        "" | "ms" => 1,
        "s" => 1_000,
        "m" => 60_000,
        "h" => 3_600_000,
        "d" => 86_400_000,
        _ => return None,
    };
    amount.checked_mul(per_unit).map(Duration::from_millis)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    fn lookup(vars: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let vars: HashMap<String, String> = vars
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |n| vars.get(n).cloned()
    }

    #[test]
    fn an_overflowing_unit_form_is_refused() {
        let l = lookup(&[("X", "99999999999999999999d")]);
        assert!(read_duration(&l, "X_MS").is_err());
        let l = lookup(&[("X", "999999999999999d")]);
        assert!(read_duration(&l, "X_MS").is_err());
    }
}
