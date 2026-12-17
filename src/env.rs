//! Reading settings from environment variables.
//!
//! [`string`], [`int`] and [`duration`] read a variable and fall back to a default when
//! it is unset or empty. A value is taken as is: surrounding spaces are not trimmed, so
//! `"42\n"` is not an integer. A value that is not UTF-8 is an error rather than a
//! default or a lossy copy.
//!
//! [`duration`] reads the format of Go `time.ParseDuration`: an optional sign and one or
//! more decimal numbers with a unit each, such as `300ms`, `1.5h` or `2h45m`. Units are
//! `ns`, `us` (or `µs`, `μs`), `ms`, `s`, `m` and `h`; a bare `0` needs no unit. A
//! negative duration other than zero is an error, and so is one beyond `2^63 - 1`
//! nanoseconds, as in Go. Fractions are counted in whole nanoseconds, rounded down.

use std::ffi::OsString;
use std::num::ParseIntError;
use std::time::Duration;

#[cfg(test)]
mod tests;

/// Errors of reading a variable.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
  /// The value is not valid UTF-8.
  #[error("{key}: value is not valid UTF-8")]
  NotUnicode {
    /// The name of the variable.
    key: String,
  },
  /// The value is not a decimal `i64`.
  #[error("{key}: invalid integer {value:?}: {source}")]
  Int {
    /// The name of the variable.
    key: String,
    /// The value of the variable.
    value: String,
    /// The parse failure.
    source: ParseIntError,
  },
  /// The value is not a duration in the format of Go.
  #[error("{key}: invalid duration {value:?}: {reason}")]
  Duration {
    /// The name of the variable.
    key: String,
    /// The value of the variable.
    value: String,
    /// What is wrong with the value.
    reason: &'static str,
  },
}

/// Result of reading a variable.
pub type Result<T> = std::result::Result<T, Error>;

/// Source of variables; tests pass their own instead of the process environment, which
/// a multi-threaded test must not change.
type Lookup<'a> = &'a dyn Fn(&str) -> Option<OsString>;

/// Units of [`duration`] and their length in nanoseconds.
const UNITS: [(&str, u64); 8] = [
  ("ns", 1),
  ("us", 1_000),
  ("µs", 1_000),
  ("μs", 1_000),
  ("ms", 1_000_000),
  ("s", 1_000_000_000),
  ("m", 60_000_000_000),
  ("h", 3_600_000_000_000),
];

/// Longest duration, as in Go: `2^63 - 1` nanoseconds.
const MAX_NANOS: u64 = i64::MAX.unsigned_abs();

fn process(key: &str) -> Option<OsString> {
  std::env::var_os(key)
}

/// Returns the variable `key`, or `default` when it is unset or empty.
///
/// # Errors
///
/// [`Error::NotUnicode`] when the value is not UTF-8.
pub fn string(key: &str, default: &str) -> Result<String> {
  string_in(&process, key, default)
}

/// Returns the variable `key` as a decimal `i64`, or `default` when it is unset or
/// empty.
///
/// # Errors
///
/// [`Error::NotUnicode`] when the value is not UTF-8 and [`Error::Int`] when it is not
/// an integer.
pub fn int(key: &str, default: i64) -> Result<i64> {
  int_in(&process, key, default)
}

/// Returns the variable `key` as a duration in the format of Go, or `default` when it
/// is unset or empty.
///
/// # Errors
///
/// [`Error::NotUnicode`] when the value is not UTF-8 and [`Error::Duration`] when it is
/// not a duration, is negative or is too long.
pub fn duration(key: &str, default: Duration) -> Result<Duration> {
  duration_in(&process, key, default)
}

fn value(lookup: Lookup<'_>, key: &str) -> Result<Option<String>> {
  let Some(raw) = lookup(key).filter(|raw| !raw.is_empty()) else {
    return Ok(None);
  };
  raw.into_string().map(Some).map_err(|_| Error::NotUnicode { key: key.to_owned() })
}

fn string_in(lookup: Lookup<'_>, key: &str, default: &str) -> Result<String> {
  Ok(value(lookup, key)?.unwrap_or_else(|| default.to_owned()))
}

fn int_in(lookup: Lookup<'_>, key: &str, default: i64) -> Result<i64> {
  let Some(value) = value(lookup, key)? else {
    return Ok(default);
  };
  value.parse().map_err(|source| Error::Int { key: key.to_owned(), value, source })
}

fn duration_in(lookup: Lookup<'_>, key: &str, default: Duration) -> Result<Duration> {
  let Some(value) = value(lookup, key)? else {
    return Ok(default);
  };
  parse_duration(&value).map_err(|reason| Error::Duration {
    key: key.to_owned(),
    value,
    reason,
  })
}

/// Parses a duration in the format of Go `time.ParseDuration`.
fn parse_duration(text: &str) -> std::result::Result<Duration, &'static str> {
  let (negative, mut rest) = match text.as_bytes().first() {
    Some(b'-') => (true, &text[1..]),
    Some(b'+') => (false, &text[1..]),
    _ => (false, text),
  };
  if rest == "0" {
    return Ok(Duration::ZERO);
  }
  if rest.is_empty() {
    return Err("invalid syntax");
  }
  let mut total = 0_u64;
  while !rest.is_empty() {
    let (whole, after) = split_digits(rest);
    let (fraction, after) = after.strip_prefix('.').map_or(("", after), split_digits);
    if whole.is_empty() && fraction.is_empty() {
      return Err("invalid syntax");
    }
    let end = after.find(|c: char| c == '.' || c.is_ascii_digit()).unwrap_or(after.len());
    let (unit, next) = after.split_at(end);
    if unit.is_empty() {
      return Err("missing unit");
    }
    let (_, scale) =
      UNITS.iter().find(|(name, _)| *name == unit).ok_or("unknown unit")?;
    total = component(whole, fraction, *scale)
      .and_then(|part| total.checked_add(part))
      .filter(|&total| total <= MAX_NANOS)
      .ok_or("out of range")?;
    rest = next;
  }
  if negative && total > 0 {
    return Err("negative");
  }
  Ok(Duration::from_nanos(total))
}

/// Splits `text` after its leading ASCII digits.
fn split_digits(text: &str) -> (&str, &str) {
  text.split_at(text.find(|c: char| !c.is_ascii_digit()).unwrap_or(text.len()))
}

/// Returns `whole.fraction` units of `scale` nanoseconds, or `None` when the whole part
/// alone is longer than the longest duration.
fn component(whole: &str, fraction: &str, scale: u64) -> Option<u64> {
  // Leading zeros do not count, so any number of them parses as in Go.
  let whole = whole.trim_start_matches('0');
  let whole: u128 = if whole.is_empty() { 0 } else { whole.parse().ok()? };
  let nanos = whole
    .checked_mul(u128::from(scale))
    .filter(|&nanos| nanos <= u128::from(MAX_NANOS))?;
  // From the last digit: the floor of `(digit + x) / 10` equals that of
  // `(digit + floor(x)) / 10`, so the exact floor needs no long numbers. It stays below
  // one unit.
  let part = fraction
    .bytes()
    .rev()
    .fold(0, |part, digit| (u64::from(digit - b'0') * scale + part) / 10);
  Some(u64::try_from(nanos).expect("a duration below 2^63 fits u64") + part)
}
