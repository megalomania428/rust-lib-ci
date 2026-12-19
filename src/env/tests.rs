//! Tests of reading settings from environment variables.

use std::ffi::OsString;
use std::os::unix::ffi::OsStringExt;
use std::time::Duration;

use super::{
  Error, duration, duration_in, int, int_in, parse_duration, string, string_in,
};

/// Name that no environment of the tests sets.
const UNSET: &str = "RUST_LIB_CI_TEST_SURELY_UNSET_VARIABLE";

/// Environment of one variable `key` set to `value`, or of none.
fn only(
  key: &'static str,
  value: Option<&'static str>,
) -> impl Fn(&str) -> Option<OsString> {
  move |name| value.filter(|_| name == key).map(OsString::from)
}

fn not_unicode(name: &str) -> Option<OsString> {
  (name == "CI_BYTES").then(|| OsString::from_vec(vec![b'4', 0xff]))
}

// Go: TestEnvDefault.
#[test]
fn string_falls_back_when_unset_or_empty() {
  let tests = [
    ("unset falls back to default", None, "fallback"),
    ("empty falls back to default", Some(""), "fallback"),
    ("set value wins", Some("value"), "value"),
    ("spaces are kept", Some(" value\n"), " value\n"),
  ];
  for (name, value, want) in tests {
    let got = string_in(&only("CI_ENV_DEFAULT", value), "CI_ENV_DEFAULT", "fallback");
    assert_eq!(got.expect(name), want, "{name}");
  }
}

// Go: TestParseIntEnv.
#[test]
fn int_parses_decimal_integers() {
  let tests = [
    ("unset falls back to default", None, 7),
    ("empty falls back to default", Some(""), 7),
    ("valid integer", Some("42"), 42),
    ("plus sign", Some("+5"), 5),
    ("negative", Some("-5"), -5),
    ("largest", Some("9223372036854775807"), i64::MAX),
  ];
  for (name, value, want) in tests {
    let got = int_in(&only("CI_PARSE_INT", value), "CI_PARSE_INT", 7);
    assert_eq!(got.expect(name), want, "{name}");
  }
}

// Go: TestParseIntEnv "invalid integer", plus values that Go rejects too.
#[test]
fn int_rejects_what_is_not_an_integer() {
  let values = ["not-a-number", " 5", "5\n", "0x10", "1_000", "+", "9223372036854775808"];
  for value in values {
    let lookup = only("CI_PARSE_INT", Some(value));
    let err = int_in(&lookup, "CI_PARSE_INT", 7).expect_err(value);
    let named = matches!(&err, Error::Int { key, value: got, .. }
      if key == "CI_PARSE_INT" && got == value);
    assert!(named, "{value}: {err:?}");
    let text = err.to_string();
    let prefix = format!("CI_PARSE_INT: invalid integer {value:?}: ");
    assert!(text.starts_with(&prefix), "{text}");
  }
}

// Go: TestParseDurationEnv.
#[test]
fn duration_falls_back_and_parses() {
  let tests = [
    ("unset falls back to default", None, Duration::from_secs(3)),
    ("empty falls back to default", Some(""), Duration::from_secs(3)),
    ("valid duration", Some("5m"), Duration::from_secs(300)),
  ];
  for (name, value, want) in tests {
    let lookup = only("CI_PARSE_DURATION", value);
    let got = duration_in(&lookup, "CI_PARSE_DURATION", Duration::from_secs(3));
    assert_eq!(got.expect(name), want, "{name}");
  }
}

// Go: TestParseDurationEnv "invalid duration".
#[test]
fn duration_names_the_variable_and_the_reason() {
  let lookup = only("CI_PARSE_DURATION", Some("not-a-duration"));
  let err = duration_in(&lookup, "CI_PARSE_DURATION", Duration::ZERO).expect_err("bad");
  let named = matches!(&err, Error::Duration { key, value, reason: "invalid syntax" }
    if key == "CI_PARSE_DURATION" && value == "not-a-duration");
  assert!(named, "{err:?}");
  assert_eq!(
    err.to_string(),
    "CI_PARSE_DURATION: invalid duration \"not-a-duration\": invalid syntax"
  );
}

#[test]
fn a_value_that_is_not_utf8_is_an_error() {
  let err = string_in(&not_unicode, "CI_BYTES", "x").expect_err("string");
  assert!(matches!(&err, Error::NotUnicode { key } if key == "CI_BYTES"), "{err:?}");
  assert_eq!(err.to_string(), "CI_BYTES: value is not valid UTF-8");
  assert!(matches!(int_in(&not_unicode, "CI_BYTES", 1), Err(Error::NotUnicode { .. })));
  let got = duration_in(&not_unicode, "CI_BYTES", Duration::ZERO);
  assert!(matches!(got, Err(Error::NotUnicode { .. })));
}

#[test]
fn the_process_environment_is_read() {
  assert_eq!(string(UNSET, "fallback").expect("unset"), "fallback");
  assert_eq!(int(UNSET, 7).expect("unset"), 7);
  let three = Duration::from_secs(3);
  assert_eq!(duration(UNSET, three).expect("unset"), three);
}

#[test]
fn durations_follow_the_grammar_of_go() {
  let ms = Duration::from_millis;
  let tests = [
    ("0", Duration::ZERO),
    ("+0", Duration::ZERO),
    ("-0", Duration::ZERO),
    ("-0s", Duration::ZERO),
    ("5s", Duration::from_secs(5)),
    ("+5s", Duration::from_secs(5)),
    ("1h30m", Duration::from_mins(90)),
    ("2h45m30.5s", Duration::from_secs(9930) + ms(500)),
    ("1.5s", ms(1500)),
    (".5s", ms(500)),
    ("1.s", Duration::from_secs(1)),
    ("100ms", ms(100)),
    ("1ns", Duration::from_nanos(1)),
    ("1us", Duration::from_micros(1)),
    ("1µs", Duration::from_micros(1)),
    ("1μs", Duration::from_micros(1)),
    ("0.1ns", Duration::ZERO),
    ("1.0000000000000000000009s", Duration::from_secs(1)),
    ("0.0000000000002777777777777777778h", Duration::from_nanos(1)),
    ("0.0000000000002777777777777777777h", Duration::ZERO),
    ("0.333333333333h", Duration::from_nanos(1_199_999_999_998)),
    ("9223372036854775807ns", Duration::from_nanos(i64::MAX.unsigned_abs())),
    ("1m1s1ms", Duration::from_secs(61) + ms(1)),
    ("0000000000000000000000000000000000000000001s", Duration::from_secs(1)),
  ];
  for (text, want) in tests {
    assert_eq!(parse_duration(text), Ok(want), "{text}");
  }
}

#[test]
fn durations_outside_the_grammar_are_rejected() {
  let tests = [
    ("", "invalid syntax"),
    ("+", "invalid syntax"),
    ("-", "invalid syntax"),
    (".s", "invalid syntax"),
    ("s", "invalid syntax"),
    ("1h-1m", "unknown unit"),
    (" 5s", "invalid syntax"),
    ("1", "missing unit"),
    ("00", "missing unit"),
    ("1..5s", "missing unit"),
    ("1x", "unknown unit"),
    ("1S", "unknown unit"),
    ("5s ", "unknown unit"),
    ("1d", "unknown unit"),
    ("-1s", "negative"),
    ("-1.5h", "negative"),
    ("9223372036854775808ns", "out of range"),
    ("2562048h", "out of range"),
    ("9223372036854775807ns1ns", "out of range"),
    ("340282366920938463463374607431768211455h", "out of range"),
    ("3402823669209384634633746074317682114560h", "out of range"),
  ];
  for (text, want) in tests {
    assert_eq!(parse_duration(text), Err(want), "{text}");
  }
}
