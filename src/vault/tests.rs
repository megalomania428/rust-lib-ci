//! Tests of the Vault client against local servers. Tests that wait for the server run
//! in real time; time is virtual only where a timer decides the outcome, and the clock is
//! held while the sockets are at work.

// cspell:ignore reqwest httpdate

use std::collections::VecDeque;
use std::error::Error as _;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::FutureExt;
use futures_util::future::join_all;
use reqwest::Url;
use reqwest::header::{self, HeaderMap, HeaderValue};
use tokio::time::{Instant, sleep};
use tokio_util::sync::CancellationToken;

use super::{
  Client, DEFAULT_TIMEOUT, ERROR_BODY_LIMIT, Error, SecretRef, base_url, retry_after,
};
use crate::Output;
use crate::exec::tests::{PATIENCE, eventually};
use crate::ghted::tests::{
  announced_below, fast, no_retries, now, raw_server, raw_server_timed,
};
use crate::net::tests::{Reply, Server, hold_clock, refused_url, slow, text};
use crate::net::{self, Proxy, Timeouts};
use crate::retry::Backoff;
use crate::tests::SharedBuf;

const SECRET: &str = r#"{"data":{"data":{"password":"hunter2"},"metadata":{}}}"#;

/// One answer of [`Vault`]: status, body and `Retry-After`.
#[derive(Clone)]
struct Answer(u16, &'static str, Option<String>);

fn answer(status: u16, body: &'static str) -> Answer {
  Answer(status, body, None)
}

/// A request that reached [`Vault`].
#[derive(Clone)]
struct Seen {
  at: Instant,
  path: String,
  headers: HeaderMap,
}

/// Local Vault that gives its answers in order, the last one repeating.
struct Vault {
  server: Server,
  seen: Arc<Mutex<Vec<Seen>>>,
}

impl Vault {
  async fn start(answers: Vec<Answer>) -> Self {
    let answers = Arc::new(Mutex::new(VecDeque::from(answers)));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&seen);
    let server = Server::start(move |request| {
      let mut answers = answers.lock().expect("answers lock");
      let Answer(status, body, after) = if answers.len() > 1 {
        answers.pop_front().expect("an answer")
      } else {
        answers.front().cloned().expect("an answer")
      };
      let path = request.uri().path().to_owned();
      let headers = request.headers().clone();
      log.lock().expect("seen lock").push(Seen { at: Instant::now(), path, headers });
      let mut reply = text(status, body);
      if let Some(after) = after {
        let value = HeaderValue::from_str(&after).expect("header value");
        reply.headers_mut().insert(header::RETRY_AFTER, value);
      }
      async move { reply }.boxed()
    })
    .await;
    Self { server, seen }
  }

  fn client(&self) -> Client {
    test_client(&self.server.url("/"))
  }

  fn seen(&self) -> Vec<Seen> {
    self.seen.lock().expect("seen lock").clone()
  }
}

/// Client of a local server without retries and output.
fn test_client(url: &Url) -> Client {
  Client::new(url.as_str(), "s.token")
    .backoff(no_retries())
    .stderr(Output::Null)
    .proxy(Proxy::Direct)
    .clock(now)
}

fn foo() -> SecretRef {
  SecretRef::new("secret", "foo", "password")
}

fn bare() -> SecretRef {
  SecretRef::new("secret", "", "password")
}

async fn read(client: &Client, secret: &SecretRef) -> super::Result<String> {
  client.read(&CancellationToken::new(), secret).await
}

// Go: TestNewVaultClient; the missing address and token do not compile, the custom
// HTTPClient has no counterpart.
#[tokio::test(start_paused = true)]
async fn settings_are_checked_before_sending() {
  let vault = Vault::start(vec![answer(200, SECRET)]).await;
  let url = vault.server.url("/");
  let tests = [
    ("empty address", Client::new("", "tok")),
    ("unparsable address", Client::new("://bad", "tok")),
    ("relative address", Client::new("vault:8200", "tok")),
    ("ftp address", Client::new("ftp://vault:8200", "tok")),
    ("no slashes", Client::new("http:vault", "tok")),
    ("one slash", Client::new("http:/gw/x", "tok")),
    ("one slash and a host", Client::new("https:/vault:8200", "tok")),
    ("empty authority", Client::new("http:///vault", "tok")),
    ("empty authority with a path", Client::new("https:///api/v1", "tok")),
    ("empty authority in capitals", Client::new("HTTP:///vault", "tok")),
    ("backslashes", Client::new("http:\\\\gw", "tok")),
    (
      "a slash and a backslash",
      Client::new("http://\\gw", "tok"), // DevSkim: ignore DS137138
    ),
    ("nothing after the slashes", Client::new("http://", "tok")),
    (
      "user in address",
      Client::new("http://user:pass@vault:8200", "tok"), // DevSkim: ignore DS137138
    ),
    (
      "query in address",
      Client::new("http://vault:8200/?a=b", "tok"), // DevSkim: ignore DS137138
    ),
    (
      "fragment in address",
      Client::new("http://vault:8200/#top", "tok"), // DevSkim: ignore DS137138
    ),
    (
      "tab in address",
      Client::new("http://vau\tlt:8200", "tok"), // DevSkim: ignore DS137138
    ),
    ("empty token", Client::new(url.as_str(), "")),
    ("blank token", Client::new(url.as_str(), " \n")),
    ("token with a newline", Client::new(url.as_str(), "a\nb")),
    ("zero timeout", test_client(&url).timeout(Duration::ZERO)),
  ];
  for (name, client) in tests {
    let err = read(&client, &foo()).await.expect_err(name);
    assert!(matches!(err, Error::Invalid(_)), "{name}: {err:?}");
    assert!(!err.to_string().contains("pass"), "{name}: {err}");
  }
  assert!(vault.seen().is_empty());
  let zero = Timeouts { connect: Duration::ZERO, ..Timeouts::default() };
  let err = read(&test_client(&url).timeouts(zero), &foo()).await.expect_err("timeouts");
  assert!(matches!(err, Error::Http(net::Error::Invalid(_))), "{err:?}");
}

#[test]
fn settings_have_defaults() {
  let client = Client::new(" http://vault:8200 ", " tok\n"); // DevSkim: ignore DS137138
  assert_eq!(client.address, " http://vault:8200 "); // DevSkim: ignore DS137138
  assert_eq!(client.token, "tok");
  assert_eq!(client.timeout, DEFAULT_TIMEOUT);
  assert_eq!(DEFAULT_TIMEOUT, Duration::from_secs(30));
  assert_eq!(client.backoff, Backoff::default());
  assert_eq!(client.timeout(Duration::from_secs(5)).timeout, Duration::from_secs(5));
}

// Go: TestParseVaultKVv2Path, plus dot segments and control characters.
#[test]
fn secret_paths_are_parsed() {
  let good = [
    ("mount and key only", "secret/key", SecretRef::new("secret", "", "key")),
    (
      "mount path and key",
      "secret/foo/bar/key",
      SecretRef::new("secret", "foo/bar", "key"),
    ),
    ("slashes trimmed", "/secret/foo/key/", SecretRef::new("secret", "foo", "key")),
    ("dot key", "secret/foo/.", SecretRef::new("secret", "foo", ".")),
  ];
  for (name, raw, want) in good {
    assert_eq!(SecretRef::parse(raw).expect(name), want, "{name}");
  }
  let bad = [
    ("empty path", "", "secret path is empty"),
    ("only slashes", "///", "secret path is empty"),
    ("empty segment", "secret//key", "contains empty segment"),
    ("single segment", "secret", "must contain at least <mount>/<key>"),
    ("dot dot path", "secret/../key", "bad secret path"),
    ("dot path", "secret/a/./key", "bad secret path"),
    ("dot mount", "./key", "bad secret mount"),
    ("tab in path", "secret/a\tb/key", "bad secret path"),
  ];
  for (name, raw, want) in bad {
    let err = SecretRef::parse(raw).expect_err(name);
    assert!(matches!(&err, Error::Invalid(text) if text.contains(want)), "{name}: {err}");
  }
  let named = ["secret/../key", "secret/a/./key", "./key", "secret/a\tb/key", "/..//x"];
  for raw in named {
    let err = SecretRef::parse(raw).expect_err(raw);
    assert!(err.to_string().contains(&format!("{raw:?}")), "{raw}: {err}");
  }
}

#[tokio::test(start_paused = true)]
async fn references_built_by_hand_are_checked() {
  let vault = Vault::start(vec![answer(200, SECRET)]).await;
  let tests = [
    ("empty mount", SecretRef::new("", "foo", "k")),
    ("mount with a slash", SecretRef::new("a/b", "foo", "k")),
    ("dot dot mount", SecretRef::new("..", "foo", "k")),
    ("empty path segment", SecretRef::new("secret", "a//b", "k")),
    ("dot dot path", SecretRef::new("secret", "a/..", "k")),
    ("empty key", SecretRef::new("secret", "foo", "")),
  ];
  for (name, secret) in tests {
    let err = read(&vault.client(), &secret).await.expect_err(name);
    assert!(matches!(err, Error::Invalid(_)), "{name}: {err:?}");
  }
  let err = read(&vault.client(), &SecretRef::new("..", "foo", "k")).await;
  assert_eq!(
    err.expect_err("mount").to_string(),
    "invalid vault setting: bad secret mount \"..\""
  );
  let err = read(&vault.client(), &SecretRef::new("secret", "a/..", "k")).await;
  assert_eq!(
    err.expect_err("path").to_string(),
    "invalid vault setting: bad secret path \"a/..\""
  );
  assert!(vault.seen().is_empty());
}

// Go: TestVaultClient_ReadVaultKVv2 "success" and "mount without path",
// Test_buildVaultKVv2Path.
#[tokio::test]
async fn a_secret_value_is_read() {
  let tests = [
    ("with path", foo(), "/v1/secret/data/foo"),
    ("without path", bare(), "/v1/secret/data"),
  ];
  for (name, secret, path) in tests {
    let vault = Vault::start(vec![answer(200, SECRET)]).await;
    assert_eq!(read(&vault.client(), &secret).await.expect(name), "hunter2", "{name}");
    let seen = vault.seen();
    assert_eq!(seen.len(), 1, "{name}");
    assert_eq!(seen[0].path, path, "{name}");
    let headers = &seen[0].headers;
    assert_eq!(headers[header::AUTHORIZATION], "Bearer s.token", "{name}");
    assert_eq!(headers[header::ACCEPT], "application/json", "{name}");
    assert!(headers.get("x-vault-token").is_none(), "{name}");
  }
  let vault = Vault::start(vec![answer(200, SECRET)]).await;
  let endless = vault.client().timeout(Duration::MAX);
  assert_eq!(read(&endless, &foo()).await.expect("no limit"), "hunter2");
}

#[test]
fn addresses_with_a_host_are_accepted() {
  let good = [
    ("http://vault:8200", "http://vault:8200/"), // DevSkim: ignore DS137138
    ("https://vault:8200/base/", "https://vault:8200/base/"),
    ("HTTPS://vault", "https://vault/"),
    ("HtTp://[::1]:8200", "http://[::1]:8200/"), // DevSkim: ignore DS137138
  ];
  for (raw, want) in good {
    assert_eq!(base_url(raw).expect(raw).as_str(), want, "{raw}");
  }
}

#[tokio::test]
async fn the_scheme_of_the_address_may_be_in_capitals() {
  let vault = Vault::start(vec![answer(200, SECRET)]).await;
  let address = vault.server.url("/").as_str().to_uppercase();
  let client = Client::new(address, "s.token").backoff(no_retries()).proxy(Proxy::Direct);
  assert_eq!(read(&client, &foo()).await.expect("read"), "hunter2");
}

// Fix of Go: the path of the address stays in front of /v1, segments are escaped.
#[tokio::test]
async fn the_address_path_is_kept_and_segments_are_escaped() {
  let vault = Vault::start(vec![answer(200, SECRET)]).await;
  let client = test_client(&vault.server.url("/vault/"));
  let secret = SecretRef::new("secret", "a b/c?d", "password");
  assert_eq!(read(&client, &secret).await.expect("read"), "hunter2");
  assert_eq!(vault.seen()[0].path, "/vault/v1/secret/data/a%20b/c%3Fd");
}

// Go: TestVaultClient_ReadVaultKVv2, the failures, and Test_vaultSecretPath.
#[tokio::test]
async fn failures_of_the_answer_are_reported() {
  let tests = [
    (foo(), 404, "", "vault secret secret/foo not found"),
    (bare(), 404, "", "vault secret secret not found"),
    (foo(), 400, " boom\n", "vault returned 400 for secret/foo: boom"),
    (
      foo(),
      200,
      r#"{"data":{"data":{"other":"x"}}}"#,
      r#"vault secret secret/foo has no key "password""#,
    ),
    (
      bare(),
      200,
      r#"{"data":{"data":{"other":"x"}}}"#,
      r#"vault secret secret has no key "password""#,
    ),
    (
      foo(),
      200,
      r#"{"data":{"data":{"password":42}}}"#,
      r#"vault secret secret/foo key "password" is not a string"#,
    ),
    (
      bare(),
      200,
      r#"{"data":{"data":{"password":null}}}"#,
      r#"vault secret secret key "password" is not a string"#,
    ),
    (
      foo(),
      200,
      r#"{"data":{"data":{"password":""}}}"#,
      r#"vault secret secret/foo key "password" is empty"#,
    ),
    (
      bare(),
      200,
      r#"{"data":{"data":{"password":""}}}"#,
      r#"vault secret secret key "password" is empty"#,
    ),
    (foo(), 200, "{}", "vault secret secret/foo has no data"),
    (foo(), 200, r#"{"data":{"data":null}}"#, "vault secret secret/foo has no data"),
    (foo(), 200, "[]", "vault secret secret/foo has no data"),
  ];
  for (secret, status, body, want) in tests {
    let vault = Vault::start(vec![answer(status, body), answer(200, SECRET)]).await;
    let client = vault.client().backoff(fast());
    let err = read(&client, &secret).await.expect_err(want);
    assert_eq!(err.to_string(), want);
    assert_eq!(vault.seen().len(), 1, "{want}: no retry");
  }
}

// Go: TestVaultClient_ReadVaultKVv2 "non 2xx status" and "bad json": both are retried
// now and fail when the retries run out.
#[tokio::test]
async fn failures_that_are_retried_end_with_the_last_one() {
  let vault = Vault::start(vec![answer(500, "boom")]).await;
  let err = read(&vault.client(), &foo()).await.expect_err("500");
  assert!(matches!(&err, Error::Api { status: 500, message, .. } if message == "boom"));
  assert_eq!(err.to_string(), "vault returned 500 for secret/foo: boom");
  let vault = Vault::start(vec![answer(200, "not-json")]).await;
  let err = read(&vault.client(), &foo()).await.expect_err("bad json");
  assert!(matches!(err, Error::Json(_)), "{err:?}");
  assert!(err.to_string().starts_with("decode vault response: "), "{err}");
}

#[tokio::test]
async fn retriable_answers_are_repeated() {
  for (status, body) in [
    (408, "late"),
    (429, "slow down"),
    (500, "boom"),
    (503, "sealed"),
    (599, "edge"),
    (200, "{"),
  ] {
    let vault = Vault::start(vec![answer(status, body), answer(200, SECRET)]).await;
    let client = vault.client().backoff(fast());
    assert_eq!(read(&client, &foo()).await.expect("second try"), "hunter2", "{status}");
    assert_eq!(vault.seen().len(), 2, "{status}");
  }
}

#[tokio::test]
async fn other_failure_statuses_are_not_repeated() {
  for status in [300, 400, 401, 403, 404, 405, 499] {
    let vault = Vault::start(vec![answer(status, "no"), answer(200, SECRET)]).await;
    let client = vault.client().backoff(fast());
    read(&client, &foo()).await.expect_err("a failure");
    assert_eq!(vault.seen().len(), 1, "{status}");
  }
}

#[tokio::test]
async fn retry_after_pauses_the_retry() {
  let date = httpdate::fmt_http_date(now() + Duration::from_secs(1));
  let cases = [(408, "1".to_owned()), (429, "1".to_owned()), (503, date)];
  // The cases run at once, so the pauses cost the time of one.
  let cases = cases.map(|(status, after)| async move {
    let first = Answer(status, "wait", Some(after.clone()));
    let vault = Vault::start(vec![first, answer(200, SECRET)]).await;
    let log = SharedBuf::default();
    let client = vault
      .client()
      .backoff(fast().max_retries_time(Duration::from_secs(5)))
      .stderr(Output::writer(log.clone()));
    assert_eq!(read(&client, &foo()).await.expect("second try"), "hunter2");
    // The line tells the wait that the client chose: the pause of the header and the
    // backoff of a millisecond, not the pause twice; the gap shows that it was waited.
    let text = log.text();
    assert!(text.contains(", sleep 1.001s,"), "{after}: {text}");
    let seen = vault.seen();
    assert_eq!(seen.len(), 2, "{after}");
    let gap = seen[1].at - seen[0].at;
    assert!(gap >= Duration::from_secs(1), "{after}: {gap:?}");
  });
  tokio::time::timeout(PATIENCE, join_all(cases)).await.expect("in time");
}

#[tokio::test]
async fn unusable_or_huge_retry_after_values_add_no_pause_or_end_the_budget() {
  let first = Answer(429, "wait", Some("soon".to_owned()));
  let vault = Vault::start(vec![first, answer(200, SECRET)]).await;
  // The watchdogs catch a wait of the pause or of the budget; the answers check the
  // outcome.
  let client = vault.client().backoff(fast());
  let soon = tokio::time::timeout(PATIENCE, read(&client, &foo())).await;
  soon.expect("in time").expect("second try");
  for after in ["3600", "99999999999999999999999"] {
    let first = Answer(429, "wait", Some(after.to_owned()));
    let vault = Vault::start(vec![first, answer(200, SECRET)]).await;
    let client = vault.client().backoff(Backoff::new());
    let late = tokio::time::timeout(PATIENCE, read(&client, &foo())).await;
    let err = late.expect("in time").expect_err(after);
    assert!(matches!(err, Error::Api { status: 429, .. }), "{after}: {err:?}");
    assert_eq!(vault.seen().len(), 1, "{after}");
  }
}

#[test]
fn retry_after_takes_seconds_or_a_date() {
  let later = httpdate::fmt_http_date(now() + Duration::from_secs(90));
  let earlier = httpdate::fmt_http_date(now() - Duration::from_secs(90));
  assert_eq!(retry_after("12", now()), Some(Duration::from_secs(12)));
  assert_eq!(retry_after("99999999999999999999999", now()), Some(Duration::MAX));
  assert_eq!(retry_after(&later, now()), Some(Duration::from_secs(90)));
  assert_eq!(retry_after(&earlier, now()), Some(Duration::ZERO));
  assert_eq!(retry_after("", now()), None);
  assert_eq!(retry_after("-5", now()), None);
}

#[tokio::test]
async fn the_budget_runs_out_on_repeated_failures() {
  let vault = Vault::start(vec![answer(502, "bad gateway")]).await;
  let budget = fast().max_retries_time(Duration::from_millis(20));
  let log = SharedBuf::default();
  let client = vault.client().backoff(budget).stderr(Output::writer(log.clone()));
  let err = read(&client, &foo()).await.expect_err("the budget runs out");
  assert!(matches!(err, Error::Api { status: 502, .. }), "{err:?}");
  assert!(vault.seen().len() > 3);
  let line =
    "==> vault read secret/foo failed: vault returned 502 for secret/foo: bad gateway";
  assert!(log.text().starts_with(line), "{}", log.text());
}

#[tokio::test(start_paused = true)]
async fn an_invalid_backoff_is_reported() {
  let vault = Vault::start(vec![answer(200, SECRET)]).await;
  let client = vault.client().backoff(Backoff::new().step(Duration::ZERO));
  let err = read(&client, &foo()).await.expect_err("zero step");
  assert!(
    matches!(&err, Error::Invalid(text) if text == "backoff: zero step"),
    "{err:?}"
  );
}

// Go: TestVaultClient_ReadVaultKVv2ConnectionRefused; a network failure is retried.
#[tokio::test]
async fn network_failures_are_retried() {
  let (url, _held) = refused_url();
  let err = read(&test_client(&url), &foo()).await.expect_err("refused");
  assert!(matches!(err, Error::Http(net::Error::Http(_))), "{err:?}");
  assert!(err.source().is_some());
  let none: &'static [u8] = b"";
  let ok: &'static [u8] = concat!(
    "HTTP/1.1 200 OK\r\nContent-Length: 40\r\n\r\n",
    r#"{"data":{"data":{"password":"hunter2"}}}"#
  )
  .as_bytes();
  let (url, connections) = raw_server(vec![none, ok]).await;
  let value = read(&test_client(&url).backoff(fast()), &foo()).await.expect("second try");
  assert_eq!(value, "hunter2");
  assert_eq!(connections.load(Ordering::SeqCst), 2);
}

// Go: TestVaultClient_ReadVaultKVv2BodyReadError, for a secret and for an error body.
#[tokio::test]
async fn a_broken_body_is_a_failure() {
  let replies: [(&'static [u8], usize); 3] = [
    (b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nshort", 2),
    (b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 100\r\n\r\nshort", 2),
    (b"HTTP/1.1 403 Forbidden\r\nContent-Length: 100\r\n\r\nshort", 1),
  ];
  for (reply, want) in replies {
    let ok: &'static [u8] = concat!(
      "HTTP/1.1 200 OK\r\nContent-Length: 40\r\n\r\n",
      r#"{"data":{"data":{"password":"hunter2"}}}"#,
    )
    .as_bytes();
    let (url, connections) = raw_server(vec![reply, ok]).await;
    let result = read(&test_client(&url).backoff(fast()), &foo()).await;
    if want == 1 {
      assert!(matches!(result, Err(Error::Http(_))), "{result:?}");
    } else {
      assert_eq!(result.expect("second try"), "hunter2");
    }
    assert_eq!(connections.load(Ordering::SeqCst), want);
  }
  let limited: &'static [u8] = concat!(
    "HTTP/1.1 429 Too Many Requests\r\nRetry-After: 2\r\n",
    "Content-Length: 100\r\n\r\nshort",
  )
  .as_bytes();
  let ok: &'static [u8] = concat!(
    "HTTP/1.1 200 OK\r\nContent-Length: 40\r\n\r\n",
    r#"{"data":{"data":{"password":"hunter2"}}}"#,
  )
  .as_bytes();
  let (url, connections, accepted) = raw_server_timed(vec![limited, ok]).await;
  let log = SharedBuf::default();
  let client = test_client(&url)
    .backoff(fast().max_retries_time(Duration::from_secs(10)))
    .stderr(Output::writer(log.clone()));
  let value = read(&client, &foo()).await;
  assert_eq!(value.expect("after the pause"), "hunter2");
  assert_eq!(connections.load(Ordering::SeqCst), 2);
  // The line tells the wait that the client chose, the pause of the header and the
  // backoff of a millisecond; the gap shows that it was waited.
  let text = log.text();
  assert!(text.contains(", sleep 2.001s,"), "{text}");
  let accepted = accepted.lock().expect("moments lock").clone();
  let gap = accepted[1] - accepted[0];
  assert!(gap >= Duration::from_secs(2), "{gap:?}");
}

// The attempt timeout covers the body: a hanging body of a final status stops the read,
// others are repeated. Real time, as virtual time could skip the timeout before the
// status is known; 2 s leave a loaded host room.
#[tokio::test]
async fn hanging_bodies_time_out() {
  for (status, repeated) in [(200, true), (500, true), (403, false)] {
    let requests = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&requests);
    let server = Server::start(move |_| {
      counter.fetch_add(1, Ordering::SeqCst);
      async move { slow(status, None, Duration::from_millis(50)) }.boxed()
    })
    .await;
    // The budget counts pauses only, so a short one keeps the attempts few.
    let budget = fast().max_retries_time(Duration::from_millis(1));
    let client = test_client(&server.url("/")).backoff(budget);
    let client = client.timeout(Duration::from_secs(2));
    let err = read(&client, &foo()).await.expect_err("hanging body");
    assert!(
      matches!(err, Error::Timeout { what: "vault request", .. }),
      "{status}: {err:?}"
    );
    assert_eq!(requests.load(Ordering::SeqCst) > 1, repeated, "{status}");
  }
}

// Statuses outside 100-599 still end the read: Go treated anything not 2xx alike, and 5xx
// alone is repeated.
#[tokio::test]
async fn statuses_above_599_are_not_repeated() {
  let replies: Vec<&'static [u8]> = vec![
    b"HTTP/1.1 600 X\r\nContent-Length: 2\r\nConnection: close\r\n\r\nno",
    b"HTTP/1.1 999 X\r\nContent-Length: 2\r\nConnection: close\r\n\r\nno",
    b"HTTP/1.1 700 X\r\nContent-Length: 2\r\nConnection: close\r\n\r\nno",
  ];
  for reply in replies {
    let (url, connections) = raw_server(vec![reply]).await;
    let client = test_client(&url).backoff(fast());
    let err = read(&client, &foo()).await.expect_err("a failure");
    assert!(matches!(err, Error::Api { status: 600..=999, .. }), "{err:?}");
    assert_eq!(connections.load(Ordering::SeqCst), 1, "{reply:?}");
  }
}

#[tokio::test]
async fn an_error_body_is_cut_at_the_limit() {
  let long: &'static str = Box::leak("x".repeat(ERROR_BODY_LIMIT + 100).into_boxed_str());
  let vault = Vault::start(vec![answer(400, long)]).await;
  let err = read(&vault.client(), &foo()).await.expect_err("400");
  assert!(
    matches!(&err, Error::Api { message, .. } if message.len() == ERROR_BODY_LIMIT)
  );
}

// Go: the default timeout of 30 seconds of the HTTP client; the attempt is repeated.
#[tokio::test(start_paused = true)]
async fn an_attempt_without_a_timeout_is_limited_to_30_seconds() {
  let hits = Arc::new(AtomicUsize::new(0));
  // The clock is held until each attempt reaches the server. The second attempt starts
  // when the first one has run out and the pause of 1 ms has passed, so its hold starts
  // then too.
  let holder = Arc::new(Mutex::new(Some(hold_clock())));
  let counter = Arc::clone(&hits);
  let server = Server::start(move |_| {
    let first = counter.fetch_add(1, Ordering::SeqCst) == 0;
    drop(holder.lock().expect("hold lock").take());
    if first {
      let holder = Arc::clone(&holder);
      tokio::spawn(async move {
        sleep(DEFAULT_TIMEOUT + Duration::from_millis(1)).await;
        *holder.lock().expect("hold lock") = Some(hold_clock());
      });
    }
    std::future::pending::<Reply>().boxed()
  })
  .await;
  let long = Duration::from_secs(3600);
  let timeouts = Timeouts { response_header: long, ..Timeouts::default() };
  let backoff = Backoff::new()
    .max_retries_time(Duration::from_millis(1))
    .initial(Duration::from_millis(1))
    .step(Duration::from_millis(1))
    .cap(Duration::from_millis(1));
  let client = Client::new(server.url("/").as_str(), "s.token")
    .backoff(backoff)
    .stderr(Output::Null)
    .proxy(Proxy::Direct)
    .timeouts(timeouts);
  let start = Instant::now();
  let err = read(&client, &foo()).await.expect_err("attempt timeout");
  assert!(matches!(err, Error::Timeout { limit, .. } if limit == DEFAULT_TIMEOUT));
  assert_eq!(err.to_string(), "vault request exceeded 30s");
  assert_eq!(hits.load(Ordering::SeqCst), 2);
  assert!(start.elapsed() >= Duration::from_secs(60), "{:?}", start.elapsed());
  assert!(start.elapsed() < Duration::from_secs(61), "{:?}", start.elapsed());
}

#[tokio::test]
async fn slow_answers_time_out() {
  let server = Server::start(|_| std::future::pending::<Reply>().boxed()).await;
  // The server stays silent, so short real limits cannot be beaten by an answer.
  let client = test_client(&server.url("/")).timeout(Duration::from_millis(300));
  let err = tokio::time::timeout(PATIENCE, read(&client, &foo()))
    .await
    .expect("in time")
    .expect_err("attempt timeout");
  assert!(matches!(err, Error::Timeout { what: "vault request", .. }), "{err:?}");
  assert_eq!(err.to_string(), "vault request exceeded 300ms");
  let short =
    Timeouts { response_header: Duration::from_millis(300), ..Timeouts::default() };
  let err =
    read(&test_client(&server.url("/")).timeouts(short), &foo()).await.expect_err("net");
  assert!(matches!(err, Error::Timeout { .. }), "{err:?}");
  let server =
    Server::start(|_| async { slow(200, None, Duration::from_secs(10)) }.boxed()).await;
  let stall =
    Timeouts { response_stall: Duration::from_millis(300), ..Timeouts::default() };
  let err = read(&test_client(&server.url("/")).timeouts(stall), &foo())
    .await
    .expect_err("stall");
  assert!(matches!(err, Error::Stalled(_)), "{err:?}");
}

// Go: TestVaultClient_ReadVaultKVv2ContextCanceled; nothing is sent.
#[tokio::test(start_paused = true)]
async fn a_canceled_token_sends_nothing() {
  let vault = Vault::start(vec![answer(200, SECRET)]).await;
  let token = CancellationToken::new();
  token.cancel();
  let err = vault.client().read(&token, &foo()).await.expect_err("canceled");
  assert!(matches!(err, Error::Canceled { last: None }), "{err:?}");
  assert!(vault.seen().is_empty());
}

#[tokio::test]
async fn cancellation_ends_an_attempt_or_a_pause() {
  let token = CancellationToken::new();
  let cancel = token.clone();
  // The cancellation comes once the attempt has reached the server.
  let server = Server::start(move |_| {
    cancel.cancel();
    async { slow(200, None, Duration::from_secs(10)) }.boxed()
  })
  .await;
  let err =
    test_client(&server.url("/")).read(&token, &foo()).await.expect_err("canceled");
  assert!(matches!(err, Error::Canceled { last: None }), "{err:?}");
  let vault = Vault::start(vec![Answer(500, "boom", Some("60".to_owned()))]).await;
  let token = CancellationToken::new();
  let log = SharedBuf::default();
  let budget = fast().max_retries_time(Duration::from_secs(120));
  let client = vault.client().backoff(budget).stderr(Output::writer(log.clone()));
  let secret = foo();
  let reading = client.read(&token, &secret);
  // The line of the failure is written just before the pause of a minute.
  let cancel = async {
    let failed = eventually(|| log.text().contains("==> vault read secret/foo failed"));
    assert!(failed.await, "no failure line: {}", log.text());
    token.cancel();
  };
  // The line has its own patience inside, the end of the canceled read another one.
  let (result, ()) =
    tokio::time::timeout(PATIENCE * 2, async { tokio::join!(reading, cancel) })
      .await
      .expect("in time");
  let err = result.expect_err("pause");
  // The line announced the pause of a minute before it began, and one request shows that
  // the cancellation came in it.
  let text = log.text();
  assert!(!announced_below(&text, 30.0), "{text}");
  assert_eq!(vault.seen().len(), 1);
  let Error::Canceled { last: Some(last) } = &err else {
    panic!("canceled with the last failure: {err:?}");
  };
  assert!(matches!(**last, Error::Api { status: 500, .. }), "{last:?}");
  assert_eq!(err.to_string(), "vault read canceled");
  assert!(err.source().is_some());
}

// Fix of Go: a redirect to another origin does not carry the token.
#[tokio::test]
async fn the_token_does_not_follow_a_redirect_to_another_origin() {
  let target = Vault::start(vec![answer(200, SECRET)]).await;
  let location = target.server.url("/v1/secret/data/foo").to_string();
  let origin = Server::start(move |_| {
    let mut reply = text(307, "");
    let value = HeaderValue::from_str(&location).expect("header value");
    reply.headers_mut().insert(header::LOCATION, value);
    async move { reply }.boxed()
  })
  .await;
  let value = read(&test_client(&origin.url("/")), &foo()).await.expect("redirected");
  assert_eq!(value, "hunter2");
  let seen = target.seen();
  assert!(seen[0].headers.get(header::AUTHORIZATION).is_none());
  assert!(seen[0].headers.get("x-vault-token").is_none());
}
