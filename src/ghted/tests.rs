//! Tests of the GitHub client core and the helpers that publishing and downloads reuse.
//! Tests that send requests run in real time; time is virtual only in tests that stop
//! before the first request.

// cspell:ignore ghted httpdate octet ratelimit reqwest hyper Unsync unsync

use std::collections::VecDeque;
use std::convert::Infallible;
use std::error::Error as _;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use futures_util::FutureExt;
use futures_util::future::join_all;
use futures_util::stream::{self, StreamExt};
use http_body_util::{BodyExt, StreamBody};
use hyper::body::{Frame, Incoming};
use reqwest::header::{self, HeaderMap, HeaderName, HeaderValue};
use reqwest::{Method, Url};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpSocket};
use tokio::time::{Instant, sleep};
use tokio_util::sync::CancellationToken;

use super::{
  ACCEPT_JSON, API_VERSION, Asset, Attempt, Call, Client, DEFAULT_API_URL,
  DEFAULT_UPLOAD_URL, Error, FromJson, Payload, Release, Reply, Result, Tag, next_link,
  rate_limit, valid_segment,
};
use crate::exec::tests::{PATIENCE, eventually};
use crate::net::tests::{Reply as Response, Server, slow, text};
use crate::net::{self, ERROR_BODY_LIMIT, Proxy, Timeouts};
use crate::retry::Backoff;
use crate::tests::SharedBuf;
use crate::{Output, retry};

const NOW_SECS: u64 = 1_700_000_000;

/// Backoff of milliseconds with a budget of a second.
pub(crate) fn fast() -> Backoff {
  Backoff::new()
    .max_retries_time(Duration::from_secs(1))
    .initial(Duration::from_millis(1))
    .step(Duration::from_millis(1))
    .cap(Duration::from_millis(1))
}

/// Backoff of a few milliseconds, for tests that run the budget out.
fn short() -> Backoff {
  fast().max_retries_time(Duration::from_millis(5))
}

/// Backoff without retries.
pub(crate) fn no_retries() -> Backoff {
  Backoff::new().max_retries_time(Duration::ZERO)
}

/// The fixed clock of the tests, [`NOW_SECS`] after the epoch.
pub(crate) fn now() -> SystemTime {
  UNIX_EPOCH + Duration::from_secs(NOW_SECS)
}

/// Client of the repository `o/r` for a local server, without retries and progress.
pub(crate) fn test_client(url: &Url) -> Client {
  Client::new("o/r")
    .token("token")
    .api_url(url.as_str())
    .upload_url(url.as_str())
    .backoff(no_retries())
    .no_progress(true)
    .stderr(Output::Null)
    .proxy(Proxy::Direct)
    .clock(now)
}

/// A request that [`Sequence`] expects and the answer it gives.
///
/// `{base}` in the body and in header values becomes the address of the server.
pub(crate) struct Step {
  method: &'static str,
  path: String,
  status: u16,
  body: String,
  headers: Vec<(&'static str, String)>,
  accept: &'static str,
}

impl Step {
  /// Expects `method` with `path` and its query and answers `status` with `body`.
  pub(crate) fn new(method: &'static str, path: &str, status: u16, body: &str) -> Self {
    Self {
      method,
      path: path.to_owned(),
      status,
      body: body.to_owned(),
      headers: vec![],
      accept: ACCEPT_JSON,
    }
  }

  /// Adds a header to the answer.
  pub(crate) fn header(mut self, name: &'static str, value: impl Into<String>) -> Self {
    self.headers.push((name, value.into()));
    self
  }

  /// Expects this `Accept` instead of the JSON one.
  pub(crate) fn accept(mut self, accept: &'static str) -> Self {
    self.accept = accept;
    self
  }
}

/// A request that reached [`Sequence`].
#[derive(Clone)]
pub(crate) struct Recorded {
  pub(crate) at: Instant,
  pub(crate) method: String,
  pub(crate) target: String,
  pub(crate) headers: HeaderMap,
  pub(crate) body: Vec<u8>,
}

struct State {
  steps: VecDeque<Step>,
  auth: Option<String>,
  errors: Vec<String>,
  requests: Vec<Recorded>,
}

/// Local GitHub that answers its steps in order and checks every request.
pub(crate) struct Sequence {
  server: Server,
  state: Arc<Mutex<State>>,
}

impl Sequence {
  /// Starts the server; `Authorization` is expected to be `Bearer token`.
  pub(crate) async fn start(steps: Vec<Step>) -> Self {
    let state = Arc::new(Mutex::new(State {
      steps: steps.into(),
      auth: Some("Bearer token".to_owned()),
      errors: vec![],
      requests: vec![],
    }));
    let shared = Arc::clone(&state);
    let server = Server::start(move |request| {
      let state = Arc::clone(&shared);
      async move { handle(&state, request).await }.boxed()
    })
    .await;
    Self { server, state }
  }

  /// Expects this `Authorization` value, or none.
  pub(crate) fn auth(self, auth: Option<&str>) -> Self {
    self.state.lock().expect("state lock").auth = auth.map(str::to_owned);
    self
  }

  /// Returns the URL of `path` on the server.
  pub(crate) fn url(&self, path: &str) -> Url {
    self.server.url(path)
  }

  /// Returns the number of requests that arrived.
  pub(crate) fn calls(&self) -> usize {
    self.state.lock().expect("state lock").requests.len()
  }

  /// Returns the requests that arrived.
  pub(crate) fn requests(&self) -> Vec<Recorded> {
    self.state.lock().expect("state lock").requests.clone()
  }

  /// Panics when a request did not match or a step was not used.
  pub(crate) fn check(&self) {
    let state = self.state.lock().expect("state lock");
    let mut errors = state.errors.clone();
    errors.extend(state.steps.iter().map(|step| {
      format!("step not used: {} {} -> {}", step.method, step.path, step.status)
    }));
    assert!(errors.is_empty(), "sequence errors:\n{}", errors.join("\n"));
  }
}

fn header_text(headers: &HeaderMap, name: header::HeaderName) -> Option<String> {
  headers.get(name).map(|value| value.to_str().expect("ASCII header").to_owned())
}

async fn handle(state: &Mutex<State>, request: hyper::Request<Incoming>) -> Response {
  let (parts, body) = request.into_parts();
  let body = body.collect().await.expect("request body arrives").to_bytes();
  let host = header_text(&parts.headers, header::HOST).expect("Host header");
  let base = format!("http://{host}"); // DevSkim: ignore DS137138
  let target = parts.uri.path_and_query().map_or("", |target| target.as_str());
  let mut state = state.lock().expect("state lock");
  let step = state.steps.pop_front();
  let mut errors = vec![];
  let got = format!("{} {target}", parts.method);
  let accept = step.as_ref().map_or(ACCEPT_JSON, |step| step.accept);
  match &step {
    Some(step) if got == format!("{} {}", step.method, step.path) => {}
    Some(step) => errors.push(format!("got {got}, want {} {}", step.method, step.path)),
    None => errors.push(format!("unexpected request {got}")),
  }
  let auth = header_text(&parts.headers, header::AUTHORIZATION);
  if auth != state.auth {
    errors.push(format!("{got}: Authorization {auth:?}, want {:?}", state.auth));
  }
  if header_text(&parts.headers, header::ACCEPT).as_deref() != Some(accept) {
    errors.push(format!("{got}: Accept is not {accept}"));
  }
  let version = HeaderName::from_static("x-github-api-version");
  if header_text(&parts.headers, version).as_deref() != Some(API_VERSION) {
    errors.push(format!("{got}: wrong X-GitHub-Api-Version"));
  }
  if !parts.headers.contains_key(header::USER_AGENT) {
    errors.push(format!("{got}: no User-Agent"));
  }
  state.errors.extend(errors);
  state.requests.push(Recorded {
    at: Instant::now(),
    method: parts.method.to_string(),
    target: target.to_owned(),
    headers: parts.headers.clone(),
    body: body.to_vec(),
  });
  let Some(step) = step else {
    return text(500, "unexpected request");
  };
  let mut reply = text(step.status, &step.body.replace("{base}", &base));
  for (name, value) in &step.headers {
    let name = HeaderName::from_bytes(name.as_bytes()).expect("header name");
    let value = HeaderValue::from_str(&value.replace("{base}", &base)).expect("value");
    reply.headers_mut().append(name, value);
  }
  reply
}

fn http_url(addr: SocketAddr) -> Url {
  Url::parse(&format!("http://{addr}/")).expect("URL parses") // DevSkim: ignore DS137138
}

/// Local TCP server that answers each connection with the next raw reply, the last one
/// repeating, and closes it; an empty reply gives no answer. Counts connections.
pub(crate) async fn raw_server(replies: Vec<&'static [u8]>) -> (Url, Arc<AtomicUsize>) {
  let (url, connections, _) = raw_server_timed(replies).await;
  (url, connections)
}

/// Like [`raw_server`], and gives the moments the connections were accepted.
pub(crate) async fn raw_server_timed(
  replies: Vec<&'static [u8]>,
) -> (Url, Arc<AtomicUsize>, Arc<Mutex<Vec<Instant>>>) {
  let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.expect("bind a port");
  let addr = listener.local_addr().expect("local address of the listener");
  let url = http_url(addr);
  let connections = Arc::new(AtomicUsize::new(0));
  let counter = Arc::clone(&connections);
  let moments = Arc::new(Mutex::new(Vec::new()));
  let accepted = Arc::clone(&moments);
  tokio::spawn(async move {
    loop {
      let (mut stream, _) = listener.accept().await.expect("accept a connection");
      accepted.lock().expect("moments lock").push(Instant::now());
      let at = counter.fetch_add(1, Ordering::SeqCst).min(replies.len() - 1);
      let mut request = Vec::new();
      let mut chunk = [0_u8; 4096];
      let head = loop {
        if let Some(end) = request.windows(4).position(|window| window == b"\r\n\r\n") {
          break end + 4;
        }
        match stream.read(&mut chunk).await {
          Ok(0) | Err(_) => break request.len(),
          Ok(count) => request.extend_from_slice(&chunk[..count]),
        }
      };
      let head_text = String::from_utf8_lossy(&request[..head]).to_lowercase();
      let length = head_text
        .lines()
        .find_map(|line| line.strip_prefix("content-length:"))
        .map_or(0, |value| value.trim().parse::<usize>().expect("length is a number"));
      while request.len() < head + length {
        match stream.read(&mut chunk).await {
          Ok(0) | Err(_) => break,
          Ok(count) => request.extend_from_slice(&chunk[..count]),
        }
      }
      let _ = stream.write_all(replies[at]).await;
      let _ = stream.shutdown().await;
    }
  });
  (url, connections, moments)
}

// jscpd:ignore-start
/// URL of a local port that refuses connections, with the socket that holds the port.
fn refused_url() -> (Url, TcpSocket) {
  let socket = TcpSocket::new_v4().expect("socket is created");
  socket.bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).expect("bind a local port");
  let addr = socket.local_addr().expect("local address of the socket");
  (http_url(addr), socket)
}
// jscpd:ignore-end

const LATEST: &str = "/repos/o/r/releases/latest";
const NO_TOKEN: &str = "token is empty and anonymous mode is off";
const OK_REPLY: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}";
const NO_REPLY: &[u8] = b"";
const RELEASE: &str = r#"{"id":7,"tag_name":"v1","name":"One","body":"text","draft":true,
"prerelease":true,"html_url":"https://h/r","upload_url":"https://u/{?name}","extra":[1],
"assets":[{"id":3,"name":"a.tgz","size":12,"browser_download_url":"https://h/a",
"url":"https://api/a","digest":"sha256:ab","extra":1}]}"#;

async fn run(client: &Client, call: Call) -> Result<Reply> {
  let session = client.session().expect("settings are valid");
  session.send(&CancellationToken::new(), call).await
}

async fn get(client: &Client, url: Url) -> Result<Reply> {
  run(client, Call::get(url)).await
}

fn api(status: u16, message: &str) -> String {
  Error::Api { status, message: message.to_owned() }.to_string()
}

fn call_with(method: Method, url: Url, payload: Payload, read: bool) -> Call {
  Call { method, url, accept: ACCEPT_JSON, payload, read }
}

#[test]
fn client_has_documented_defaults() {
  let client = Client::new("o/r");
  assert_eq!(client.repo, "o/r");
  assert_eq!(client.token, None);
  assert!(!client.anonymous);
  assert_eq!(client.api_url, DEFAULT_API_URL);
  assert_eq!(client.upload_url, DEFAULT_UPLOAD_URL);
  assert_eq!(client.backoff, Backoff::default());
  assert!(!client.no_progress);
  assert_eq!(client.timeouts.connect, Duration::from_secs(11));
  assert_eq!(client.proxy, Proxy::System);
  let err = client.session().err().expect("a token is required");
  assert!(matches!(err, Error::Invalid(NO_TOKEN)), "{err}");
}

#[test]
fn client_setters_overwrite_and_clean_values() {
  let client = Client::new(String::from("o/r"))
    .token("first")
    .token("  second\t")
    .api_url("https://a/x//")
    .api_url("https://b/y///")
    .upload_url("https://c/")
    .upload_url("https://d/z//")
    .backoff(no_retries())
    .no_progress(true)
    .no_progress(false)
    .anonymous(true)
    .anonymous(false);
  assert_eq!(client.token.as_deref(), Some("second"));
  assert!(!client.anonymous);
  assert!(Client::new("o/r").anonymous(true).anonymous);
  assert_eq!(client.api_url, "https://b/y");
  assert_eq!(client.upload_url, "https://d/z");
  assert_eq!(client.backoff, no_retries());
  assert!(!client.no_progress);
  assert_eq!(Client::new("o/r").token("   ").token, None);
  assert_eq!(Client::new("o/r").api_url("///").api_url, "");
}

#[test]
fn session_rejects_invalid_repositories() {
  let tests =
    ["owner", "o/r/x", "/r", "o/", "", "o/.", "../r", "o r/x", "o/r?x", "o/./r", "ö/r"];
  for repo in tests {
    let err = Client::new(repo).session().err().expect("the repository is invalid");
    assert!(
      matches!(err, Error::Invalid("repository must be owner/name")),
      "{repo:?}: {err}"
    );
  }
  for repo in ["o/r", "a.b_c-d/E-9.x", "o/.hidden", "o/r..x"] {
    assert!(Client::new(repo).anonymous(true).session().is_ok(), "{repo}");
  }
}

#[test]
fn session_requires_a_token_unless_anonymous() {
  let missing = [
    ("repository only", Client::new("o/r")),
    ("anonymous off", Client::new("o/r").anonymous(false)),
    ("blank token", Client::new("o/r").token(" \t\n")),
    ("anonymous turned off again", Client::new("o/r").anonymous(true).anonymous(false)),
  ];
  for (name, client) in missing {
    let err = client.session().err().expect("a token is required");
    assert!(matches!(err, Error::Invalid(NO_TOKEN)), "{name}: {err}");
  }
  let allowed = [
    ("anonymous", Client::new("o/r").anonymous(true)),
    ("anonymous with a blank token", Client::new("o/r").token("  ").anonymous(true)),
    ("token", Client::new("o/r").token("t")),
  ];
  for (name, client) in allowed {
    assert!(client.session().is_ok(), "{name}");
  }
}

#[test]
fn session_rejects_invalid_base_urls() {
  let tests = [
    "",
    "https://[",
    "ftp://h",
    "https://h?x=1",
    "https://h#f",
    "mailto:a@b",
    "http:///api/v3", // DevSkim: ignore DS137138
    "https:///x",
    "http:/api",
    "http:\\\\api",
    "https://user@h",
    "https://user:pw@h",
    "https://:pw@h",
    "http://\n/api/v3", // DevSkim: ignore DS137138
    "http://\t/api",    // DevSkim: ignore DS137138
    "https://\r/x",
    "https://h/a\nb",
  ];
  for url in tests {
    let err = Client::new("o/r").api_url(url).session().err().expect("API URL is bad");
    let want = "API URL must be an http or https base URL";
    assert!(matches!(&err, Error::Invalid(text) if *text == want), "{url:?}: {err}");
    let err =
      Client::new("o/r").upload_url(url).session().err().expect("upload URL is bad");
    let want = "upload URL must be an http or https base URL";
    assert!(matches!(&err, Error::Invalid(text) if *text == want), "{url:?}: {err}");
  }
  let accepted = [
    "https://host/api/v3/",
    "HTTPS://h",
    "http://h:8080/api", // DevSkim: ignore DS137138
  ];
  for url in accepted {
    let client = Client::new("o/r").anonymous(true);
    assert!(client.api_url(url).session().is_ok(), "{url}");
    let client = Client::new("o/r").anonymous(true);
    assert!(client.upload_url(url).session().is_ok(), "{url}");
  }
}

#[test]
fn session_rejects_a_token_that_is_no_header_value() {
  let client = Client::new("o/r").token("a\nb");
  let err = client.session().err().expect("the token is bad");
  assert!(matches!(err, Error::Invalid("token is not a valid header value")));
  assert!(!err.to_string().contains("a\nb"), "{err}");
}

#[test]
fn session_marks_the_token_sensitive() {
  let client = Client::new("o/r").token(" t ");
  let session = client.session().expect("settings are valid");
  let headers = session.headers(ACCEPT_JSON);
  let auth = headers.get(header::AUTHORIZATION).expect("Authorization is set");
  assert_eq!(auth, "Bearer t");
  assert!(auth.is_sensitive());
  assert!(!format!("{headers:?}").contains("Bearer"));
}

#[test]
fn session_reports_a_zero_timeout_as_an_http_error() {
  let timeouts = Timeouts { connect: Duration::ZERO, ..Timeouts::default() };
  let client = Client::new("o/r").anonymous(true).timeouts(timeouts);
  let err = client.session().err().expect("zero timeout");
  assert!(matches!(err, Error::Http(net::Error::Invalid("zero timeout"))), "{err}");
}

#[test]
fn errors_display_and_chain() {
  let io = Error::Io(std::io::Error::other("disk"));
  let net = Error::Http(net::Error::Redirects(10));
  let canceled = Error::Canceled { last: Some(Box::new(Error::Json("x".to_owned()))) };
  let tests = [
    (Error::Canceled { last: None }, "GitHub request canceled"),
    (Error::Invalid("bad"), "invalid GitHub client setting: bad"),
    (Error::Api { status: 400, message: "bad".to_owned() }, "GitHub API 400: bad"),
    (
      Error::Timeout { what: "response read", limit: Duration::from_secs(2) },
      "response read exceeded 2s",
    ),
    (Error::Stalled(Duration::from_millis(50)), "response stalled for 50ms"),
    (net, "GitHub request: stopped after 10 redirects"),
    (
      Error::Json("page: expected an array".to_owned()),
      "decode GitHub response: page: expected an array",
    ),
    (Error::Link("loop".to_owned()), "GitHub pagination: loop"),
    (io, "disk"),
  ];
  for (err, want) in &tests {
    assert_eq!(err.to_string(), *want);
  }
  assert!(tests[0].0.source().is_none());
  assert!(tests[2].0.source().is_none());
  assert!(tests[5].0.source().expect("the HTTP error is the source").is::<net::Error>());
  assert!(
    tests[8].0.source().expect("the I/O error is the source").is::<std::io::Error>()
  );
  let source = canceled.source().expect("the last failure is the source");
  assert_eq!(source.to_string(), "decode GitHub response: x");
}

#[test]
fn net_errors_map_to_their_counterparts() {
  assert!(matches!(
    super::from_net(net::Error::Canceled),
    Error::Canceled { last: None }
  ));
  let timeout = net::Error::Timeout { what: "response headers", limit: Duration::MAX };
  assert!(matches!(
    super::from_net(timeout),
    Error::Timeout { what: "response headers", limit } if limit == Duration::MAX
  ));
  let stalled = super::from_net(net::Error::Stalled(Duration::from_secs(3)));
  assert!(matches!(stalled, Error::Stalled(limit) if limit == Duration::from_secs(3)));
  assert!(matches!(super::from_net(net::Error::Redirects(1)), Error::Http(_)));
}

#[test]
fn retry_errors_map_to_their_counterparts() {
  let failed = retry::Error::Failed(Error::Invalid("x"));
  assert!(matches!(super::from_retry(failed), Error::Invalid("x")));
  let canceled = retry::Error::Canceled { last: Some(Error::Invalid("y")) };
  let Error::Canceled { last: Some(last) } = super::from_retry(canceled) else {
    panic!("the cancellation keeps the last failure");
  };
  assert!(matches!(*last, Error::Invalid("y")));
  let invalid = retry::Error::<Error>::Invalid("zero step");
  assert!(matches!(super::from_retry(invalid), Error::Invalid("zero step")));
}

#[test]
fn headers_carry_the_api_conventions() {
  let client = Client::new("o/r").token("abc");
  let headers = client.session().expect("settings are valid").headers(ACCEPT_JSON);
  assert_eq!(headers[header::ACCEPT], "application/vnd.github+json");
  assert_eq!(headers["x-github-api-version"], "2022-11-28");
  assert_eq!(
    headers[header::USER_AGENT],
    concat!("rust-lib-ci/", env!("CARGO_PKG_VERSION"))
  );
  assert_eq!(headers[header::AUTHORIZATION], "Bearer abc");
  let client = Client::new("o/r").anonymous(true);
  let session = client.session().expect("settings are valid");
  let headers = session.headers("application/octet-stream");
  assert_eq!(headers[header::ACCEPT], "application/octet-stream");
  assert!(!headers.contains_key(header::AUTHORIZATION));
}

#[test]
fn repo_urls_escape_every_segment() {
  let client = Client::new("o/r")
    .anonymous(true)
    .api_url("https://h/api/v3/")
    .upload_url("https://u");
  let session = client.session().expect("settings are valid");
  let url = session.repo_url(&["releases", "tags", "v1/2 x?#%"]);
  assert_eq!(
    url.as_str(),
    "https://h/api/v3/repos/o/r/releases/tags/v1%2F2%20x%3F%23%25"
  );
  let url = session.upload_repo_url(&["releases", "7", "assets"]);
  assert_eq!(url.as_str(), "https://u/repos/o/r/releases/7/assets");
  let mut url = session.repo_url(&["releases"]);
  url.query_pairs_mut().append_pair("per_page", "100");
  assert_eq!(url.as_str(), "https://h/api/v3/repos/o/r/releases?per_page=100");
}

#[tokio::test]
async fn trailing_slashes_of_the_base_url_are_cut() {
  let seq = Sequence::start(vec![Step::new("GET", "/api/repos/o/r/x", 200, "{}")]).await;
  let client = test_client(&seq.url("/api//"));
  let session = client.session().expect("settings are valid");
  let url = session.repo_url(&["x"]);
  session.send(&CancellationToken::new(), Call::get(url)).await.expect("request works");
  seq.check();
}

#[tokio::test]
async fn token_is_trimmed_or_left_out() {
  let tests = [
    ("  t  ", false, Some("Bearer t")),
    ("   ", true, None),
    ("  t  ", true, Some("Bearer t")),
  ];
  for (token, anonymous, want) in tests {
    let seq = Sequence::start(vec![Step::new("GET", LATEST, 200, "{}")]).await.auth(want);
    let client = test_client(&seq.url("/")).token(token).anonymous(anonymous);
    get(&client, seq.url(LATEST)).await.expect("request works");
    seq.check();
  }
}

#[tokio::test]
async fn an_anonymous_client_sends_only_a_set_token() {
  let tests = [("empty token", "", None), ("token", "secret", Some("Bearer secret"))];
  for (name, token, want) in tests {
    let seq = Sequence::start(vec![
      Step::new("GET", "/repos/o/r", 200, "{}"),
      Step::new("GET", "/repos/o/r/releases/tags/app-v1", 200, r#"{"id":1}"#),
    ])
    .await
    .auth(want);
    let client = test_client(&seq.url("/")).token(token).anonymous(true);
    let cancel = CancellationToken::new();
    client.check_repository(&cancel).await.expect(name);
    let session = client.session().expect("settings are valid");
    session.release(&cancel, Tag::Name("app-v1")).await.expect(name);
    seq.check();
  }
}

#[tokio::test]
async fn check_repository_reads_only_the_status() {
  let tests = [
    ("readable", 200, r#"{"full_name":"o/r"}"#),
    ("not JSON", 200, "<html>"),
    ("not found", 404, r#"{"message":"Not Found"}"#),
    ("forbidden", 403, r#"{"message":"Forbidden"}"#),
  ];
  for (name, status, body) in tests {
    let seq = Sequence::start(vec![Step::new("GET", "/repos/o/r", status, body)]).await;
    let client = test_client(&seq.url("/")).backoff(fast());
    let result = client.check_repository(&CancellationToken::new()).await;
    if status == 200 {
      assert!(result.is_ok(), "{name}: {result:?}");
    } else {
      let err = result.expect_err(name);
      let Error::Api { status: code, message } = &err else {
        panic!("{name}: {err}");
      };
      assert_eq!(*code, status, "{name}");
      assert_eq!(*message, format!("repository o/r: {body}"), "{name}");
      assert!(err.to_string().contains("o/r"), "{name}: {err}");
    }
    seq.check();
  }
  let truncated_ok: &'static [u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nabc";
  let (url, connections) = raw_server(vec![truncated_ok]).await;
  let client = test_client(&url).backoff(fast());
  let result = client.check_repository(&CancellationToken::new()).await;
  assert!(result.is_ok(), "truncated success body: {result:?}");
  assert_eq!(connections.load(Ordering::SeqCst), 1, "truncated success body");
}

#[tokio::test]
async fn check_repository_keeps_other_errors() {
  let seq = Sequence::start(vec![]).await;
  let cancel = CancellationToken::new();
  let client = Client::new("o/r").api_url(seq.url("/").as_str());
  let err = client.check_repository(&cancel).await.expect_err("no token");
  assert!(matches!(err, Error::Invalid(NO_TOKEN)), "{err}");
  seq.check();
  assert_eq!(seq.calls(), 0);
  let (refused, _held) = refused_url();
  let client = test_client(&refused);
  let err = client.check_repository(&cancel).await.expect_err("refused");
  assert!(matches!(err, Error::Http(_)), "{err}");
}

#[tokio::test(start_paused = true)]
async fn invalid_settings_send_nothing() {
  let seq = Sequence::start(vec![]).await;
  let url = seq.url("/");
  for client in [
    test_client(&url).token("a\nb"),
    test_client(&url).token("   "),
    Client::new("o/r").api_url(url.as_str()).anonymous(false),
    Client::new("o/r/x").api_url(url.as_str()),
    test_client(&url).upload_url("ftp://h"),
    test_client(&url).api_url("http:///api/v3"), // DevSkim: ignore DS137138
    test_client(&url).upload_url("https://user:pw@h"),
    test_client(&url).api_url("http://\n/api/v3"), // DevSkim: ignore DS137138
    test_client(&url).upload_url("https://h/a\nb"),
  ] {
    assert!(matches!(client.session().err(), Some(Error::Invalid(_))));
  }
  seq.check();
  assert_eq!(seq.calls(), 0);
}

#[tokio::test(start_paused = true)]
async fn an_invalid_backoff_fails_before_the_first_request() {
  let seq = Sequence::start(vec![]).await;
  let backoff = Backoff::new().step(Duration::ZERO);
  let client = test_client(&seq.url("/")).backoff(backoff);
  let err = get(&client, seq.url(LATEST)).await.err().expect("the backoff is invalid");
  assert!(matches!(err, Error::Invalid("zero step")), "{err}");
  seq.check();
}

#[tokio::test]
async fn release_latest_parses_every_field() {
  let seq = Sequence::start(vec![Step::new("GET", LATEST, 200, RELEASE)]).await;
  let client = test_client(&seq.url("/"));
  let token = CancellationToken::new();
  let session = client.session().expect("settings are valid");
  let release = session.release(&token, Tag::Latest).await.expect("release is found");
  seq.check();
  let asset = Asset {
    id: 3,
    name: "a.tgz".to_owned(),
    size: 12,
    browser_download_url: "https://h/a".to_owned(),
    url: "https://api/a".to_owned(),
    digest: "sha256:ab".to_owned(),
  };
  let want = Release {
    id: 7,
    tag_name: "v1".to_owned(),
    name: "One".to_owned(),
    body: "text".to_owned(),
    draft: true,
    prerelease: true,
    html_url: "https://h/r".to_owned(),
    upload_url: "https://u/{?name}".to_owned(),
    assets: vec![asset],
  };
  assert_eq!(release, want);
}

#[tokio::test]
async fn releases_and_asset_pages_carry_prerelease_and_digest() {
  let assets = r#"[{"id":1,"digest":"sha256:abc"},{"id":2}]"#;
  let first = format!(r#"{{"id":5,"prerelease":true,"assets":{assets}}}"#);
  let second = r#"{"id":6}"#;
  let seq = Sequence::start(vec![
    Step::new("GET", "/repos/o/r/releases/tags/app-v1", 200, &first),
    Step::new("GET", "/repos/o/r/releases/tags/app-v2", 200, second),
    Step::new("GET", "/repos/o/r/releases/5/assets?per_page=100", 200, assets),
  ])
  .await;
  let client = test_client(&seq.url("/"));
  let session = client.session().expect("settings are valid");
  let cancel = CancellationToken::new();
  let release = session.release(&cancel, Tag::Name("app-v1")).await.expect("app-v1");
  assert_eq!((release.id, release.prerelease, release.assets.len()), (5, true, 2));
  assert_eq!(release.assets[0].digest, "sha256:abc");
  assert_eq!(release.assets[1].digest, "");
  let release = session.release(&cancel, Tag::Name("app-v2")).await.expect("app-v2");
  assert_eq!((release.id, release.prerelease), (6, false));
  assert_eq!(release.assets, Vec::<Asset>::new());
  let mut url = session.repo_url(&["releases", "5", "assets"]);
  url.query_pairs_mut().append_pair("per_page", "100");
  let listed: Vec<Asset> = session.pages(&cancel, url).await.expect("assets");
  assert_eq!(listed.len(), 2);
  assert_eq!(listed[0].digest, "sha256:abc");
  assert_eq!(listed[1].digest, "");
  seq.check();
}

#[tokio::test]
async fn release_by_tag_escapes_the_tag() {
  let path = "/repos/o/r/releases/tags/v2";
  let seq = Sequence::start(vec![
    Step::new("GET", path, 200, r#"{"id":2}"#),
    Step::new("GET", "/repos/o/r/releases/tags/a%2Fb%20c", 200, r#"{"id":3}"#),
  ])
  .await;
  let client = test_client(&seq.url("/"));
  let session = client.session().expect("settings are valid");
  let token = CancellationToken::new();
  let release = session.release(&token, Tag::Name("v2")).await.expect("found");
  assert_eq!(release.id, 2);
  let release = session.release(&token, Tag::Name("a/b c")).await.expect("found");
  assert_eq!(release.id, 3);
  seq.check();
}

#[tokio::test(start_paused = true)]
async fn release_with_an_empty_tag_is_invalid() {
  let seq = Sequence::start(vec![]).await;
  let client = test_client(&seq.url("/"));
  let session = client.session().expect("settings are valid");
  let result = session.release(&CancellationToken::new(), Tag::Name("")).await;
  assert!(matches!(result, Err(Error::Invalid("release tag is empty"))));
  seq.check();
}

#[tokio::test(start_paused = true)]
async fn release_with_an_unusable_tag_is_invalid() {
  let expected = "release tag must not be . or .. or contain tab, LF or CR";
  for tag in ["v1\n", "a\tb", "x\r", ".\n", "..\t", ".", ".."] {
    let seq = Sequence::start(vec![]).await;
    let client = test_client(&seq.url("/"));
    let session = client.session().expect("settings are valid");
    let result = session.release(&CancellationToken::new(), Tag::Name(tag)).await;
    assert!(matches!(result, Err(Error::Invalid(text)) if text == expected), "{tag:?}");
    seq.check();
    assert_eq!(seq.calls(), 0, "{tag:?}");
  }
}

#[test]
fn a_path_segment_is_valid_without_dots_and_line_breaks() {
  for segment in ["", "v1", "a/b c", "...", ".a", "a.", "é"] {
    assert!(valid_segment(segment), "{segment:?}");
  }
  for segment in [".", "..", "a\tb", "a\nb", "a\rb", "\t", "v1\n", ".\n"] {
    assert!(!valid_segment(segment), "{segment:?}");
  }
}

#[tokio::test]
async fn release_failures_follow_the_retry_rules() {
  let seq = Sequence::start(vec![Step::new("GET", LATEST, 404, "Not Found")]).await;
  let client = test_client(&seq.url("/")).backoff(fast());
  let session = client.session().expect("settings are valid");
  let result = session.release(&CancellationToken::new(), Tag::Latest).await;
  assert!(
    matches!(&result, Err(Error::Api { status: 404, message }) if message == "Not Found")
  );
  seq.check();
  let server_errors = (0..50).map(|_| Step::new("GET", LATEST, 500, "boom")).collect();
  let seq = Sequence::start(server_errors).await;
  let client = test_client(&seq.url("/")).backoff(short());
  let session = client.session().expect("settings are valid");
  // The 5 ms of pauses leave real time to the requests; the watchdog only catches a hang,
  // and the calls show the retries.
  let token = CancellationToken::new();
  let release = session.release(&token, Tag::Latest);
  let result = tokio::time::timeout(PATIENCE, release).await.expect("in time");
  assert!(
    matches!(&result, Err(Error::Api { status: 500, message }) if message == "boom")
  );
  assert!(seq.calls() > 2);
}

#[tokio::test]
async fn release_bodies_that_are_not_releases_are_json_errors() {
  let tests = [
    ("broken", "{\"id\":", no_retries()),
    ("array", "[]", fast()),
    ("type", r#"{"id":"x"}"#, fast()),
  ];
  for (name, body, backoff) in tests {
    let seq = Sequence::start(vec![Step::new("GET", LATEST, 200, body)]).await;
    let client = test_client(&seq.url("/")).backoff(backoff);
    let session = client.session().expect("settings are valid");
    let result = session.release(&CancellationToken::new(), Tag::Latest).await;
    assert!(matches!(&result, Err(Error::Json(_))), "{name}: {result:?}");
    seq.check();
  }
}

#[tokio::test]
async fn a_broken_json_of_a_get_is_repeated_until_the_budget_is_out() {
  let count = Arc::new(AtomicUsize::new(0));
  let seen = Arc::clone(&count);
  let server = Server::start(move |_| {
    seen.fetch_add(1, Ordering::SeqCst);
    async { text(200, "{\"id\":") }.boxed()
  })
  .await;
  let client = test_client(&server.url("/")).backoff(fast());
  let session = client.session().expect("settings are valid");
  let result = session.release(&CancellationToken::new(), Tag::Latest).await;
  assert!(matches!(&result, Err(Error::Json(_))), "{result:?}");
  assert!(count.load(Ordering::SeqCst) > 1);
}

fn asset_with(key: &str, value: Value) -> Value {
  let mut asset = json!({"id": 1, "name": "n", "size": 2, "browser_download_url": "b",
    "url": "u", "digest": "d"});
  asset[key] = value;
  asset
}

fn release_with(key: &str, value: Value) -> Value {
  let mut release = json!({"id": 1, "tag_name": "t", "name": "n", "body": "b",
    "draft": false, "prerelease": false, "html_url": "h", "upload_url": "u",
    "assets": []});
  release[key] = value;
  release
}

#[test]
fn json_absent_and_null_fields_are_empty() {
  let release = Release::from_json(&json!({})).expect("an empty object is a release");
  assert_eq!(release, Release::default());
  let keys = [
    "id",
    "tag_name",
    "name",
    "body",
    "draft",
    "prerelease",
    "html_url",
    "upload_url",
    "assets",
  ];
  let nulls = keys.into_iter().map(|key| (key.to_owned(), Value::Null)).collect();
  let release = Release::from_json(&Value::Object(nulls)).expect("nulls are empty");
  assert_eq!(release, Release::default());
  let asset = Asset::from_json(&json!({"id": null, "digest": null})).expect("parses");
  assert_eq!(asset, Asset::default());
  let release = Release::from_json(&json!({"assets": [{}]})).expect("parses");
  assert_eq!(release.assets, vec![Asset::default()]);
}

#[test]
fn json_wrong_types_name_the_field() {
  let wrong = [json!("x"), json!(-1), json!(1.5), json!(true), json!([]), json!({})];
  let asset_keys = ["id", "name", "size", "browser_download_url", "url", "digest"];
  let release_keys = [
    "id",
    "tag_name",
    "name",
    "body",
    "draft",
    "prerelease",
    "html_url",
    "upload_url",
    "assets",
  ];
  for key in asset_keys {
    for value in &wrong {
      let fits =
        if matches!(key, "id" | "size") { value.is_u64() } else { value.is_string() };
      let result = Asset::from_json(&asset_with(key, value.clone()));
      assert_eq!(result.is_ok(), fits, "asset.{key} = {value}");
      if let Err(Error::Json(text)) = result {
        assert!(text.starts_with(&format!("asset.{key}: expected")), "{text}");
      }
    }
  }
  for key in release_keys {
    for value in &wrong {
      let fits = match key {
        "id" => value.is_u64(),
        "draft" | "prerelease" => value.is_boolean(),
        "assets" => value.is_array(),
        _ => value.is_string(),
      };
      let result = Release::from_json(&release_with(key, value.clone()));
      assert_eq!(result.is_ok(), fits, "release.{key} = {value}");
      if let Err(Error::Json(text)) = result {
        assert!(text.starts_with(&format!("release.{key}: expected")), "{text}");
      }
    }
  }
  let err = Release::from_json(&json!({"assets": ["x"]})).err();
  assert!(matches!(err, Some(Error::Json(text)) if text == "asset: expected an object"));
  let err = Release::from_json(&json!([])).err();
  assert!(
    matches!(err, Some(Error::Json(text)) if text == "release: expected an object")
  );
}

#[test]
fn json_value_is_taken_as_is() {
  let value = json!({"a": [1, null]});
  assert_eq!(Value::from_json(&value).expect("any JSON"), value);
}

#[tokio::test]
async fn statuses_decide_the_retries_of_a_get() {
  let limited = ("X-RateLimit-Remaining", "0");
  let tests = [
    ("500", 500, None, 2),
    ("429 without headers", 429, None, 2),
    ("408", 408, None, 2),
    ("403 with a limit", 403, Some(limited), 2),
    ("403 without headers", 403, None, 1),
    ("400", 400, None, 1),
    ("404", 404, None, 1),
    ("401", 401, None, 1),
    ("422", 422, None, 1),
    ("301 without Location", 301, None, 1),
  ];
  for (name, status, header, calls) in tests {
    let mut first = Step::new("GET", LATEST, status, "bad");
    if let Some((key, value)) = header {
      first = first.header(key, value);
    }
    let mut steps = vec![first];
    if calls == 2 {
      steps.push(Step::new("GET", LATEST, 200, r#"{"id":7}"#));
    }
    let seq = Sequence::start(steps).await;
    let client = test_client(&seq.url("/")).backoff(fast());
    let result = get(&client, seq.url(LATEST)).await;
    if calls == 2 {
      assert_eq!(result.expect("the second try works").json, json!({"id": 7}), "{name}");
    } else {
      let err = result.err().expect("the status fails");
      assert_eq!(err.to_string(), api(status, "bad"), "{name}");
    }
    assert_eq!(seq.calls(), calls, "{name}");
    seq.check();
  }
}

#[tokio::test]
async fn the_error_message_is_cut_trimmed_and_decoded() {
  let long = format!("  {}", "x".repeat(ERROR_BODY_LIMIT + 2000));
  let multibyte = format!("{}é", "x".repeat(ERROR_BODY_LIMIT - 1));
  let tests = [
    ("long", long, ERROR_BODY_LIMIT - 2),
    ("trim", "\n hello \t".to_owned(), 5),
    ("split character", multibyte, ERROR_BODY_LIMIT - 1 + '\u{fffd}'.len_utf8()),
  ];
  for (name, body, want) in tests {
    let seq = Sequence::start(vec![Step::new("GET", LATEST, 400, &body)]).await;
    let client = test_client(&seq.url("/"));
    let err = get(&client, seq.url(LATEST)).await.err().expect("the status fails");
    let Error::Api { status: 400, message } = err else {
      panic!("{name}: want an API error");
    };
    assert_eq!(message.len(), want, "{name}");
  }
  let reply: &'static [u8] =
    b"HTTP/1.1 400 Bad Request\r\nContent-Length: 4\r\n\r\n\xff\xfe!\n";
  let (url, _) = raw_server(vec![reply]).await;
  let err = get(&test_client(&url), url.join(LATEST).expect("joins")).await.err();
  let Some(Error::Api { status: 400, message }) = err else {
    panic!("want an API error");
  };
  assert_eq!(message, "\u{fffd}\u{fffd}!");
}

#[tokio::test]
async fn a_dropped_connection_is_retried_by_a_get() {
  let (url, connections) = raw_server(vec![NO_REPLY, OK_REPLY]).await;
  let client = test_client(&url).backoff(fast());
  let reply = get(&client, url.join(LATEST).expect("joins")).await.expect("second try");
  assert_eq!(reply.json, json!({}));
  assert_eq!(connections.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn transport_failures_without_retries_are_http_errors() {
  let (refused, _held) = refused_url();
  let client = test_client(&refused);
  let err = get(&client, refused.join(LATEST).expect("joins")).await.err();
  assert!(matches!(err, Some(Error::Http(_))));
  let truncated_error: &'static [u8] =
    b"HTTP/1.1 500 Oops\r\nContent-Length: 10\r\n\r\nabc";
  let truncated_ok: &'static [u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nabc";
  for (name, reply) in [("error body", truncated_error), ("success body", truncated_ok)] {
    let (url, connections) = raw_server(vec![reply]).await;
    let client = test_client(&url);
    let err = get(&client, url.join(LATEST).expect("joins")).await.err();
    assert!(matches!(err, Some(Error::Http(_))), "{name}: {err:?}");
    assert_eq!(connections.load(Ordering::SeqCst), 1, "{name}");
  }
}

fn stalled(first: &'static str) -> Response {
  let frames = stream::iter([Ok::<_, Infallible>(Frame::data(Bytes::from(first)))])
    .chain(stream::pending());
  hyper::Response::builder()
    .status(200)
    .body(BodyExt::boxed_unsync(StreamBody::new(frames)))
    .expect("reply builds")
}

#[tokio::test]
async fn the_watchdog_retries_a_stalled_and_a_slow_body() {
  let tests = [
    (
      "stalled",
      Timeouts { response_stall: Duration::from_secs(2), ..Timeouts::default() },
      "response stalled for 2s",
    ),
    (
      "slow",
      Timeouts { response_read: Duration::from_secs(2), ..Timeouts::default() },
      "response read exceeded 2s",
    ),
  ];
  for (name, timeouts, want) in tests {
    let count = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&count);
    let slow_body = name == "slow";
    let server = Server::start(move |_| {
      let first = seen.fetch_add(1, Ordering::SeqCst) == 0;
      async move {
        match (first, slow_body) {
          (false, _) => text(200, "{}"),
          (true, true) => slow(200, None, Duration::from_millis(20)),
          (true, false) => stalled("{\"id\":"),
        }
      }
      .boxed()
    })
    .await;
    let log = SharedBuf::default();
    let client = test_client(&server.url("/"))
      .backoff(fast())
      .timeouts(timeouts)
      .stderr(Output::writer(log.clone()));
    let reply = get(&client, server.url(LATEST)).await.expect("second try works");
    assert_eq!(reply.json, json!({}), "{name}");
    assert_eq!(server.accepted(), 2, "{name}");
    let text = log.text();
    assert!(text.contains(want), "{name}: {text}");
    assert!(text.contains("GitHub GET"), "{name}: {text}");
  }
}

#[tokio::test]
async fn the_error_of_a_stalled_body_is_a_timeout_error() {
  let server = Server::start(|_| async { stalled("[") }.boxed()).await;
  let slow_read =
    Timeouts { response_read: Duration::from_millis(100), ..Timeouts::default() };
  let client = test_client(&server.url("/")).timeouts(slow_read);
  let err = get(&client, server.url(LATEST)).await.err();
  assert!(matches!(err, Some(Error::Timeout { what: "response read", .. })), "{err:?}");
  let stall =
    Timeouts { response_stall: Duration::from_millis(50), ..Timeouts::default() };
  let client = test_client(&server.url("/")).timeouts(stall);
  let err = get(&client, server.url(LATEST)).await.err();
  assert!(
    matches!(err, Some(Error::Stalled(limit)) if limit == Duration::from_millis(50))
  );
}

#[tokio::test]
async fn a_call_that_does_not_read_gets_no_json() {
  let seq = Sequence::start(vec![
    Step::new("DELETE", "/repos/o/r/releases/assets/5", 204, ""),
    Step::new("GET", LATEST, 200, "{}"),
  ])
  .await;
  let client = test_client(&seq.url("/"));
  let call = call_with(
    Method::DELETE,
    seq.url("/repos/o/r/releases/assets/5"),
    Payload::Empty,
    false,
  );
  let reply = run(&client, call).await.expect("the delete works");
  assert_eq!(reply.json, Value::Null);
  assert!(reply.next.is_none());
  get(&client, seq.url(LATEST)).await.expect("the get works");
  seq.check();
  let requests = seq.requests();
  assert_eq!(requests[0].method, "DELETE");
  assert!(!requests[0].headers.contains_key(header::CONTENT_TYPE));
  assert!(!requests[1].headers.contains_key(header::CONTENT_TYPE));
}

#[tokio::test]
async fn the_content_type_follows_the_payload() {
  let seq = Sequence::start(vec![
    Step::new("POST", "/repos/o/r/releases", 201, "{}"),
    Step::new("POST", "/repos/o/r/upload", 201, "{}"),
    Step::new("GET", "/repos/o/r/file", 200, "{}").accept("application/octet-stream"),
  ])
  .await;
  let client = test_client(&seq.url("/"));
  let payload = Payload::Json(json!({"tag_name": "v1"}));
  run(&client, call_with(Method::POST, seq.url("/repos/o/r/releases"), payload, true))
    .await
    .expect("the post works");
  let factory: super::BodyFactory = Box::new(|| {
    async {
      let finish: super::FinishFn = Box::new(|error| assert!(error.is_none()));
      Ok(Attempt {
        body: net::Body::Bytes(Bytes::from_static(b"zip")),
        content_type: "application/zip",
        finish,
      })
    }
    .boxed()
  });
  let call =
    call_with(Method::POST, seq.url("/repos/o/r/upload"), Payload::Stream(factory), true);
  run(&client, call).await.expect("the upload works");
  let mut call = Call::get(seq.url("/repos/o/r/file"));
  call.accept = "application/octet-stream";
  run(&client, call).await.expect("the download works");
  seq.check();
  let requests = seq.requests();
  assert_eq!(requests[0].target, "/repos/o/r/releases");
  assert_eq!(requests[0].headers[header::CONTENT_TYPE], "application/json");
  assert_eq!(requests[0].body, br#"{"tag_name":"v1"}"#);
  assert_eq!(requests[1].headers[header::CONTENT_TYPE], "application/zip");
  assert_eq!(requests[1].body, b"zip");
  assert!(!requests[2].headers.contains_key(header::CONTENT_TYPE));
}

fn status_json(status: u16) -> Step {
  Step::new("POST", "/repos/o/r/x", status, "{}")
}

#[tokio::test]
async fn a_post_repeats_only_for_rate_limits() {
  let limited = ("X-RateLimit-Remaining", "0");
  let tests = [
    ("500", 500, None, 1),
    ("408", 408, None, 1),
    ("429", 429, None, 2),
    ("403 with a limit", 403, Some(limited), 2),
    ("403 without headers", 403, None, 1),
  ];
  for (name, status, header, calls) in tests {
    let mut first = status_json(status);
    if let Some((key, value)) = header {
      first = first.header(key, value);
    }
    let mut steps = vec![first];
    if calls == 2 {
      steps.push(status_json(201));
    }
    let seq = Sequence::start(steps).await;
    let client = test_client(&seq.url("/")).backoff(fast());
    let call =
      call_with(Method::POST, seq.url("/repos/o/r/x"), Payload::Json(json!({})), true);
    let result = run(&client, call).await;
    assert_eq!(result.is_ok(), calls == 2, "{name}: {:?}", result.err());
    assert_eq!(seq.calls(), calls, "{name}");
    seq.check();
  }
}

#[tokio::test]
async fn a_post_stops_when_the_server_may_have_got_it() {
  let bad_ok: &'static [u8] =
    b"HTTP/1.1 201 Created\r\nContent-Length: 6\r\n\r\n{\"id\":";
  let truncated_ok: &'static [u8] =
    b"HTTP/1.1 201 Created\r\nContent-Length: 9\r\n\r\n{}";
  let truncated_error: &'static [u8] = b"HTTP/1.1 502 Bad\r\nContent-Length: 9\r\n\r\nab";
  let tests = [
    ("unreadable error", truncated_error),
    ("unreadable success", truncated_ok),
    ("invalid JSON", bad_ok),
    ("dropped after sending", NO_REPLY),
  ];
  for (name, reply) in tests {
    let (url, connections) = raw_server(vec![reply]).await;
    let client = test_client(&url).backoff(fast());
    let call = call_with(
      Method::POST,
      url.join("/repos/o/r/x").expect("joins"),
      Payload::Json(json!({})),
      true,
    );
    let err = run(&client, call).await.err().expect("the post fails");
    assert!(matches!(err, Error::Http(_) | Error::Json(_)), "{name}: {err}");
    assert_eq!(connections.load(Ordering::SeqCst), 1, "{name}");
  }
}

#[tokio::test]
async fn a_post_repeats_when_the_request_never_left() {
  let (refused, _held) = refused_url();
  let log = SharedBuf::default();
  let backoff = fast().max_retries_time(Duration::from_millis(20));
  let client = test_client(&refused).backoff(backoff).stderr(Output::writer(log.clone()));
  let call =
    call_with(Method::POST, refused.join("/x").expect("joins"), Payload::Empty, true);
  let start = Instant::now();
  let result = tokio::time::timeout(PATIENCE, run(&client, call)).await.expect("in time");
  let elapsed = start.elapsed();
  let err = result.err().expect("nobody listens");
  assert!(matches!(err, Error::Http(_)), "{err}");
  let text = log.text();
  let repeats = text.matches("==> GitHub POST failed").count();
  assert!(repeats > 2, "{repeats} repeats: {text}");
  assert!(elapsed >= Duration::from_millis(20), "{elapsed:?}");
}

type Finished = Arc<Mutex<Vec<String>>>;

fn counting_factory(calls: &Arc<AtomicUsize>, finished: &Finished) -> Payload {
  let calls = Arc::clone(calls);
  let finished = Arc::clone(finished);
  Payload::Stream(Box::new(move || {
    calls.fetch_add(1, Ordering::SeqCst);
    let finished = Arc::clone(&finished);
    async move {
      Ok(Attempt {
        body: net::Body::Bytes(Bytes::from_static(b"data")),
        content_type: "application/zip",
        finish: Box::new(move |error| {
          let text = error.map_or_else(|| "ok".to_owned(), ToString::to_string);
          finished.lock().expect("finished lock").push(text);
        }),
      })
    }
    .boxed()
  }))
}

#[tokio::test]
async fn a_stream_body_is_made_and_finished_for_every_attempt() {
  let seq = Sequence::start(vec![
    Step::new("POST", "/repos/o/r/x", 429, "slow down"),
    status_json(201),
    Step::new("POST", "/repos/o/r/y", 500, "boom"),
  ])
  .await;
  let client = test_client(&seq.url("/")).backoff(fast());
  let (calls, finished) = (Arc::new(AtomicUsize::new(0)), Finished::default());
  let url = seq.url("/repos/o/r/x");
  let call = call_with(Method::POST, url, counting_factory(&calls, &finished), true);
  run(&client, call).await.expect("the second try works");
  assert_eq!(calls.load(Ordering::SeqCst), 2);
  let log = finished.lock().expect("finished lock").clone();
  assert_eq!(log, [api(429, "slow down"), "ok".to_owned()]);
  let url = seq.url("/repos/o/r/y");
  let call = call_with(Method::POST, url, counting_factory(&calls, &finished), true);
  assert!(run(&client, call).await.is_err());
  assert_eq!(calls.load(Ordering::SeqCst), 3);
  assert_eq!(finished.lock().expect("finished lock").last(), Some(&api(500, "boom")));
  seq.check();
}

#[tokio::test(start_paused = true)]
async fn a_failing_body_factory_stops_without_a_request() {
  let seq = Sequence::start(vec![]).await;
  let calls = Arc::new(AtomicUsize::new(0));
  let counter = Arc::clone(&calls);
  let factory: super::BodyFactory = Box::new(move || {
    counter.fetch_add(1, Ordering::SeqCst);
    async { Err(Error::Io(std::io::Error::other("open asset"))) }.boxed()
  });
  let client = test_client(&seq.url("/")).backoff(fast());
  let call =
    call_with(Method::POST, seq.url("/repos/o/r/x"), Payload::Stream(factory), true);
  let err = run(&client, call).await.err().expect("the factory fails");
  assert!(
    matches!(&err, Error::Io(source) if source.to_string() == "open asset"),
    "{err}"
  );
  assert_eq!(calls.load(Ordering::SeqCst), 1);
  seq.check();
  assert_eq!(seq.calls(), 0);
}

#[tokio::test]
async fn canceling_a_request_finishes_its_body_as_canceled() {
  let token = CancellationToken::new();
  let canceler = token.clone();
  // The request is canceled once it is in, and the server never answers it.
  let server = Server::start(move |_| {
    canceler.cancel();
    std::future::pending::<Response>().boxed()
  })
  .await;
  let client = test_client(&server.url("/")).backoff(fast());
  let (calls, finished) = (Arc::new(AtomicUsize::new(0)), Finished::default());
  let url = server.url("/x");
  let call = call_with(Method::POST, url, counting_factory(&calls, &finished), true);
  let session = client.session().expect("settings are valid");
  let err = session.send(&token, call).await.err().expect("canceled");
  assert!(matches!(err, Error::Canceled { last: None }), "{err}");
  assert_eq!(*finished.lock().expect("finished lock"), [err.to_string()]);
  assert_eq!(server.accepted(), 1);
}

type Hang = futures_util::future::BoxFuture<'static, Result<Attempt>>;

/// Stream payload whose first body is made at once and whose later calls run `hang`.
fn hanging_factory(
  calls: &Arc<AtomicUsize>,
  finished: &Finished,
  hang: impl Fn() -> Hang + Send + Sync + 'static,
) -> Payload {
  let Payload::Stream(ready) = counting_factory(calls, finished) else {
    unreachable!("a stream payload")
  };
  let counter = Arc::clone(calls);
  Payload::Stream(Box::new(move || {
    if counter.load(Ordering::SeqCst) == 0 {
      ready()
    } else {
      counter.fetch_add(1, Ordering::SeqCst);
      hang()
    }
  }))
}

/// Returns the error of a POST that the token cancels; panics when the POST succeeds.
async fn canceled_post(
  client: &Client,
  seq: &Sequence,
  token: &CancellationToken,
  payload: Payload,
) -> Error {
  let call = call_with(Method::POST, seq.url("/repos/o/r/x"), payload, true);
  let session = client.session().expect("settings are valid");
  session.send(token, call).await.err().expect("canceled")
}

#[tokio::test]
async fn canceling_the_body_factory_of_a_retry_gives_no_last_failure() {
  let limited = ("X-RateLimit-Remaining", "0");
  let tests = [("429", 429, None), ("403 with a limit", 403, Some(limited))];
  for (name, status, header) in tests {
    let mut first = Step::new("POST", "/repos/o/r/x", status, "slow down");
    if let Some((key, value)) = header {
      first = first.header(key, value);
    }
    let seq = Sequence::start(vec![first]).await;
    let client = test_client(&seq.url("/")).backoff(fast());
    let (calls, finished) = (Arc::new(AtomicUsize::new(0)), Finished::default());
    let token = CancellationToken::new();
    let canceler = token.clone();
    // The retry asks for its body only after the failure is in, and gets none.
    let payload = hanging_factory(&calls, &finished, move || {
      canceler.cancel();
      std::future::pending().boxed()
    });
    let err = canceled_post(&client, &seq, &token, payload).await;
    assert!(matches!(err, Error::Canceled { last: None }), "{name}: {err}");
    assert_eq!(calls.load(Ordering::SeqCst), 2, "{name}");
    assert_eq!(seq.calls(), 1, "{name}");
    let log = finished.lock().expect("finished lock").clone();
    assert_eq!(log, [api(status, "slow down")], "{name}");
    seq.check();
  }
}

#[tokio::test]
async fn canceling_in_the_middle_of_a_retry_attempt_gives_no_last_failure() {
  const ROUNDS: usize = 32;
  let steps =
    (0..ROUNDS).map(|_| Step::new("POST", "/repos/o/r/x", 429, "slow down")).collect();
  let seq = Sequence::start(steps).await;
  let client = test_client(&seq.url("/")).backoff(fast());
  for round in 0..ROUNDS {
    let token = CancellationToken::new();
    let canceler = token.clone();
    let (calls, finished) = (Arc::new(AtomicUsize::new(0)), Finished::default());
    let payload = hanging_factory(&calls, &finished, move || {
      let canceler = canceler.clone();
      futures_util::future::poll_fn(move |_| {
        canceler.cancel();
        Poll::Pending
      })
      .boxed()
    });
    let err = canceled_post(&client, &seq, &token, payload).await;
    assert!(matches!(err, Error::Canceled { last: None }), "round {round}: {err}");
    assert_eq!(calls.load(Ordering::SeqCst), 2, "round {round}");
    assert_eq!(seq.calls(), round + 1);
    let log = finished.lock().expect("finished lock").clone();
    assert_eq!(log, [api(429, "slow down")], "round {round}");
  }
  seq.check();
}

#[tokio::test]
async fn canceling_the_read_of_a_get_body_gives_no_retry() {
  let token = CancellationToken::new();
  let cancel = token.clone();
  // The first chunk is far larger than the buffers of hyper and the sockets together,
  // so the server is asked for the next one only after the client has read most of the
  // chunk. That needs the headers, hence the cancellation comes in the read of the body
  // however slow the host is.
  let server = Server::start(move |_| {
    let cancel = cancel.clone();
    async move {
      let body = stream::unfold(0_usize, move |sent| {
        let cancel = cancel.clone();
        async move {
          if sent > 0 {
            cancel.cancel();
            sleep(Duration::from_secs(10)).await;
          }
          let chunk = Bytes::from(vec![0_u8; 32 << 20]);
          Some((Ok::<_, Infallible>(Frame::data(chunk)), sent + 1))
        }
      });
      hyper::Response::builder()
        .status(200)
        .body(BodyExt::boxed_unsync(StreamBody::new(body)))
        .expect("reply builds")
    }
    .boxed()
  })
  .await;
  let client = test_client(&server.url("/")).backoff(fast());
  let session = client.session().expect("settings are valid");
  let sent =
    tokio::time::timeout(PATIENCE, session.send(&token, Call::get(server.url(LATEST))));
  let err = sent.await.expect("the call hangs").err();
  assert!(matches!(err, Some(Error::Canceled { last: None })), "{err:?}");
  assert_eq!(server.accepted(), 1);
}

type RateCase<'a> = (&'a str, &'a [(&'static str, &'a str)], Option<Duration>);

fn limit_headers(pairs: &[(&'static str, &str)]) -> HeaderMap {
  let mut headers = HeaderMap::new();
  for (name, value) in pairs {
    let value = HeaderValue::from_str(value).expect("header value");
    headers.append(HeaderName::from_static(name), value);
  }
  headers
}

fn secs(count: u64) -> Duration {
  Duration::from_secs(count)
}

#[test]
fn rate_limit_reads_the_headers_of_a_response() {
  let at = |offset: u64| (NOW_SECS + offset).to_string();
  let date = |offset: u64| httpdate::fmt_http_date(now() + Duration::from_secs(offset));
  let past = httpdate::fmt_http_date(now() - Duration::from_secs(600));
  let (at30, at120, before) = (at(30), at(120), (NOW_SECS - 100).to_string());
  let (date90, max, huge) = (date(90), u64::MAX.to_string(), "99999999999999999999999");
  let zero = Some(Duration::ZERO);
  let tests: &[RateCase] = &[
    ("no headers", &[], None),
    ("retry after", &[("retry-after", "60")], Some(secs(60))),
    (
      "retry after wins",
      &[("retry-after", " 60 "), ("x-ratelimit-remaining", "5")],
      Some(secs(60)),
    ),
    ("garbage", &[("retry-after", "soon")], None),
    (
      "garbage and exhausted",
      &[
        ("retry-after", "soon"),
        ("x-ratelimit-remaining", "0"),
        ("x-ratelimit-reset", &at30),
      ],
      Some(secs(30)),
    ),
    ("negative", &[("retry-after", "-5")], None),
    ("empty", &[("retry-after", "")], None),
    ("date", &[("retry-after", &date90)], Some(secs(90))),
    ("date in the past", &[("retry-after", &past)], zero),
    (
      "exhausted",
      &[("x-ratelimit-remaining", "0"), ("x-ratelimit-reset", &at120)],
      Some(secs(120)),
    ),
    ("exhausted without reset", &[("x-ratelimit-remaining", "0")], zero),
    (
      "exhausted with garbage",
      &[("x-ratelimit-remaining", "0"), ("x-ratelimit-reset", "soon")],
      zero,
    ),
    (
      "exhausted in the past",
      &[("x-ratelimit-remaining", "0"), ("x-ratelimit-reset", &before)],
      zero,
    ),
    (
      "remaining left",
      &[("x-ratelimit-remaining", "3"), ("x-ratelimit-reset", &at30)],
      None,
    ),
    ("remaining garbage", &[("x-ratelimit-remaining", "many")], None),
    ("huge retry after", &[("retry-after", huge)], Some(Duration::MAX)),
    (
      "overflowing reset",
      &[("x-ratelimit-remaining", "0"), ("x-ratelimit-reset", &max)],
      Some(Duration::MAX),
    ),
    (
      "reset beyond u64",
      &[("x-ratelimit-remaining", "0"), ("x-ratelimit-reset", huge)],
      Some(Duration::MAX),
    ),
    (
      "negative reset",
      &[("x-ratelimit-remaining", "0"), ("x-ratelimit-reset", "-5")],
      zero,
    ),
  ];
  for (name, pairs, want) in tests {
    assert_eq!(rate_limit(&limit_headers(pairs), now()), *want, "{name}");
  }
}

#[test]
fn rate_limit_ignores_headers_that_are_not_text() {
  let mut headers = HeaderMap::new();
  let opaque = HeaderValue::from_bytes(b"6\xff").expect("opaque bytes are allowed");
  headers.insert(header::RETRY_AFTER, opaque);
  assert_eq!(rate_limit(&headers, now()), None);
}

#[tokio::test]
async fn a_rate_limit_pause_is_waited_out_inside_the_budget() {
  let date = httpdate::fmt_http_date(now() + Duration::from_secs(1));
  let tests =
    [("403", 403, "1".to_owned()), ("429", 429, "1".to_owned()), ("date", 429, date)];
  for (name, status, after) in tests {
    let seq = Sequence::start(vec![
      Step::new("GET", LATEST, status, "wait").header("Retry-After", after),
      Step::new("GET", LATEST, 200, "{}"),
    ])
    .await;
    let log = SharedBuf::default();
    let client = test_client(&seq.url("/"))
      .backoff(fast().max_retries_time(secs(10)))
      .stderr(Output::writer(log.clone()));
    get(&client, seq.url(LATEST)).await.expect("the second try works");
    // The line tells the wait that the client chose, the pause of the header and the
    // backoff of a millisecond; the gap shows that it was waited.
    let text = log.text();
    assert!(text.contains(", sleep 1.001s,"), "{name}: {text}");
    let requests = seq.requests();
    let gap = requests[1].at - requests[0].at;
    assert!(gap >= secs(1), "{name}: {gap:?}");
    assert_eq!(seq.calls(), 2, "{name}");
    seq.check();
  }
}

#[tokio::test]
async fn a_pause_beyond_the_budget_is_not_waited() {
  for (name, after) in [("an hour", "3600"), ("saturated", "99999999999999999999999")] {
    let seq = Sequence::start(vec![
      Step::new("GET", LATEST, 429, "wait").header("Retry-After", after),
    ])
    .await;
    let client = test_client(&seq.url("/")).backoff(Backoff::new());
    // The watchdog catches a wait of the pause; one request shows that none was waited.
    let result = tokio::time::timeout(PATIENCE, get(&client, seq.url(LATEST))).await;
    let err = result.expect("in time").err().expect("the budget is out");
    assert!(matches!(err, Error::Api { status: 429, .. }), "{name}: {err}");
    assert_eq!(seq.calls(), 1, "{name}");
    seq.check();
  }
}

#[tokio::test]
async fn canceling_a_pause_keeps_the_last_failure() {
  let seq = Sequence::start(vec![
    Step::new("GET", LATEST, 429, "wait").header("Retry-After", "60"),
  ])
  .await;
  let log = SharedBuf::default();
  let client = test_client(&seq.url("/"))
    .backoff(Backoff::new())
    .stderr(Output::writer(log.clone()));
  let token = CancellationToken::new();
  let session = client.session().expect("settings are valid");
  let send = session.send(&token, Call::get(seq.url(LATEST)));
  // The line of the failure is written just before the pause of a minute.
  let cancel = async {
    let failed = eventually(|| log.text().contains("==> GitHub GET failed"));
    assert!(failed.await, "no failure line: {}", log.text());
    token.cancel();
  };
  // The line has its own patience inside, the end of the canceled send another one.
  let (result, ()) =
    tokio::time::timeout(PATIENCE * 2, async { tokio::join!(send, cancel) })
      .await
      .expect("in time");
  let err = result.err().expect("canceled");
  // The line announced the pause of a minute before it began; the sequence checks below
  // that no request followed.
  let text = log.text();
  assert!(!announced_below(&text, 30.0), "{text}");
  let Error::Canceled { last: Some(last) } = &err else {
    panic!("want the cancellation with the last failure, got {err}");
  };
  assert_eq!(last.to_string(), api(429, "wait"));
  assert_eq!(err.source().expect("the source").to_string(), api(429, "wait"));
  seq.check();
}

#[tokio::test]
async fn a_pause_is_counted_from_the_end_of_the_error_body() {
  // The server holds the end of the error body for 1.5 s, and the clock of the client
  // moves 10 s on once the body has ended. A pause given as a moment 11 s on is 1 s when
  // the clock is read after the body and 11 s when it is read at the headers. A pause
  // given in seconds lasts from the end of the body: counted from the headers it comes
  // out shorter by the body, and even the whole seconds of the body leave it short.
  const SKIP: Duration = Duration::from_secs(10);
  let date = httpdate::fmt_http_date(now() + SKIP + secs(1));
  let reset = (NOW_SECS + SKIP.as_secs() + 1).to_string();
  // The last flag tells whether the pause needs the clock: a pause in seconds does not.
  let tests = [
    (
      "reset",
      403,
      vec![("x-ratelimit-remaining", "0".to_owned()), ("x-ratelimit-reset", reset)],
      true,
    ),
    ("date", 429, vec![("retry-after", date)], true),
    ("seconds", 429, vec![("retry-after", "1".to_owned())], false),
  ];
  // The cases run at once, so the pauses cost the time of one. A case returns what it
  // found wrong instead of panicking, so a failure of one does not hide the others.
  let cases = tests.map(|(name, status, headers, needs_clock)| async move {
    let arrivals = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&arrivals);
    let body_end = Arc::new(Mutex::new(None));
    let ended = Arc::clone(&body_end);
    let server = Server::start(move |_| {
      let first = {
        let mut seen = seen.lock().expect("arrivals lock");
        seen.push(Instant::now());
        seen.len() == 1
      };
      let headers = headers.clone();
      let ended = Arc::clone(&ended);
      async move {
        if !first {
          return text(200, "{}");
        }
        // The end is marked before the connection sends it, so the client can see the
        // moved clock only after the whole body.
        let body = stream::unfold(0_usize, move |sent| {
          let ended = Arc::clone(&ended);
          async move {
            if sent == 1 {
              sleep(Duration::from_millis(1500)).await;
              *ended.lock().expect("end lock") = Some(Instant::now());
              return None;
            }
            Some((Ok::<_, Infallible>(Frame::data(Bytes::from_static(b"x"))), sent + 1))
          }
        });
        let mut reply = hyper::Response::builder()
          .status(status)
          .body(BodyExt::boxed_unsync(StreamBody::new(body)))
          .expect("reply builds");
        for (name, value) in headers {
          let value = HeaderValue::from_str(&value).expect("header value");
          reply.headers_mut().insert(HeaderName::from_static(name), value);
        }
        reply
      }
      .boxed()
    })
    .await;
    let log = SharedBuf::default();
    let reads = Arc::new(Mutex::new(Vec::new()));
    let (read, moved) = (Arc::clone(&reads), Arc::clone(&body_end));
    // The budget is over the wrong pause of 11 s, so a clock read at the headers fails
    // the check of the clock reads below instead of ending the budget.
    let client = test_client(&server.url("/"))
      .backoff(fast().max_retries_time(secs(20)))
      .stderr(Output::writer(log.clone()))
      .clock(move || {
        let after_body = moved.lock().expect("end lock").is_some();
        read.lock().expect("reads lock").push(after_body);
        now() + SKIP * u32::from(after_body)
      });
    let result = get(&client, server.url(LATEST)).await;
    let reads = reads.lock().expect("reads lock").clone();
    let text = log.text();
    let arrivals = arrivals.lock().expect("arrivals lock").clone();
    let end = *body_end.lock().expect("end lock");
    let waited = end.and_then(|end| arrivals.get(1).map(|second| *second - end));
    // The pause of a second and the backoff of a millisecond, neither shortened by the
    // body nor doubled. The clock is never read before the body ended, and a pause that
    // needs it reads it at least once.
    let checks = [
      (
        result.is_ok(),
        format!("the second try fits the budget: {:?}", result.as_ref().err()),
      ),
      (
        reads.iter().all(|after_body| *after_body) && (!needs_clock || !reads.is_empty()),
        format!("whether each read of the clock followed the body: {reads:?}"),
      ),
      (text.contains(", sleep 1.001s,"), format!("the sleep of a second: {text}")),
      (arrivals.len() == 2, format!("two requests: {}", arrivals.len())),
      (waited.is_some_and(|waited| waited >= secs(1)), format!("the wait: {waited:?}")),
    ];
    checks
      .into_iter()
      .filter_map(|(ok, what)| (!ok).then_some(format!("{name}: {what}")))
      .collect::<Vec<_>>()
  });
  let failures = tokio::time::timeout(PATIENCE, join_all(cases)).await.expect("in time");
  let failures = failures.concat();
  assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Whether the pause that the retry line in `log` announces is below `limit` seconds.
pub(crate) fn announced_below(log: &str, limit: f64) -> bool {
  let (_, rest) = log.split_once(", sleep ").expect("a retry line");
  let (pause, _) = rest.split_once(',').expect("the pause ends with a comma");
  // Debug shows a duration of a second or more in seconds and a shorter one in "ms",
  // "µs" or "ns", which do not parse here.
  let seconds = pause.strip_suffix('s').and_then(|value| value.parse::<f64>().ok());
  seconds.is_none_or(|seconds| seconds < limit)
}

type LinkCase<'a> = (&'a str, &'a [&'a [u8]], Option<&'a str>);

fn link_headers(values: &[&[u8]]) -> HeaderMap {
  let mut headers = HeaderMap::new();
  for value in values {
    headers.append(header::LINK, HeaderValue::from_bytes(value).expect("header bytes"));
  }
  headers
}

fn check_next_links(tests: &[LinkCase]) {
  let base = Url::parse("https://h/repos/x").expect("URL parses");
  for (name, values, want) in tests {
    let got = next_link(&link_headers(values), &base, &base).expect(name);
    assert_eq!(got.as_ref().map(Url::as_str), *want, "{name}");
  }
}

#[test]
fn next_link_finds_the_next_page_in_every_form() {
  let page = "https://h/n";
  let tests: &[LinkCase] = &[
    ("no header", &[], None),
    ("nonsense", &[b"nonsense"], None),
    ("no parameters", &[b"<https://h/n>"], None),
    ("previous only", &[br#"<https://h/p>; rel="prev""#], None),
    (
      "relative path",
      &[br#"<next>; type="json"; rel="next""#],
      Some("https://h/repos/next"),
    ),
    ("relative query", &[br#"<?page=2>; rel="next""#], Some("https://h/repos/x?page=2")),
    ("unquoted rel", &[b"<https://h/n>; rel=next"], Some(page)),
    ("unquoted upper case", &[b"<https://h/n>; rel=NEXT"], Some(page)),
    ("unquoted token", &[b"<https://h/n>; title=a.b-c~d!; rel=next"], Some(page)),
    ("empty unquoted value", &[b"<https://h/n>; title=; rel=next"], Some(page)),
    (
      "unquoted value with a space",
      &[b"</old>; title=old page; rel=next, </new>; rel=next"],
      Some("https://h/new"),
    ),
    ("unquoted value with a slash", &[b"<https://h/n>; title=a/b; rel=next"], None),
    ("unquoted value with an equals sign", &[b"<https://h/n>; a=b=c; rel=next"], None),
    ("several rels", &[br#"<https://h/n>; rel="last next""#], Some(page)),
    ("upper case", &[br#"<https://h/n>; REL="NEXT""#], Some(page)),
    ("spaces around the equals sign", &[br#"<https://h/n>; rel = "next""#], Some(page)),
    (
      "last and next",
      &[br#"<https://h/l>; rel="last", <https://h/n>; rel="next""#],
      Some("https://h/n"),
    ),
    (
      "second header",
      &[br#"<https://h/p>; rel="prev""#, br#"<https://h/n>; rel="next""#],
      Some(page),
    ),
    (
      "separators in the address",
      &[br#"<https://h/a,b;c?x=1,2>; rel="next""#],
      Some("https://h/a,b;c?x=1,2"),
    ),
    (
      "separators in quotes",
      &[br#"<https://h/n>; title="a, b; c"; rel="next""#],
      Some(page),
    ),
    (
      "angle bracket in a bare value",
      &[br#"<https://h/p>; title=a<b, <https://h/n>; rel="next""#],
      Some(page),
    ),
    (
      "quote in a bare value",
      &[br#"<https://h/p>; title=a"b, <https://h/n>; rel="next""#],
      Some(page),
    ),
    (
      "closing bracket in a bare value",
      &[b"<https://h/p>; title=a>b, <https://h/n>; rel=next"],
      Some(page),
    ),
    (
      "quote after a space and an equals sign",
      &[br#"<https://h/p>; title= "a, b", <https://h/n>; rel="next""#],
      Some(page),
    ),
    ("escaped quote", &[br#"<https://h/n>; title="a\"b, c\\"; rel="next""#], Some(page)),
    ("parameter without a value", &[br#"<https://h/n>; rel="next"; foo"#], Some(page)),
    ("trailing semicolon", &[br#"<https://h/n>; rel="next";"#], Some(page)),
    ("broken before good", &[br#"garbage, <https://h/n>; rel="next""#], Some(page)),
    ("no closing bracket", &[br#"<https://h/n; rel="next""#], None),
    ("text after the bracket", &[br#"<https://h/n> rel="next""#], None),
    ("unterminated quote", &[br#"<https://h/n>; rel="next"#], None),
    ("text after the quote", &[br#"<https://h/n>; rel="next"x"#], None),
    ("backslash at the end", &[br#"<https://h/n>; rel="next\"#], None),
    ("not UTF-8 in the address", &[b"<https://h/\xff>; rel=\"next\""], None),
    ("not UTF-8 in the name", &[b"<https://h/n>; re\xffl=next"], None),
    ("not UTF-8 in the value", &[b"<https://h/n>; title=\"\xff\"; rel=next"], None),
    (
      "bad header then good",
      &[b"<https://h/\xff>; rel=next", br#"<https://h/n>; rel="next""#],
      Some(page),
    ),
    (
      "bad value then good",
      &[b"<https://h/p>; title=\"\xff\", <https://h/n>; rel=\"next\""],
      Some(page),
    ),
  ];
  check_next_links(tests);
}

#[test]
fn next_link_keeps_the_next_page_after_a_broken_value_with_a_quote() {
  let page = "https://h/n";
  let tests: &[LinkCase] = &[
    (
      "quote after a bare value and an equals sign",
      &[b"</p>; title=a=\"broken, </n>; rel=next"],
      Some("https://h/n"),
    ),
    (
      "quote after a bare value with an address after it",
      &[br#"</p>; title=a="b, <https://h/n>; rel="next""#],
      Some(page),
    ),
    (
      "quote after a quoted value and an equals sign",
      &[b"</p>; x=\"a\"=\"b, </n>; rel=next"],
      Some("https://h/n"),
    ),
    (
      "quote after an empty parameter name",
      &[b"</p>; title=a=b; =\"broken, </n>; rel=next"],
      Some("https://h/n"),
    ),
    (
      "quote after a bare equals sign",
      &[b"</p>; =\"x, </n>; rel=next"],
      Some("https://h/n"),
    ),
  ];
  check_next_links(tests);
}

#[test]
fn next_link_keeps_the_next_page_after_an_unclosed_quote() {
  let tests: &[LinkCase] = &[
    (
      "unclosed quote after a name",
      &[b"</p>; x=\"broken, </n>; rel=next"],
      Some("https://h/n"),
    ),
    (
      "unclosed quote after a bare value and an equals sign",
      &[b"</p>; title=a=b; x=\"broken, </n>; rel=next"],
      Some("https://h/n"),
    ),
    (
      "unclosed quote with an absolute address after it",
      &[br#"<https://h/p>; title="a, <https://h/n>; rel=next"#],
      Some("https://h/n"),
    ),
    (
      "two unclosed quotes in a row",
      &[b"</p>; a=\"x, </q>; b=\"y, </n>; rel=next"],
      Some("https://h/n"),
    ),
    (
      "unclosed angle bracket and quote in one header",
      &[b"</a, </b>; x=\"c, </n>; rel=next"],
      Some("https://h/n"),
    ),
    (
      "unclosed quote ending with a backslash",
      &[b"</p>; x=\"a\\, </n>; rel=next"],
      Some("https://h/n"),
    ),
    ("unclosed angle bracket", &[b"</p; rel=next"], None),
  ];
  check_next_links(tests);
}

#[test]
fn next_link_rejects_unusable_addresses() {
  let base = Url::parse("https://h/repos/x").expect("URL parses");
  let tests = [
    ("unparsable", r#"<https://[>; rel="next""#, "invalid next page link https://["),
    (
      "other host",
      r#"<https://other.test/n>; rel="next""#,
      "next page https://other.test/n is outside https://h",
    ),
    ("other port", r#"<https://h:81/n>; rel="next""#, "is outside https://h"),
    (
      "other scheme",
      r#"<http://h/n>; rel="next""#, // DevSkim: ignore DS137138
      "is outside https://h",
    ),
    ("ftp", r#"<ftp://h/n>; rel="next""#, "is outside https://h"),
    (
      "blob of the same origin",
      r#"<blob:https://h/id>; rel="next""#,
      "next page blob:https://h/id is not http or https",
    ),
  ];
  for (name, value, want) in tests {
    let err =
      next_link(&link_headers(&[value.as_bytes()]), &base, &base).expect_err(name);
    assert!(err.contains(want), "{name}: {err}");
  }
}

#[test]
fn next_link_resolves_from_the_final_address_and_checks_the_request_origin() {
  let base = Url::parse("https://h/repositories/1/releases").expect("URL parses");
  let origin = Url::parse("https://h/repos/o/r/releases").expect("URL parses");
  let headers = link_headers(&[br#"<?page=2>; rel="next""#]);
  let got = next_link(&headers, &base, &origin).expect("same origin");
  assert_eq!(
    got.expect("a next page").as_str(),
    "https://h/repositories/1/releases?page=2"
  );
  let redirected = Url::parse("https://other.test/repositories/1/releases").expect("URL");
  let err = next_link(&headers, &redirected, &origin).expect_err("another origin");
  assert!(err.contains("is outside https://h"), "{err}");
  let secure = Url::parse("https://h/a").expect("URL parses");
  let explicit = link_headers(&[br#"<https://h:443/x>; rel="next""#]);
  let got =
    next_link(&explicit, &secure, &secure).expect("the default port is the same origin");
  assert_eq!(got.expect("a next page").as_str(), "https://h/x");
}

fn page_step(path: &str, body: &str, link: Option<&str>) -> Step {
  let step = Step::new("GET", path, 200, body);
  match link {
    Some(link) => step.header("Link", link),
    None => step,
  }
}

const RELEASES: &str = "/repos/o/r/releases?per_page=100";
const SECOND: &str = "/repos/o/r/releases?per_page=100&page=2";
const NEXT: &str = r#"<{base}/repos/o/r/releases?per_page=100&page=2>; rel="next""#;
const LAST: &str = r#"<{base}/last>; rel="last""#;

async fn pages(client: &Client, first: Url) -> Result<Vec<Release>> {
  let session = client.session().expect("settings are valid");
  session.pages(&CancellationToken::new(), first).await
}

#[tokio::test]
async fn pages_follow_the_next_links_in_order() {
  let seq = Sequence::start(vec![
    page_step(RELEASES, r#"[{"id":1},{"id":2}]"#, Some(&format!("{NEXT}, {LAST}"))),
    page_step(SECOND, r#"[{"id":3}]"#, Some(LAST)),
  ])
  .await;
  let client = test_client(&seq.url("/"));
  let releases = pages(&client, seq.url(RELEASES)).await.expect("both pages are read");
  let ids: Vec<u64> = releases.iter().map(|release| release.id).collect();
  assert_eq!(ids, [1, 2, 3]);
  seq.check();
}

#[tokio::test]
async fn pages_accept_an_empty_list_and_fail_without_a_partial_result() {
  let seq = Sequence::start(vec![page_step(RELEASES, "[]", None)]).await;
  let client = test_client(&seq.url("/"));
  let empty = pages(&client, seq.url(RELEASES)).await.expect("empty");
  assert_eq!(empty, Vec::<Release>::new());
  seq.check();
  let seq = Sequence::start(vec![page_step(RELEASES, "broken", None)]).await;
  let client = test_client(&seq.url("/"));
  let err =
    pages(&client, seq.url(RELEASES)).await.expect_err("the first page is broken");
  assert!(matches!(err, Error::Json(_)), "{err}");
  seq.check();
  let seq = Sequence::start(vec![
    page_step(RELEASES, r#"[{"id":1}]"#, Some(r#"<{base}/second>; rel="next""#)),
    Step::new("GET", "/second", 404, "gone"),
  ])
  .await;
  let client = test_client(&seq.url("/"));
  let err = pages(&client, seq.url(RELEASES)).await.expect_err("the second page fails");
  assert!(matches!(err, Error::Api { status: 404, .. }), "{err}");
  seq.check();
}

#[tokio::test]
async fn pages_stop_at_a_loop() {
  let tests = [
    (
      "self link",
      vec![page_step(
        RELEASES,
        "[]",
        Some(r#"<{base}/repos/o/r/releases?per_page=100>; rel="next""#),
      )],
    ),
    (
      "two pages",
      vec![
        page_step(RELEASES, "[]", Some(r#"<{base}/b>; rel="next""#)),
        page_step(
          "/b",
          "[]",
          Some(r#"<{base}/repos/o/r/releases?per_page=100>; rel="next""#),
        ),
      ],
    ),
  ];
  for (name, steps) in tests {
    let seq = Sequence::start(steps).await;
    let client = test_client(&seq.url("/"));
    let err = pages(&client, seq.url(RELEASES)).await.expect_err("loop");
    assert!(
      matches!(&err, Error::Link(text) if text.starts_with("pagination loop at ")),
      "{name}: {err}"
    );
    seq.check();
  }
}

#[tokio::test]
async fn pages_that_are_not_lists_of_releases_are_json_errors() {
  let tests = [
    ("object", r#"{"id":1}"#, "page: expected an array"),
    ("element", r#"[{"id":"x"}]"#, "release.id"),
  ];
  for (name, body, want) in tests {
    let seq = Sequence::start(vec![page_step(RELEASES, body, None)]).await;
    let client = test_client(&seq.url("/"));
    let err = pages(&client, seq.url(RELEASES)).await.expect_err("bad page");
    assert!(matches!(&err, Error::Json(text) if text.contains(want)), "{name}: {err}");
    seq.check();
  }
}

#[tokio::test]
async fn only_a_get_reads_the_link_header() {
  let link = r#"<https://[>; rel="next""#;
  let seq = Sequence::start(vec![
    Step::new("POST", "/repos/o/r/x", 201, "{}").header("Link", link),
    Step::new("DELETE", "/repos/o/r/x", 204, "").header("Link", link),
    Step::new("GET", "/repos/o/r/x", 200, "{}").header("Link", link),
  ])
  .await;
  let client = test_client(&seq.url("/"));
  let url = seq.url("/repos/o/r/x");
  let post = call_with(Method::POST, url.clone(), Payload::Json(json!({})), true);
  assert!(run(&client, post).await.expect("the post works").next.is_none());
  let delete = call_with(Method::DELETE, url.clone(), Payload::Empty, false);
  assert!(run(&client, delete).await.expect("the delete works").next.is_none());
  let err = get(&client, url).await.err().expect("the get checks the link");
  assert!(matches!(err, Error::Link(_)), "{err}");
  seq.check();
}

#[tokio::test]
async fn a_relative_link_is_resolved_after_a_redirect() {
  let seq = Sequence::start(vec![
    Step::new("GET", RELEASES, 301, "").header("Location", "/repositories/1/releases"),
    page_step(
      "/repositories/1/releases",
      r#"[{"id":1}]"#,
      Some("<?page=2>; rel=\"next\""),
    ),
    page_step("/repositories/1/releases?page=2", r#"[{"id":2}]"#, None),
  ])
  .await;
  let client = test_client(&seq.url("/"));
  let releases = pages(&client, seq.url(RELEASES)).await.expect("both pages are read");
  assert_eq!(releases.len(), 2);
  seq.check();
}

#[tokio::test]
async fn a_next_page_on_another_origin_is_refused_without_a_request() {
  let other = Server::start(|_| async { text(200, "[]") }.boxed()).await;
  let link = format!("<{}>; rel=\"next\"", other.url("/stolen"));
  let seq = Sequence::start(vec![page_step(RELEASES, "[]", Some(&link))]).await;
  let client = test_client(&seq.url("/"));
  let err = pages(&client, seq.url(RELEASES)).await.expect_err("another origin");
  assert!(matches!(&err, Error::Link(text) if text.contains("is outside")), "{err}");
  assert_eq!(other.accepted(), 0);
  seq.check();
}
