//! GitHub client: API core, release publishing and asset downloads.
//!
//! The core is [`Client`], the types [`Release`] and [`Asset`] and the module [`Error`].
//! Methods for releases live in [`publish`], asset downloads in [`download`]; both build
//! on the request machinery here.
//!
//! Every operation needs a token unless [`Client::anonymous`] is on; then requests
//! without a token carry no `Authorization`, so only public repositories are readable.
//! A 404 of a release does not tell a missing release from a missing or unreadable
//! repository; [`Client::check_repository`] tells them apart.
//!
//! A request is repeated on the schedule of [`retry::Backoff`]. `GET`, `PATCH` and
//! `DELETE` repeat after network failures, a 408 and a 5xx; `POST` repeats only when the
//! request never left the machine.
//!
//! A 429, and a 403 that says the rate limit is hit, repeat for every method after the
//! pause of `Retry-After` or `X-RateLimit-Reset`, as long as backoff and pauses fit the
//! budget.

// cspell:ignore ghted ratelimit httpdate reqwest

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use reqwest::header::{
  ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue, LINK,
  USER_AGENT,
};
use reqwest::{Method, Url};
use serde_json::{Map, Value};
use tokio_util::sync::CancellationToken;

use crate::Output;
use crate::exec::SharedOutput;
use crate::net::{self, StallBody};
use crate::retry::{self, Backoff, Failure, Retry};

pub mod download;
pub mod publish;
#[cfg(test)]
pub(crate) mod tests;

/// Default base URL of the GitHub API.
pub const DEFAULT_API_URL: &str = "https://api.github.com";
/// Default base URL of the GitHub uploads.
pub const DEFAULT_UPLOAD_URL: &str = "https://uploads.github.com";

pub(crate) const ACCEPT_JSON: &str = "application/vnd.github+json";
pub(crate) const API_VERSION: &str = "2022-11-28";
/// Upper bound of an error body kept in `Error::Api::message`, as in Go.
pub(crate) const ERROR_BODY_LIMIT: usize = 8192;

/// Errors of the GitHub client.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
  /// The token was canceled; `last` is the failure of the last finished attempt when
  /// the cancellation came during a pause between attempts.
  #[error("GitHub request canceled")]
  Canceled {
    /// The failure the request was going to repeat after.
    #[source]
    last: Option<Box<Error>>,
  },
  /// A setting or an argument has an unusable value; nothing was sent.
  #[error("invalid GitHub client setting: {0}")]
  Invalid(&'static str),
  /// GitHub answered with a failure status. `message` is the start of the response
  /// body, at most 8 KiB before decoding as UTF-8 with replacement and trimming; in the
  /// error returned by [`Client::check_repository`] itself it is preceded by
  /// `repository <owner>/<name>: `, but not in `last` of [`Error::Canceled`].
  #[error("GitHub API {status}: {message}")]
  Api {
    /// The HTTP status.
    status: u16,
    /// The start of the response body.
    message: String,
  },
  /// The response headers or the whole response body took too long.
  #[error("{what} exceeded {limit:?}")]
  Timeout {
    /// What was being waited for.
    what: &'static str,
    /// The timeout that expired.
    limit: Duration,
  },
  /// The response body sent no bytes for this long.
  #[error("response stalled for {0:?}")]
  Stalled(Duration),
  /// The request failed in the HTTP layer, also after the retries.
  #[error("GitHub request: {0}")]
  Http(#[source] net::Error),
  /// The response is not JSON or has a field of the wrong type.
  #[error("decode GitHub response: {0}")]
  Json(String),
  /// The `Link` header of a page is unusable: its next page is unreadable, points to
  /// another origin or closes a loop.
  #[error("GitHub pagination: {0}")]
  Link(String),
  /// Reading or writing a local file failed.
  #[error("{0}")]
  Io(#[source] std::io::Error),
}

/// Result of the GitHub client.
pub type Result<T> = std::result::Result<T, Error>;

pub(crate) fn from_net(error: net::Error) -> Error {
  match error {
    net::Error::Canceled => Error::Canceled { last: None },
    net::Error::Timeout { what, limit } => Error::Timeout { what, limit },
    net::Error::Stalled(limit) => Error::Stalled(limit),
    error => Error::Http(error),
  }
}

fn from_retry(error: retry::Error<Error>) -> Error {
  match error {
    retry::Error::Failed(error) => error,
    retry::Error::Canceled { last } => Error::Canceled { last: last.map(Box::new) },
    retry::Error::Invalid(message) => Error::Invalid(message),
  }
}

/// GitHub client for one repository.
///
/// Required parameters go to [`Client::new`], optional ones are chained; calling a
/// method again overwrites the value. Settings are checked on the first operation.
pub struct Client {
  repo: String,
  token: Option<String>,
  anonymous: bool,
  api_url: String,
  upload_url: String,
  backoff: Backoff,
  no_progress: bool,
  stderr: SharedOutput,
  timeouts: net::Timeouts,
  proxy: net::Proxy,
  clock: Arc<dyn Fn() -> SystemTime + Send + Sync>,
}

impl Client {
  /// Starts a client for the repository `owner/name`.
  #[must_use]
  pub fn new(repo: impl Into<String>) -> Self {
    Self {
      repo: repo.into(),
      token: None,
      anonymous: false,
      api_url: DEFAULT_API_URL.to_owned(),
      upload_url: DEFAULT_UPLOAD_URL.to_owned(),
      backoff: Backoff::default(),
      no_progress: false,
      stderr: SharedOutput::stderr(Output::Inherit),
      timeouts: net::Timeouts::default(),
      proxy: net::Proxy::System,
      clock: Arc::new(SystemTime::now),
    }
  }

  /// Sets the access token; it is trimmed and goes as `Authorization: Bearer`.
  ///
  /// Without a token, or with one that is empty after trimming, every operation fails
  /// with [`Error::Invalid`] before any request, unless [`Client::anonymous`] is on.
  #[must_use]
  pub fn token(mut self, token: impl Into<String>) -> Self {
    let token = token.into();
    self.token = Some(token.trim().to_owned()).filter(|token| !token.is_empty());
    self
  }

  /// Allows working without a token: requests then carry no `Authorization`, so only
  /// public repositories are readable. A set token is still sent.
  #[must_use]
  pub fn anonymous(mut self, on: bool) -> Self {
    self.anonymous = on;
    self
  }

  /// Sets the base URL of the API: `http` or `https` with a host, without query and
  /// fragment.
  ///
  /// It may have a path, as GitHub Enterprise has: `https://host/api/v3`.
  #[must_use]
  pub fn api_url(mut self, url: impl Into<String>) -> Self {
    self.api_url = trim_slashes(url);
    self
  }

  /// Sets the base URL of the uploads, with the same rules as [`Client::api_url`].
  #[must_use]
  pub fn upload_url(mut self, url: impl Into<String>) -> Self {
    self.upload_url = trim_slashes(url);
    self
  }

  /// Sets the schedule and the budget of the retries.
  #[must_use]
  pub fn backoff(mut self, backoff: Backoff) -> Self {
    self.backoff = backoff;
    self
  }

  /// Turns the progress bar of uploads and downloads off.
  #[must_use]
  pub fn no_progress(mut self, on: bool) -> Self {
    self.no_progress = on;
    self
  }

  /// Sets where retry lines and progress go; [`Output::Inherit`] otherwise.
  #[must_use]
  pub fn stderr(mut self, output: Output) -> Self {
    self.stderr = SharedOutput::stderr(output);
    self
  }

  /// Checks that the repository exists and is readable with the settings of the client:
  /// `GET /repos/{owner}/{name}`, repeated by the rules of the module. The body of a
  /// successful response is not read.
  ///
  /// # Errors
  ///
  /// [`Error::Invalid`] for invalid settings, checked before any request;
  /// [`Error::Canceled`] when the token is canceled; otherwise the failure of the last
  /// attempt. When that attempt gets an unsuccessful response, 404 and 403 included, and
  /// reads the part of its body kept for the message, the failure is [`Error::Api`] with
  /// the message starting with `repository <owner>/<name>: `.
  pub async fn check_repository(&self, token: &CancellationToken) -> Result<()> {
    let session = self.session()?;
    let call = Call { read: false, ..Call::get(session.repo_url(&[])) };
    session.send(token, call).await.map(drop).map_err(|error| match error {
      Error::Api { status, message } => {
        Error::Api { status, message: format!("repository {}: {message}", self.repo) }
      }
      error => error,
    })
  }
}

#[allow(dead_code, reason = "used by tasks 110 and 120")]
impl Client {
  pub(crate) fn timeouts(mut self, timeouts: net::Timeouts) -> Self {
    self.timeouts = timeouts;
    self
  }

  pub(crate) fn proxy(mut self, proxy: net::Proxy) -> Self {
    self.proxy = proxy;
    self
  }

  /// Replaces the clock of `Retry-After` dates: virtual time of tokio does not move
  /// `SystemTime`.
  pub(crate) fn clock(
    mut self,
    now: impl Fn() -> SystemTime + Send + Sync + 'static,
  ) -> Self {
    self.clock = Arc::new(now);
    self
  }

  /// Checks the settings and builds the state of one operation; nothing is sent.
  pub(crate) fn session(&self) -> Result<Session<'_>> {
    let (owner, name) =
      split_repo(&self.repo).ok_or(Error::Invalid("repository must be owner/name"))?;
    let api = base_url(&self.api_url, "API URL must be an http or https base URL")?;
    let upload =
      base_url(&self.upload_url, "upload URL must be an http or https base URL")?;
    let auth = match self.token.as_deref() {
      Some(token) => Some(bearer(token)?),
      None if self.anonymous => None,
      None => return Err(Error::Invalid("token is empty and anonymous mode is off")),
    };
    let http = net::api_client_with(&self.timeouts, self.proxy).map_err(from_net)?;
    Ok(Session { client: self, owner, name, api, upload, auth, http })
  }
}

fn trim_slashes(url: impl Into<String>) -> String {
  let mut url = url.into();
  url.truncate(url.trim_end_matches('/').len());
  url
}

fn split_repo(repo: &str) -> Option<(&str, &str)> {
  let (owner, name) = repo.split_once('/')?;
  [owner, name].into_iter().all(valid_repo_part).then_some((owner, name))
}

fn valid_repo_part(part: &str) -> bool {
  !matches!(part, "" | "." | "..")
    && part
      .bytes()
      .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

/// Tells whether `raw` is `http://` or `https://` followed by a host: `Url` takes the
/// first path segment of `http:///api` or `http:/api` for the host.
fn has_authority(raw: &str) -> bool {
  raw.split_once(':').is_some_and(|(scheme, rest)| {
    ["http", "https"].into_iter().any(|name| scheme.eq_ignore_ascii_case(name))
      && rest
        .strip_prefix("//")
        .and_then(|authority| authority.chars().next())
        .is_some_and(|first| !matches!(first, '/' | '\\'))
  })
}

fn base_url(raw: &str, error: &'static str) -> Result<Url> {
  Some(raw)
    .filter(|raw| has_authority(raw) && !raw.contains(['\t', '\n', '\r']))
    .and_then(|raw| Url::parse(raw).ok())
    .filter(|url| {
      matches!(url.scheme(), "http" | "https")
        && url.query().is_none()
        && url.fragment().is_none()
        && url.username().is_empty()
        && url.password().is_none_or(str::is_empty)
    })
    .ok_or(Error::Invalid(error))
}

/// Tells whether `segment` can be one path segment: it is neither `.` nor `..` and has
/// no tab, LF or CR, which `Url` resolves or drops. An empty segment is up to the caller.
pub(crate) fn valid_segment(segment: &str) -> bool {
  !matches!(segment, "." | "..") && !segment.contains(['\t', '\n', '\r'])
}

fn bearer(token: &str) -> Result<HeaderValue> {
  let mut value = HeaderValue::from_str(&format!("Bearer {token}"))
    .map_err(|_| Error::Invalid("token is not a valid header value"))?;
  value.set_sensitive(true);
  Ok(value)
}

/// A release of the repository; the JSON key of a field is the name of the field.
///
/// A missing or `null` field is empty, `0` or `false`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Release {
  /// ID of the release.
  pub id: u64,
  /// Tag of the release.
  pub tag_name: String,
  /// Title of the release.
  pub name: String,
  /// Description of the release.
  pub body: String,
  /// Whether the release is a draft.
  pub draft: bool,
  /// Whether GitHub labels the release as not production-ready.
  pub prerelease: bool,
  /// Page of the release on the web.
  pub html_url: String,
  /// Template of the upload address that GitHub gives; the client does not use it.
  pub upload_url: String,
  /// Assets of the release.
  pub assets: Vec<Asset>,
}

/// An asset of a release; the JSON key of a field is the name of the field.
///
/// A missing or `null` field is empty or `0`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Asset {
  /// ID of the asset.
  pub id: u64,
  /// File name of the asset.
  pub name: String,
  /// Size of the asset in bytes.
  pub size: u64,
  /// Address of the asset for browsers.
  pub browser_download_url: String,
  /// API address of the asset; download it with `Accept: application/octet-stream`.
  pub url: String,
  /// Checksum as `sha256:<hex>`, or empty.
  pub digest: String,
}

/// Builds a value from the JSON of a GitHub response.
///
/// It is written by hand: a derived `Deserialize` leaves visitor functions that no test
/// calls.
pub(crate) trait FromJson: Sized {
  fn from_json(value: &Value) -> Result<Self>;
}

fn object<'a>(value: &'a Value, what: &str) -> Result<&'a Map<String, Value>> {
  value.as_object().ok_or_else(|| Error::Json(format!("{what}: expected an object")))
}

fn string(map: &Map<String, Value>, what: &str, key: &str) -> Result<String> {
  match map.get(key) {
    None | Some(Value::Null) => Ok(String::new()),
    Some(Value::String(text)) => Ok(text.clone()),
    Some(_) => Err(Error::Json(format!("{what}.{key}: expected a string"))),
  }
}

fn number(map: &Map<String, Value>, what: &str, key: &str) -> Result<u64> {
  match map.get(key) {
    None | Some(Value::Null) => Ok(0),
    Some(value) => value
      .as_u64()
      .ok_or_else(|| Error::Json(format!("{what}.{key}: expected an unsigned integer"))),
  }
}

fn boolean(map: &Map<String, Value>, what: &str, key: &str) -> Result<bool> {
  match map.get(key) {
    None | Some(Value::Null) => Ok(false),
    Some(Value::Bool(flag)) => Ok(*flag),
    Some(_) => Err(Error::Json(format!("{what}.{key}: expected a boolean"))),
  }
}

fn array<'a>(map: &'a Map<String, Value>, what: &str, key: &str) -> Result<&'a [Value]> {
  match map.get(key) {
    None | Some(Value::Null) => Ok(&[]),
    Some(Value::Array(items)) => Ok(items),
    Some(_) => Err(Error::Json(format!("{what}.{key}: expected an array"))),
  }
}

impl FromJson for Asset {
  fn from_json(value: &Value) -> Result<Self> {
    let map = object(value, "asset")?;
    Ok(Self {
      id: number(map, "asset", "id")?,
      name: string(map, "asset", "name")?,
      size: number(map, "asset", "size")?,
      browser_download_url: string(map, "asset", "browser_download_url")?,
      url: string(map, "asset", "url")?,
      digest: string(map, "asset", "digest")?,
    })
  }
}

impl FromJson for Release {
  fn from_json(value: &Value) -> Result<Self> {
    let map = object(value, "release")?;
    Ok(Self {
      id: number(map, "release", "id")?,
      tag_name: string(map, "release", "tag_name")?,
      name: string(map, "release", "name")?,
      body: string(map, "release", "body")?,
      draft: boolean(map, "release", "draft")?,
      prerelease: boolean(map, "release", "prerelease")?,
      html_url: string(map, "release", "html_url")?,
      upload_url: string(map, "release", "upload_url")?,
      assets: array(map, "release", "assets")?
        .iter()
        .map(Asset::from_json)
        .collect::<Result<_>>()?,
    })
  }
}

impl FromJson for Value {
  fn from_json(value: &Value) -> Result<Self> {
    Ok(value.clone())
  }
}

/// State of one operation: checked settings and the HTTP client.
pub(crate) struct Session<'a> {
  client: &'a Client,
  owner: &'a str,
  name: &'a str,
  api: Url,
  upload: Url,
  auth: Option<HeaderValue>,
  http: net::ApiClient,
}

/// One request of an operation.
pub(crate) struct Call {
  pub(crate) method: Method,
  pub(crate) url: Url,
  pub(crate) accept: &'static str,
  pub(crate) payload: Payload,
  /// Whether the body of a successful response is parsed as JSON.
  pub(crate) read: bool,
}

impl Call {
  pub(crate) fn get(url: Url) -> Self {
    Self {
      method: Method::GET,
      url,
      accept: ACCEPT_JSON,
      payload: Payload::Empty,
      read: true,
    }
  }
}

/// Body of a [`Call`].
#[allow(dead_code, reason = "used by tasks 110 and 120")]
pub(crate) enum Payload {
  Empty,
  Json(Value),
  /// A body made anew for every attempt.
  Stream(BodyFactory),
}

/// Makes the body of one attempt of an upload.
pub(crate) type BodyFactory = Box<
  dyn Fn() -> futures_util::future::BoxFuture<'static, Result<Attempt>> + Send + Sync,
>;

/// Body of one attempt and what to call when the attempt is over.
pub(crate) struct Attempt {
  pub(crate) body: net::Body,
  pub(crate) content_type: &'static str,
  /// Called exactly once: `None` for a success, the error of a failed attempt, or
  /// `Canceled` when the attempt was dropped.
  pub(crate) finish: FinishFn,
}

/// Callback of [`Attempt::finish`].
pub(crate) type FinishFn = Box<dyn FnOnce(Option<&Error>) + Send>;

/// Successful response of a [`Call`].
pub(crate) struct Reply {
  /// The parsed body, `Value::Null` when the call does not read it.
  pub(crate) json: Value,
  /// The next page of a `GET`, if its `Link` has one.
  pub(crate) next: Option<Url>,
}

/// Which release to find.
#[allow(dead_code, reason = "used by tasks 110 and 120")]
pub(crate) enum Tag<'a> {
  Latest,
  Name(&'a str),
}

/// Calls the finish callback of an attempt once; a dropped attempt counts as canceled.
struct Finish(Option<FinishFn>);

impl Finish {
  fn done(&mut self, error: Option<&Error>) {
    if let Some(finish) = self.0.take() {
      finish(error);
    }
  }
}

impl Drop for Finish {
  fn drop(&mut self) {
    self.done(Some(&Error::Canceled { last: None }));
  }
}

fn failure_error(failure: &Failure<Error>) -> &Error {
  match failure {
    Failure::Retry(error) | Failure::Stop(error) | Failure::Pause(error, _) => error,
  }
}

/// Retries `error` if allowed; a cancellation never repeats, whatever the method.
fn failure(error: Error, retry: bool) -> Failure<Error> {
  if retry && !matches!(error, Error::Canceled { .. }) {
    Failure::Retry(error)
  } else {
    Failure::Stop(error)
  }
}

#[allow(dead_code, reason = "used by tasks 110 and 120")]
impl Session<'_> {
  /// Returns `/repos/<owner>/<name>/<segments>` below the API base; every segment is
  /// escaped on its own. The caller checks every segment with [`valid_segment`] first:
  /// `Url` resolves `.` and `..` and drops tab, LF and CR.
  pub(crate) fn repo_url(&self, segments: &[&str]) -> Url {
    repo_path(&self.api, self.owner, self.name, segments)
  }

  /// Like [`Session::repo_url`] below the upload base.
  pub(crate) fn upload_repo_url(&self, segments: &[&str]) -> Url {
    repo_path(&self.upload, self.owner, self.name, segments)
  }

  /// Headers of every request; `accept` is `Accept`.
  pub(crate) fn headers(&self, accept: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(
      ACCEPT,
      HeaderValue::from_str(accept).expect("the Accept value is a header value"),
    );
    headers.insert(
      HeaderName::from_static("x-github-api-version"),
      HeaderValue::from_static(API_VERSION),
    );
    headers.insert(
      USER_AGENT,
      HeaderValue::from_static(concat!("rust-lib-ci/", env!("CARGO_PKG_VERSION"))),
    );
    if let Some(auth) = &self.auth {
      headers.insert(AUTHORIZATION, auth.clone());
    }
    headers
  }

  /// Sends the call and repeats it by the rules of the module.
  pub(crate) async fn send(
    &self,
    token: &CancellationToken,
    call: Call,
  ) -> Result<Reply> {
    let once = call.method == Method::POST;
    let retry = Retry::new(format!("GitHub {}", call.method))
      .backoff(self.client.backoff)
      .stderr(self.client.stderr.output());
    let call = &call;
    let running = &AtomicBool::new(false);
    let result = retry
      .run(token, || async move {
        running.store(true, Ordering::Relaxed);
        let result = self.attempt(token, call, once).await;
        running.store(false, Ordering::Relaxed);
        result
      })
      .await;
    match result {
      // `Retry::run` reports the failure of the previous attempt, but this one was cut.
      Err(retry::Error::Canceled { .. }) if running.load(Ordering::Relaxed) => {
        Err(Error::Canceled { last: None })
      }
      result => result.map_err(from_retry),
    }
  }

  /// Gets `url` and builds `T` from the JSON of the response.
  pub(crate) async fn fetch<T: FromJson>(
    &self,
    token: &CancellationToken,
    url: Url,
  ) -> Result<T> {
    let reply = self.send(token, Call::get(url)).await?;
    T::from_json(&reply.json)
  }

  /// Gets all pages that start at `first` and builds `T` from every element.
  pub(crate) async fn pages<T: FromJson>(
    &self,
    token: &CancellationToken,
    first: Url,
  ) -> Result<Vec<T>> {
    self.pages_raw(token, first).await?.iter().map(T::from_json).collect()
  }

  /// Finds a release by tag or the latest one; 404 is [`Error::Api`].
  pub(crate) async fn release(
    &self,
    token: &CancellationToken,
    tag: Tag<'_>,
  ) -> Result<Release> {
    let url = match tag {
      Tag::Latest => self.repo_url(&["releases", "latest"]),
      Tag::Name("") => return Err(Error::Invalid("release tag is empty")),
      Tag::Name(name) if !valid_segment(name) => {
        return Err(Error::Invalid(
          "release tag must not be . or .. or contain tab, LF or CR",
        ));
      }
      Tag::Name(name) => self.repo_url(&["releases", "tags", name]),
    };
    self.fetch(token, url).await
  }

  async fn pages_raw(&self, token: &CancellationToken, first: Url) -> Result<Vec<Value>> {
    let mut seen = HashSet::new();
    let mut items = Vec::new();
    let mut url = first;
    loop {
      seen.insert(url.to_string());
      let reply = self.send(token, Call::get(url)).await?;
      let Value::Array(page) = reply.json else {
        return Err(Error::Json("page: expected an array".to_owned()));
      };
      items.extend(page);
      let Some(next) = reply.next else {
        return Ok(items);
      };
      if seen.contains(next.as_str()) {
        return Err(Error::Link(format!("pagination loop at {next}")));
      }
      url = next;
    }
  }

  async fn attempt(
    &self,
    token: &CancellationToken,
    call: &Call,
    once: bool,
  ) -> std::result::Result<Reply, Failure<Error>> {
    let mut headers = self.headers(call.accept);
    let (body, mut finish) = match &call.payload {
      Payload::Empty => (net::Body::Empty, Finish(None)),
      Payload::Json(value) => {
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        let bytes = serde_json::to_vec(value).expect("a JSON value serializes");
        (net::Body::Bytes(Bytes::from(bytes)), Finish(None))
      }
      Payload::Stream(factory) => {
        let attempt = factory().await.map_err(Failure::Stop)?;
        headers.insert(CONTENT_TYPE, HeaderValue::from_static(attempt.content_type));
        (attempt.body, Finish(Some(attempt.finish)))
      }
    };
    let request =
      net::Request { method: call.method.clone(), url: call.url.clone(), headers, body };
    let result = self.exchange(token, call, request, once).await;
    finish.done(result.as_ref().err().map(failure_error));
    result
  }

  async fn exchange(
    &self,
    token: &CancellationToken,
    call: &Call,
    request: net::Request,
    once: bool,
  ) -> std::result::Result<Reply, Failure<Error>> {
    let timeouts = &self.client.timeouts;
    let response =
      net::send(token, &self.http, request, timeouts).await.map_err(|error| {
        let retry = !once || net::request_unsent(&error);
        failure(from_net(error), retry)
      })?;
    if !response.status().is_success() {
      return Err(self.rejected(token, response, once).await);
    }
    // A write is done by now: a bad `Link` after it must not look like a failed write.
    let next = if call.method == Method::GET {
      next_link(response.headers(), response.url(), &call.url)
        .map_err(|message| Failure::Stop(Error::Link(message)))?
    } else {
      None
    };
    if !call.read {
      return Ok(Reply { json: Value::Null, next });
    }
    let body = StallBody::new(response, timeouts)
      .bytes(token)
      .await
      .map_err(|error| failure(from_net(error), !once))?;
    let json = serde_json::from_slice(&body)
      .map_err(|error| failure(Error::Json(error.to_string()), !once))?;
    Ok(Reply { json, next })
  }

  async fn rejected(
    &self,
    token: &CancellationToken,
    response: reqwest::Response,
    once: bool,
  ) -> Failure<Error> {
    let code = response.status().as_u16();
    let headers = response.headers().clone();
    let body = StallBody::new(response, &self.client.timeouts);
    let message = match error_message(token, body).await {
      Ok(message) => message,
      Err(error) => return failure(from_net(error), !once),
    };
    // Go reads the clock after the body too: a slow body must not stretch the pause.
    let wait = rate_limit(&headers, (self.client.clock)());
    let api = Error::Api { status: code, message };
    if code == 429 || (code == 403 && wait.is_some()) {
      return Failure::Pause(api, wait.unwrap_or(Duration::ZERO));
    }
    failure(api, !once && (code >= 500 || code == 408))
  }
}

fn repo_path(base: &Url, owner: &str, name: &str, segments: &[&str]) -> Url {
  let mut url = base.clone();
  url
    .path_segments_mut()
    .expect("http(s) base URL checked by session can be a base")
    .pop_if_empty()
    .extend(["repos", owner, name])
    .extend(segments);
  url
}

/// Reads at most [`ERROR_BODY_LIMIT`] bytes of an error body.
async fn error_message(
  token: &CancellationToken,
  mut body: StallBody,
) -> net::Result<String> {
  let mut bytes = Vec::new();
  while bytes.len() < ERROR_BODY_LIMIT {
    let Some(chunk) = body.chunk(token).await? else {
      break;
    };
    let room = ERROR_BODY_LIMIT - bytes.len();
    bytes.extend_from_slice(&chunk[..chunk.len().min(room)]);
  }
  Ok(String::from_utf8_lossy(&bytes).trim().to_owned())
}

fn header_text<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
  headers.get(name).and_then(|value| value.to_str().ok()).map(str::trim)
}

/// Parses ASCII digits as seconds; a number too big for `u64` is [`Duration::MAX`].
fn seconds(text: &str) -> Option<Duration> {
  if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
    return None;
  }
  Some(text.parse().map_or(Duration::MAX, Duration::from_secs))
}

fn retry_after(text: &str, now: SystemTime) -> Option<Duration> {
  seconds(text).or_else(|| {
    httpdate::parse_http_date(text)
      .ok()
      .map(|date| date.duration_since(now).unwrap_or(Duration::ZERO))
  })
}

/// Tells how long to wait, `None` when the headers set no limit.
///
/// A readable `Retry-After` wins; else `X-RateLimit-Remaining: 0` limits, and a missing
/// or unreadable `X-RateLimit-Reset` adds no pause.
fn rate_limit(headers: &HeaderMap, now: SystemTime) -> Option<Duration> {
  let after = header_text(headers, "retry-after").and_then(|text| retry_after(text, now));
  if after.is_some() {
    return after;
  }
  if header_text(headers, "x-ratelimit-remaining") != Some("0") {
    return None;
  }
  let wait = header_text(headers, "x-ratelimit-reset").and_then(seconds).map_or(
    Duration::ZERO,
    |since_epoch| {
      UNIX_EPOCH.checked_add(since_epoch).map_or(Duration::MAX, |reset| {
        reset.duration_since(now).unwrap_or(Duration::ZERO)
      })
    },
  );
  Some(wait)
}

/// Splits `text` at `separator` bytes outside `<…>` and quoted strings: `<` opens only at
/// the start of a part, `"` only at the start of a parameter value after a `name=`.
///
/// An opener left unclosed at the end is an ordinary byte, so it cannot hide later parts.
/// Every later opener of its kind is unclosed too, so each kind is retried at most once.
fn split_top(text: &[u8], separator: u8) -> Vec<&[u8]> {
  #[derive(Clone, Copy, PartialEq, Eq)]
  enum At {
    Start,
    Param,
    Name,
    Value,
    Other,
  }
  let (mut angle_from, mut quote_from) = (text.len(), text.len());
  loop {
    let mut parts = Vec::new();
    let (mut start, mut at, mut opened) = (0, At::Start, 0);
    let (mut angle, mut quote, mut escaped) = (false, false, false);
    for (index, &byte) in text.iter().enumerate() {
      if quote {
        (quote, escaped) = (escaped || byte != b'"', !escaped && byte == b'\\');
      } else if angle {
        angle = byte != b'>';
      } else if byte == separator {
        parts.push(&text[start..index]);
        (start, at) = (index + 1, At::Start);
      } else if byte == b';' {
        at = At::Param;
      } else if !byte.is_ascii_whitespace() {
        angle = byte == b'<' && at == At::Start && index < angle_from;
        quote = byte == b'"' && at == At::Value && index < quote_from;
        opened = index;
        at = match at {
          At::Start | At::Param | At::Name if is_token_byte(byte) => At::Name,
          At::Name if byte == b'=' => At::Value,
          _ => At::Other,
        };
      }
    }
    if angle {
      angle_from = opened;
    } else if quote {
      quote_from = opened;
    } else {
      parts.push(&text[start..]);
      return parts;
    }
  }
}

/// Tells whether `byte` is a `tchar` of RFC 9110.
fn is_token_byte(byte: u8) -> bool {
  byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&byte)
}

/// Returns the value of a token or a quoted string with `\` escapes; a bare value with
/// a byte that is not a token byte gives `None`.
fn unquote(value: &str) -> Option<String> {
  let Some(inner) = value.strip_prefix('"') else {
    return value.bytes().all(is_token_byte).then(|| value.to_owned());
  };
  let mut text = String::new();
  let mut chars = inner.chars();
  loop {
    match chars.next()? {
      '"' => return chars.as_str().is_empty().then_some(text),
      '\\' => text.push(chars.next()?),
      other => text.push(other),
    }
  }
}

/// Returns the address of a link-value whose `rel` has `next`; a broken link-value gives
/// `None`, like one without `next`.
fn next_uri(item: &[u8]) -> Option<&str> {
  let rest = item.trim_ascii().strip_prefix(b"<")?;
  let (uri, params) = rest.split_at(rest.iter().position(|&byte| byte == b'>')?);
  let uri = std::str::from_utf8(uri).ok()?;
  let params = params[1..].trim_ascii();
  let mut next = false;
  if !params.is_empty() {
    for param in split_top(params.strip_prefix(b";")?, b';') {
      let at = param.iter().position(|&byte| byte == b'=').unwrap_or(param.len());
      let name = std::str::from_utf8(param[..at].trim_ascii()).ok()?;
      let value = param.get(at + 1..).unwrap_or_default().trim_ascii();
      let rels = unquote(std::str::from_utf8(value).ok()?)?;
      if name.eq_ignore_ascii_case("rel")
        && rels.split_ascii_whitespace().any(|rel| rel.eq_ignore_ascii_case("next"))
      {
        next = true;
      }
    }
  }
  next.then_some(uri)
}

/// Finds the next page in the `Link` headers, skipping link-values that cannot be read.
///
/// It is resolved against `base`, the final address of the response, and must have the
/// origin of the requested address `origin`: the token is meant for that origin only.
fn next_link(
  headers: &HeaderMap,
  base: &Url,
  origin: &Url,
) -> std::result::Result<Option<Url>, String> {
  let uri = headers
    .get_all(LINK)
    .iter()
    .flat_map(|value| split_top(value.as_bytes(), b','))
    .find_map(next_uri);
  uri.map(|uri| resolve(uri, base, origin)).transpose()
}

fn resolve(uri: &str, base: &Url, origin: &Url) -> std::result::Result<Url, String> {
  let next = base.join(uri).map_err(|_| format!("invalid next page link {uri}"))?;
  if next.origin() != origin.origin() {
    let origin = origin.origin().ascii_serialization();
    return Err(format!("next page {next} is outside {origin}"));
  }
  if !matches!(next.scheme(), "http" | "https") {
    return Err(format!("next page {next} is not http or https"));
  }
  Ok(next)
}
