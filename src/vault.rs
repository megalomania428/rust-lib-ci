//! `HashiCorp` Vault KV v2 client.
//!
//! [`Client`] reads one string value of a secret from a KV v2 mount:
//! [`SecretRef::parse`] splits `<mount>/<path>/<key>`, and [`Client::read`] sends
//! `GET <address>/v1/<mount>/data/<path>` and returns the value of `<key>` from
//! `data.data` of the answer. A path of the address, such as that of a reverse proxy,
//! is kept in front of `/v1`.
//!
//! The token goes as `Authorization: Bearer`, which Vault accepts like
//! `X-Vault-Token` and which is dropped when a redirect leads to another origin.
//!
//! A read is repeated with the backoff of the client after a network failure, a broken
//! body, a body that is not JSON and the statuses 408, 429 and 5xx; with these statuses
//! a `Retry-After` in seconds or as an HTTP date adds a pause. Other statuses and every
//! problem of the secret itself end the read at once, also when their body breaks or
//! hangs. Each attempt, with its body, is limited by the timeout of the client.

// cspell:ignore reqwest httpdate

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use reqwest::header::{ACCEPT, AUTHORIZATION, HeaderMap, HeaderValue, RETRY_AFTER};
use reqwest::{Method, Url};
use serde_json::Value;
use tokio::time::{Instant, timeout_at};
use tokio_util::sync::CancellationToken;

use crate::Output;
use crate::exec::SharedOutput;
use crate::ghted::valid_segment;
use crate::net::{self, StallBody};
use crate::retry::{self, Backoff, Failure, Retry};

#[cfg(test)]
mod tests;

/// Default limit of one attempt of [`Client::read`], as the HTTP timeout in Go.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

/// Longest attempt that is still a point in time; a longer timeout means no limit.
const LONGEST_ATTEMPT: Duration = Duration::from_hours(100 * 365 * 24);

/// Upper bound of an error body kept in [`Error::Api`].
const ERROR_BODY_LIMIT: usize = 8192;

/// Errors of the Vault client.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
  /// The token was canceled; `last` is the failure of the last finished attempt when
  /// the cancellation came during a pause between attempts.
  #[error("vault read canceled")]
  Canceled {
    /// The failure the read was going to repeat after.
    #[source]
    last: Option<Box<Error>>,
  },
  /// A setting or the secret reference has an unusable value; nothing was sent.
  #[error("invalid vault setting: {0}")]
  Invalid(String),
  /// Vault answered 404.
  #[error("vault secret {secret} not found")]
  NotFound {
    /// The mount and the path of the secret.
    secret: String,
  },
  /// Vault answered with another failure status.
  #[error("vault returned {status} for {secret}: {message}")]
  Api {
    /// The HTTP status.
    status: u16,
    /// The mount and the path of the secret.
    secret: String,
    /// The start of the response body, at most 8 KiB before decoding as UTF-8 with
    /// replacement and trimming.
    message: String,
  },
  /// An attempt, the response headers or the whole response body took too long.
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
  #[error("vault request: {0}")]
  Http(#[source] net::Error),
  /// The body of a successful answer is not JSON.
  #[error("decode vault response: {0}")]
  Json(String),
  /// The answer has no object `data.data`, as from a KV v1 mount or a deleted version.
  #[error("vault secret {secret} has no data")]
  NoData {
    /// The mount and the path of the secret.
    secret: String,
  },
  /// The secret has no such key.
  #[error("vault secret {secret} has no key {key:?}")]
  MissingKey {
    /// The mount and the path of the secret.
    secret: String,
    /// The key.
    key: String,
  },
  /// The value of the key is not a string.
  #[error("vault secret {secret} key {key:?} is not a string")]
  NotString {
    /// The mount and the path of the secret.
    secret: String,
    /// The key.
    key: String,
  },
  /// The value of the key is an empty string.
  #[error("vault secret {secret} key {key:?} is empty")]
  EmptyValue {
    /// The mount and the path of the secret.
    secret: String,
    /// The key.
    key: String,
  },
}

/// Result of the Vault client.
pub type Result<T> = std::result::Result<T, Error>;

/// A key of a secret in a KV v2 mount.
///
/// `path` is the path of the secret below the mount, without `data/`; it may be empty
/// and may have several segments separated by `/`. [`Client::read`] checks every field
/// again, so a value built by hand gets the same checks as a parsed one.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct SecretRef {
  /// The mount, one path segment.
  pub mount: String,
  /// The path of the secret below the mount.
  pub path: String,
  /// The key inside the secret.
  pub key: String,
}

impl SecretRef {
  /// Builds a reference from its parts; they are checked by [`Client::read`].
  #[must_use]
  pub fn new(
    mount: impl Into<String>,
    path: impl Into<String>,
    key: impl Into<String>,
  ) -> Self {
    Self { mount: mount.into(), path: path.into(), key: key.into() }
  }

  /// Splits `<mount>/<path>/<key>`: the first segment is the mount, the last one is the
  /// key and the segments between them, if any, are the path. Slashes around are
  /// ignored.
  ///
  /// # Errors
  ///
  /// [`Error::Invalid`] for an empty string, an empty segment, fewer than two segments
  /// and a mount or a path segment that is `.`, `..` or has a tab, LF or CR.
  pub fn parse(raw: &str) -> Result<Self> {
    let trimmed = raw.trim_matches('/');
    if trimmed.is_empty() {
      return Err(Error::Invalid("secret path is empty".to_owned()));
    }
    let segments: Vec<&str> = trimmed.split('/').collect();
    if segments.iter().any(|segment| segment.is_empty()) {
      return Err(Error::Invalid(format!("secret path {raw:?} contains empty segment")));
    }
    let [mount, path @ .., key] = segments.as_slice() else {
      return Err(Error::Invalid(format!(
        "secret path {raw:?} must contain at least <mount>/<key>"
      )));
    };
    let secret = Self::new(*mount, path.join("/"), *key);
    secret
      .check()
      .map_err(|reason| Error::Invalid(format!("secret path {raw:?}: {reason}")))?;
    Ok(secret)
  }

  /// Checks what [`SecretRef::parse`] checks; the key only has to be non-empty, as it
  /// is not a part of the URL.
  fn check(&self) -> std::result::Result<(), String> {
    let segment = |part: &str| !part.is_empty() && valid_segment(part);
    if !segment(&self.mount) || self.mount.contains('/') {
      return Err(format!("bad secret mount {:?}", self.mount));
    }
    if !self.path.is_empty() && !self.path.split('/').all(segment) {
      return Err(format!("bad secret path {:?}", self.path));
    }
    if self.key.is_empty() {
      return Err("secret key is empty".to_owned());
    }
    Ok(())
  }

  /// Returns `<mount>/<path>`, or just the mount when the path is empty.
  fn secret(&self) -> String {
    if self.path.is_empty() {
      self.mount.clone()
    } else {
      format!("{}/{}", self.mount, self.path)
    }
  }
}

/// Client of the HTTP API of Vault.
///
/// Required parameters go to [`Client::new`], optional ones are chained; calling a
/// method again overwrites the value. Settings are checked by every read, before
/// anything is sent.
pub struct Client {
  address: String,
  token: String,
  backoff: Backoff,
  timeout: Duration,
  stderr: SharedOutput,
  timeouts: net::Timeouts,
  proxy: net::Proxy,
  clock: Arc<dyn Fn() -> SystemTime + Send + Sync>,
}

impl Client {
  /// Starts a client for the Vault at `address` with the access `token`.
  ///
  /// The address is `http` or `https` with a host and maybe a path, without user,
  /// password, query and fragment. The token is trimmed and must not be empty.
  #[must_use]
  pub fn new(address: impl Into<String>, token: impl Into<String>) -> Self {
    Self {
      address: address.into(),
      token: token.into().trim().to_owned(),
      backoff: Backoff::default(),
      // jscpd:ignore-start
      timeout: DEFAULT_TIMEOUT,
      stderr: SharedOutput::stderr(Output::Inherit),
      timeouts: net::Timeouts::default(),
      proxy: net::Proxy::System,
      clock: Arc::new(SystemTime::now),
    }
  }
  // jscpd:ignore-end

  /// Sets the schedule and the budget of the retries.
  #[must_use]
  pub fn backoff(mut self, backoff: Backoff) -> Self {
    self.backoff = backoff;
    self
  }

  /// Sets the limit of one attempt: connecting, the headers and the body together;
  /// [`DEFAULT_TIMEOUT`] otherwise. Zero is invalid. An attempt over the limit is
  /// repeated like a network failure, unless its status is already known to be final.
  #[must_use]
  pub fn timeout(mut self, timeout: Duration) -> Self {
    self.timeout = timeout;
    self
  }

  /// Sets where retry lines go; [`Output::Inherit`] otherwise.
  #[must_use]
  pub fn stderr(mut self, output: Output) -> Self {
    self.stderr = SharedOutput::stderr(output);
    self
  }

  /// Reads the string value of the key of `secret`.
  ///
  /// # Errors
  ///
  /// [`Error::Invalid`] for an unusable setting or reference, [`Error::NotFound`] and
  /// [`Error::Api`] for a failure status, [`Error::Timeout`], [`Error::Stalled`],
  /// [`Error::Http`] and [`Error::Json`] when the retries run out on them,
  /// [`Error::NoData`], [`Error::MissingKey`], [`Error::NotString`] and
  /// [`Error::EmptyValue`] for a secret without that string, and [`Error::Canceled`]
  /// when the token is canceled.
  pub async fn read(
    &self,
    token: &CancellationToken,
    secret: &SecretRef,
  ) -> Result<String> {
    let (http, url, headers) = self.prepare(secret)?;
    let (http, url, headers) = (&http, &url, &headers);
    let retry = Retry::new(format!("vault read {}", secret.secret()))
      .backoff(self.backoff)
      .stderr(self.stderr.output());
    let json = retry
      .run(token, || self.attempt(token, http, url, headers, secret))
      .await
      .map_err(from_retry)?;
    value(&json, secret)
  }

  /// Checks the settings and `secret` and builds the client, the URL and the headers.
  fn prepare(&self, secret: &SecretRef) -> Result<(net::ApiClient, Url, HeaderMap)> {
    let mut url = base_url(&self.address)?;
    secret.check().map_err(Error::Invalid)?;
    url
      .path_segments_mut()
      .expect("a checked http(s) URL can be a base")
      .pop_if_empty()
      .extend(["v1", secret.mount.as_str(), "data"])
      .extend(secret.path.split('/').filter(|segment| !segment.is_empty()));
    if self.token.is_empty() {
      return Err(Error::Invalid("vault token is empty".to_owned()));
    }
    let mut auth =
      HeaderValue::from_str(&format!("Bearer {}", self.token)).map_err(|_| {
        Error::Invalid("vault token is not a valid header value".to_owned())
      })?;
    auth.set_sensitive(true);
    if self.timeout.is_zero() {
      return Err(Error::Invalid("zero timeout".to_owned()));
    }
    let http = net::api_client_with(&self.timeouts, self.proxy).map_err(from_net)?;
    let mut headers = HeaderMap::new();
    headers.insert(AUTHORIZATION, auth);
    headers.insert(ACCEPT, HeaderValue::from_static("application/json"));
    Ok((http, url, headers))
  }

  /// One attempt; the timeout of the client ends at `deadline` and covers the body too.
  async fn attempt(
    &self,
    token: &CancellationToken,
    http: &net::ApiClient,
    url: &Url,
    headers: &HeaderMap,
    secret: &SecretRef,
  ) -> std::result::Result<Value, Failure<Error>> {
    let deadline = Instant::now() + self.timeout.min(LONGEST_ATTEMPT);
    let request = net::Request {
      method: Method::GET,
      url: url.clone(),
      headers: headers.clone(),
      body: net::Body::Empty,
    };
    let response = timeout_at(deadline, net::send(token, http, request, &self.timeouts))
      .await
      .map_err(|_| Failure::Retry(self.expired()))?
      .map_err(|error| failure(from_net(error)))?;
    if !response.status().is_success() {
      return Err(self.rejected(token, deadline, response, secret).await);
    }
    let body =
      timeout_at(deadline, StallBody::new(response, &self.timeouts).bytes(token))
        .await
        .map_err(|_| Failure::Retry(self.expired()))?
        .map_err(|error| failure(from_net(error)))?;
    serde_json::from_slice(&body)
      .map_err(|error| Failure::Retry(Error::Json(error.to_string())))
  }

  /// Classifies a failure status: 408, 429 and 5xx are repeated after the pause of
  /// `Retry-After`, if any; others stop.
  async fn rejected(
    &self,
    token: &CancellationToken,
    deadline: Instant,
    response: reqwest::Response,
    secret: &SecretRef,
  ) -> Failure<Error> {
    let status = response.status().as_u16();
    if status == 404 {
      return Failure::Stop(Error::NotFound { secret: secret.secret() });
    }
    let after = response
      .headers()
      .get(RETRY_AFTER)
      .and_then(|value| value.to_str().ok())
      .map(|text| text.trim().to_owned());
    let retried = matches!(status, 408 | 429 | 500..=599);
    let body = StallBody::new(response, &self.timeouts);
    let error = match timeout_at(deadline, error_message(token, body)).await {
      Ok(Ok(message)) => Error::Api { status, secret: secret.secret(), message },
      Ok(Err(error)) => from_net(error),
      Err(_) => self.expired(),
    };
    // The status alone decides on a repeat, also when its body breaks or hangs.
    if !retried || matches!(error, Error::Canceled { .. }) {
      return Failure::Stop(error);
    }
    // The clock is read after the body, so a slow body does not stretch the pause.
    let now = (self.clock)();
    let pause = after.and_then(|text| retry_after(&text, now));
    Failure::Pause(error, pause.unwrap_or(Duration::ZERO))
  }

  fn expired(&self) -> Error {
    Error::Timeout { what: "vault request", limit: self.timeout }
  }
}

// jscpd:ignore-start
#[allow(dead_code, reason = "used by the tests only")]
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
}

fn from_net(error: net::Error) -> Error {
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
    retry::Error::Invalid(message) => Error::Invalid(format!("backoff: {message}")),
  }
}
// jscpd:ignore-end

/// Retries `error`; a cancellation never repeats.
fn failure(error: Error) -> Failure<Error> {
  if matches!(error, Error::Canceled { .. }) {
    Failure::Stop(error)
  } else {
    Failure::Retry(error)
  }
}

const ADDRESS_RULE: &str =
  "vault address must be an http(s) URL with a host and without user, query and fragment";

// jscpd:ignore-start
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
// jscpd:ignore-end

/// Parses the address: `http` or `https` with a host, without user, password, query and
/// fragment.
fn base_url(raw: &str) -> Result<Url> {
  Some(raw)
    .filter(|raw| has_authority(raw) && !raw.contains(['\t', '\n', '\r']))
    .and_then(|raw| Url::parse(raw).ok())
    .filter(|url| {
      url.has_host()
        && url.query().is_none()
        && url.fragment().is_none()
        && url.username().is_empty()
        && url.password().is_none()
    })
    // The address is not quoted: it may carry a password.
    .ok_or_else(|| Error::Invalid(ADDRESS_RULE.to_owned()))
}

/// Takes the value of the key from `data.data` of the answer.
fn value(json: &Value, secret: &SecretRef) -> Result<String> {
  let name = secret.secret();
  let key = secret.key.clone();
  let Some(data) = json.pointer("/data/data").and_then(Value::as_object) else {
    return Err(Error::NoData { secret: name });
  };
  match data.get(&secret.key) {
    None => Err(Error::MissingKey { secret: name, key }),
    Some(Value::String(text)) if text.is_empty() => {
      Err(Error::EmptyValue { secret: name, key })
    }
    Some(Value::String(text)) => Ok(text.clone()),
    Some(_) => Err(Error::NotString { secret: name, key }),
  }
}

// jscpd:ignore-start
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
// jscpd:ignore-end

/// Parses `Retry-After`: ASCII digits as seconds, a number too big for `u64` being
/// [`Duration::MAX`], or an HTTP date, a past one giving no pause.
fn retry_after(text: &str, now: SystemTime) -> Option<Duration> {
  if !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit()) {
    return Some(text.parse().map_or(Duration::MAX, Duration::from_secs));
  }
  httpdate::parse_http_date(text)
    .ok()
    .map(|date| date.duration_since(now).unwrap_or(Duration::ZERO))
}
