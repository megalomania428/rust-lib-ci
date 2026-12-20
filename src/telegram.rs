//! One Telegram Rich Markdown post with optional documents, without a `getMe` call.
//!
//! [`Client::send`] appends document links to the text and reopens the files on each
//! attempt. The caller enforces Telegram's file, media, and text limits and decides
//! whether a permanent rejection calls for different text. A lost or invalid response
//! does not mean the post was not delivered.

// cspell:ignore reqwest thiserror unsent
use std::error::Error as _;
use std::io;
use std::path::PathBuf;
use std::time::Duration;

use reqwest::{Method, Url};
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::retry::{Backoff, Failure, Retry};
use crate::{Output, net, retry};

mod multipart;

const SERVER: &str = "https://api.telegram.org";
const RESPONSE_LIMIT: usize = 1024 * 1024;
const DESCRIPTION_LIMIT: usize = 8192;

/// Errors of a Telegram post. The bot token is redacted before logging or returning
/// remote diagnostics, including nested causes.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
  /// Cancellation before completion.
  #[error("Telegram post canceled")]
  Canceled {
    /// Failure of the last finished attempt, if any.
    #[source]
    last: Option<Box<Error>>,
  },
  /// Invalid settings or post.
  #[error("invalid Telegram post: {0}")]
  Invalid(String),
  /// The API rejected the post, redirected it, or returned a failure status.
  #[error("Telegram API {code}: {description}")]
  Api {
    /// Bot API code, falling back to HTTP status or 500.
    code: u64,
    /// Redacted description or response text, at most 8 KiB.
    description: String,
  },
  /// Waiting for headers or reading the response took too long.
  #[error("Telegram {what} exceeded {limit:?}")]
  Timeout {
    /// Operation that timed out.
    what: &'static str,
    /// Time allowed.
    limit: Duration,
  },
  /// The response body was silent for this long.
  #[error("Telegram response stalled for {0:?}")]
  Stalled(Duration),
  /// Sanitized transport failure. The original URL contains credentials.
  #[error("Telegram request: {0}")]
  Http(#[source] io::Error),
  /// Opening or inspecting a document failed.
  #[error("Telegram document: {0}")]
  Io(#[source] io::Error),
  /// Unusable response: invalid JSON, wrong shape, or more than 1 MiB.
  #[error("Telegram response: {0}")]
  Json(&'static str),
}

/// Result of a Telegram operation.
pub type Result<T> = std::result::Result<T, Error>;
type Outcome = std::result::Result<(), Failure<Error>>;

/// A reusable post. Repeating an option replaces its previous value.
pub struct RichPost {
  chat: String,
  markdown: String,
  documents: Vec<PathBuf>,
  silent: bool,
}

impl RichPost {
  /// Sets the chat ID or channel name and the Rich Markdown text.
  #[must_use]
  pub fn new(chat: impl Into<String>, markdown: impl Into<String>) -> Self {
    Self {
      chat: chat.into(),
      markdown: markdown.into(),
      documents: vec![],
      silent: false,
    }
  }

  /// Replaces the ordered list of regular files. Keep them stable during each upload.
  /// Base names must be UTF-8 without control characters. Links use the base names;
  /// uploaded names have a `docN-` prefix so equal names remain distinct.
  #[must_use]
  pub fn documents(
    mut self,
    paths: impl IntoIterator<Item = impl Into<PathBuf>>,
  ) -> Self {
    self.documents = paths.into_iter().map(Into::into).collect();
    self
  }

  /// Disables notification sounds when `true` (default: `false`).
  #[must_use]
  pub fn silent(mut self, silent: bool) -> Self {
    self.silent = silent;
    self
  }
}

/// Bot API client. Options replace previous settings and are checked at send time.
pub struct Client {
  token: String,
  server: String,
  retry: Retry,
  timeouts: net::Timeouts,
  proxy: net::Proxy,
  #[cfg(test)]
  first_chunk: std::sync::Mutex<Option<net::tests::Release>>,
}

impl Client {
  /// Sets the bot token. No request is made until [`Self::send`].
  #[must_use]
  pub fn new(token: impl Into<String>) -> Self {
    Self {
      token: token.into().trim().to_owned(),
      server: SERVER.to_owned(),
      retry: Retry::new("Telegram rich post"),
      timeouts: net::Timeouts::default(),
      proxy: net::Proxy::System,
      #[cfg(test)]
      first_chunk: std::sync::Mutex::default(),
    }
  }

  /// Sets the trusted HTTP(S) base URL, optionally with a path prefix. Defaults to
  /// `https://api.telegram.org`. The server receives the token in the request path.
  #[must_use]
  pub fn server_url(mut self, url: impl Into<String>) -> Self {
    self.server = url.into();
    self
  }

  /// Replaces the default retry schedule and budget.
  #[must_use]
  pub fn backoff(mut self, backoff: Backoff) -> Self {
    self.retry = self.retry.backoff(backoff);
    self
  }

  /// Sends retry diagnostics here instead of inherited standard error.
  #[must_use]
  pub fn stderr(mut self, stderr: Output) -> Self {
    self.retry = self.retry.stderr(stderr);
    self
  }

  #[cfg(test)]
  pub(crate) fn proxy(mut self, proxy: net::Proxy) -> Self {
    self.proxy = proxy;
    self
  }

  #[cfg(test)]
  pub(crate) fn timeouts(mut self, timeouts: net::Timeouts) -> Self {
    self.timeouts = timeouts;
    self
  }

  /// Sends one post. Only initial connection failures and unambiguous rate limits
  /// retry. `retry_after` adds to the backoff and counts toward its budget. Redirects
  /// are not followed. The chat and token are trimmed, but the Markdown is not.
  ///
  /// # Errors
  ///
  /// Returns an [`Error`] on invalid input, cancellation, document or transport
  /// failure, API rejection, or an invalid response. Success requires a 2xx response
  /// with `ok: true` and a `result` object.
  pub async fn send(&self, cancel: &CancellationToken, post: &RichPost) -> Result<()> {
    let url = self.endpoint()?;
    if post.chat.trim().is_empty() || post.markdown.trim().is_empty() {
      return Err(Error::Invalid("empty chat or Markdown".into()));
    }
    let http = net::api_client_with(&self.timeouts, self.proxy)
      .map_err(|error| self.transport(&error))?;
    self.retry.run(cancel, || self.attempt(&http, &url, post)).await.map_err(|error| {
      match error {
        retry::Error::Failed(error) => error,
        retry::Error::Invalid(reason) => Error::Invalid(reason.into()),
        retry::Error::Canceled { last } => Error::Canceled { last: last.map(Box::new) },
      }
    })
  }

  fn endpoint(&self) -> Result<Url> {
    if self.token.is_empty()
      || !self.token.bytes().all(|b| b.is_ascii_alphanumeric() || b":_-".contains(&b))
    {
      return Err(Error::Invalid("invalid bot token".into()));
    }
    let invalid = Error::Invalid("invalid server URL".into());
    let base = self.server.trim_end_matches('/');
    let authority = base
      .split_once(':')
      .and_then(|(_, rest)| rest.strip_prefix("//"))
      .map_or("", |rest| {
        rest.split('/').next().expect("split always yields a first item")
      });
    if authority.is_empty()
      || authority.contains('@')
      || base.contains(['\\', '?', '#'])
      || base.chars().any(|c| c.is_control() || c.is_whitespace())
    {
      return Err(invalid);
    }
    let mut url =
      Url::parse(base).map_err(|_| Error::Invalid("invalid server URL".into()))?;
    if !matches!(url.scheme(), "http" | "https") || !url.has_host() {
      return Err(invalid);
    }
    url
      .path_segments_mut()
      .expect("HTTP URLs have paths")
      .pop_if_empty()
      .push(&format!("bot{}", self.token))
      .push("sendRichMessage");
    Ok(url)
  }

  fn transport(&self, error: &net::Error) -> Error {
    match *error {
      net::Error::Timeout { what, limit } => Error::Timeout { what, limit },
      net::Error::Stalled(limit) => Error::Stalled(limit),
      _ => self.sanitized(error, error.source()),
    }
  }

  fn sanitized(
    &self,
    error: &net::Error,
    source: Option<&(dyn std::error::Error + 'static)>,
  ) -> Error {
    // Linux never returns -1 as an errno. Its unnamed kind is also used for DNS.
    let unknown = io::Error::from_raw_os_error(-1).kind();
    let kind = std::iter::successors(source, |&e| e.source())
      .filter_map(|e| e.downcast_ref::<io::Error>())
      .map(io::Error::kind)
      .find(|&k| k != io::ErrorKind::Other && k != unknown)
      .unwrap_or_else(|| transport_kind(error));
    Error::Http(io::Error::new(kind, self.redact(&error.to_string())))
  }

  fn redact(&self, text: &str) -> String {
    let safe = text.replace(&self.token, "[REDACTED]");
    if !safe.contains(['%', '\\']) {
      return safe;
    }
    // Proxies can nest a URL in another URL or a JSON string. Reduce escapes as
    // their last digit arrives so repeated layers cost linear time, not one scan each.
    let mut stack = Vec::with_capacity(safe.len());
    for mut byte in safe.bytes() {
      loop {
        let (width, high) = match stack.as_slice() {
          [.., b'%', high] => (2, *high),
          [.., b'\\', b'u', b'0', b'0', high] => (5, *high),
          _ => break,
        };
        let (Some(a), Some(b)) =
          (char::from(high).to_digit(16), char::from(byte).to_digit(16))
        else {
          break;
        };
        let decoded = u8::try_from(a * 16 + b).expect("two hex digits fit one byte");
        if !decoded.is_ascii_graphic() {
          break;
        }
        stack.truncate(stack.len() - width);
        byte = decoded;
      }
      if byte != b'\\' || stack.last() != Some(&b'\\') {
        stack.push(byte);
      }
    }
    let normalized = String::from_utf8(stack).expect("only ASCII escapes changed");
    if normalized.contains(&self.token) {
      normalized.replace(&self.token, "[REDACTED]")
    } else {
      safe
    }
  }

  async fn attempt(&self, http: &net::ApiClient, url: &Url, post: &RichPost) -> Outcome {
    // Retry owns cancellation and the previous failure. Dropping this future interrupts
    // both I/O and file preparation without losing that failure to a nested cancel.
    let io = CancellationToken::new();
    let (headers, body) =
      multipart::prepare(self, post, 0).await.map_err(Failure::Stop)?;
    let request = net::Request { method: Method::POST, url: url.clone(), headers, body };
    let response =
      net::send_once(&io, http, request, &self.timeouts).await.map_err(|error| {
        let safe = self.transport(&error);
        if net::request_unsent(&error) {
          Failure::Retry(safe)
        } else {
          Failure::Stop(safe)
        }
      })?;
    let status = response.status().as_u16();
    if response.status().is_redirection() {
      return Err(Failure::Stop(Error::Api {
        code: u64::from(status),
        description: "redirect not followed".to_owned(),
      }));
    }
    let mut body = net::StallBody::new(response, &self.timeouts);
    let mut bytes = Vec::new();
    while let Some(chunk) =
      body.chunk(&io).await.map_err(|e| Failure::Stop(self.transport(&e)))?
    {
      if chunk.len() > RESPONSE_LIMIT - bytes.len() {
        return Err(Failure::Stop(Error::Json("response exceeds 1 MiB")));
      }
      bytes.extend_from_slice(&chunk);
      #[cfg(test)]
      drop(self.first_chunk.lock().unwrap().take());
    }
    self.decode(status, &bytes)
  }

  fn decode(&self, status: u16, bytes: &[u8]) -> Outcome {
    let mut input = bytes.to_vec();
    bound_numbers(&mut input);
    let parsed = serde_json::from_slice::<Value>(&input);
    let success = (200..300).contains(&status);
    if success && parsed.is_err() {
      return Err(Failure::Stop(Error::Json("invalid JSON")));
    }
    let malformed = match &parsed {
      Err(_) => has_api_fields(&input),
      Ok(Value::String(text)) => has_api_fields(text.as_bytes()),
      Ok(_) => false,
    };
    let value = parsed.unwrap_or(Value::Null);
    let ok = value.get("ok");
    if success && ok == Some(&Value::Bool(true)) {
      return if value["result"].is_object() {
        Ok(())
      } else {
        Err(Failure::Stop(Error::Json("expected a result object")))
      };
    }
    let api = value.get("error_code");
    let code = if status >= 500 {
      u64::from(status)
    } else {
      api.and_then(Value::as_u64).filter(|&n| n != 0).unwrap_or(u64::from(status))
    };
    let code = if code < 400 { 500 } else { code };
    let mut description = match value["description"].as_str() {
      Some(text) if !text.is_empty() => self.redact(text),
      _ => self.redact(String::from_utf8_lossy(bytes).trim()),
    };
    description.truncate(description.floor_char_boundary(DESCRIPTION_LIMIT));
    let error = Error::Api { code, description };
    let refusal = ok == Some(&Value::Bool(false));
    let limited = api.is_some_and(|n| n.as_u64() == Some(429));
    if ((status == 429 && (refusal || ok.is_none()) && (limited || api.is_none()))
      || (success && refusal && limited))
      && !malformed
      && !value.is_array()
      && value["result"].is_null()
      && !duplicate_fields(&input)
    {
      return Err(Failure::Pause(error, pause(&value["parameters"]["retry_after"])));
    }
    Err(Failure::Stop(error))
  }
}

// A gateway may drop the opening brace or embed unrelated objects in HTML.
// Look for API keys even when the entire reply cannot be parsed as JSON.
fn has_api_fields(input: &[u8]) -> bool {
  // Proxies also quote the response in script strings. Collapse layers of
  // escaping before checking the key and the shape of the corresponding value.
  // HTML diagnostics and script literals can quote the same keys differently.
  // Only normalize the copy used to detect conflicts, never the displayed error.
  let mut text = String::from_utf8_lossy(input).replace("&amp;", "&");
  for quote in [
    "'", "&quot;", "&QUOT;", "&apos;", "&#34;", "&#39;", "&#x22;", "&#x27;", "&#X22;",
    "&#X27;", r"\u0022", r"\u0027", r"\x22", r"\x27",
  ] {
    if text.contains(quote) {
      text = text.replace(quote, "\"");
    }
  }
  let mut flat = Vec::with_capacity(text.len());
  for byte in text.bytes() {
    if byte == b'"' && flat.last() == Some(&b'\\') {
      flat.pop();
    }
    if byte != b'\\' || flat.last() != Some(&b'\\') {
      flat.push(byte);
    }
  }
  let mut start = None;
  for (i, &byte) in flat.iter().enumerate() {
    if byte == b'"' {
      if let Some(from) = start
        && let Some(rest) = flat[i + 1..].trim_ascii_start().strip_prefix(b":")
      {
        let value = rest.trim_ascii_start();
        let key = serde_json::from_slice::<String>(&flat[from..=i]);
        // Unlike a Message object, a scalar result in a proxy page is not
        // evidence of delivery. A complete Bot API reply is handled by decode.
        let conflict = match key.as_deref() {
          Ok("result") => value.starts_with(b"{") || value.is_empty(),
          Ok("ok") => !value.starts_with(b"false"),
          Ok("error_code") => true,
          _ => false,
        };
        if conflict {
          return true;
        }
      }
      start = Some(i);
    }
  }
  false
}

// Value keeps only the last occurrence. Check the original top-level object before
// letting a possibly conflicting reply trigger a second POST.
fn duplicate_fields(input: &[u8]) -> bool {
  let mut keys = std::collections::BTreeSet::new();
  let mut depth = 0_usize;
  let mut start = None;
  let mut escaped = false;
  for (i, &byte) in input.iter().enumerate() {
    if let Some(from) = start {
      if !escaped && byte == b'"' {
        if depth == 1 && input[i + 1..].trim_ascii_start().starts_with(b":") {
          let key = serde_json::from_slice::<String>(&input[from..=i]);
          if !keys.insert(key.unwrap_or_default()) {
            return true;
          }
        }
        start = None;
      }
      escaped = !escaped && byte == b'\\';
    } else {
      match byte {
        b'"' => start = Some(i),
        b'{' | b'[' => depth += 1,
        b'}' | b']' => depth = depth.saturating_sub(1),
        _ => {}
      }
    }
  }
  false
}

fn transport_kind(error: &net::Error) -> io::ErrorKind {
  match error {
    net::Error::Invalid(_) => io::ErrorKind::InvalidInput,
    net::Error::Http(e) | net::Error::Sent(e) | net::Error::Redirected(e) => {
      use io::ErrorKind as Kind;
      [
        (e.is_timeout(), Kind::TimedOut),
        (e.is_connect(), Kind::NotConnected),
        (e.is_builder(), Kind::InvalidInput),
        (e.is_body() || e.is_decode(), Kind::InvalidData),
        (e.is_request(), Kind::ConnectionAborted),
      ]
      .into_iter()
      .find_map(|(matches, kind)| matches.then_some(kind))
      .unwrap_or(Kind::Other)
    }
    _ => io::ErrorKind::Other,
  }
}

// serde_json otherwise rounds oversized integers into the same f64 as fractions.
// Only integer fields matter here; keep strings and the JSON grammar intact.
fn bound_numbers(mut input: &mut [u8]) {
  const MAX: &[u8] = b"18446744073709551615";
  let mut quoted = false;
  while let Some((first, rest)) = input.split_first_mut() {
    let byte = *first;
    if quoted && byte == b'\\' && !rest.is_empty() {
      input = &mut rest[1..];
    } else if !quoted && (byte.is_ascii_digit() || byte == b'-') {
      let count =
        rest.iter().take_while(|&&b| b.is_ascii_digit() || b".eE+-".contains(&b)).count();
      let (digits, tail) = rest.split_at_mut(count);
      if byte == b'-' || !digits.iter().all(u8::is_ascii_digit) {
        // Negative and non-integer values must parse without overflowing f64. Keep
        // punctuation and two digits per run so invalid leading zeros stay invalid.
        let mut run = usize::from(byte != b'-');
        let mut end = 0;
        for i in 0..digits.len() {
          run = if digits[i].is_ascii_digit() { run + 1 } else { 0 };
          if run <= 2 {
            digits[end] = digits[i];
            end += 1;
          }
        }
        digits[end..].fill(b' ');
      } else if byte != b'0'
        && count >= MAX.len() - 1
        && (count >= MAX.len() || byte > MAX[0] || (byte == MAX[0] && *digits > MAX[1..]))
      {
        *first = MAX[0];
        digits[..MAX.len() - 1].copy_from_slice(&MAX[1..]);
        digits[MAX.len() - 1..].fill(b' ');
      }
      input = tail;
    } else {
      quoted ^= byte == b'"';
      input = rest;
    }
  }
}

fn pause(seconds: &Value) -> Duration {
  match seconds.as_u64() {
    Some(u64::MAX) => Duration::MAX,
    Some(n) => Duration::from_secs(n),
    None => Duration::ZERO,
  }
}

#[cfg(test)]
mod tests;
