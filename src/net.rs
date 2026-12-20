//! HTTP clients with write and read timeouts.
//!
//! [`http_client`] builds a `reqwest` client with a connect timeout, over HTTP/1 only and
//! without a pool of idle connections, so every request, a repeated one too, opens its
//! own connection. `request_unsent` tells whether a failed request never reached the
//! server and is safe to repeat.
//!
//! `send` follows redirects itself. The response header timeout runs for each request of
//! the chain separately, with no overall limit: it starts when the connection has taken
//! the last byte of that request's body, and without a body, or with an empty one of
//! known length, it is `connect + response_header` from the start of that request.
//!
//! Two rules strip headers. A redirect to another origin drops `Authorization`,
//! `Proxy-Authorization` and `Cookie`; every other header goes along, so a caller keeps
//! secrets of other kinds out of requests that may be redirected. A 301, 302 or 303 that
//! turns the method into `GET` also drops `Content-Type`, `Content-Length`,
//! `Content-Encoding` and `Transfer-Encoding`, whatever the origin, because the body is
//! gone. A request without a body goes with `Content-Length: 0` for `POST`, `PUT` and
//! `PATCH` and without that header for other methods, even if the caller passed one.
//!
//! A timer that expired before its task was polled wins over data that is ready: a
//! busy runtime may poll late, and the first cause counts, not the order of polling.
//! `send` returns the response without a watchdog: `StallBody` guards the response body
//! against silence and against exceeding its overall read time.

// cspell:ignore reqwest oneshot

use std::error::Error as _;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use futures_util::stream::{self, BoxStream, Stream, StreamExt};
use reqwest::header::{self, HeaderMap};
use reqwest::{Method, StatusCode, Url};
use tokio::sync::oneshot;
use tokio::time::{Instant, Sleep, sleep};
use tokio_util::sync::CancellationToken;

/// Errors of the HTTP helpers.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
  /// The token was canceled.
  #[error("canceled")]
  Canceled,
  /// A setting has an unusable value.
  #[error("invalid HTTP settings: {0}")]
  Invalid(&'static str),
  /// A `reqwest` failure of the first request before the connection took any byte of
  /// its body, or of reading a response body; a connect failure of the request itself
  /// here means the server never got it. The text ends with the root cause.
  #[error("HTTP request failed: {0}{cause}", cause = cause(.0))]
  Http(#[source] reqwest::Error),
  /// A `reqwest` failure of the first request after the connection started taking its
  /// body, so the server may have got the request. The text ends with the root cause.
  #[error("HTTP request failed after its body started: {0}{cause}", cause = cause(.0))]
  Sent(#[source] reqwest::Error),
  /// The request failed in `reqwest` after a redirect, so a server may have got it
  /// already. The text ends with the root cause.
  #[error("HTTP request failed after a redirect: {0}{cause}", cause = cause(.0))]
  Redirected(#[source] reqwest::Error),
  /// Redirects did not end within the limit.
  #[error("stopped after {0} redirects")]
  Redirects(usize),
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
}

/// Result of the HTTP helpers.
pub type Result<T> = std::result::Result<T, Error>;

/// Returns `: <root cause>` of a `reqwest` failure, or nothing when it has no source.
///
/// The text of such a failure names only the request ("error sending request"), while
/// the reason (refused connection, DNS, TLS) sits at the end of its chain of sources;
/// the retry log line prints just the error, so the text must carry the reason.
fn cause(err: &reqwest::Error) -> String {
  let mut text = String::new();
  let root = std::iter::successors(err.source(), |&source| source.source()).last();
  if let Some(root) = root {
    text.push_str(": ");
    text.push_str(&root.to_string());
  }
  text
}

/// Connect timeout of the HTTP clients of this crate.
#[allow(dead_code, reason = "used by the HTTP clients of tasks 060-110")]
pub(crate) const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(11);
/// Request write and response stall timeout of the HTTP clients of this crate.
#[allow(dead_code, reason = "used by the HTTP clients of tasks 060-110")]
pub(crate) const DEFAULT_STALL_TIMEOUT: Duration = Duration::from_secs(30);
/// Overall read time of a response body.
#[allow(dead_code, reason = "used by the HTTP clients of tasks 060-110")]
pub(crate) const DEFAULT_READ_TIMEOUT: Duration = Duration::from_secs(120);
/// Most redirects one request follows, as in Go and `reqwest`.
#[allow(dead_code, reason = "used by the HTTP clients of tasks 060-110")]
const MAX_REDIRECTS: usize = 10;

/// Builds a client with the connect timeout, over HTTP/1 only and without a pool of idle
/// connections.
///
/// The timeout covers name resolution, a proxy tunnel and the TCP and TLS handshakes.
/// Every request opens its own connection, so a retry never reuses a stuck one: an idle
/// connection is closed at once, and HTTP/2 would share a busy one between requests.
///
/// The client has no timeout for response headers: `reqwest` has no counterpart of Go's
/// `ResponseHeaderTimeout`, and `read_timeout` would cut the body as well. A caller sets
/// the overall limit through [`reqwest::RequestBuilder::timeout`].
///
/// # Errors
///
/// [`Error::Invalid`] for a zero timeout and [`Error::Http`] when the TLS backend fails
/// to start.
pub fn http_client(connect_timeout: Duration) -> Result<reqwest::Client> {
  http_client_with(connect_timeout, Proxy::System)
}

/// Where a client takes its proxy from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Proxy {
  /// The environment (`http_proxy`, `NO_PROXY` and alike), as `reqwest` reads it.
  System,
  /// None: tests that talk to local servers must not depend on the environment of the
  /// machine, and changing the variables from a multi-threaded test is unsound.
  #[allow(dead_code, reason = "built by the tests only")]
  Direct,
}

/// Like [`http_client`] with a choice of the proxy source.
pub(crate) fn http_client_with(
  connect_timeout: Duration,
  proxy: Proxy,
) -> Result<reqwest::Client> {
  if connect_timeout.is_zero() {
    return Err(Error::Invalid("zero connect timeout"));
  }
  builder(connect_timeout, proxy).build().map_err(Error::Http)
}

fn builder(connect_timeout: Duration, proxy: Proxy) -> reqwest::ClientBuilder {
  let builder = reqwest::Client::builder()
    .connect_timeout(connect_timeout)
    .pool_max_idle_per_host(0)
    .http1_only();
  match proxy {
    Proxy::System => builder,
    Proxy::Direct => builder.no_proxy(),
  }
}

/// Timeouts of the HTTP clients of this crate; tests shorten them.
#[allow(dead_code, reason = "used by the HTTP clients of tasks 060-110")]
#[derive(Clone, Copy, Debug)]
pub(crate) struct Timeouts {
  /// Connect timeout of the client.
  pub(crate) connect: Duration,
  /// Wait for the response headers of each request in a redirect chain, counted from the
  /// end of its body; without a body, or with an empty one of known length, this plus
  /// the connect timeout from the start of that request.
  pub(crate) response_header: Duration,
  /// Longest silence of the response body; a read polled after it expired fails even if
  /// a chunk is ready.
  pub(crate) response_stall: Duration,
  /// Overall read time of the response body, counted from its headers; the earlier of
  /// this and the silence limit gives the error when both expired before the poll.
  pub(crate) response_read: Duration,
  /// Longest time the kernel keeps sent request bytes unacknowledged.
  pub(crate) request_write: Duration,
}

impl Default for Timeouts {
  fn default() -> Self {
    Self {
      connect: DEFAULT_CONNECT_TIMEOUT,
      response_header: DEFAULT_CONNECT_TIMEOUT,
      response_stall: DEFAULT_STALL_TIMEOUT,
      response_read: DEFAULT_READ_TIMEOUT,
      request_write: DEFAULT_STALL_TIMEOUT,
    }
  }
}

#[allow(dead_code, reason = "used by the HTTP clients of tasks 060-110")]
impl Timeouts {
  fn check(&self) -> Result<()> {
    let all = [
      self.connect,
      self.response_header,
      self.response_stall,
      self.response_read,
      self.request_write,
    ];
    if all.iter().any(Duration::is_zero) {
      return Err(Error::Invalid("zero timeout"));
    }
    Ok(())
  }
}

/// Client for API requests sent with [`send`].
///
/// Only [`api_client`] builds it, so [`send`] never gets a client that follows redirects
/// by itself and hides a redirect from [`request_unsent`].
#[allow(dead_code, reason = "used by the HTTP clients of tasks 060-110")]
#[derive(Clone)]
pub(crate) struct ApiClient(reqwest::Client);

/// Builds the client for API requests sent with [`send`].
///
/// On top of [`http_client`] it drops a connection whose sent bytes stay unacknowledged
/// for `request_write`, and it does not follow redirects, because [`send`] does.
#[allow(dead_code, reason = "used by the HTTP clients of tasks 060-110")]
pub(crate) fn api_client(timeouts: &Timeouts) -> Result<ApiClient> {
  api_client_with(timeouts, Proxy::System)
}

/// Like [`api_client`] with a choice of the proxy source.
#[allow(dead_code, reason = "used by the HTTP clients of tasks 060-110")]
pub(crate) fn api_client_with(timeouts: &Timeouts, proxy: Proxy) -> Result<ApiClient> {
  timeouts.check()?;
  builder(timeouts.connect, proxy)
    .tcp_user_timeout(timeouts.request_write)
    .redirect(reqwest::redirect::Policy::none())
    .build()
    .map(ApiClient)
    .map_err(Error::Http)
}

/// Request for [`send`]; its body is kept apart so that `send` sees when it ends.
#[allow(dead_code, reason = "used by the HTTP clients of tasks 060-110")]
pub(crate) struct Request {
  pub(crate) method: Method,
  pub(crate) url: Url,
  pub(crate) headers: HeaderMap,
  pub(crate) body: Body,
}

/// Body of a [`Request`].
#[allow(dead_code, reason = "used by the HTTP clients of tasks 060-110")]
pub(crate) enum Body {
  /// No body. `POST`, `PUT` and `PATCH` go with `Content-Length: 0`, as in Go; other
  /// methods go without the header.
  Empty,
  /// A body in memory, sent with `Content-Length` and repeated on a redirect that keeps
  /// the method.
  ///
  /// It goes to the connection as one chunk, so the header timeout starts as soon as the
  /// connection has taken it, and the kernel and the HTTP library buffer part of it.
  /// Send large bodies as a [`Body::Stream`].
  Bytes(Bytes),
  /// A streamed body, sent with `Content-Length` when its length is known; it is sent
  /// once, so a redirect that would repeat the body comes back as is.
  ///
  /// `length` is a promise of the caller: the connection reads exactly that many bytes
  /// and neither reads nor checks the rest of the stream.
  Stream { stream: BoxStream<'static, io::Result<Bytes>>, length: Option<u64> },
}

/// Sends the request, follows up to ten redirects and returns the final response.
///
/// The response header timeout runs for each request of the redirect chain separately,
/// with no overall limit. It counts from the moment the connection took the last body
/// byte of that request, even if this task is polled later; a response that is ready
/// but was seen after the timeout expired is a [`Error::Timeout`], and cancellation is
/// checked first. Without a body, or with an empty one of known length, nothing marks
/// that moment, so the timeout is `connect + response_header` from the start of that
/// request.
///
/// A 301 or 302 turns `POST` into `GET`, a 303 turns every method but `HEAD` into `GET`,
/// both without the body. Any other redirect repeats the method and an in-memory body
/// ([`Body::Bytes`]).
///
/// A streamed body is sent once, so a redirect that must repeat the method and body
/// (307, 308, 301 or 302 for methods other than `POST`, and 303 for `HEAD`) returns the
/// 3xx response as is.
///
/// A redirect to another origin (scheme, host or port) drops `Authorization`,
/// `Proxy-Authorization` and `Cookie`; other headers are kept, so secrets in them reach
/// the new origin. Whatever the origin, a 301, 302 or 303 that turns the method into
/// `GET` also drops `Content-Type`, `Content-Length`, `Content-Encoding` and
/// `Transfer-Encoding`.
///
/// With [`Body::Empty`], `POST`, `PUT` and `PATCH` go with `Content-Length: 0` and other
/// methods without `Content-Length`, even if `headers` has one; this holds for every
/// request of the chain.
#[allow(dead_code, reason = "used by the HTTP clients of tasks 060-110")]
pub(crate) async fn send(
  token: &CancellationToken,
  client: &ApiClient,
  request: Request,
  timeouts: &Timeouts,
) -> Result<reqwest::Response> {
  let Request { mut method, mut url, mut headers, mut body } = request;
  for hop in 0..=MAX_REDIRECTS {
    let streamed = matches!(body, Body::Stream { .. });
    let response =
      match exchange(token, client, &method, &url, &headers, &mut body, timeouts).await {
        Ok(response) => response,
        Err(Error::Http(err) | Error::Sent(err)) if hop > 0 => {
          return Err(Error::Redirected(err));
        }
        Err(err) => return Err(err),
      };
    let Some(next) = redirect_target(&url, &response) else {
      return Ok(response);
    };
    let rewrite = match response.status() {
      StatusCode::MOVED_PERMANENTLY | StatusCode::FOUND => method == Method::POST,
      StatusCode::SEE_OTHER => method != Method::HEAD,
      _ => false,
    };
    if rewrite {
      method = Method::GET;
      body = Body::Empty;
      for name in [
        header::CONTENT_TYPE,
        header::CONTENT_LENGTH,
        header::CONTENT_ENCODING,
        header::TRANSFER_ENCODING,
      ] {
        headers.remove(name);
      }
    } else if streamed {
      // The first exchange consumed the stream, so it cannot be sent again.
      return Ok(response);
    }
    if next.origin() != url.origin() {
      for name in [header::AUTHORIZATION, header::PROXY_AUTHORIZATION, header::COOKIE] {
        headers.remove(name);
      }
    }
    url = next;
  }
  Err(Error::Redirects(MAX_REDIRECTS))
}

/// Returns the first response so a redirected GET cannot authorize another POST.
pub(crate) async fn send_once(
  token: &CancellationToken,
  client: &ApiClient,
  request: Request,
  timeouts: &Timeouts,
) -> Result<reqwest::Response> {
  let Request { method, url, headers, mut body } = request;
  exchange(token, client, &method, &url, &headers, &mut body, timeouts).await
}

/// Tells a failure of [`send`] that happened before the server got the request.
///
/// Only a connect failure of the first request counts, and only while the connection
/// took no byte of the body: after that, or after a redirect, a server may have the
/// request already. `reqwest` finds a connect error anywhere in the chain of sources,
/// also in one that a body stream returned for another request, so [`send`] marks every
/// failure after the body started as [`Error::Sent`].
#[allow(dead_code, reason = "used by the HTTP clients of tasks 060-110")]
pub(crate) fn request_unsent(err: &Error) -> bool {
  matches!(err, Error::Http(source) if source.is_connect())
}

/// Sends one request without following redirects.
#[allow(dead_code, reason = "used by the HTTP clients of tasks 060-110")]
async fn exchange(
  token: &CancellationToken,
  client: &ApiClient,
  method: &Method,
  url: &Url,
  headers: &HeaderMap,
  body: &mut Body,
  timeouts: &Timeouts,
) -> Result<reqwest::Response> {
  let mut request = reqwest::Request::new(method.clone(), url.clone());
  *request.headers_mut() = headers.clone();
  let touched = Arc::new(AtomicBool::new(false));
  let sent = match std::mem::replace(body, Body::Empty) {
    Body::Empty => {
      if matches!(*method, Method::POST | Method::PUT | Method::PATCH) {
        request.headers_mut().insert(header::CONTENT_LENGTH, 0_u64.into());
      } else {
        request.headers_mut().remove(header::CONTENT_LENGTH);
      }
      None
    }
    Body::Bytes(bytes) => {
      *body = Body::Bytes(bytes.clone());
      let length = u64::try_from(bytes.len()).ok();
      let stream = stream::once(async { Ok(bytes) }).boxed();
      attach(&mut request, stream, length, &touched)
    }
    Body::Stream { stream, length } => attach(&mut request, stream, length, &touched),
  };
  let limit = if sent.is_some() {
    timeouts.response_header
  } else {
    timeouts.connect.saturating_add(timeouts.response_header)
  };
  let deadline = async {
    let from = match sent {
      // The sender is dropped without a signal only when the body fails, and then the
      // request fails by itself.
      Some(sent) => sent.await.unwrap_or(Instant::now()),
      None => Instant::now(),
    };
    // The remaining time, not a fresh `limit`: a busy runtime polls this task long after
    // the connection took the last byte.
    sleep(limit.saturating_sub(from.elapsed())).await;
  };
  // The timer goes before the response: a task polled after the limit must not take a
  // response that is ready but came after it.
  tokio::select! {
    biased;
    () = token.cancelled() => Err(Error::Canceled),
    () = deadline => Err(Error::Timeout { what: "response headers", limit }),
    response = client.0.execute(request) => response.map_err(|err| {
      if touched.load(Ordering::SeqCst) { Error::Sent(err) } else { Error::Http(err) }
    }),
  }
}

/// Puts the body stream into the request and returns the signal of its end, or `None`
/// for an empty body with a known length. `touched` is set once the connection polls the
/// body.
#[allow(dead_code, reason = "used by the HTTP clients of tasks 060-110")]
fn attach(
  request: &mut reqwest::Request,
  stream: BoxStream<'static, io::Result<Bytes>>,
  length: Option<u64>,
  touched: &Arc<AtomicBool>,
) -> Option<oneshot::Receiver<Instant>> {
  if let Some(length) = length {
    request.headers_mut().insert(header::CONTENT_LENGTH, length.into());
  }
  // The connection never polls such a body, so nothing marks when the request is out;
  // it waits for the headers like a request without a body, connect time included.
  if length == Some(0) {
    *request.body_mut() = Some(reqwest::Body::from(Bytes::new()));
    return None;
  }
  let (signal, sent) = Signal::new(stream, length, Arc::clone(touched));
  *request.body_mut() = Some(reqwest::Body::wrap_stream(signal));
  Some(sent)
}

/// Returns where a redirect response points, if it is one with a usable `Location`.
#[allow(dead_code, reason = "used by the HTTP clients of tasks 060-110")]
fn redirect_target(url: &Url, response: &reqwest::Response) -> Option<Url> {
  if !matches!(
    response.status(),
    StatusCode::MOVED_PERMANENTLY
      | StatusCode::FOUND
      | StatusCode::SEE_OTHER
      | StatusCode::TEMPORARY_REDIRECT
      | StatusCode::PERMANENT_REDIRECT
  ) {
    return None;
  }
  response
    .headers()
    .get(header::LOCATION)
    .and_then(|location| location.to_str().ok())
    .and_then(|location| url.join(location).ok())
    .filter(|next| matches!(next.scheme(), "http" | "https"))
}

/// Request body stream that reports when its last byte is handed to the connection and
/// whether the connection polled it at all.
#[allow(dead_code, reason = "used by the HTTP clients of tasks 060-110")]
struct Signal {
  inner: BoxStream<'static, io::Result<Bytes>>,
  left: Option<u64>,
  done: Option<oneshot::Sender<Instant>>,
  touched: Arc<AtomicBool>,
}

#[allow(dead_code, reason = "used by the HTTP clients of tasks 060-110")]
impl Signal {
  fn new(
    inner: BoxStream<'static, io::Result<Bytes>>,
    length: Option<u64>,
    touched: Arc<AtomicBool>,
  ) -> (Self, oneshot::Receiver<Instant>) {
    let (done, sent) = oneshot::channel();
    (Self { inner, left: length, done: Some(done), touched }, sent)
  }

  fn finish(&mut self) {
    // A dropped receiver means the exchange is over and nobody waits any more; `map`
    // instead of `if let`, because no body reaches its end twice and an `else` region
    // would stay uncovered.
    let _ = self.done.take().map(|done| done.send(Instant::now()));
  }
}

impl Stream for Signal {
  type Item = io::Result<Bytes>;

  fn poll_next(
    mut self: Pin<&mut Self>,
    cx: &mut Context<'_>,
  ) -> Poll<Option<Self::Item>> {
    self.touched.store(true, Ordering::SeqCst);
    let item = ready!(self.inner.as_mut().poll_next(cx));
    match &item {
      Some(Ok(chunk)) => {
        let len = u64::try_from(chunk.len()).unwrap_or(u64::MAX);
        // With a known length the connection stops polling after the last byte, so the
        // end is the byte count, not the end of the stream.
        let finished = self.left.as_mut().is_some_and(|left| {
          *left = left.saturating_sub(len);
          *left == 0
        });
        if finished {
          self.finish();
        }
      }
      Some(Err(_)) => {}
      None => self.finish(),
    }
    Poll::Ready(item)
  }
}

/// What ended a wait of [`StallBody::chunk`].
enum Step {
  Canceled,
  Expired,
  Chunk(reqwest::Result<Option<Bytes>>),
}

/// Response body under a watchdog: silence longer than the stall timeout or reading
/// longer than the read timeout fails the read.
///
/// The read timeout counts from [`StallBody::new`] and also stops data that is ready;
/// silence counts only while a read waits, so a slow consumer never stalls a body that
/// has already arrived. A timer that expired before the read was polled wins over a
/// chunk that is ready; of two expired timers the earlier one gives the error (the read
/// timeout on a tie), and cancellation is checked first.
#[allow(dead_code, reason = "used by the HTTP clients of tasks 060-110")]
pub(crate) struct StallBody {
  response: reqwest::Response,
  stall: Duration,
  read: Duration,
  deadline: Pin<Box<Sleep>>,
}

#[allow(dead_code, reason = "used by the HTTP clients of tasks 060-110")]
impl StallBody {
  /// Wraps the body of `response`; call it right after the headers arrive.
  pub(crate) fn new(response: reqwest::Response, timeouts: &Timeouts) -> Self {
    Self {
      response,
      stall: timeouts.response_stall,
      read: timeouts.response_read,
      deadline: Box::pin(sleep(timeouts.response_read)),
    }
  }

  /// Returns the next chunk of the body or `None` at its end.
  pub(crate) async fn chunk(
    &mut self,
    token: &CancellationToken,
  ) -> Result<Option<Bytes>> {
    let (stall, read) = (self.stall, self.read);
    let expired = Error::Timeout { what: "response read", limit: read };
    // The timer fires only when the runtime gets control, and a busy consumer may call
    // this past the deadline with data ready.
    if Instant::now() >= self.deadline.deadline() {
      return Err(expired);
    }
    let silence = sleep(stall);
    tokio::pin!(silence);
    // A late poll finds both timers fired whatever fired first, so the cause is picked
    // by the deadlines afterwards, not by the order of the branches; the chunk goes
    // last so that a timer that expired before the poll beats a chunk that is ready.
    let step = tokio::select! {
      biased;
      () = token.cancelled() => Step::Canceled,
      () = self.deadline.as_mut() => Step::Expired,
      () = silence.as_mut() => Step::Expired,
      chunk = self.response.chunk() => Step::Chunk(chunk),
    };
    match step {
      Step::Canceled => Err(Error::Canceled),
      Step::Chunk(chunk) => chunk.map_err(Error::Http),
      Step::Expired if silence.deadline() < self.deadline.deadline() => {
        Err(Error::Stalled(stall))
      }
      Step::Expired => Err(expired),
    }
  }

  /// Reads the rest of the body.
  pub(crate) async fn bytes(mut self, token: &CancellationToken) -> Result<Bytes> {
    let mut body = BytesMut::new();
    while let Some(chunk) = self.chunk(token).await? {
      body.extend_from_slice(&chunk);
    }
    Ok(body.freeze())
  }
}

#[cfg(test)]
pub(crate) mod tests;
