//! Tests of the net module against local servers. Time is virtual only where a timer
//! decides the outcome, and the clock is held while the sockets are at work; tests that
//! wait for the sockets themselves run in real time.

// cspell:ignore reqwest hyper oneshot combinators Unsync unsync httpdate

use std::convert::Infallible;
use std::future::Future;
use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::os::fd::AsFd;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, UNIX_EPOCH};

use bytes::Bytes;
use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use futures_util::stream::{self, StreamExt};
use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Frame, Incoming};
use reqwest::header::{self, HeaderMap, HeaderValue};
use reqwest::{Method, StatusCode, Url};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::Notify;
use tokio::time::{Instant, sleep, timeout};
use tokio_util::sync::CancellationToken;

use super::{
  ApiClient, Body, Error, Proxy, Request, StallBody, Timeouts, api_client_with,
  http_client, http_client_with, request_unsent, retry_after, send,
};
use crate::exec::tests::PATIENCE;

/// Response type of the test servers.
pub(crate) type Reply = hyper::Response<UnsyncBoxBody<Bytes, Infallible>>;

/// Handler of the test servers.
pub(crate) type Handler =
  Arc<dyn Fn(hyper::Request<Incoming>) -> BoxFuture<'static, Reply> + Send + Sync>;

/// Local HTTP/1 server that counts accepted connections.
pub(crate) struct Server {
  base: Url,
  accepted: Arc<AtomicUsize>,
}

async fn bind_local() -> TcpListener {
  TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.expect("bind a local port")
}

fn http_url(addr: SocketAddr) -> Url {
  Url::parse(&format!("http://{addr}/")).expect("URL parses") // DevSkim: ignore DS137138
}

impl Server {
  /// Starts a server on the loopback address that answers every request with `handler`.
  pub(crate) async fn start(
    handler: impl Fn(hyper::Request<Incoming>) -> BoxFuture<'static, Reply>
    + Send
    + Sync
    + 'static,
  ) -> Self {
    let handler: Handler = Arc::new(handler);
    let listener = bind_local().await;
    let addr = listener.local_addr().expect("local address of the listener");
    let accepted = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&accepted);
    tokio::spawn(async move {
      loop {
        let (stream, _) = listener.accept().await.expect("accept a connection");
        counter.fetch_add(1, Ordering::SeqCst);
        let handler = Arc::clone(&handler);
        tokio::spawn(async move {
          let service = hyper::service::service_fn(move |request| {
            let reply = handler(request);
            async move { Ok::<_, Infallible>(reply.await) }
          });
          // Broken connections are what several tests are about.
          let _ = hyper::server::conn::http1::Builder::new()
            .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
            .await;
        });
      }
    });
    let base = http_url(addr);
    Self { base, accepted }
  }

  /// Returns the URL of `path` on this server.
  pub(crate) fn url(&self, path: &str) -> Url {
    self.base.join(path).expect("path joins the server URL")
  }

  /// Returns the number of accepted connections.
  pub(crate) fn accepted(&self) -> usize {
    self.accepted.load(Ordering::SeqCst)
  }
}

/// Reply with `status` and a text body.
pub(crate) fn text(status: u16, body: &str) -> Reply {
  hyper::Response::builder()
    .status(status)
    .body(BodyExt::boxed_unsync(Full::new(Bytes::from(body.to_owned()))))
    .expect("reply builds")
}

/// Reply with `status` whose body is `chunks`, each after a pause of `every`; `None`
/// chunks never end.
pub(crate) fn slow(status: u16, chunks: Option<usize>, every: Duration) -> Reply {
  let body = stream::unfold(0_usize, move |sent| async move {
    if chunks.is_some_and(|chunks| sent == chunks) {
      return None;
    }
    sleep(every).await;
    Some((Ok::<_, Infallible>(Frame::data(Bytes::from_static(b"x"))), sent + 1))
  });
  hyper::Response::builder()
    .status(status)
    .body(BodyExt::boxed_unsync(StreamBody::new(body)))
    .expect("reply builds")
}

/// Reply with a redirect to `location`, or without `Location` for `None`.
fn redirect(status: u16, location: Option<&str>) -> Reply {
  let mut reply = text(status, "");
  if let Some(location) = location {
    let value = HeaderValue::from_str(location).expect("location is a header value");
    reply.headers_mut().insert(header::LOCATION, value);
  }
  reply
}

/// Reply that describes the request: method, `Content-Length`, `Content-Type`, body
/// size, `Authorization`, `Proxy-Authorization` and `Cookie`, `-` for a missing header.
async fn echo(request: hyper::Request<Incoming>) -> Reply {
  let field = |name: header::HeaderName| {
    request.headers().get(name).map_or_else(
      || "-".to_owned(),
      |value| value.to_str().expect("ASCII header").to_owned(),
    )
  };
  let head = [
    request.method().to_string(),
    field(header::CONTENT_LENGTH),
    field(header::CONTENT_TYPE),
  ];
  let tail = [
    field(header::AUTHORIZATION),
    field(header::PROXY_AUTHORIZATION),
    field(header::COOKIE),
  ];
  let body =
    request.into_body().collect().await.expect("request body arrives").to_bytes();
  text(200, &format!("{} {} {}", head.join(" "), body.len(), tail.join(" ")))
}

/// Timeouts far from every pause of the tests unless a test shortens one.
fn timeouts() -> Timeouts {
  Timeouts {
    connect: Duration::from_secs(5),
    response_header: Duration::from_secs(7),
    response_stall: Duration::from_secs(3),
    response_read: Duration::from_secs(60),
    request_write: Duration::from_secs(30),
  }
}

fn request(method: Method, url: Url, body: Body) -> Request {
  Request { method, url, headers: HeaderMap::new(), body }
}

/// Body stream of `chunks` chunks of `size` bytes, each after a pause of `every`.
fn chunks(chunks: usize, size: usize, every: Duration) -> Body {
  let stream = stream::iter(0..chunks)
    .then(move |_| async move {
      sleep(every).await;
      Ok::<_, io::Error>(Bytes::from(vec![b'x'; size]))
    })
    .boxed();
  Body::Stream { stream, length: None }
}

/// Stream body of `count` chunks of `size` bytes that announces its length.
fn known(count: usize, size: usize) -> Body {
  let Body::Stream { stream, .. } = chunks(count, size, Duration::ZERO) else {
    unreachable!("chunks gives a stream");
  };
  Body::Stream { stream, length: Some(u64::try_from(count * size).expect("small")) }
}

/// Gate for [`Late`]: while it is closed the wrapped future is not polled.
#[derive(Default)]
struct Gate {
  closed: AtomicBool,
  waker: Mutex<Option<Waker>>,
}

impl Gate {
  fn close(&self) {
    self.closed.store(true, Ordering::SeqCst);
  }

  fn open(&self) {
    self.closed.store(false, Ordering::SeqCst);
    if let Some(waker) = self.waker.lock().expect("gate lock").take() {
      waker.wake();
    }
  }
}

/// Future that is polled late on purpose: once `gate` is closed it stays pending, and its
/// task is not polled again until the gate opens, as if the runtime were busy. With
/// `close_after_first_poll` the first poll closes the gate itself.
struct Late<F> {
  inner: Pin<Box<F>>,
  gate: Arc<Gate>,
  close_after_first_poll: bool,
}

impl<F: Future> Future for Late<F> {
  type Output = F::Output;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
    if self.gate.closed.load(Ordering::SeqCst) {
      *self.gate.waker.lock().expect("gate lock") = Some(cx.waker().clone());
      if self.gate.closed.load(Ordering::SeqCst) {
        return Poll::Pending;
      }
    }
    let polled = self.inner.as_mut().poll(cx);
    if self.close_after_first_poll {
      self.close_after_first_poll = false;
      self.gate.close();
    }
    polled
  }
}

/// Event that ends a [`hold_clock`].
pub(crate) type Release = mpsc::Sender<()>;

/// Holds the paused clock until the returned [`Release`] fires or is dropped.
///
/// While a blocking task runs, tokio does not advance paused time even if the runtime
/// idles, so a timer cannot overtake sockets at work; once it ends, the clock jumps
/// to the next timer.
///
/// A guard of 30 s of real time ends a hold whose release never comes, so a lost
/// release slows the test instead of hanging it.
pub(crate) fn hold_clock() -> Release {
  let (release, held) = mpsc::channel();
  tokio::task::spawn_blocking(move || {
    let _ = held.recv_timeout(Duration::from_secs(30));
  });
  release
}

/// URL of a local port that refuses connections, with the socket that holds the port.
///
/// A socket that is bound but does not listen refuses connections, and while the test
/// keeps it nobody else is given the port, unlike a port freed by closing a listener.
pub(crate) fn refused_url() -> (Url, TcpSocket) {
  let socket = TcpSocket::new_v4().expect("socket is created");
  socket.bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).expect("bind a local port");
  let addr = socket.local_addr().expect("local address of the socket");
  (http_url(addr), socket)
}

/// URL that redirect tests pass where no test request ever reaches it.
fn unused_url() -> Url {
  http_url(SocketAddr::from((Ipv4Addr::LOCALHOST, 9)))
}

/// Client without a proxy, so the tests do not depend on `http_proxy` and alike.
fn direct_client() -> ApiClient {
  api_client_with(&timeouts(), Proxy::Direct).expect("client builds")
}

/// `reqwest` failure of a connection to `url`.
async fn connect_error(url: Url) -> reqwest::Error {
  let client =
    http_client_with(Duration::from_secs(5), Proxy::Direct).expect("client builds");
  client.get(url).send().await.expect_err("the connection is refused")
}

/// Sends a GET for `url` and returns the response once its headers arrive; the clock is
/// held meanwhile, so only the timers of the body run in virtual time.
async fn held_get(
  client: &ApiClient,
  token: &CancellationToken,
  url: Url,
) -> reqwest::Response {
  let release = hold_clock();
  let get = request(Method::GET, url, Body::Empty);
  let response = send(token, client, get, &timeouts()).await.expect("headers arrive");
  drop(release);
  response
}

/// Server that sends `release` on every request and never answers it.
async fn silent_server(release: Release) -> Server {
  Server::start(move |_| {
    let _ = release.send(());
    futures_util::future::pending().boxed()
  })
  .await
}

async fn send_ok(client: &ApiClient, request: Request) -> (StatusCode, String) {
  let token = CancellationToken::new();
  let response =
    send(&token, client, request, &timeouts()).await.expect("request succeeds");
  let status = response.status();
  let body =
    StallBody::new(response, &timeouts()).bytes(&token).await.expect("body arrives");
  (status, String::from_utf8(body.to_vec()).expect("UTF-8 body"))
}

#[test]
fn timeouts_default_to_go_values() {
  let defaults = Timeouts::default();
  assert_eq!(defaults.connect, Duration::from_secs(11));
  assert_eq!(defaults.response_header, Duration::from_secs(11));
  assert_eq!(defaults.response_stall, Duration::from_secs(30));
  assert_eq!(defaults.response_read, Duration::from_secs(120));
  assert_eq!(defaults.request_write, Duration::from_secs(30));
}

#[test]
fn clients_reject_zero_timeouts() {
  assert!(matches!(
    http_client(Duration::ZERO),
    Err(Error::Invalid("zero connect timeout"))
  ));
  let zero = Timeouts { response_read: Duration::ZERO, ..timeouts() };
  assert!(matches!(
    api_client_with(&zero, Proxy::System),
    Err(Error::Invalid("zero timeout"))
  ));
}

#[test]
fn clients_build_with_the_system_proxy() {
  http_client(Duration::from_secs(5)).expect("client builds");
  api_client_with(&timeouts(), Proxy::System).expect("client builds");
}

#[test]
fn retry_after_takes_seconds_or_a_date() {
  let now = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
  let later = httpdate::fmt_http_date(now + Duration::from_secs(90));
  let earlier = httpdate::fmt_http_date(now - Duration::from_secs(90));
  assert_eq!(retry_after("12", now), Some(Duration::from_secs(12)));
  assert_eq!(retry_after("99999999999999999999999", now), Some(Duration::MAX));
  assert_eq!(retry_after(&later, now), Some(Duration::from_secs(90)));
  assert_eq!(retry_after(&earlier, now), Some(Duration::ZERO));
  assert_eq!(retry_after("", now), None);
  assert_eq!(retry_after("-5", now), None);
}

#[test]
fn errors_display_their_cause() {
  let timeout =
    Error::Timeout { what: "response headers", limit: Duration::from_secs(7) };
  assert_eq!(timeout.to_string(), "response headers exceeded 7s");
  assert_eq!(
    Error::Stalled(Duration::from_secs(3)).to_string(),
    "response stalled for 3s"
  );
  assert_eq!(Error::Redirects(10).to_string(), "stopped after 10 redirects");
  assert_eq!(Error::Canceled.to_string(), "canceled");
}

// Canary of the tokio behavior that `hold_clock` relies on: it must fail first when an
// update of tokio changes it.
#[tokio::test(start_paused = true)]
async fn hold_clock_stops_virtual_time_until_released() {
  let start = Instant::now();
  let release = hold_clock();
  let timer = sleep(Duration::from_secs(5));
  tokio::pin!(timer);
  // A real wait on another thread leaves the runtime idle with only the timer pending.
  let (wake, woken) = tokio::sync::oneshot::channel();
  std::thread::spawn(move || {
    std::thread::sleep(Duration::from_millis(50));
    let _ = wake.send(());
  });
  tokio::select! {
    biased;
    () = &mut timer => panic!("the clock moved while it was held"),
    _ = woken => {}
  }
  assert_eq!(start.elapsed(), Duration::ZERO);
  release.send(()).expect("the hold is waiting");
  timer.await;
  assert_eq!(start.elapsed(), Duration::from_secs(5));
}

#[tokio::test]
async fn errors_name_the_root_cause_once() {
  let client = direct_client();
  let (refused, _held) = refused_url();
  let get = request(Method::GET, refused.clone(), Body::Empty);
  let err = send(&CancellationToken::new(), &client, get, &timeouts())
    .await
    .expect_err("a refused connection fails");
  let text = err.to_string();
  assert!(text.starts_with("HTTP request failed: error sending request"), "{text}");
  assert!(text.ends_with(": Connection refused (os error 111)"), "{text}");
  assert_eq!(text.matches("Connection refused").count(), 1, "{text}");
  let server = redirect_server(refused).await;
  let away = request(Method::GET, server.url("/away"), Body::Empty);
  let err = send(&CancellationToken::new(), &client, away, &timeouts())
    .await
    .expect_err("the redirect target refuses");
  let text = err.to_string();
  assert!(text.starts_with("HTTP request failed after a redirect: "), "{text}");
  assert!(text.ends_with(": Connection refused (os error 111)"), "{text}");
  let body = Body::Bytes(Bytes::from_static(b"payload"));
  let closed = request(Method::POST, closing_server().await, body);
  let err = send(&CancellationToken::new(), &client, closed, &timeouts())
    .await
    .expect_err("a closed connection fails");
  let text = err.to_string();
  assert!(text.starts_with("HTTP request failed after its body started: "), "{text}");
}

#[tokio::test]
async fn errors_without_a_source_end_with_their_own_text() {
  let server = Server::start(|_| async { text(500, "") }.boxed()).await;
  let client = direct_client();
  let get = request(Method::GET, server.url("/"), Body::Empty);
  let response = send(&CancellationToken::new(), &client, get, &timeouts())
    .await
    .expect("headers arrive");
  let status = response.error_for_status().expect_err("the status is 500");
  let err = Error::Http(status);
  let text = err.to_string();
  assert!(text.starts_with("HTTP request failed: HTTP status server error"), "{text}");
  assert!(text.ends_with(')'), "{text}");
}

#[tokio::test]
async fn http_client_opens_a_connection_per_request() {
  let server = Server::start(|_| async { text(200, "ok") }.boxed()).await;
  let client =
    http_client_with(Duration::from_secs(5), Proxy::Direct).expect("client builds");
  for _ in 0..3 {
    let response = client.get(server.url("/")).send().await.expect("request succeeds");
    assert_eq!(response.text().await.expect("body arrives"), "ok");
  }
  assert_eq!(server.accepted(), 3);
}

#[tokio::test]
async fn send_delivers_every_body_kind() {
  let server = Server::start(|request| echo(request).boxed()).await;
  let client = direct_client();
  let url = server.url("/echo");
  let (_, got) = send_ok(&client, request(Method::GET, url.clone(), Body::Empty)).await;
  assert_eq!(got, "GET - - 0 - - -");
  let mib = Bytes::from(vec![b'x'; 1 << 20]);
  let (_, got) =
    send_ok(&client, request(Method::POST, url.clone(), Body::Bytes(mib))).await;
  assert_eq!(got, "POST 1048576 - 1048576 - - -");
  let empty = Body::Bytes(Bytes::new());
  let (_, got) = send_ok(&client, request(Method::POST, url.clone(), empty)).await;
  assert_eq!(got, "POST 0 - 0 - - -");
  let unknown = chunks(3, 1000, Duration::from_millis(10));
  let (_, got) = send_ok(&client, request(Method::PUT, url.clone(), unknown)).await;
  assert_eq!(got, "PUT - - 3000 - - -");
  let Body::Stream { stream, .. } = chunks(2, 1000, Duration::ZERO) else {
    unreachable!("chunks gives a stream");
  };
  let known = Body::Stream { stream, length: Some(2000) };
  let (_, got) = send_ok(&client, request(Method::PUT, url, known)).await;
  assert_eq!(got, "PUT 2000 - 2000 - - -");
}

// jscpd:ignore-start
#[tokio::test]
async fn send_sets_content_length_zero_only_for_methods_with_a_body() {
  let server = redirect_server(unused_url()).await;
  let client = direct_client();
  let tests = [
    ("POST", Method::POST, "/echo", "POST 0 - 0 - - -"),
    ("PUT", Method::PUT, "/echo", "PUT 0 - 0 - - -"),
    ("PATCH", Method::PATCH, "/echo", "PATCH 0 - 0 - - -"),
    ("GET", Method::GET, "/echo", "GET - - 0 - - -"),
    ("DELETE", Method::DELETE, "/echo", "DELETE - - 0 - - -"),
    ("POST after 307", Method::POST, "/307", "POST 0 - 0 - - -"),
    ("PUT after 308", Method::PUT, "/308", "PUT 0 - 0 - - -"),
    ("PATCH after 307", Method::PATCH, "/307", "PATCH 0 - 0 - - -"),
    ("GET after 307", Method::GET, "/307", "GET - - 0 - - -"),
    ("POST 302 becomes GET", Method::POST, "/302", "GET - - 0 - - -"),
  ];
  for (name, method, path, want) in tests {
    let (status, got) =
      send_ok(&client, request(method, server.url(path), Body::Empty)).await;
    assert_eq!(status, StatusCode::OK, "{name}");
    assert_eq!(got, want, "{name}");
  }
}
// jscpd:ignore-end

// jscpd:ignore-start
#[tokio::test]
async fn send_sends_content_length_for_an_empty_body_only_with_post_put_and_patch() {
  let server = redirect_server(unused_url()).await;
  let client = direct_client();
  let tests = [
    ("GET zero", Method::GET, "0", "/echo", "GET - - 0 - - -"),
    ("GET zero after 307", Method::GET, "0", "/307", "GET - - 0 - - -"),
    ("GET seven", Method::GET, "7", "/echo", "GET - - 0 - - -"),
    ("DELETE zero", Method::DELETE, "0", "/echo", "DELETE - - 0 - - -"),
    ("DELETE seven after 308", Method::DELETE, "7", "/308", "DELETE - - 0 - - -"),
    ("POST seven", Method::POST, "7", "/echo", "POST 0 - 0 - - -"),
    ("PUT seven after 307", Method::PUT, "7", "/307", "PUT 0 - 0 - - -"),
    ("PATCH zero", Method::PATCH, "0", "/echo", "PATCH 0 - 0 - - -"),
  ];
  for (name, method, length, path, want) in tests {
    let mut request = request(method, server.url(path), Body::Empty);
    request.headers.insert(header::CONTENT_LENGTH, HeaderValue::from_static(length));
    let (status, got) = send_ok(&client, request).await;
    assert_eq!(status, StatusCode::OK, "{name}");
    assert_eq!(got, want, "{name}");
  }
}
// jscpd:ignore-end

#[tokio::test]
async fn send_fails_when_the_body_stream_fails() {
  let server = Server::start(|request| echo(request).boxed()).await;
  let client = direct_client();
  let failing =
    stream::iter([Ok(Bytes::from_static(b"x")), Err(io::Error::other("disk"))]).boxed();
  let body = Body::Stream { stream: failing, length: None };
  let result = send(
    &CancellationToken::new(),
    &client,
    request(Method::PUT, server.url("/"), body),
    &timeouts(),
  )
  .await;
  assert!(matches!(result, Err(Error::Sent(_))));
}

#[tokio::test(start_paused = true)]
async fn send_times_out_waiting_for_headers_of_a_request_without_body() {
  let client = direct_client();
  let empty_stream = || {
    let Body::Stream { stream, .. } = chunks(0, 1, Duration::ZERO) else {
      unreachable!("chunks gives a stream");
    };
    Body::Stream { stream, length: Some(0) }
  };
  let tests = [
    ("no body", Method::GET, Body::Empty),
    ("empty bytes", Method::POST, Body::Bytes(Bytes::new())),
    ("empty stream of known length", Method::PUT, empty_stream()),
  ];
  for (name, method, body) in tests {
    let server = silent_server(hold_clock()).await;
    let start = Instant::now();
    let result = send(
      &CancellationToken::new(),
      &client,
      request(method, server.url("/"), body),
      &timeouts(),
    )
    .await;
    let err = result.expect_err("a silent server times out");
    assert!(!request_unsent(&err), "{name}");
    let Error::Timeout { what: "response headers", limit } = err else {
      panic!("{name}: want a response header timeout, got {err}");
    };
    assert_eq!(limit, Duration::from_secs(12), "{name}");
    assert_eq!(start.elapsed(), limit, "{name}");
  }
}

#[tokio::test(start_paused = true)]
async fn send_starts_the_header_timeout_after_the_body() {
  let release = hold_clock();
  let server = Server::start(move |request| {
    // The head comes before the slow body, so the clock runs from here on.
    let _ = release.send(());
    async move {
      let _ = request.into_body().collect().await;
      futures_util::future::pending::<Reply>().await
    }
    .boxed()
  })
  .await;
  let client = direct_client();
  let start = Instant::now();
  // The body takes 9 s to hand over, longer than the 7 s header timeout.
  let upload = chunks(3, 10, Duration::from_secs(3));
  let result = send(
    &CancellationToken::new(),
    &client,
    request(Method::POST, server.url("/"), upload),
    &timeouts(),
  )
  .await;
  let Err(Error::Timeout { what: "response headers", limit }) = result else {
    panic!("want a response header timeout, got {result:?}");
  };
  assert_eq!(limit, timeouts().response_header);
  assert_eq!(start.elapsed(), Duration::from_secs(9) + timeouts().response_header);
}

// jscpd:ignore-start
#[tokio::test(start_paused = true)]
async fn send_counts_the_header_timeout_from_the_end_of_a_body_when_polled_late() {
  let server = Server::start(|request| {
    async move {
      let _ = request.into_body().collect().await;
      futures_util::future::pending::<Reply>().await
    }
    .boxed()
  })
  .await;
  let client = direct_client();
  for known_length in [true, false] {
    let gate = Arc::new(Gate::default());
    let handed = Arc::new(Mutex::new(None));
    let body = {
      let (gate, handed) = (Arc::clone(&gate), Arc::clone(&handed));
      let release = hold_clock();
      let stream = stream::once(async move {
        // The connection takes the chunk right after this, and from then on the task
        // of `send` is not polled until the driver below opens the gate.
        *handed.lock().expect("lock") = Some(Instant::now());
        gate.close();
        // The connection is up, so only the timers decide from here on.
        drop(release);
        Ok::<_, io::Error>(Bytes::from_static(b"hello"))
      })
      .boxed();
      Body::Stream { stream, length: known_length.then_some(5) }
    };
    let token = CancellationToken::new();
    let post = request(Method::POST, server.url("/"), body);
    let timeouts = timeouts();
    let late = Late {
      inner: Box::pin(send(&token, &client, post, &timeouts)),
      gate: Arc::clone(&gate),
      close_after_first_poll: false,
    };
    let driver = async {
      let wait = async {
        while handed.lock().expect("lock").is_none() {
          sleep(Duration::from_millis(10)).await;
        }
      };
      timeout(Duration::from_secs(30), wait).await.expect("the body is handed over");
      sleep(Duration::from_secs(2)).await;
      gate.open();
    };
    let (result, ()) = tokio::join!(late, driver);
    let end = Instant::now();
    let Err(Error::Timeout { what: "response headers", limit }) = result else {
      panic!("known length {known_length}: want a header timeout, got {result:?}");
    };
    assert_eq!(limit, timeouts.response_header, "known length {known_length}");
    let handed = handed.lock().expect("lock").expect("the body was handed over");
    assert_eq!(end, handed + limit, "known length {known_length}");
  }
}

#[tokio::test(start_paused = true)]
async fn send_takes_an_expired_header_timeout_over_a_ready_response_when_polled_late() {
  // The server reads the request, closes the gate so that the task of `send` is not
  // polled, and answers after `reply`; the task is polled again `poll` after that.
  // `limit` is 7 s after the body and 12 s (connect included) without one.
  let tests = [
    ("known length, answer after the limit", "known", 7, 8, 9),
    ("known length, answer before the limit", "known", 7, 5, 6),
    ("unknown length, answer after the limit", "unknown", 7, 8, 9),
    ("unknown length, answer before the limit", "unknown", 7, 5, 6),
    ("no body, answer after the limit", "none", 12, 13, 14),
    ("no body, answer before the limit", "none", 12, 10, 11),
  ];
  let client = direct_client();
  for (name, kind, limit, reply, poll) in tests {
    let gate = Arc::new(Gate::default());
    let received = Arc::new(Mutex::new(None));
    let release = hold_clock();
    let server = {
      let (gate, received) = (Arc::clone(&gate), Arc::clone(&received));
      Server::start(move |request| {
        let (gate, received) = (Arc::clone(&gate), Arc::clone(&received));
        let release = release.clone();
        async move {
          let _ = request.into_body().collect().await;
          *received.lock().expect("lock") = Some(Instant::now());
          gate.close();
          let _ = release.send(());
          sleep(Duration::from_secs(reply)).await;
          text(200, "ready")
        }
        .boxed()
      })
      .await
    };
    let (method, body) = match kind {
      "known" => (Method::POST, known(1, 5)),
      "unknown" => (Method::POST, chunks(1, 5, Duration::ZERO)),
      _ => (Method::GET, Body::Empty),
    };
    let token = CancellationToken::new();
    let timeouts = timeouts();
    let late = Late {
      inner: Box::pin(send(
        &token,
        &client,
        request(method, server.url("/"), body),
        &timeouts,
      )),
      gate: Arc::clone(&gate),
      close_after_first_poll: false,
    };
    let held: Mutex<Option<Release>> = Mutex::new(None);
    let driver = async {
      let wait = async {
        while received.lock().expect("lock").is_none() {
          sleep(Duration::from_millis(10)).await;
        }
      };
      timeout(Duration::from_secs(30), wait).await.expect("the request arrives");
      sleep(Duration::from_secs(poll)).await;
      gate.open();
      // A response that is ready in time must not lose to the clock while it is read.
      if reply < limit {
        *held.lock().expect("lock") = Some(hold_clock());
      }
    };
    let late = async {
      let result = late.await;
      drop(held.lock().expect("lock").take());
      result
    };
    let (result, ()) = tokio::join!(late, driver);
    if reply > limit {
      let Err(Error::Timeout { what: "response headers", limit: got }) = result else {
        panic!("{name}: want a header timeout, got {result:?}");
      };
      assert_eq!(got, Duration::from_secs(limit), "{name}");
    } else {
      let response = result.expect("a response ready in time is returned");
      assert_eq!(response.status(), StatusCode::OK, "{name}");
    }
  }
}
// jscpd:ignore-end

#[tokio::test]
async fn send_keeps_a_long_upload_alive() {
  let server = Server::start(|request| echo(request).boxed()).await;
  let short = Timeouts { response_header: Duration::from_secs(2), ..timeouts() };
  let client = api_client_with(&short, Proxy::Direct).expect("client builds");
  // The upload takes 3 s, longer than the 2 s header timeout.
  let upload = chunks(5, 10, Duration::from_millis(600));
  let put = request(Method::PUT, server.url("/"), upload);
  let token = CancellationToken::new();
  let response = send(&token, &client, put, &short).await.expect("request succeeds");
  let status = response.status();
  let got = response.text().await.expect("body arrives");
  assert_eq!(status, StatusCode::OK);
  assert_eq!(got, "PUT - - 50 - - -");
}

#[tokio::test(start_paused = true)]
async fn send_stops_on_cancel() {
  let server = silent_server(hold_clock()).await;
  let client = direct_client();
  let token = CancellationToken::new();
  let canceler = token.clone();
  tokio::spawn(async move {
    sleep(Duration::from_secs(1)).await;
    canceler.cancel();
  });
  let result = send(
    &token,
    &client,
    request(Method::GET, server.url("/"), Body::Empty),
    &timeouts(),
  )
  .await;
  assert!(matches!(result, Err(Error::Canceled)));
}

#[tokio::test]
async fn send_marks_refused_connections_unsent() {
  let client = direct_client();
  let (refused, _held) = refused_url();
  let tests = [
    ("no body", Method::GET, Body::Empty),
    ("bytes", Method::POST, Body::Bytes(Bytes::from_static(b"payload"))),
    ("stream of unknown length", Method::POST, chunks(1, 5, Duration::ZERO)),
    ("stream of known length", Method::POST, known(1, 5)),
  ];
  for (name, method, body) in tests {
    let result = send(
      &CancellationToken::new(),
      &client,
      request(method, refused.clone(), body),
      &timeouts(),
    )
    .await;
    let err = result.expect_err("a refused connection fails");
    assert!(matches!(err, Error::Http(_)), "{name}: {err}");
    assert!(request_unsent(&err), "{name}");
  }
}

// jscpd:ignore-start
#[tokio::test]
async fn send_marks_a_connect_error_nested_in_the_body_as_sent() {
  let (refused, _held) = refused_url();
  let server = Server::start(|request| {
    async move {
      let _ = request.into_body().collect().await;
      text(200, "")
    }
    .boxed()
  })
  .await;
  let client = direct_client();
  for (name, chunk_first) in [("after a chunk", true), ("before any chunk", false)] {
    let nested = connect_error(refused.clone()).await;
    assert!(nested.is_connect(), "{name}: the nested error is a connect failure");
    let mut items = vec![];
    if chunk_first {
      items.push(Ok(Bytes::from_static(b"hello")));
    }
    items.push(Err(io::Error::other(nested)));
    let body = Body::Stream { stream: stream::iter(items).boxed(), length: None };
    let result = send(
      &CancellationToken::new(),
      &client,
      request(Method::POST, server.url("/"), body),
      &timeouts(),
    )
    .await;
    let err = result.expect_err("the body stream fails");
    let Error::Sent(source) = &err else {
      panic!("{name}: want a failure after the body started, got {err}");
    };
    assert!(source.is_connect(), "{name}: reqwest alone takes it for a connect failure");
    assert!(!request_unsent(&err), "{name}");
  }
}

/// Reads the head of a request and closes the connection. The explicit shutdown sends
/// FIN at once; closing the descriptor alone waits for every copy of it, like the one
/// a process forked by a parallel test holds.
async fn close_after_head(mut stream: TcpStream) {
  let mut head = [0_u8; 1024];
  let _ = stream.read(&mut head).await;
  let _ = stream.shutdown().await;
}

/// Local server that reads the head of each request and closes the connection.
async fn closing_server() -> Url {
  let listener = bind_local().await;
  let url = http_url(listener.local_addr().expect("address"));
  tokio::spawn(async move {
    loop {
      let (stream, _) = listener.accept().await.expect("accept a connection");
      close_after_head(stream).await;
    }
  });
  url
}

#[tokio::test]
async fn send_marks_a_connection_closed_after_the_request_sent() {
  let url = closing_server().await;
  let client = direct_client();
  let tests = [
    ("no body", Body::Empty, false),
    ("bytes", Body::Bytes(Bytes::from_static(b"payload")), true),
    ("stream of unknown length", chunks(1, 5, Duration::ZERO), true),
    ("stream of known length", known(1, 5), true),
  ];
  for (name, body, started) in tests {
    let result = send(
      &CancellationToken::new(),
      &client,
      request(Method::POST, url.clone(), body),
      &timeouts(),
    )
    .await;
    let err = result.expect_err("a closed connection fails");
    assert_eq!(matches!(err, Error::Sent(_)), started, "{name}: {err}");
    assert_eq!(matches!(err, Error::Http(_)), !started, "{name}: {err}");
    assert!(!request_unsent(&err), "{name}");
  }
}

#[tokio::test]
async fn a_closed_connection_is_seen_while_a_child_holds_the_socket() {
  let dir = tempfile::TempDir::new().expect("temporary directory");
  let holder = crate::exec::tests::script(dir.path(), "holder", "exec sleep 30");
  let listener = bind_local().await;
  let url = http_url(listener.local_addr().expect("address"));
  let server = tokio::spawn(async move {
    let (stream, _) = listener.accept().await.expect("accept a connection");
    // The child holds a copy of the socket, as a fork that has not reached `exec` yet.
    let copy = stream.as_fd().try_clone_to_owned().expect("socket is duplicated");
    let child = std::process::Command::new(holder)
      .stdin(std::process::Stdio::from(copy))
      .spawn()
      .expect("holder starts");
    close_after_head(stream).await;
    child
  });
  let get = request(Method::GET, url, Body::Empty);
  let result = send(&CancellationToken::new(), &direct_client(), get, &timeouts()).await;
  let mut child = server.await.expect("server task ends");
  let _ = child.kill();
  let _ = child.wait();
  let err = result.expect_err("a closed connection fails");
  assert!(matches!(err, Error::Http(_)), "{err}");
  assert!(!request_unsent(&err));
}

#[tokio::test]
async fn send_marks_a_failed_tls_handshake_unsent() {
  let tests: [(&str, Option<&[u8]>); 2] = [
    ("closes after ClientHello", None),
    ("answers without TLS", Some(b"HTTP/1.1 400 Bad Request\r\n\r\n")),
  ];
  let client = direct_client();
  for (name, reply) in tests {
    let listener = bind_local().await;
    let addr = listener.local_addr().expect("address");
    let (heard, mut hellos) = tokio::sync::mpsc::unbounded_channel::<Vec<u8>>();
    tokio::spawn(async move {
      loop {
        let (mut stream, _) = listener.accept().await.expect("accept a connection");
        let mut hello = [0_u8; 1024];
        let mut read = 0;
        // TCP may split the record, so wait for the six bytes the test inspects.
        while read < 6 {
          match stream.read(&mut hello[read..]).await {
            Ok(0) | Err(_) => break,
            Ok(count) => read += count,
          }
        }
        heard.send(hello[..read].to_vec()).expect("the test listens");
        if let Some(reply) = reply {
          let _ = stream.write_all(reply).await;
        }
        let _ = stream.shutdown().await;
      }
    });
    let url = Url::parse(&format!("https://{addr}/")).expect("URL parses");
    for (kind, body) in
      [("no body", Body::Empty), ("bytes", Body::Bytes(Bytes::from_static(b"payload")))]
    {
      let result = send(
        &CancellationToken::new(),
        &client,
        request(Method::POST, url.clone(), body),
        &timeouts(),
      )
      .await;
      let err = result.expect_err("the handshake fails");
      assert!(matches!(err, Error::Http(_)), "{name}, {kind}: {err}");
      assert!(request_unsent(&err), "{name}, {kind}");
      // Without this a refused connection would pass too: the server must have got a
      // TLS handshake record (type 22) that starts with ClientHello (type 1).
      let hello = hellos.try_recv().expect("the server got a connection");
      assert_eq!(hello.first(), Some(&0x16), "{name}, {kind}: record type");
      assert_eq!(hello.get(5), Some(&0x01), "{name}, {kind}: handshake type");
    }
  }
}

#[tokio::test(start_paused = true)]
async fn send_marks_a_connect_timeout_unsent() {
  let socket = TcpSocket::new_v4().expect("socket is created");
  socket.bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).expect("bind a local port");
  let addr = socket.local_addr().expect("local address of the socket");
  // Nobody accepts, so connections pile up in the queue until it is full.
  let _listener = socket.listen(1).expect("listen");
  let mut queued = vec![];
  while let Ok(connection) =
    std::net::TcpStream::connect_timeout(&addr, Duration::from_secs(2))
  {
    queued.push(connection);
    assert!(queued.len() < 64, "the accept queue never fills");
  }
  let client = direct_client();
  let start = Instant::now();
  let get = request(Method::GET, http_url(addr), Body::Empty);
  let err = send(&CancellationToken::new(), &client, get, &timeouts())
    .await
    .expect_err("the connection times out");
  assert!(matches!(&err, Error::Http(source) if source.is_timeout()), "{err}");
  assert!(request_unsent(&err));
  assert_eq!(start.elapsed(), timeouts().connect);
}
// jscpd:ignore-end

/// Server for the redirect tests: `/<status>` redirects to `/echo`, `/bare` is a 302
/// without `Location`, `/ftp` is a 302 to an FTP URL, `/loop` redirects to itself and
/// `/away` redirects to `target`.
async fn redirect_server(target: Url) -> Server {
  let target = target.to_string();
  Server::start(move |request| {
    let target = target.clone();
    async move {
      match request.uri().path() {
        "/echo" => echo(request).await,
        "/bare" => redirect(302, None),
        "/loop" => redirect(302, Some("/loop")),
        "/away" => redirect(307, Some(&target)),
        "/ftp" => redirect(302, Some("ftp://files/file")),
        path => {
          let status = path[1..].parse().expect("status path");
          redirect(status, Some("/echo"))
        }
      }
    }
    .boxed()
  })
  .await
}

/// Server whose `/mute` is a 302 to `/silent`, which sends `release` and never answers,
/// and the number of requests that reached `/silent`.
async fn muted_server(release: Release) -> (Server, Arc<AtomicUsize>) {
  let silent = Arc::new(AtomicUsize::new(0));
  let reached = Arc::clone(&silent);
  let server = Server::start(move |request| {
    if request.uri().path() == "/mute" {
      return async { redirect(302, Some("/silent")) }.boxed();
    }
    if request.uri().path() == "/silent" {
      reached.fetch_add(1, Ordering::SeqCst);
    }
    let _ = release.send(());
    futures_util::future::pending().boxed()
  })
  .await;
  (server, silent)
}

fn with_credentials(mut request: Request) -> Request {
  for (name, value) in [
    (header::AUTHORIZATION, "token secret"),
    (header::PROXY_AUTHORIZATION, "proxy secret"),
    (header::COOKIE, "id=1"),
    (header::CONTENT_TYPE, "text/plain"),
  ] {
    request.headers.insert(name, HeaderValue::from_static(value));
  }
  request
}

#[tokio::test]
async fn send_redirects_rewrite_the_method_as_reqwest_does() {
  let server = redirect_server(unused_url()).await;
  let client = direct_client();
  let payload = || Body::Bytes(Bytes::from_static(b"hello"));
  let tests = [
    (
      "POST 302 becomes GET",
      Method::POST,
      "/302",
      "GET - - 0 token secret proxy secret id=1",
    ),
    (
      "POST 301 becomes GET",
      Method::POST,
      "/301",
      "GET - - 0 token secret proxy secret id=1",
    ),
    (
      "PUT 303 becomes GET",
      Method::PUT,
      "/303",
      "GET - - 0 token secret proxy secret id=1",
    ),
    (
      "PUT 302 keeps the method and body",
      Method::PUT,
      "/302",
      "PUT 5 text/plain 5 token secret proxy secret id=1",
    ),
    (
      "POST 307 keeps the method and body",
      Method::POST,
      "/307",
      "POST 5 text/plain 5 token secret proxy secret id=1",
    ),
    (
      "POST 308 keeps the method and body",
      Method::POST,
      "/308",
      "POST 5 text/plain 5 token secret proxy secret id=1",
    ),
  ];
  for (name, method, path, want) in tests {
    let request = with_credentials(request(method, server.url(path), payload()));
    let (status, got) = send_ok(&client, request).await;
    assert_eq!(status, StatusCode::OK, "{name}");
    assert_eq!(got, want, "{name}");
  }
}

#[tokio::test]
async fn send_drops_credentials_on_another_origin() {
  let other = Server::start(|request| echo(request).boxed()).await;
  let server = redirect_server(other.url("/echo")).await;
  let client = direct_client();
  let request = with_credentials(request(Method::GET, server.url("/away"), Body::Empty));
  let (status, got) = send_ok(&client, request).await;
  assert_eq!(status, StatusCode::OK);
  assert_eq!(got, "GET - text/plain 0 - - -");
}

#[tokio::test]
async fn send_returns_redirects_it_cannot_follow() {
  let server = redirect_server(unused_url()).await;
  let client = direct_client();
  let token = CancellationToken::new();
  let bare = request(Method::GET, server.url("/bare"), Body::Empty);
  let response =
    send(&token, &client, bare, &timeouts()).await.expect("bare redirect returns");
  assert_eq!(response.status(), StatusCode::FOUND);
  let ftp = request(Method::GET, server.url("/ftp"), Body::Empty);
  let response =
    send(&token, &client, ftp, &timeouts()).await.expect("FTP redirect returns");
  assert_eq!(response.status(), StatusCode::FOUND);
  let streamed = request(Method::POST, server.url("/307"), chunks(1, 5, Duration::ZERO));
  let response = send(&token, &client, streamed, &timeouts()).await.expect("307 returns");
  assert_eq!(response.status(), StatusCode::TEMPORARY_REDIRECT);
}

#[tokio::test]
async fn send_stops_after_ten_redirects() {
  let server = redirect_server(unused_url()).await;
  let client = direct_client();
  let looped = request(Method::GET, server.url("/loop"), Body::Empty);
  let result = send(&CancellationToken::new(), &client, looped, &timeouts()).await;
  assert!(matches!(result, Err(Error::Redirects(10))));
  assert_eq!(server.accepted(), 11);
}

#[tokio::test]
async fn send_marks_a_failed_redirect_as_sent() {
  let (refused, _held) = refused_url();
  let targets = [
    ("a refused target", refused, true),
    ("a target that closes the connection", closing_server().await, false),
  ];
  let client = direct_client();
  for (name, target, connect) in targets {
    let server = redirect_server(target).await;
    let body = Body::Bytes(Bytes::from_static(b"payload"));
    let away = request(Method::POST, server.url("/away"), body);
    let err = send(&CancellationToken::new(), &client, away, &timeouts())
      .await
      .expect_err("the redirect target fails");
    let Error::Redirected(source) = &err else {
      panic!("{name}: want a failure after a redirect, got {err}");
    };
    assert_eq!(source.is_connect(), connect, "{name}");
    assert!(!request_unsent(&err), "{name}");
  }
}

// jscpd:ignore-start
#[tokio::test(start_paused = true)]
async fn send_times_out_waiting_for_headers_after_a_redirect() {
  let (server, silent) = muted_server(hold_clock()).await;
  let client = direct_client();
  let get = request(Method::GET, server.url("/mute"), Body::Empty);
  let err = send(&CancellationToken::new(), &client, get, &timeouts())
    .await
    .expect_err("the redirect target is silent");
  assert!(!request_unsent(&err));
  assert!(matches!(err, Error::Timeout { what: "response headers", .. }), "{err}");
  assert_eq!(silent.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn send_stops_on_cancel_after_a_redirect() {
  let (server, silent) = muted_server(hold_clock()).await;
  let client = direct_client();
  let token = CancellationToken::new();
  let canceler = token.clone();
  tokio::spawn(async move {
    sleep(Duration::from_secs(5)).await;
    canceler.cancel();
  });
  let get = request(Method::GET, server.url("/mute"), Body::Empty);
  let err = send(&token, &client, get, &timeouts())
    .await
    .expect_err("the redirect target is silent");
  assert!(!request_unsent(&err));
  assert!(matches!(err, Error::Canceled), "{err}");
  assert_eq!(silent.load(Ordering::SeqCst), 1);
}
// jscpd:ignore-end

#[tokio::test]
async fn stall_body_reads_a_complete_body() {
  let server = Server::start(|_| async { text(200, "complete") }.boxed()).await;
  let client = direct_client();
  let (_, got) =
    send_ok(&client, request(Method::GET, server.url("/"), Body::Empty)).await;
  assert_eq!(got, "complete");
}

// jscpd:ignore-start
#[tokio::test(start_paused = true)]
async fn stall_body_stops_a_silent_body() {
  let server =
    Server::start(|_| async { slow(200, None, Duration::from_secs(10)) }.boxed()).await;
  let client = direct_client();
  let token = CancellationToken::new();
  let response = held_get(&client, &token, server.url("/")).await;
  let start = Instant::now();
  let result = StallBody::new(response, &timeouts()).bytes(&token).await;
  assert!(
    matches!(result, Err(Error::Stalled(stall)) if stall == Duration::from_secs(3))
  );
  assert_eq!(start.elapsed(), Duration::from_secs(3));
}

#[tokio::test]
async fn stall_body_stops_a_slow_body_at_the_read_timeout() {
  // Chunks come every 0.5 s, within the 2 s silence limit, so only a silence timer
  // that is not re-armed per chunk could end the body, as `Stalled`, before the read
  // limit. Real time: the limits leave a loaded host seconds.
  let server =
    Server::start(|_| async { slow(200, None, Duration::from_millis(500)) }.boxed())
      .await;
  let client = direct_client();
  let token = CancellationToken::new();
  let get = request(Method::GET, server.url("/"), Body::Empty);
  let response = send(&token, &client, get, &timeouts()).await.expect("headers arrive");
  let short = Timeouts {
    response_stall: Duration::from_secs(2),
    response_read: Duration::from_secs(4),
    ..timeouts()
  };
  let start = Instant::now();
  // The watchdog catches a hang, the error tells the limit.
  let body = StallBody::new(response, &short);
  let result = timeout(PATIENCE, body.bytes(&token)).await.expect("in time");
  assert!(matches!(result, Err(Error::Timeout { what: "response read", .. })));
  let elapsed = start.elapsed();
  assert!(elapsed >= Duration::from_secs(4), "{elapsed:?}");
}

#[tokio::test]
async fn stall_body_counts_silence_only_while_reading() {
  // The body is ready at once and read 3 s later: a 2 s silence limit counted from the
  // creation of the body has run out by then, while one counted from the read finds the
  // data waiting.
  let server = Server::start(|_| async { text(200, "early") }.boxed()).await;
  let client = direct_client();
  let token = CancellationToken::new();
  let get = request(Method::GET, server.url("/"), Body::Empty);
  let response = send(&token, &client, get, &timeouts()).await.expect("headers arrive");
  let short = Timeouts { response_stall: Duration::from_secs(2), ..timeouts() };
  let body = StallBody::new(response, &short);
  sleep(Duration::from_secs(3)).await;
  let read = timeout(PATIENCE, body.bytes(&token)).await.expect("in time");
  assert_eq!(read.expect("body arrives"), "early");
}

#[tokio::test]
async fn stall_body_counts_silence_from_the_start_of_reading() {
  // The test lets the server send the chunk just before the read, 3 s after the creation
  // of the body: a 2 s silence limit counted from the creation has run out by then, while
  // one counted from the read leaves the chunk 2 s to arrive.
  let reading = Arc::new(Notify::new());
  let started = Arc::clone(&reading);
  let server = Server::start(move |_| {
    let started = Arc::clone(&started);
    async move {
      let body = stream::once(async move {
        started.notified().await;
        Ok::<_, Infallible>(Frame::data(Bytes::from_static(b"x")))
      });
      hyper::Response::builder()
        .status(200)
        .body(BodyExt::boxed_unsync(StreamBody::new(body)))
        .expect("reply builds")
    }
    .boxed()
  })
  .await;
  let client = direct_client();
  let token = CancellationToken::new();
  let get = request(Method::GET, server.url("/"), Body::Empty);
  let response = send(&token, &client, get, &timeouts()).await.expect("headers arrive");
  let short = Timeouts { response_stall: Duration::from_secs(2), ..timeouts() };
  let body = StallBody::new(response, &short);
  sleep(Duration::from_secs(3)).await;
  reading.notify_one();
  let read = timeout(PATIENCE, body.bytes(&token)).await.expect("in time");
  assert_eq!(read.expect("body arrives"), "x");
}

#[tokio::test(start_paused = true)]
async fn stall_body_stops_ready_data_after_the_read_timeout() {
  let server = Server::start(|_| async { text(200, "late") }.boxed()).await;
  let client = direct_client();
  let token = CancellationToken::new();
  let response = held_get(&client, &token, server.url("/")).await;
  let short = Timeouts { response_read: Duration::from_secs(5), ..timeouts() };
  let mut body = StallBody::new(response, &short);
  sleep(Duration::from_secs(6)).await;
  let result = body.chunk(&token).await;
  assert!(matches!(result, Err(Error::Timeout { what: "response read", .. })));
}

// jscpd:ignore-start
#[tokio::test(start_paused = true)]
async fn stall_body_reports_the_earlier_expired_cause_when_polled_late() {
  let server =
    Server::start(|_| async { slow(200, None, Duration::from_secs(1000)) }.boxed()).await;
  let client = direct_client();
  let token = CancellationToken::new();
  let short = Timeouts {
    response_stall: Duration::from_secs(3),
    response_read: Duration::from_secs(5),
    ..timeouts()
  };
  // The body is created at once; the read starts after `delay`; the task is polled
  // again at `poll_at` after the creation, when both timers have fired.
  let tests = [
    ("silence before the read limit", Duration::ZERO, Duration::from_secs(6), true),
    ("read limit before silence", Duration::from_secs(3), Duration::from_secs(7), false),
  ];
  for (name, delay, poll_at, stalled) in tests {
    let response = held_get(&client, &token, server.url("/")).await;
    let start = Instant::now();
    let mut body = StallBody::new(response, &short);
    sleep(delay).await;
    let gate = Arc::new(Gate::default());
    let late = Late {
      inner: Box::pin(body.chunk(&token)),
      gate: Arc::clone(&gate),
      close_after_first_poll: true,
    };
    let driver = async {
      sleep(poll_at.saturating_sub(delay)).await;
      gate.open();
    };
    let (result, ()) = tokio::join!(late, driver);
    assert_eq!(start.elapsed(), poll_at, "{name}");
    match result {
      Err(Error::Stalled(silence)) if stalled => {
        assert_eq!(silence, short.response_stall, "{name}");
      }
      Err(Error::Timeout { what: "response read", limit }) if !stalled => {
        assert_eq!(limit, short.response_read, "{name}");
      }
      other => panic!("{name}: got {other:?}"),
    }
  }
}

#[tokio::test(start_paused = true)]
async fn stall_body_takes_an_expired_timer_over_a_ready_chunk_when_polled_late() {
  let secs = Duration::from_secs;
  let ms = Duration::from_millis;
  // The body is created at once, the read starts after `delay`, the chunk comes `chunk`
  // after the headers, and the read task is polled again `poll` after the creation;
  // `want` is a chunk, `Stalled` or `Timeout`.
  let tests = [
    ("silence before the chunk", secs(3), secs(60), secs(0), secs(4), secs(5), "stalled"),
    ("chunk before the silence", secs(3), secs(60), secs(0), secs(2), ms(2500), "chunk"),
    (
      "silence, read limit and chunk, silence first",
      secs(3),
      secs(5),
      secs(0),
      secs(1),
      secs(6),
      "stalled",
    ),
    (
      "read limit, silence and chunk, read limit first",
      secs(3),
      secs(5),
      secs(3),
      secs(4),
      secs(7),
      "timeout",
    ),
    (
      "silence and read limit together, with a chunk",
      secs(3),
      secs(3),
      secs(0),
      secs(1),
      secs(4),
      "timeout",
    ),
  ];
  let client = direct_client();
  let token = CancellationToken::new();
  for (name, response_stall, response_read, delay, chunk, poll, want) in tests {
    let server =
      Server::start(move |_| async move { slow(200, Some(1), chunk) }.boxed()).await;
    let short = Timeouts { response_stall, response_read, ..timeouts() };
    let response = held_get(&client, &token, server.url("/")).await;
    let start = Instant::now();
    let mut body = StallBody::new(response, &short);
    sleep(delay).await;
    let gate = Arc::new(Gate::default());
    let late = Late {
      inner: Box::pin(body.chunk(&token)),
      gate: Arc::clone(&gate),
      close_after_first_poll: true,
    };
    let held: Mutex<Option<Release>> = Mutex::new(None);
    let driver = async {
      sleep(poll.saturating_sub(delay)).await;
      gate.open();
      // A chunk that came in time must not lose to the clock while it is read.
      if want == "chunk" {
        *held.lock().expect("lock") = Some(hold_clock());
      }
    };
    let late = async {
      let result = late.await;
      drop(held.lock().expect("lock").take());
      result
    };
    let (result, ()) = tokio::join!(late, driver);
    assert_eq!(start.elapsed(), poll, "{name}");
    match (result, want) {
      (Ok(Some(chunk)), "chunk") => assert_eq!(chunk, "x", "{name}"),
      (Err(Error::Stalled(silence)), "stalled") => {
        assert_eq!(silence, response_stall, "{name}");
      }
      (Err(Error::Timeout { what: "response read", limit }), "timeout") => {
        assert_eq!(limit, response_read, "{name}");
      }
      (other, _) => panic!("{name}: got {other:?}"),
    }
  }
}
// jscpd:ignore-end

#[tokio::test]
async fn stall_body_stops_on_cancel() {
  let server =
    Server::start(|_| async { slow(200, None, Duration::from_secs(1)) }.boxed()).await;
  let client = direct_client();
  let token = CancellationToken::new();
  let get = request(Method::GET, server.url("/"), Body::Empty);
  let response = send(&token, &client, get, &timeouts()).await.expect("headers arrive");
  token.cancel();
  let result = StallBody::new(response, &timeouts()).chunk(&token).await;
  assert!(matches!(result, Err(Error::Canceled)));
}

#[tokio::test]
async fn stall_body_passes_a_truncated_body_through() {
  let listener = bind_local().await;
  let url = http_url(listener.local_addr().expect("address"));
  tokio::spawn(async move {
    let (mut stream, _) = listener.accept().await.expect("accept a connection");
    let mut head = [0_u8; 1024];
    let _ = stream.read(&mut head).await;
    let reply = b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nabc";
    stream.write_all(reply).await.expect("reply is written");
    stream.shutdown().await.expect("connection is closed");
  });
  let client = direct_client();
  let token = CancellationToken::new();
  let response =
    send(&token, &client, request(Method::GET, url, Body::Empty), &timeouts())
      .await
      .expect("headers arrive");
  let result = StallBody::new(response, &timeouts()).bytes(&token).await;
  assert!(matches!(result, Err(Error::Http(_))));
}
// jscpd:ignore-end

/// The kernel write timeout is real time, so this test takes about a second.
#[tokio::test]
async fn api_client_drops_a_connection_that_stops_reading() {
  let listener = bind_local().await;
  let url = http_url(listener.local_addr().expect("address"));
  let (held, release) = tokio::sync::oneshot::channel::<()>();
  tokio::spawn(async move {
    let (stream, _) = listener.accept().await.expect("accept a connection");
    // Keep the socket open and never read from it.
    let _ = release.await;
    drop(stream);
  });
  let short = Timeouts { request_write: Duration::from_secs(1), ..Timeouts::default() };
  let client = api_client_with(&short, Proxy::Direct).expect("client builds");
  let size = 64 << 20;
  let upload = Body::Bytes(Bytes::from(vec![0_u8; size]));
  let token = CancellationToken::new();
  let sending = send(&token, &client, request(Method::POST, url, upload), &short);
  let result = timeout(PATIENCE, sending).await.expect("in time");
  drop(held);
  let err = result.expect_err("an unread upload fails");
  assert!(matches!(&err, Error::Sent(source) if source.is_timeout()), "{err}");
  assert!(!request_unsent(&err));
}
