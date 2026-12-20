//! Tests of the fetch module against local servers. Tests that wait for the server run
//! in real time; time is virtual only where a timer decides the outcome, and the clock
//! is held only in the tests that call `hold_clock`.

// cspell:ignore reqwest hyper unsync unrequested foob fooba Kalarm

// jscpd:ignore-start

use std::convert::Infallible;
use std::future::Future;
use std::io::{self, Write as _};
use std::net::{Ipv4Addr, SocketAddr};
use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use futures_util::FutureExt;
use futures_util::stream::{self, Stream, StreamExt};
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::Frame;
use reqwest::Url;
use reqwest::header::{self, HeaderMap, HeaderValue};
use sha2::{Digest as _, Sha256};
use tempfile::TempDir;
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::net::TcpSocket;
use tokio::task::JoinHandle;
use tokio::time::{advance, sleep, timeout};
use tokio_util::sync::CancellationToken;

use super::{
  AGENT, Download, Error, LONGEST, OpenPart, PartFile, SetMode, Watchdog, base64,
  content_range_total, file_exists, open_part, part_path, partial_size, range_end,
  resolve_total, sha256_file, unsatisfied_size, window_end,
};
use crate::Output;
use crate::net::Proxy;
use crate::net::tests::{Reply, Server, hold_clock, slow, text};
use crate::progress::{Element, Progress};
use crate::retry::Backoff;
use crate::tests::SharedBuf;

/// Content of the test file.
const BODY: &[u8] = b"0123456789abcdefghij";

/// Returns the SHA-256 of `data` in lowercase hex.
fn digest(data: &[u8]) -> String {
  hex::encode(Sha256::digest(data))
}

/// Headers of every request a test server got, in order.
#[derive(Clone, Default)]
struct Seen(Arc<Mutex<Vec<HeaderMap>>>);

impl Seen {
  /// Records a request and returns its index.
  fn push(&self, headers: &HeaderMap) -> usize {
    let mut all = self.0.lock().expect("lock is not poisoned");
    all.push(headers.clone());
    all.len() - 1
  }

  /// Returns the headers of all requests.
  fn all(&self) -> Vec<HeaderMap> {
    self.0.lock().expect("lock is not poisoned").clone()
  }

  /// Returns the `Range` header of every request.
  fn ranges(&self) -> Vec<Option<String>> {
    let header = |headers: &HeaderMap| {
      headers.get(header::RANGE).map(|value| value.to_str().expect("text").to_owned())
    };
    self.all().iter().map(header).collect()
  }
}

/// Starts a server that answers the request with index `n` and headers `h` with
/// `answer(n, h)` and records the headers in `seen`.
async fn serve(
  seen: &Seen,
  answer: impl Fn(usize, &HeaderMap) -> Reply + Send + Sync + 'static,
) -> Server {
  let seen = seen.clone();
  Server::start(move |request| {
    let index = seen.push(request.headers());
    let reply = answer(index, request.headers());
    async move { reply }.boxed()
  })
  .await
}

/// Reply with `status`, extra headers and a body of known length.
fn reply(status: u16, headers: &[(&str, &str)], body: &[u8]) -> Reply {
  let mut builder = hyper::Response::builder().status(status);
  for (name, value) in headers {
    builder = builder.header(*name, *value);
  }
  builder
    .body(BodyExt::boxed_unsync(Full::new(Bytes::copy_from_slice(body))))
    .expect("reply builds")
}

/// Reply that promises `length` bytes, sends `sent` and breaks the connection.
fn cut(length: usize, sent: &[u8]) -> Reply {
  let body = stream::unfold(Some(Bytes::copy_from_slice(sent)), |chunk| async move {
    let Some(chunk) = chunk else {
      // The pause lets the headers and the first bytes leave before the short body
      // ends, which makes hyper drop the connection.
      sleep(Duration::from_millis(10)).await;
      return None;
    };
    Some((Ok::<_, Infallible>(Frame::data(chunk)), None))
  });
  hyper::Response::builder()
    .status(200)
    .header(header::CONTENT_LENGTH, length)
    .body(BodyExt::boxed_unsync(StreamBody::new(body)))
    .expect("reply builds")
}

/// Reply with `status` that sends `first` and then nothing, keeping the connection.
fn hang(status: u16, first: &'static [u8]) -> Reply {
  let body = stream::iter([Ok::<_, Infallible>(Frame::data(Bytes::from_static(first)))])
    .chain(stream::pending());
  hyper::Response::builder()
    .status(status)
    .body(BodyExt::boxed_unsync(StreamBody::new(body)))
    .expect("reply builds")
}

/// Reply 206 with the end of [`BODY`] after its first ten bytes, which stops for a while
/// after five bytes so that a progress line is drawn in the middle.
fn pausing() -> Reply {
  let parts = stream::unfold(0, |step| async move {
    let chunk = match step {
      0 => &BODY[10..15],
      1 => {
        sleep(Duration::from_secs(3)).await;
        &BODY[15..]
      }
      _ => return None,
    };
    Some((Ok::<_, Infallible>(Frame::data(Bytes::from_static(chunk))), step + 1))
  });
  hyper::Response::builder()
    .status(206)
    .header(header::CONTENT_RANGE, "bytes 10-19/20")
    .body(BodyExt::boxed_unsync(StreamBody::new(parts)))
    .expect("reply builds")
}

/// Answer of a server of [`BODY`] that honors `Range: bytes=<start>-`.
fn ranged(headers: &HeaderMap) -> Reply {
  let start = headers
    .get(header::RANGE)
    .map(|value| value.to_str().expect("text"))
    .and_then(|value| value.strip_prefix("bytes="))
    .and_then(|value| value.strip_suffix('-'))
    .map(|value| value.parse::<usize>().expect("range start"));
  match start {
    Some(start) => {
      let range = format!("bytes {start}-{}/{}", BODY.len() - 1, BODY.len());
      reply(206, &[("content-range", &range)], &BODY[start..])
    }
    None => reply(200, &[], BODY),
  }
}

/// Download from `url` into `dest` without a proxy and without output.
fn download(url: &Url, dest: &Path) -> Download {
  Download::new(url.as_str(), dest).stderr(Output::Null).proxy(Proxy::Direct)
}

/// Backoff without retries.
fn once() -> Backoff {
  Backoff::new().max_retries_time(Duration::ZERO)
}

/// Backoff of milliseconds, for tests that retry against a local server.
fn quick() -> Backoff {
  Backoff::new()
    .max_retries_time(Duration::from_secs(10))
    .initial(Duration::from_millis(1))
    .step(Duration::from_millis(1))
    .cap(Duration::from_millis(1))
}

/// Runs a download that must succeed.
async fn fetch_ok(download: Download) {
  download.run(&CancellationToken::new()).await.expect("download succeeds");
}

/// Runs a download that must fail.
async fn fetch_err(download: Download) -> Error {
  download.run(&CancellationToken::new()).await.expect_err("download fails")
}

/// Returns the partial file of `dest`.
fn part_of(dest: &Path) -> PathBuf {
  part_path(dest).expect("the destination has a file name").0
}

/// Returns a temporary directory and the destination `asset.bin` in it.
fn workspace() -> (TempDir, PathBuf) {
  let dir = TempDir::new().expect("temporary directory");
  let dest = dir.path().join("asset.bin");
  (dir, dest)
}

/// Returns the permission bits of `path`.
fn mode_of(path: &Path) -> u32 {
  std::fs::metadata(path).expect("metadata").permissions().mode() & 0o777
}

/// Fault of a [`Faulty`] partial file.
#[derive(Clone)]
enum Fault {
  /// The file does not open.
  Open,
  /// Every write fails.
  Write,
  /// The sync fails.
  Sync,
  /// The sync removes the file by its name and succeeds.
  RemoveOnSync,
  /// The sync succeeds and then cancels the token.
  CancelOnSync(CancellationToken),
}

/// Partial file with a fault, written to a real file.
struct Faulty {
  file: tokio::fs::File,
  path: PathBuf,
  fault: Fault,
}

impl AsyncWrite for Faulty {
  fn poll_write(
    self: Pin<&mut Self>,
    cx: &mut Context<'_>,
    buf: &[u8],
  ) -> Poll<io::Result<usize>> {
    let this = self.get_mut();
    if matches!(this.fault, Fault::Write) {
      return Poll::Ready(Err(io::Error::other("write failed")));
    }
    Pin::new(&mut this.file).poll_write(cx, buf)
  }

  fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
    Pin::new(&mut self.get_mut().file).poll_flush(cx)
  }

  fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
    Pin::new(&mut self.get_mut().file).poll_shutdown(cx)
  }
}

impl PartFile for Faulty {
  fn sync(&mut self) -> Pin<Box<dyn Future<Output = io::Result<()>> + Send + '_>> {
    Box::pin(async move {
      match &self.fault {
        Fault::Sync => Err(io::Error::other("sync failed")),
        Fault::RemoveOnSync => {
          std::fs::remove_file(&self.path)?;
          self.file.sync_all().await
        }
        // Nothing yields after the cancellation, so the download sees it before the
        // replacement rather than the retries dropping the attempt.
        Fault::CancelOnSync(token) => {
          self.file.sync_all().await?;
          token.cancel();
          Ok(())
        }
        Fault::Write | Fault::Open => self.file.sync_all().await,
      }
    })
  }
}

/// Seam that opens the partial file as a [`Faulty`] one.
fn faulty(fault: Fault) -> OpenPart {
  Arc::new(move |path: &Path, append: bool| {
    if matches!(fault, Fault::Open) {
      return Err(io::Error::other("open failed"));
    }
    let file = std::fs::OpenOptions::new()
      .write(true)
      .create(true)
      .append(append)
      .truncate(!append)
      .mode(0o600)
      .open(path)?;
    let file = tokio::fs::File::from_std(file);
    let faulty = Faulty { file, path: path.to_owned(), fault: fault.clone() };
    Ok(Box::new(faulty) as Box<dyn PartFile>)
  })
}

/// Partial file that writes in the background like a Tokio file: the first two bytes
/// land at once and the rest after a delay, even if the file is dropped meanwhile.
struct Delayed {
  file: Arc<std::fs::File>,
  landed: bool,
  pending: Vec<JoinHandle<()>>,
}

impl AsyncWrite for Delayed {
  fn poll_write(
    self: Pin<&mut Self>,
    _cx: &mut Context<'_>,
    buf: &[u8],
  ) -> Poll<io::Result<usize>> {
    let this = self.get_mut();
    let now = if this.landed { 0 } else { buf.len().min(2) };
    this.landed = true;
    let mut file: &std::fs::File = &this.file;
    if let Err(err) = file.write_all(&buf[..now]) {
      return Poll::Ready(Err(err));
    }
    let later = buf[now..].to_vec();
    let file = Arc::clone(&this.file);
    this.pending.push(tokio::spawn(async move {
      sleep(Duration::from_millis(150)).await;
      let mut file: &std::fs::File = &file;
      file.write_all(&later).expect("the delayed write lands");
    }));
    Poll::Ready(Ok(buf.len()))
  }

  fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
    Poll::Ready(Ok(()))
  }

  fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
    Poll::Ready(Ok(()))
  }
}

impl PartFile for Delayed {
  fn sync(&mut self) -> Pin<Box<dyn Future<Output = io::Result<()>> + Send + '_>> {
    Box::pin(async move {
      for task in self.pending.drain(..) {
        task.await.expect("the delayed write ends");
      }
      self.file.sync_all()
    })
  }
}

/// Seam that opens the partial file as a [`Delayed`] one; every write appends.
fn delayed() -> OpenPart {
  Arc::new(|path: &Path, append: bool| {
    if !append {
      let _ = std::fs::remove_file(path);
    }
    let file =
      std::fs::OpenOptions::new().append(true).create(true).mode(0o600).open(path)?;
    let delayed = Delayed { file: Arc::new(file), landed: false, pending: Vec::new() };
    Ok(Box::new(delayed) as Box<dyn PartFile>)
  })
}

/// Address of a local port that refuses connections, with the socket that holds it.
///
/// A socket that is bound but does not listen refuses connections, and while the test
/// keeps it nobody else is given the port, unlike a port freed by closing a listener.
fn refused() -> (SocketAddr, TcpSocket) {
  let socket = TcpSocket::new_v4().expect("socket is created");
  socket.bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).expect("bind a local port");
  (socket.local_addr().expect("local address of the socket"), socket)
}

/// Runs a download whose first answer is a 500 and returns what went to the log.
async fn logged_retry(name: Option<&str>) -> String {
  let seen = Seen::default();
  let server =
    serve(
      &seen,
      |index, _| {
        if index == 0 { text(500, "") } else { reply(200, &[], BODY) }
      },
    )
    .await;
  let (_dir, dest) = workspace();
  let log = SharedBuf::default();
  let mut download = download(&server.url("/"), &dest)
    .backoff(quick())
    .stderr(Output::writer(log.clone()));
  if let Some(name) = name {
    download = download.name(name);
  }
  fetch_ok(download).await;
  assert_eq!(std::fs::read(&dest).expect("file reads"), BODY);
  log.text()
}

/// Builds a response whose body is `chunks`, for tests of the watchdog.
fn response(
  chunks: impl Stream<Item = io::Result<Bytes>> + Send + 'static,
) -> reqwest::Response {
  reqwest::Response::from(hyper::Response::new(reqwest::Body::wrap_stream(chunks)))
}

/// Watchdog with `window` and `limit` whose alarm goes to `log`.
fn watchdog(window: Duration, limit: u64, log: &SharedBuf) -> Watchdog {
  Watchdog {
    window,
    limit,
    deadline: window_end(window),
    received: 0,
    alarm: "alarm\n".to_owned(),
    log: Output::writer(log.clone()),
  }
}

// Go: Test_downloadWithRetry "downloads and verifies digest", Test_downloadOnce
// "successful download writes file", TestFetchURL "downloads plain http url".
#[tokio::test]
async fn successful_downloads() {
  let cases: [(&str, Option<String>); 3] = [
    ("downloads and verifies digest", Some(digest(BODY))),
    ("successful download writes file", None),
    ("downloads plain http url", Some(digest(BODY).to_uppercase())),
  ];
  for (name, sha256) in cases {
    let seen = Seen::default();
    let server = serve(&seen, |_, headers| ranged(headers)).await;
    let (_dir, dest) = workspace();
    let mut download = download(&server.url("/asset"), &dest);
    if let Some(sha256) = sha256 {
      download = download.sha256(sha256);
    }
    fetch_ok(download).await;
    assert_eq!(std::fs::read(&dest).expect("file reads"), BODY, "{name}");
    assert_eq!(mode_of(&dest), 0o755, "{name}");
    assert!(!part_of(&dest).exists(), "{name}");
    assert_eq!(seen.ranges(), [None], "{name}");
  }
}

// Go: Test_downloadOnce "non-200 status errors", TestFetchURL "download failure surfaces
// error".
#[tokio::test]
async fn failed_status_errors() {
  let cases = [
    ("non-200 status errors", 403, "  nope \n", "HTTP status 403 Forbidden: nope"),
    ("download failure surfaces error", 500, "", "HTTP status 500 Internal Server Error"),
  ];
  for (name, status, body, want) in cases {
    let server = Server::start(move |_| async move { text(status, body) }.boxed()).await;
    let (_dir, dest) = workspace();
    let err = fetch_err(download(&server.url("/"), &dest).backoff(once())).await;
    assert!(matches!(err, Error::Status { .. }), "{name}: {err:?}");
    assert_eq!(err.to_string(), want, "{name}");
    assert!(!dest.exists(), "{name}");
  }
}

// Go: Test_downloadOnce "digest mismatch errors"; a fresh download is not retried.
#[tokio::test]
async fn digest_mismatch_of_a_fresh_download_stops() {
  let seen = Seen::default();
  let server = serve(&seen, |_, headers| ranged(headers)).await;
  let (_dir, dest) = workspace();
  let err = fetch_err(download(&server.url("/"), &dest).sha256("0".repeat(64))).await;
  let want =
    format!("sha256 mismatch: expected {}, received {}", "0".repeat(64), digest(BODY));
  assert_eq!(err.to_string(), want);
  assert_eq!(seen.all().len(), 1);
  assert!(!part_of(&dest).exists());
  assert!(!dest.exists());
}

// Go: Test_downloadOnce "open partial failure errors".
#[tokio::test]
async fn open_partial_failure_errors() {
  let server = Server::start(|_| async { text(200, "data") }.boxed()).await;
  let (dir, _) = workspace();
  let blocker = dir.path().join("file");
  std::fs::write(&blocker, "x").expect("file writes");
  let dest = blocker.join("asset.bin");
  let download =
    download(&server.url("/"), &dest).sha256(digest(b"data")).backoff(once());
  let err = fetch_err(download).await;
  assert!(err.to_string().starts_with("open partial file "), "{err}");
}

// Go: Test_downloadOnce "canceled during the attempt in mpb mode returns the context
// error"; the watchdog is off so only the token ends the hanging body.
#[tokio::test(start_paused = true)]
async fn canceled_during_the_attempt() {
  let server = Server::start(|_| async { hang(200, b"x") }.boxed()).await;
  let (_dir, dest) = workspace();
  let token = CancellationToken::new();
  let cancel = token.clone();
  tokio::spawn(async move {
    sleep(Duration::from_millis(50)).await;
    cancel.cancel();
  });
  let download =
    download(&server.url("/"), &dest).ci_mode(false).stall_timeout(Duration::ZERO);
  let err = download.run(&token).await.expect_err("download fails");
  assert!(matches!(err, Error::Canceled), "{err:?}");
  assert_eq!(err.to_string(), "canceled");
  assert!(!dest.exists());
}

// Go: Test_downloadOnceRequestError.
#[tokio::test]
async fn request_error() {
  let (addr, _socket) = refused();
  let url = format!(
    "http://agent7:p4ss@{addr}/asset?token=secret" // DevSkim: ignore DS137138
  );
  let url = Url::parse(&url).expect("URL parses");
  let (_dir, dest) = workspace();
  let log = SharedBuf::default();
  let download = download(&url, &dest)
    .backoff(Backoff::new().max_retries_time(Duration::from_secs(2)))
    .stderr(Output::writer(log.clone()));
  let err = fetch_err(download).await;
  assert!(matches!(err, Error::Http(_)), "{err:?}");
  let text = err.to_string();
  assert!(text.starts_with("HTTP request failed"), "{text}");
  let log = log.text();
  assert!(log.contains("download failed: HTTP request failed"), "{log}");
  for hidden in ["agent7", "p4ss", "secret"] {
    assert!(!text.contains(hidden), "{hidden}: {text}");
    assert!(!log.contains(hidden), "{hidden}: {log}");
  }
}

// Canceling while the headers are awaited gives Canceled even without retries left.
#[tokio::test(start_paused = true)]
async fn canceled_while_waiting_for_headers() {
  let server = Server::start(|_| std::future::pending::<Reply>().boxed()).await;
  let (_dir, dest) = workspace();
  let token = CancellationToken::new();
  let cancel = token.clone();
  tokio::spawn(async move {
    sleep(Duration::from_millis(50)).await;
    cancel.cancel();
  });
  let download = download(&server.url("/"), &dest).backoff(once());
  let err = download.run(&token).await.expect_err("download fails");
  assert!(matches!(err, Error::Canceled), "{err:?}");
}

// Go: Test_downloadOnceBadURL, Test_downloadWithRetry "empty url errors", TestFetchURL
// "empty url rejected" and "empty dest rejected", plus the checks of the settings.
#[tokio::test(start_paused = true)]
async fn invalid_settings_make_no_request() {
  let server = Server::start(|_| async { text(200, "data") }.boxed()).await;
  let url = server.url("/");
  let (_dir, dest) = workspace();
  let cases = [
    (
      "bad url",
      Download::new("ht!tp://invalid url with spaces", &dest),
      "URL does not parse",
    ),
    ("empty url", Download::new("", &dest), "URL does not parse"),
    (
      "ftp url",
      Download::new("ftp://example.com/a", &dest),
      "URL scheme ftp is not HTTP",
    ),
    ("empty dest", Download::new(url.as_str(), ""), "the destination has no file name"),
    ("root dest", Download::new(url.as_str(), "/"), "the destination has no file name"),
    ("short sha256", download(&url, &dest).sha256("abc"), "sha256 must be 64 hex digits"),
    ("non-hex sha256", download(&url, &dest).sha256("g".repeat(64)), "sha256 must be"),
    ("zero stall limit", download(&url, &dest).stall_limit(0), "zero stall limit"),
    (
      "zero connect timeout",
      download(&url, &dest).connect_timeout(Duration::ZERO),
      "zero",
    ),
    (
      "endless connect timeout",
      download(&url, &dest).connect_timeout(Duration::MAX),
      "100 years",
    ),
    (
      "connect timeout just over 100 years",
      download(&url, &dest).connect_timeout(LONGEST + Duration::from_nanos(1)),
      "100 years",
    ),
    (
      "zero backoff step",
      download(&url, &dest).backoff(Backoff::new().step(Duration::ZERO)),
      "backoff: ",
    ),
  ];
  for (name, download, want) in cases {
    let err = fetch_err(download.stderr(Output::Null)).await;
    assert!(matches!(err, Error::Invalid(_)), "{name}: {err:?}");
    let text = err.to_string();
    assert!(text.starts_with("invalid download settings: "), "{name}: {text}");
    assert!(text.contains(want), "{name}: {text}");
  }
  assert_eq!(server.accepted(), 0);
}

// Go: Test_downloadOnceCopyError.
#[tokio::test]
async fn body_read_error() {
  let server = Server::start(|_| async { cut(BODY.len(), &BODY[..4]) }.boxed()).await;
  let (_dir, dest) = workspace();
  let err = fetch_err(download(&server.url("/"), &dest).backoff(once())).await;
  assert!(matches!(err, Error::Http(_)), "{err:?}");
  assert!(!dest.exists());
  assert_eq!(std::fs::read(part_of(&dest)).expect("part reads"), &BODY[..4]);
}

// A write that a Tokio file still does in the background after a failed body ends
// before the retry measures the partial file, so the resume starts at the right byte.
#[tokio::test]
async fn background_write_ends_before_the_retry() {
  let seen = Seen::default();
  let server =
    serve(
      &seen,
      |index, headers| {
        if index == 0 { cut(BODY.len(), &BODY[..4]) } else { ranged(headers) }
      },
    )
    .await;
  let (_dir, dest) = workspace();
  let backoff = Backoff::new()
    .initial(Duration::from_millis(1))
    .step(Duration::from_millis(1))
    .cap(Duration::from_millis(1));
  let download = Download {
    open_part: delayed(),
    ..download(&server.url("/"), &dest).backoff(backoff)
  };
  fetch_ok(download).await;
  assert_eq!(std::fs::read(&dest).expect("file reads"), BODY);
  assert_eq!(seen.ranges(), [None, Some("bytes=4-".to_owned())]);
}

// Go: Test_downloadOnceRenameFailure.
#[tokio::test]
async fn rename_failure() {
  let server = Server::start(|_| async { text(200, "data") }.boxed()).await;
  let (_dir, dest) = workspace();
  std::fs::create_dir(&dest).expect("directory is created");
  let err = fetch_err(download(&server.url("/"), &dest).backoff(once())).await;
  assert!(err.to_string().starts_with("replace the destination "), "{err}");
  assert_eq!(mode_of(&part_of(&dest)), 0o600);
}

// Go: Test_downloadOnceParentCtxCanceledDuringCopy.
#[tokio::test(start_paused = true)]
async fn parent_canceled_during_copy() {
  let server = Server::start(|_| async { hang(200, b"x") }.boxed()).await;
  let (_dir, dest) = workspace();
  let token = CancellationToken::new();
  let cancel = token.clone();
  tokio::spawn(async move {
    sleep(Duration::from_millis(50)).await;
    cancel.cancel();
  });
  let download = download(&server.url("/"), &dest).no_progress(true);
  let err = download.run(&token).await.expect_err("download fails");
  assert!(matches!(err, Error::Canceled), "{err:?}");
}

/// Writer that cancels the token on its first write.
struct CancelOnWrite(CancellationToken);

impl io::Write for CancelOnWrite {
  fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
    self.0.cancel();
    Ok(buf.len())
  }

  fn flush(&mut self) -> io::Result<()> {
    Ok(())
  }
}

// A token canceled while the attempt fails, here by the stall alarm, gives Canceled
// even without retries left; the error status ends with no wait after the alarm.
#[tokio::test]
async fn canceled_during_a_failing_attempt() {
  for status in [200, 500] {
    let server = Server::start(move |_| async move { hang(status, b"x") }.boxed()).await;
    let (_dir, dest) = workspace();
    let token = CancellationToken::new();
    let download = download(&server.url("/"), &dest)
      .no_progress(true)
      .stall_timeout(Duration::from_millis(100))
      .stall_limit(1 << 20)
      .backoff(once())
      .stderr(Output::writer(CancelOnWrite(token.clone())));
    let err = download.run(&token).await.expect_err("download fails");
    assert!(matches!(err, Error::Canceled), "{status}: {err:?}");
    assert!(!dest.exists());
  }
}

/// Writer that cancels the token when a write contains `text`.
struct CancelOnText(CancellationToken, &'static str);

impl io::Write for CancelOnText {
  fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
    if String::from_utf8_lossy(buf).contains(self.1) {
      self.0.cancel();
    }
    Ok(buf.len())
  }

  fn flush(&mut self) -> io::Result<()> {
    Ok(())
  }
}

// The final bar line of a failed attempt writes to the caller's stderr and may cancel
// the token; the attempt judges the token after that line, so a mismatch of a resumed
// file, which is retried otherwise, gives Canceled. The removal of the old part before
// the request cannot cancel the token in a test, so the one decision at the end of the
// attempt is what guarantees that path.
#[tokio::test]
async fn canceled_by_the_final_bar_line_of_a_digest_mismatch() {
  let seen = Seen::default();
  let server = serve(&seen, |_, _| pausing()).await;
  let (_dir, dest) = workspace();
  std::fs::write(part_of(&dest), &BODY[..10]).expect("part writes");
  let token = CancellationToken::new();
  let download = download(&server.url("/"), &dest)
    .sha256("0".repeat(64))
    .ci_mode(true)
    .backoff(once())
    .stderr(Output::writer(CancelOnText(token.clone(), "20B/20B")));
  let err = download.run(&token).await.expect_err("download fails");
  assert!(matches!(err, Error::Canceled), "{err:?}");
  assert!(token.is_cancelled());
  assert!(!dest.exists());
}

// Go: Test_downloadOnceTransferStalledShortCircuit.
#[tokio::test]
async fn transfer_stalled() {
  let server = Server::start(|_| async { hang(200, b"x") }.boxed()).await;
  let (_dir, dest) = workspace();
  let log = SharedBuf::default();
  let download = download(&server.url("/"), &dest)
    .stall_timeout(Duration::from_millis(100))
    .stall_limit(1 << 20)
    .backoff(once())
    .stderr(Output::writer(log.clone()));
  let err = fetch_err(download).await;
  assert!(matches!(err, Error::Stalled { limit: 1_048_576, .. }), "{err:?}");
  assert_eq!(err.to_string(), "transfer stalled: fewer than 1048576 B in 100ms");
  let alarm = "==> asset.bin: transfer stalled (<1048576 B in 100ms), aborting\n";
  assert!(log.text().contains(alarm), "{}", log.text());
}

// Go: TestFetchURL "default client and name fallback" and the name prefix of Test_retry;
// an empty name is no name.
#[tokio::test]
async fn default_name_labels_the_retry_log() {
  let want = concat!(
    "==> asset.bin: download failed: ",
    "HTTP status 500 Internal Server Error, sleep "
  );
  for name in [None, Some("")] {
    let log = logged_retry(name).await;
    assert!(log.contains(want), "{name:?}: {log}");
  }
}

// The label set by name replaces the file name in the log lines.
#[tokio::test]
async fn name_labels_the_retry_log() {
  let log = logged_retry(Some("tool")).await;
  assert!(log.contains("==> tool: download failed: "), "{log}");
  assert!(!log.contains("asset.bin"), "{log}");
}

#[tokio::test]
async fn retry_sanitizes_terminal_writer_only() {
  for terminal in [true, false] {
    let seen = Seen::default();
    let server = serve(&seen, |index, _| {
      if index == 0 {
        text(503, "problem\u{1b}[2J\r\nnext\nlast\u{7}end")
      } else {
        reply(200, &[], BODY)
      }
    })
    .await;
    let (_dir, dest) = workspace();
    let log = SharedBuf::default();
    let download = download(&server.url("/"), &dest)
      .name("name\u{1b}[31m\r\nline\nend")
      .backoff(quick())
      .ci_mode(!terminal)
      .stderr(Output::writer(log.clone()));
    fetch_ok(download).await;
    assert_eq!(seen.all().len(), 2);
    let text = log.text();
    let retry = text.split("==> ").nth(1).expect("retry is logged");
    if terminal {
      assert!(retry.starts_with("name [31m\nline\nend: download failed: "), "{text:?}");
      assert!(retry.contains("problem [2J\nnext\nlast end, sleep "), "{text:?}");
      assert!(!retry.contains("\n\n"), "{text:?}");
    } else {
      assert!(
        retry.starts_with("name\u{1b}[31m\r\nline\nend: download failed: "),
        "{text:?}"
      );
      assert!(
        retry.contains("problem\u{1b}[2J\r\nnext\nlast\u{7}end, sleep "),
        "{text:?}"
      );
    }
  }
}

// Go: TestFetchURL "custom headers are applied"; a Range of the caller never reaches the
// server and the default User-Agent is added.
#[tokio::test]
async fn custom_headers_are_applied() {
  let seen = Seen::default();
  let server = serve(&seen, |_, headers| ranged(headers)).await;
  let (_dir, dest) = workspace();
  let mut headers = HeaderMap::new();
  headers.insert("x-test", HeaderValue::from_static("yes"));
  headers.insert(header::RANGE, HeaderValue::from_static("bytes=5-"));
  fetch_ok(download(&server.url("/"), &dest).headers(headers)).await;
  let all = seen.all();
  assert_eq!(all.len(), 1);
  assert_eq!(all[0].get("x-test").expect("X-Test is sent"), "yes");
  assert_eq!(all[0].get(header::USER_AGENT).expect("User-Agent is sent"), AGENT);
  assert!(all[0].get(header::RANGE).is_none());
  assert_eq!(std::fs::read(&dest).expect("file reads"), BODY);
}

// The User-Agent of the caller wins over the default.
#[tokio::test]
async fn user_agent_of_the_caller_wins() {
  let seen = Seen::default();
  let server = serve(&seen, |_, headers| ranged(headers)).await;
  let (_dir, dest) = workspace();
  let mut headers = HeaderMap::new();
  headers.insert(header::USER_AGENT, HeaderValue::from_static("custom/1"));
  fetch_ok(download(&server.url("/"), &dest).headers(headers)).await;
  assert_eq!(
    seen.all()[0].get(header::USER_AGENT).expect("User-Agent is sent"),
    "custom/1"
  );
}

// Credentials are marked sensitive and Range is dropped when the headers are set.
#[test]
fn headers_hide_credentials_and_drop_range() {
  let mut headers = HeaderMap::new();
  headers.insert(header::AUTHORIZATION, HeaderValue::from_static("Bearer secret"));
  headers.insert(header::PROXY_AUTHORIZATION, HeaderValue::from_static("Basic secret"));
  headers.insert("x-other", HeaderValue::from_static("plain"));
  headers.insert(header::RANGE, HeaderValue::from_static("bytes=1-"));
  let url = "http://localhost/"; // DevSkim: ignore DS137138,DS162092
  let download = Download::new(url, "/d/a").headers(headers);
  assert!(download.headers[header::AUTHORIZATION].is_sensitive());
  assert!(download.headers[header::PROXY_AUTHORIZATION].is_sensitive());
  assert!(!download.headers["x-other"].is_sensitive());
  assert!(download.headers.get(header::RANGE).is_none());
}

// Go: TestFetchURL "canceled context in mpb mode returns the context error".
#[tokio::test(start_paused = true)]
async fn already_canceled_token_makes_no_request() {
  let server = Server::start(|_| async { text(200, "data") }.boxed()).await;
  let (_dir, dest) = workspace();
  let token = CancellationToken::new();
  token.cancel();
  let err = download(&server.url("/"), &dest).ci_mode(false).run(&token).await;
  assert!(matches!(err, Err(Error::Canceled)), "{err:?}");
  assert_eq!(server.accepted(), 0);
}

#[tokio::test(start_paused = true)]
async fn noop_watchdog_cleans_forced_terminal_alarm() {
  for (ci_mode, inherited, null) in [
    (Some(false), false, false),
    (Some(false), true, false),
    (Some(false), false, true),
    (None, false, false),
    (Some(true), false, false),
  ] {
    let out = SharedBuf::default();
    let stderr = if inherited {
      Output::Inherit
    } else if null {
      Output::Null
    } else {
      Output::writer(out.clone())
    };
    let timeouts = super::Timeouts::default();
    let job = super::Job {
      stale: false.into(),
      client: super::net::api_client_with(&timeouts, Proxy::Direct)
        .expect("client builds"),
      timeouts,
      url: Url::parse("http://localhost/") // DevSkim: ignore DS137138,DS162092
        .expect("URL parses"),
      headers: HeaderMap::new(),
      dest: PathBuf::from("asset"),
      part: PathBuf::from(".asset.part"),
      name: "a\x1b[2J\r\nb\n\x07".to_owned(),
      mode: super::DEFAULT_MODE,
      sha256: None,
      stall_timeout: Duration::from_millis(160),
      stall_limit: 1,
      ci_mode,
      no_progress: true,
      stderr: super::SharedOutput::stderr(stderr),
      open_part: Arc::new(open_part),
      set_mode: Arc::new(|path, mode| std::fs::set_permissions(path, mode)),
    };
    crate::progress::tests::with_test_stderr(out.clone(), async {
      let bar = Progress::new().disabled(true).start(&CancellationToken::new());
      let mut watch = job.watchdog(&bar);
      sleep(Duration::from_millis(170)).await;
      assert!(matches!(watch.judge(), Err(Error::Stalled { .. })));
    })
    .await;
    let name = if ci_mode == Some(false) { "a [2J\nb\n " } else { "a\x1b[2J\r\nb\n\x07" };
    let expected = if null {
      String::new()
    } else {
      format!("==> {name}: transfer stalled (<1 B in 160ms), aborting\n")
    };
    assert_eq!(out.text(), expected);
  }
}

#[tokio::test(start_paused = true)]
async fn alarm_appears_above_the_attempt_on_a_terminal_writer() {
  let out = SharedBuf::default();
  let other = SharedBuf::default();
  let bar = Progress::new()
    .ci_mode(false)
    .stderr(Output::writer(out.clone()))
    .elements(&[Element::Bytes])
    .start(&CancellationToken::new());
  bar.add_bytes(5);
  let timeouts = super::Timeouts::default();
  let job = super::Job {
    stale: false.into(),
    client: super::net::api_client_with(&timeouts, Proxy::Direct).expect("client builds"),
    timeouts,
    url: Url::parse("http://localhost/") // DevSkim: ignore DS137138,DS162092
      .expect("URL parses"),
    headers: HeaderMap::new(),
    dest: PathBuf::from("asset"),
    part: PathBuf::from(".asset.part"),
    name: "asset".to_owned(),
    mode: super::DEFAULT_MODE,
    sha256: None,
    stall_timeout: Duration::from_millis(160),
    stall_limit: 1,
    ci_mode: Some(false),
    no_progress: false,
    stderr: super::SharedOutput::stderr(Output::writer(other.clone())),
    open_part: Arc::new(open_part),
    set_mode: Arc::new(|path, mode| std::fs::set_permissions(path, mode)),
  };
  let mut watch = job.watchdog(&bar);
  sleep(Duration::from_millis(170)).await;
  assert!(matches!(watch.judge(), Err(Error::Stalled { .. })));
  bar.finish(Some(&io::Error::other("stalled")));
  assert_eq!(
    out.text(),
    concat!(
      "5B\r\x1b[2K==> asset: transfer stalled (<1 B in 160ms), aborting\n",
      "5B\r\x1b[2K5B [failed]\n"
    )
  );
  assert_eq!(other.text(), "");
}

// Go: Test_watchdog "stall detected aborts transfer".
#[tokio::test(start_paused = true)]
async fn watchdog_detects_a_stall() {
  let log = SharedBuf::default();
  let mut watchdog = watchdog(Duration::from_millis(20), 1, &log);
  let mut body = response(stream::pending::<io::Result<Bytes>>());
  let err = watchdog.chunk(&mut body).await.expect_err("the body stalls");
  assert!(matches!(err, Error::Stalled { limit: 1, .. }), "{err:?}");
  assert_eq!(log.text(), "alarm\n");
}

// Go: Test_watchdogProgressUpdates.
#[tokio::test(start_paused = true)]
async fn watchdog_lets_a_steady_body_through() {
  let log = SharedBuf::default();
  let mut watchdog = watchdog(Duration::from_millis(15), 1, &log);
  let chunks = stream::unfold(0, |sent| async move {
    if sent == 20 {
      return None;
    }
    sleep(Duration::from_millis(5)).await;
    Some((Ok::<_, io::Error>(Bytes::from_static(b"x")), sent + 1))
  });
  let mut body = response(chunks);
  let mut read = 0;
  while let Some(chunk) = watchdog.chunk(&mut body).await.expect("no stall") {
    read += chunk.len();
  }
  assert_eq!(read, 20);
  assert_eq!(log.text(), "");
}

// A window that ended is judged even when the next chunk is ready, so a consumer that
// is slow between the reads cannot hide a low speed.
#[tokio::test(start_paused = true)]
async fn watchdog_judges_the_window_before_a_ready_chunk() {
  let log = SharedBuf::default();
  let mut watchdog = watchdog(Duration::from_millis(15), 10, &log);
  let chunks = stream::iter((0..5).map(|_| Ok::<_, io::Error>(Bytes::from_static(b"x"))));
  let mut body = response(chunks);
  let first = watchdog.chunk(&mut body).await.expect("the first window is open");
  assert_eq!(first.map(|chunk| chunk.len()), Some(1));
  sleep(Duration::from_millis(20)).await;
  let err = watchdog.chunk(&mut body).await.expect_err("the window ended slow");
  assert!(matches!(err, Error::Stalled { limit: 10, .. }), "{err:?}");
  assert_eq!(log.text(), "alarm\n");
}

// A chunk that becomes ready exactly when its window ends belongs to the next window,
// so the empty window is judged first.
#[tokio::test(start_paused = true)]
async fn watchdog_judges_the_window_before_a_chunk_ready_with_its_end() {
  let log = SharedBuf::default();
  let mut watchdog = watchdog(Duration::from_millis(20), 1, &log);
  let chunks = stream::once(async {
    sleep(Duration::from_millis(20)).await;
    Ok::<_, io::Error>(Bytes::from_static(b"x"))
  });
  let mut body = response(chunks);
  let err = watchdog.chunk(&mut body).await.expect_err("the first window is empty");
  assert!(matches!(err, Error::Stalled { limit: 1, .. }), "{err:?}");
  assert_eq!(log.text(), "alarm\n");
}

// The timer is rounded up to a millisecond: a chunk that is ready after the true end of
// the window but before the timer belongs to the next window, so the empty one fails.
#[tokio::test(start_paused = true)]
async fn watchdog_judges_the_window_in_the_chunk_branch() {
  let log = SharedBuf::default();
  // The window ends between two milliseconds of the timer wheel.
  advance(Duration::from_micros(500)).await;
  let mut watchdog = watchdog(Duration::from_millis(20), 1, &log);
  let chunks = stream::once(async {
    advance(Duration::from_millis(20) + Duration::from_micros(1)).await;
    Ok::<_, io::Error>(Bytes::from_static(b"x"))
  });
  let mut body = response(chunks);
  let err = watchdog.chunk(&mut body).await.expect_err("the first window is empty");
  assert!(matches!(err, Error::Stalled { limit: 1, .. }), "{err:?}");
  assert_eq!(log.text(), "alarm\n");
}

// A read error that arrives after the end of an underfed window is judged as a stall,
// not as the read error.
#[tokio::test(start_paused = true)]
async fn watchdog_judges_the_window_before_a_read_error() {
  let log = SharedBuf::default();
  advance(Duration::from_micros(500)).await;
  let mut watchdog = watchdog(Duration::from_millis(20), 1, &log);
  let chunks = stream::once(async {
    advance(Duration::from_millis(20) + Duration::from_micros(1)).await;
    Err::<Bytes, _>(io::Error::other("reset"))
  });
  let mut body = response(chunks);
  let err = watchdog.chunk(&mut body).await.expect_err("the first window is empty");
  assert!(matches!(err, Error::Stalled { limit: 1, .. }), "{err:?}");
  assert_eq!(log.text(), "alarm\n");
}

// Every window passed in a pause is judged by its own bytes: the first one had enough,
// the empty ones after it did not.
#[tokio::test(start_paused = true)]
async fn watchdog_judges_each_window_of_a_pause() {
  let log = SharedBuf::default();
  let mut watchdog = watchdog(Duration::from_millis(20), 1, &log);
  let chunks = stream::iter((0..5).map(|_| Ok::<_, io::Error>(Bytes::from_static(b"x"))));
  let mut body = response(chunks);
  let first = watchdog.chunk(&mut body).await.expect("the first window is open");
  assert_eq!(first.map(|chunk| chunk.len()), Some(1));
  sleep(Duration::from_millis(50)).await;
  let err = watchdog.chunk(&mut body).await.expect_err("an empty window passed");
  assert!(matches!(err, Error::Stalled { limit: 1, .. }), "{err:?}");
  assert_eq!(log.text(), "alarm\n");
}

// A body that is always ready never lets the timer run on a single-threaded runtime,
// so the end of the window is judged by the clock.
#[tokio::test]
async fn watchdog_judges_a_body_that_is_always_ready() {
  let log = SharedBuf::default();
  let mut watchdog = watchdog(Duration::from_millis(20), 1 << 40, &log);
  let chunks = stream::repeat_with(|| Ok::<_, io::Error>(Bytes::from_static(b"x")));
  let mut body = response(chunks);
  let read = async {
    while watchdog.chunk(&mut body).await?.is_some() {}
    Ok(())
  };
  let err = timeout(Duration::from_secs(30), read)
    .await
    .expect("the watchdog fires")
    .expect_err("the speed is far below the limit");
  assert!(matches!(err, Error::Stalled { .. }), "{err:?}");
  assert_eq!(log.text(), "alarm\n");
}

// A window too long to end turns the watchdog off instead of overflowing the clock.
#[tokio::test]
async fn endless_stall_window_downloads() {
  let server = Server::start(|_| async { reply(200, &[], BODY) }.boxed()).await;
  let (_dir, dest) = workspace();
  fetch_ok(download(&server.url("/"), &dest).stall_timeout(Duration::MAX)).await;
  assert_eq!(std::fs::read(&dest).expect("file reads"), BODY);
}

// The watchdog of a window too long to end never fires.
#[tokio::test(start_paused = true)]
async fn endless_stall_window_never_fires() {
  let log = SharedBuf::default();
  let mut watchdog = watchdog(Duration::MAX, 1, &log);
  let mut body = response(stream::pending::<io::Result<Bytes>>());
  let waited = timeout(Duration::from_secs(3600), watchdog.chunk(&mut body)).await;
  assert!(waited.is_err(), "the read is still waiting");
  assert_eq!(log.text(), "");
}

// A complete partial file published on 416 is opened and synced again first, since an
// earlier sync of it may have failed.
#[tokio::test]
async fn complete_partial_is_synced_before_416_publishes_it() {
  let cases = [(Fault::Open, "open partial file "), (Fault::Sync, "sync partial file ")];
  for (fault, want) in cases {
    let server = Server::start(|_| {
      async { reply(416, &[("content-range", "bytes */20")], b"") }.boxed()
    })
    .await;
    let (_dir, dest) = workspace();
    std::fs::write(part_of(&dest), BODY).expect("part writes");
    let download = Download {
      open_part: faulty(fault),
      ..download(&server.url("/"), &dest).sha256(digest(BODY)).backoff(once())
    };
    let err = fetch_err(download).await;
    assert!(err.to_string().starts_with(want), "{err}");
    assert!(!dest.exists(), "{want}");
  }
}

// A zero window turns the watchdog off.
#[tokio::test(start_paused = true)]
async fn disabled_watchdog_never_fires() {
  let log = SharedBuf::default();
  let mut watchdog = watchdog(Duration::ZERO, 1, &log);
  let mut body = response(stream::pending::<io::Result<Bytes>>());
  let waited = timeout(Duration::from_secs(3600), watchdog.chunk(&mut body)).await;
  assert!(waited.is_err(), "the read is still waiting");
  assert_eq!(log.text(), "");
}

// A failed background write of a Tokio file reaches the sync of the partial file.
#[tokio::test]
async fn sync_reports_a_failed_write() {
  let file =
    std::fs::OpenOptions::new().write(true).open("/dev/full").expect("/dev/full opens");
  let mut part: Box<dyn PartFile> = Box::new(tokio::fs::File::from_std(file));
  // The file takes the data at once and writes it in the background.
  part.write_all(b"data").await.expect("the write is deferred");
  let err = part.sync().await.expect_err("the sync reports the write");
  assert_eq!(err.kind(), io::ErrorKind::StorageFull);
}

// Go: Test_sha256File.
#[tokio::test]
async fn sha256_file_cases() {
  let dir = TempDir::new().expect("temporary directory");
  let file = dir.path().join("file");
  std::fs::write(&file, b"hello").expect("file writes");
  let want = digest(b"hello");
  assert_eq!(sha256_file(&file).await.expect("hash"), want, "computes digest");
  let missing = sha256_file(&dir.path().join("missing")).await.expect_err("missing");
  assert_eq!(missing.kind(), io::ErrorKind::NotFound, "missing file errors");
  sha256_file(dir.path()).await.expect_err("unreadable source surfaces io error");
}

// Go: Test_fileExists.
#[tokio::test]
async fn file_exists_cases() {
  let dir = TempDir::new().expect("temporary directory");
  let executable = dir.path().join("tool");
  std::fs::write(&executable, "x").expect("file writes");
  std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o755))
    .expect("mode is set");
  let plain = dir.path().join("plain");
  std::fs::write(&plain, "x").expect("file writes");
  let cases = [
    ("executable file returns true", executable, true),
    ("non-executable file returns true", plain, true),
    ("directory returns false", dir.path().to_owned(), false),
    ("missing path returns false", dir.path().join("missing"), false),
  ];
  for (name, path, want) in cases {
    assert_eq!(file_exists(&path).await, want, "{name}");
  }
}

// Go: Test_downloadOnce_ciProgress.
#[tokio::test]
async fn ci_progress_with_known_size() {
  let server = Server::start(|_| async { reply(200, &[], BODY) }.boxed()).await;
  let (_dir, dest) = workspace();
  let log = SharedBuf::default();
  let download =
    download(&server.url("/"), &dest).ci_mode(true).stderr(Output::writer(log.clone()));
  fetch_ok(download).await;
  assert_eq!(std::fs::read(&dest).expect("file reads"), BODY);
}

// Go: Test_downloadOnce_ciProgress_unknownTotal.
#[tokio::test]
async fn ci_progress_with_unknown_size() {
  let server =
    Server::start(|_| async { slow(200, Some(5), Duration::from_millis(1)) }.boxed())
      .await;
  let (_dir, dest) = workspace();
  let log = SharedBuf::default();
  let download =
    download(&server.url("/"), &dest).ci_mode(true).stderr(Output::writer(log.clone()));
  fetch_ok(download).await;
  assert_eq!(std::fs::read(&dest).expect("file reads"), b"xxxxx");
}

// Go: Test_downloadResumesFromPartial; within one run no checksum is needed.
#[tokio::test]
async fn resumes_from_partial() {
  let seen = Seen::default();
  let server =
    serve(
      &seen,
      |index, headers| {
        if index == 0 { cut(BODY.len(), &BODY[..10]) } else { ranged(headers) }
      },
    )
    .await;
  let (_dir, dest) = workspace();
  fetch_ok(download(&server.url("/"), &dest).backoff(quick())).await;
  assert_eq!(std::fs::read(&dest).expect("file reads"), BODY);
  assert_eq!(seen.ranges(), [None, Some("bytes=10-".to_owned())]);
  assert!(!part_of(&dest).exists());
}

// Go: Test_downloadResetsPartialOn200.
#[tokio::test]
async fn resets_partial_on_200() {
  let seen = Seen::default();
  let server = serve(&seen, |_, _| reply(200, &[], BODY)).await;
  let (_dir, dest) = workspace();
  std::fs::write(part_of(&dest), b"stale").expect("part writes");
  fetch_ok(download(&server.url("/"), &dest).sha256(digest(BODY))).await;
  assert_eq!(std::fs::read(&dest).expect("file reads"), BODY);
  assert_eq!(seen.ranges(), [Some("bytes=5-".to_owned())]);
}

// Go: Test_downloadNoResumeSingleAttempt.
#[tokio::test]
async fn no_resume_single_attempt() {
  let seen = Seen::default();
  let server = serve(&seen, |_, headers| ranged(headers)).await;
  let (_dir, dest) = workspace();
  fetch_ok(download(&server.url("/"), &dest).sha256(digest(BODY))).await;
  assert_eq!(seen.ranges(), [None]);
  assert!(!part_of(&dest).exists());
}

// Go: Test_downloadDropsPartialOn416.
#[tokio::test]
async fn drops_partial_on_416() {
  let server = Server::start(|_| async { text(416, "") }.boxed()).await;
  let (_dir, dest) = workspace();
  std::fs::write(part_of(&dest), b"stale").expect("part writes");
  let download = download(&server.url("/"), &dest).sha256(digest(BODY)).backoff(once());
  let err = fetch_err(download).await;
  assert_eq!(err.to_string(), "HTTP status 416 Range Not Satisfiable");
  assert!(!part_of(&dest).exists());
}

// A complete partial file left before the replacement is published on 416.
#[tokio::test]
async fn complete_partial_is_published_on_416() {
  let seen = Seen::default();
  let server =
    serve(&seen, |_, _| reply(416, &[("content-range", "bytes */20")], b"")).await;
  let (_dir, dest) = workspace();
  std::fs::write(part_of(&dest), BODY).expect("part writes");
  fetch_ok(download(&server.url("/"), &dest).sha256(digest(BODY)).backoff(once())).await;
  assert_eq!(std::fs::read(&dest).expect("file reads"), BODY);
  assert_eq!(seen.ranges(), [Some("bytes=20-".to_owned())]);
}

// A 206 that does not continue the partial file drops it.
#[tokio::test]
async fn mismatched_content_range_drops_the_partial() {
  let cases = [
    ("wrong start", Some("bytes 0-19/20"), "Some(\"bytes 0-19/20\")"),
    ("stops short", Some("bytes 10-14/20"), "Some(\"bytes 10-14/20\")"),
    ("no header", None, "None"),
  ];
  for (name, range, shown) in cases {
    let want = format!("Content-Range {shown} does not run from byte 10 to the end");
    let server = Server::start(move |_| {
      let reply = match range {
        Some(range) => reply(206, &[("content-range", range)], BODY),
        None => reply(206, &[], BODY),
      };
      async move { reply }.boxed()
    })
    .await;
    let (_dir, dest) = workspace();
    std::fs::write(part_of(&dest), &BODY[..10]).expect("part writes");
    let download = download(&server.url("/"), &dest).sha256(digest(BODY)).backoff(once());
    let err = fetch_err(download).await;
    assert!(matches!(err, Error::Range { offset: 10, .. }), "{name}: {err:?}");
    assert_eq!(err.to_string(), want, "{name}");
    assert!(!part_of(&dest).exists(), "{name}");
  }
}

// A mismatch after a resume starts over from the first byte.
#[tokio::test]
async fn resumed_mismatch_starts_over() {
  let seen = Seen::default();
  let server = serve(&seen, |_, headers| ranged(headers)).await;
  let (_dir, dest) = workspace();
  std::fs::write(part_of(&dest), b"XXXXXXXXXX").expect("part writes");
  fetch_ok(download(&server.url("/"), &dest).sha256(digest(BODY)).backoff(quick())).await;
  assert_eq!(std::fs::read(&dest).expect("file reads"), BODY);
  assert_eq!(seen.ranges(), [Some("bytes=10-".to_owned()), None]);
}

// Without a checksum a partial file of an earlier run is removed, not resumed.
#[tokio::test]
async fn stale_partial_without_sha256_is_removed() {
  let seen = Seen::default();
  let server = serve(&seen, |_, headers| ranged(headers)).await;
  let (_dir, dest) = workspace();
  std::fs::write(part_of(&dest), b"XXXXXXXXXX").expect("part writes");
  fetch_ok(download(&server.url("/"), &dest)).await;
  assert_eq!(std::fs::read(&dest).expect("file reads"), BODY);
  assert_eq!(seen.ranges(), [None]);
}

// Settings that fail and a canceled token leave the partial file of an earlier run.
#[tokio::test(start_paused = true)]
async fn stale_partial_survives_a_run_that_never_starts() {
  let server = Server::start(|_| async { text(200, "data") }.boxed()).await;
  let (_dir, dest) = workspace();
  std::fs::write(part_of(&dest), b"XXXXXXXXXX").expect("part writes");
  let zero_step = Backoff::new().step(Duration::ZERO);
  let err = fetch_err(download(&server.url("/"), &dest).backoff(zero_step)).await;
  assert!(matches!(err, Error::Invalid(_)), "{err:?}");
  let token = CancellationToken::new();
  token.cancel();
  let err = download(&server.url("/"), &dest).run(&token).await;
  assert!(matches!(err, Err(Error::Canceled)), "{err:?}");
  assert_eq!(std::fs::read(part_of(&dest)).expect("part reads"), b"XXXXXXXXXX");
  assert_eq!(server.accepted(), 0);
}

// A stale partial path that cannot be removed fails every attempt before any request.
#[tokio::test(start_paused = true)]
async fn stale_partial_that_cannot_be_removed() {
  let server = Server::start(|_| async { text(200, "data") }.boxed()).await;
  let (_dir, dest) = workspace();
  std::fs::create_dir(part_of(&dest)).expect("directory is created");
  let log = SharedBuf::default();
  let download = download(&server.url("/"), &dest)
    .backoff(Backoff::new().max_retries_time(Duration::from_secs(30)))
    .stderr(Output::writer(log.clone()));
  let err = fetch_err(download).await;
  assert!(err.to_string().starts_with("remove stale partial file "), "{err}");
  let tries = log.text().matches("download failed: remove stale partial file ").count();
  assert!(tries >= 2, "{tries} retries: {}", log.text());
  assert_eq!(server.accepted(), 0);
}

// Go: Test_downloadResumeSeedsCIRenderer.
#[tokio::test]
async fn resume_seeds_ci_renderer() {
  let seen = Seen::default();
  let server = serve(&seen, |_, _| pausing()).await;
  let (_dir, dest) = workspace();
  std::fs::write(part_of(&dest), &BODY[..10]).expect("part writes");
  let log = SharedBuf::default();
  let download = download(&server.url("/"), &dest)
    .sha256(digest(BODY))
    .ci_mode(true)
    .stderr(Output::writer(log.clone()));
  fetch_ok(download).await;
  assert_eq!(std::fs::read(&dest).expect("file reads"), BODY);
  assert_eq!(seen.ranges(), [Some("bytes=10-".to_owned())]);
  let log = log.text();
  let last = log.lines().last().expect("the bar printed lines");
  assert!(last.starts_with("20B/20B"), "{log}");
}

// The credentials of the URL go to the server as Basic authorization, decoded first.
#[tokio::test]
async fn userinfo_becomes_basic_authorization() {
  let cases = [
    ("name and password", "agent7", Some("p4ss"), "agent7:p4ss"),
    ("percent-encoded", "us%40er", Some("p%3Ass%20w"), "us@er:p:ss w"),
    ("name only", "agent7", None, "agent7:"),
    ("password only", "", Some("p4ss"), ":p4ss"),
  ];
  for (name, user, password, want) in cases {
    let seen = Seen::default();
    let server = serve(&seen, |_, headers| ranged(headers)).await;
    let (_dir, dest) = workspace();
    let mut url = server.url("/asset");
    url.set_username(user).expect("name is set");
    url.set_password(password).expect("password is set");
    fetch_ok(download(&url, &dest)).await;
    assert_eq!(std::fs::read(&dest).expect("file reads"), BODY, "{name}");
    let all = seen.all();
    let sent = all[0].get(header::AUTHORIZATION).expect("Authorization is sent");
    assert_eq!(sent, &format!("Basic {}", base64(want.as_bytes())), "{name}");
  }
}

// An Authorization of the caller is kept, and the credentials of the URL are dropped.
#[tokio::test]
async fn authorization_of_the_caller_beats_userinfo() {
  let seen = Seen::default();
  let server = serve(&seen, |_, headers| ranged(headers)).await;
  let (_dir, dest) = workspace();
  let mut url = server.url("/asset");
  url.set_username("agent7").expect("name is set");
  url.set_password(Some("p4ss")).expect("password is set");
  let mut headers = HeaderMap::new();
  headers.insert(header::AUTHORIZATION, HeaderValue::from_static("Bearer token"));
  fetch_ok(download(&url, &dest).headers(headers)).await;
  let all = seen.all();
  assert_eq!(all[0].get(header::AUTHORIZATION).expect("sent"), "Bearer token");
}

// A URL without credentials sends no Authorization.
#[tokio::test]
async fn no_userinfo_sends_no_authorization() {
  let seen = Seen::default();
  let server = serve(&seen, |_, headers| ranged(headers)).await;
  let (_dir, dest) = workspace();
  fetch_ok(download(&server.url("/asset"), &dest)).await;
  assert!(seen.all()[0].get(header::AUTHORIZATION).is_none());
}

// The vectors of RFC 4648 section 10.
#[test]
fn base64_vectors() {
  let cases = [
    ("", ""),
    ("f", "Zg=="),
    ("fo", "Zm8="),
    ("foo", "Zm9v"),
    ("foob", "Zm9vYg=="),
    ("fooba", "Zm9vYmE="),
    ("foobar", "Zm9vYmFy"),
  ];
  for (data, want) in cases {
    assert_eq!(base64(data.as_bytes()), want, "{data:?}");
  }
}

// Only a partial file of the given owner is resumed and touched; a file of another user
// cannot be made without root, so the owner passed in stands for the current user.
#[test]
fn partial_of_another_user_is_not_resumed() {
  let (_dir, dest) = workspace();
  let part = part_of(&dest);
  std::fs::write(&part, &BODY[..10]).expect("part writes");
  let owner = std::fs::metadata(&part).expect("metadata").uid();
  assert_eq!(partial_size(&part, owner), 10);
  assert_eq!(mode_of(&part), 0o600);
  let open = std::fs::Permissions::from_mode(0o644);
  std::fs::set_permissions(&part, open).expect("mode is set");
  assert_eq!(partial_size(&part, owner + 1), 0);
  assert_eq!(mode_of(&part), 0o644);
}

// Go: Test_partPath; the name never changes the partial file.
#[test]
fn part_path_cases() {
  let cases = [
    ("hidden name next to dest", "/d/tool.bin", Some("/d/.tool.bin.part")),
    ("relative dest", "asset.bin", Some(".asset.bin.part")),
    ("no file name", "/", None),
  ];
  for (name, dest, want) in cases {
    let got = part_path(Path::new(dest)).map(|(part, _)| part);
    assert_eq!(got, want.map(PathBuf::from), "{name}");
  }
}

// Go: Test_resolveTotal.
#[test]
fn resolve_total_cases() {
  let cases = [
    ("no resume returns content length", false, 0, Some(50), None, 50),
    ("no resume unknown length", false, 0, None, None, 0),
    (
      "resume prefers content-range total",
      true,
      20,
      Some(30),
      Some("bytes 20-49/50"),
      50,
    ),
    ("resume adds existing when no range", true, 20, Some(30), None, 50),
    ("resume unknown length returns unknown", true, 20, None, Some("bytes 20-49/*"), 0),
    ("resume huge length saturates", true, 20, Some(u64::MAX), None, u64::MAX),
  ];
  for (name, resume, existing, length, range, want) in cases {
    assert_eq!(resolve_total(resume, existing, length, range), want, "{name}");
  }
}

// Go: Test_parseContentRangeTotal.
#[test]
fn content_range_total_cases() {
  let cases = [
    ("bytes 0-9/100", Some(100)),
    ("bytes 0-9/*", None),
    ("malformed-without-slash", None),
    ("", None),
  ];
  for (range, want) in cases {
    assert_eq!(content_range_total(range), want, "{range:?}");
  }
}

// The start and the end of a 206 range are both checked.
#[test]
fn range_end_cases() {
  let cases = [
    ("continues to the end", "bytes 10-19/20", Some(20)),
    ("unit in capitals", "BYTES 10-19/20", Some(20)),
    ("unit with a capital", "Bytes 10-19/20", Some(20)),
    ("multibyte character inside the unit", "byte€10-19/20", None),
    ("unknown total", "bytes 10-19/*", None),
    ("wrong start", "bytes 0-19/20", None),
    ("stops short", "bytes 10-14/20", None),
    ("end before start", "bytes 10-4/5", None),
    ("largest end", "bytes 10-18446744073709551615/20", None),
    ("largest end and bad total", "bytes 10-18446744073709551615/x", None),
    ("no unit", "10-19/20", None),
    ("no total", "bytes 10-19", None),
    ("no end", "bytes 10/20", None),
    ("end not a number", "bytes 10-x/20", None),
    ("start not a number", "bytes x-19/20", None),
  ];
  for (name, range, want) in cases {
    assert_eq!(range_end(range, 10), want, "{name}");
  }
}

// The size of a 416 range.
#[test]
fn unsatisfied_size_cases() {
  let cases = [
    ("bytes */20", Some(20)),
    ("BYTES */20", Some(20)),
    ("Bytes */20", Some(20)),
    ("bytes 0-1/20", None),
    ("bytes */x", None),
    ("short", None),
  ];
  for (range, want) in cases {
    assert_eq!(unsatisfied_size(range), want, "{range:?}");
  }
}

// Go: Test_downloadOnceDigestFileError.
#[tokio::test]
async fn digest_file_error() {
  let server = Server::start(|_| async { reply(200, &[], BODY) }.boxed()).await;
  let (_dir, dest) = workspace();
  let download = Download {
    open_part: faulty(Fault::RemoveOnSync),
    ..download(&server.url("/"), &dest).sha256(digest(BODY)).backoff(once())
  };
  let err = fetch_err(download).await;
  assert!(err.to_string().starts_with("hash partial file "), "{err}");
}

// Go: Test_downloadOnceSyncError, Test_downloadOnceChmodError and a write failure.
#[tokio::test]
async fn partial_file_failures() {
  let cases = [
    (Fault::Sync, "sync partial file "),
    (Fault::RemoveOnSync, "set mode of partial file "),
    (Fault::Write, "write partial file "),
  ];
  for (fault, want) in cases {
    let server = Server::start(|_| async { reply(200, &[], BODY) }.boxed()).await;
    let (_dir, dest) = workspace();
    let download = Download {
      open_part: faulty(fault),
      ..download(&server.url("/"), &dest).backoff(once())
    };
    let err = fetch_err(download).await;
    assert!(matches!(err, Error::Io { .. }), "{want}: {err:?}");
    assert!(err.to_string().starts_with(want), "{err}");
  }
}

// A token canceled after the body keeps the destination untouched.
#[tokio::test]
async fn cancel_before_the_replacement_keeps_the_partial() {
  let server = Server::start(|_| async { reply(200, &[], BODY) }.boxed()).await;
  let (_dir, dest) = workspace();
  let token = CancellationToken::new();
  let download = Download {
    open_part: faulty(Fault::CancelOnSync(token.clone())),
    ..download(&server.url("/"), &dest).mode(0o640)
  };
  let err = download.run(&token).await.expect_err("download fails");
  assert!(matches!(err, Error::Canceled), "{err:?}");
  assert!(!dest.exists());
  assert_eq!(std::fs::read(part_of(&dest)).expect("part reads"), BODY);
  assert_eq!(mode_of(&part_of(&dest)), 0o600);
}

// The final mode is set as given, and the partial file is private until then.
#[tokio::test]
async fn modes_of_the_partial_and_final_file() {
  let server = Server::start(|_| async { reply(200, &[], BODY) }.boxed()).await;
  let (dir, dest) = workspace();
  fetch_ok(download(&server.url("/"), &dest).mode(0o640)).await;
  assert_eq!(mode_of(&dest), 0o640);
  let part = dir.path().join(".other.part");
  drop(open_part(&part, false).expect("partial file opens"));
  assert_eq!(mode_of(&part), 0o600);
  let old = dir.path().join(".old.part");
  std::fs::write(&old, b"x").expect("part writes");
  std::fs::set_permissions(&old, std::fs::Permissions::from_mode(0o644))
    .expect("mode is set");
  drop(open_part(&old, true).expect("partial file opens"));
  assert_eq!(mode_of(&old), 0o600);
  let missing =
    open_part(&dir.path().join(".missing.part"), true).err().expect("no file");
  assert_eq!(missing.kind(), io::ErrorKind::NotFound);
}

// A link planted at the path of the partial file is replaced, not followed.
#[tokio::test]
async fn link_at_the_partial_path_is_not_followed() {
  let seen = Seen::default();
  let server = serve(&seen, |_, headers| ranged(headers)).await;
  let (dir, dest) = workspace();
  let victim = dir.path().join("victim");
  std::fs::write(&victim, b"keep me").expect("file writes");
  std::os::unix::fs::symlink(&victim, part_of(&dest)).expect("link is created");
  fetch_ok(download(&server.url("/"), &dest).sha256(digest(BODY))).await;
  assert_eq!(std::fs::read(&victim).expect("file reads"), b"keep me");
  std::fs::remove_file(&dest).expect("file is removed");
  let victim_mode = mode_of(&victim);
  std::fs::hard_link(&victim, part_of(&dest)).expect("link is created");
  fetch_ok(download(&server.url("/"), &dest).sha256(digest(BODY))).await;
  assert_eq!(std::fs::read(&victim).expect("file reads"), b"keep me");
  assert_eq!(mode_of(&victim), victim_mode);
  assert_eq!(std::fs::read(&dest).expect("file reads"), BODY);
  assert_eq!(seen.ranges(), [None, None]);
}

// A partial file that cannot be dropped fails the attempt instead of being resumed.
#[tokio::test]
async fn partial_that_cannot_be_dropped() {
  let server = Server::start(|_| async { text(416, "") }.boxed()).await;
  let (dir, dest) = workspace();
  std::fs::write(part_of(&dest), b"stale").expect("part writes");
  let locked = std::fs::Permissions::from_mode(0o555);
  std::fs::set_permissions(dir.path(), locked).expect("mode is set");
  let download = download(&server.url("/"), &dest).sha256(digest(BODY)).backoff(once());
  let err = fetch_err(download).await;
  let open = std::fs::Permissions::from_mode(0o755);
  std::fs::set_permissions(dir.path(), open).expect("mode is set");
  assert!(err.to_string().starts_with("remove partial file "), "{err}");
  assert!(part_of(&dest).exists());
}

// A mismatch of a fresh download stops the retries only if the partial file is gone:
// one that cannot be removed would be resumed, so the failure is retried.
#[tokio::test]
async fn mismatch_with_a_partial_that_cannot_be_dropped_is_retried() {
  let seen = Seen::default();
  let server = serve(&seen, |_, _| reply(200, &[], BODY)).await;
  let (dir, dest) = workspace();
  let locked = dir.path().to_owned();
  // The file is created in an open directory, which is locked right after, so that the
  // removal after the mismatch fails.
  let open: OpenPart = Arc::new(move |path: &Path, append: bool| {
    let open = std::fs::Permissions::from_mode(0o755);
    std::fs::set_permissions(&locked, open)?;
    let file = open_part(path, append);
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o555))?;
    file
  });
  let backoff = quick().max_retries_time(Duration::from_millis(20));
  let download = Download {
    open_part: open,
    ..download(&server.url("/"), &dest).sha256("0".repeat(64)).backoff(backoff)
  };
  let err = fetch_err(download).await;
  let open = std::fs::Permissions::from_mode(0o755);
  std::fs::set_permissions(dir.path(), open).expect("mode is set");
  assert!(err.to_string().starts_with("remove partial file "), "{err}");
  assert!(seen.all().len() > 1);
  assert!(part_of(&dest).exists());
  assert!(!dest.exists());
}

// The token is judged after the mode of the partial file is changed and right before
// the replacement.
#[tokio::test]
async fn cancel_during_the_mode_change_keeps_the_partial() {
  let server = Server::start(|_| async { reply(200, &[], BODY) }.boxed()).await;
  let (_dir, dest) = workspace();
  let token = CancellationToken::new();
  let cancel = token.clone();
  let set_mode: SetMode = Arc::new(move |path: &Path, mode: std::fs::Permissions| {
    std::fs::set_permissions(path, mode.clone())?;
    if mode.mode() & 0o777 == 0o640 {
      cancel.cancel();
    }
    Ok(())
  });
  let download = Download { set_mode, ..download(&server.url("/"), &dest).mode(0o640) };
  let err = download.run(&token).await.expect_err("download fails");
  assert!(matches!(err, Error::Canceled), "{err:?}");
  assert!(!dest.exists());
  assert_eq!(std::fs::read(part_of(&dest)).expect("part reads"), BODY);
  assert_eq!(mode_of(&part_of(&dest)), 0o600);
}

// A redirect that fails keeps the query of the next URL out of the error.
#[tokio::test]
async fn redirect_failure_hides_the_query() {
  let (addr, _socket) = refused();
  let next = format!("http://{addr}/asset?token=secret"); // DevSkim: ignore DS137138
  let server = Server::start(move |_| {
    let reply = reply(302, &[("location", next.as_str())], b"");
    async move { reply }.boxed()
  })
  .await;
  let (_dir, dest) = workspace();
  let err = fetch_err(download(&server.url("/"), &dest).backoff(once())).await;
  assert!(matches!(err, Error::Http(_)), "{err:?}");
  assert!(!err.to_string().contains("secret"), "{err}");
}

// A redirect to a URL with a user name and a password keeps both out of the error and
// the log.
#[tokio::test]
async fn redirect_failure_hides_the_userinfo() {
  let (addr, _socket) = refused();
  let next = format!("http://user-x:pw-x@{addr}/asset"); // DevSkim: ignore DS137138
  let server = Server::start(move |_| {
    let reply = reply(302, &[("location", next.as_str())], b"");
    async move { reply }.boxed()
  })
  .await;
  let (_dir, dest) = workspace();
  let log = SharedBuf::default();
  let download =
    download(&server.url("/"), &dest).backoff(once()).stderr(Output::writer(log.clone()));
  let err = fetch_err(download).await;
  assert!(matches!(err, Error::Http(_)), "{err:?}");
  for text in [err.to_string(), log.text()] {
    assert!(!text.contains("user-x"), "{text}");
    assert!(!text.contains("pw-x"), "{text}");
  }
}

// A 206 body that agrees with its own length but stops short of its range is not
// published, and the next attempt resumes what came.
#[tokio::test]
async fn short_206_body_is_resumed() {
  let seen = Seen::default();
  let server = serve(&seen, |index, headers| {
    if index == 0 {
      reply(206, &[("content-range", "bytes 10-19/20")], &BODY[10..12])
    } else {
      ranged(headers)
    }
  })
  .await;
  let (_dir, dest) = workspace();
  std::fs::write(part_of(&dest), &BODY[..10]).expect("part writes");
  let log = SharedBuf::default();
  let download = download(&server.url("/"), &dest)
    .sha256(digest(BODY))
    .backoff(quick())
    .stderr(Output::writer(log.clone()));
  fetch_ok(download).await;
  assert_eq!(std::fs::read(&dest).expect("file reads"), BODY);
  assert_eq!(seen.ranges(), [Some("bytes=10-".to_owned()), Some("bytes=12-".to_owned())]);
  assert!(log.text().contains("partial file has 12 B instead of 20 B"), "{}", log.text());
}

// A short 206 body without a checksum fails rather than publishing a cut file.
#[tokio::test]
async fn short_206_body_is_not_published() {
  let server = Server::start(|_| {
    async { reply(206, &[("content-range", "bytes 0-19/20")], &BODY[..2]) }.boxed()
  })
  .await;
  let (_dir, dest) = workspace();
  let err = fetch_err(download(&server.url("/"), &dest).backoff(once())).await;
  assert!(matches!(err, Error::Size { expected: 20, received: 2 }), "{err:?}");
  assert!(!dest.exists());
}

// A full 206 to a request without Range is a fresh file, even over a planted link.
#[tokio::test]
async fn unrequested_full_206_starts_a_fresh_file() {
  let server = Server::start(|_| {
    async { reply(206, &[("content-range", "bytes 0-19/20")], BODY) }.boxed()
  })
  .await;
  let (dir, dest) = workspace();
  fetch_ok(download(&server.url("/"), &dest)).await;
  assert_eq!(std::fs::read(&dest).expect("file reads"), BODY);
  std::fs::remove_file(&dest).expect("file is removed");
  let victim = dir.path().join("victim");
  std::fs::write(&victim, b"keep me").expect("file writes");
  let victim_mode = mode_of(&victim);
  std::os::unix::fs::symlink(&victim, part_of(&dest)).expect("link is created");
  fetch_ok(download(&server.url("/"), &dest).sha256(digest(BODY))).await;
  assert_eq!(std::fs::read(&victim).expect("file reads"), b"keep me");
  assert_eq!(mode_of(&victim), victim_mode);
  assert_eq!(std::fs::read(&dest).expect("file reads"), BODY);
}

// A partial file left with a mode without write access is made private and finished,
// both by a resume and by a 416 for a complete one.
#[tokio::test]
async fn read_only_partial_is_made_private() {
  let seen = Seen::default();
  let server = serve(&seen, |_, headers| ranged(headers)).await;
  let (_dir, dest) = workspace();
  std::fs::write(part_of(&dest), &BODY[..10]).expect("part writes");
  let read_only = std::fs::Permissions::from_mode(0o444);
  std::fs::set_permissions(part_of(&dest), read_only).expect("mode is set");
  fetch_ok(download(&server.url("/"), &dest).sha256(digest(BODY))).await;
  assert_eq!(std::fs::read(&dest).expect("file reads"), BODY);
  let server =
    serve(&seen, |_, _| reply(416, &[("content-range", "bytes */20")], b"")).await;
  std::fs::write(part_of(&dest), BODY).expect("part writes");
  let read_only = std::fs::Permissions::from_mode(0o555);
  std::fs::set_permissions(part_of(&dest), read_only).expect("mode is set");
  fetch_ok(download(&server.url("/"), &dest).sha256(digest(BODY)).mode(0o640)).await;
  assert_eq!(std::fs::read(&dest).expect("file reads"), BODY);
  assert_eq!(mode_of(&dest), 0o640);
}

// A 206 the client did not ask for must still cover the whole file.
#[tokio::test]
async fn short_unrequested_206_is_not_published() {
  let server = Server::start(|_| {
    async { reply(206, &[("content-range", "bytes 0-4/20")], &BODY[..5]) }.boxed()
  })
  .await;
  let (_dir, dest) = workspace();
  let err = fetch_err(download(&server.url("/"), &dest).backoff(once())).await;
  assert!(matches!(err, Error::Range { offset: 0, .. }), "{err:?}");
  assert!(!dest.exists());
}

// Response headers that never come fail with the timeout of the connect setting.
#[tokio::test(start_paused = true)]
async fn response_header_timeout() {
  let release = hold_clock();
  let server = Server::start(move |_| {
    let _ = release.send(());
    std::future::pending::<Reply>().boxed()
  })
  .await;
  let (_dir, dest) = workspace();
  let download = download(&server.url("/"), &dest)
    .connect_timeout(Duration::from_secs(1))
    .backoff(once());
  let err = fetch_err(download).await;
  assert!(matches!(err, Error::Timeout { .. }), "{err:?}");
  assert!(err.to_string().contains(" exceeded "), "{err}");
}

// The body of an error response is cut to 512 bytes, and a stalled one ends early.
#[tokio::test]
async fn error_body_snippet() {
  let long = "a".repeat(600);
  let server = Server::start(move |_| {
    let reply = text(500, &long);
    async move { reply }.boxed()
  })
  .await;
  let (_dir, dest) = workspace();
  let err = fetch_err(download(&server.url("/"), &dest).backoff(once())).await;
  let Error::Status { body, .. } = err else { panic!("status error: {err:?}") };
  assert_eq!(body, "a".repeat(512));
  let server = Server::start(|_| async { hang(500, b"oops") }.boxed()).await;
  // The window leaves a loaded host room to hand over the snippet before it ends.
  let download = download(&server.url("/"), &dest)
    .stall_timeout(Duration::from_secs(2))
    .backoff(once());
  let err = fetch_err(download).await;
  assert_eq!(err.to_string(), "HTTP status 500 Internal Server Error: oops");
}
// jscpd:ignore-end
