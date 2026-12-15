//! Downloading a URL into a file.
//!
//! [`Download`] fetches one HTTP or HTTPS URL into a file with retries, a low-speed
//! watchdog, resumable partial downloads, optional SHA-256 verification and a progress
//! bar. Retries and their log line come from [`crate::retry`], requests go through
//! [`crate::net`], so redirects to another origin drop `Authorization`.
//!
//! The body goes into `.<file name>.part` next to the destination, which is replaced
//! only by a file of the full size the server named, if it named one, and, with a
//! checksum set, of that checksum; a body without a length that the server closes
//! early cannot be told from a complete one.
//!
//! A later attempt of the same run resumes the partial file with a `Range` request;
//! without a checksum nothing shows that the file did not change on the server between
//! the attempts. A partial file left by an earlier run is resumed only when a checksum
//! is set, because only the checksum shows that it came from the same version of the
//! file; otherwise it is removed first.
//!
//! The partial file is readable by its owner only until it gets the final mode right
//! before the replacement; a partial file being resumed is made private again. A fresh
//! partial file replaces whatever lies at its path, so a link planted there is never
//! followed and a file of another user is never resumed. Concurrent downloads into one
//! destination are not supported: they share the partial file.

// cspell:ignore reqwest rustix hexdigit

use std::ffi::OsString;
use std::fs::{OpenOptions, Permissions};
use std::future::Future;
use std::io;
use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use percent_encoding::percent_decode_str;
use reqwest::header::{self, HeaderMap, HeaderValue};
use reqwest::{Method, Response, StatusCode, Url};
use rustix::process::geteuid;
use sha2::{Digest as _, Sha256};
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::time::{Instant, sleep_until};
use tokio_util::sync::CancellationToken;

use crate::Output;
use crate::SharedOutput;
use crate::net::{self, ApiClient, Body, Proxy, Request, Timeouts};
use crate::progress::{Bar, Progress};
use crate::retry::{self, Backoff, Failure, Retry};

/// Mode of the downloaded file when [`Download::mode`] is not set.
pub const DEFAULT_MODE: u32 = 0o755;
/// Window of the low-speed watchdog when [`Download::stall_timeout`] is not set.
pub const DEFAULT_STALL_TIMEOUT: Duration = Duration::from_secs(30);
/// Bytes the watchdog expects per window when [`Download::stall_limit`] is not set.
pub const DEFAULT_STALL_LIMIT: u64 = 1;

/// Mode of the partial file until the download is verified.
const PART_MODE: u32 = 0o600;
/// Most bytes of an error response body kept in [`Error::Status`].
const ERROR_BODY_LIMIT: usize = 512;
/// Longest connect timeout and watchdog window; a century keeps every deadline, even
/// a doubled one, far from the end of `Instant`.
const LONGEST: Duration = Duration::from_hours(876_000);
/// `User-Agent` sent unless the headers have one.
const AGENT: &str = concat!("rust-lib-ci/", env!("CARGO_PKG_VERSION"));

/// Errors of [`Download::run`].
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
  /// The token was canceled; `last` is the failure of the last finished attempt when
  /// the cancellation came during a pause between attempts.
  #[error("canceled")]
  Canceled {
    /// The failure the download was going to repeat after.
    #[source]
    last: Option<Box<Error>>,
  },
  /// A setting has an unusable value; nothing was requested.
  #[error("invalid download settings: {0}")]
  Invalid(String),
  /// The response headers did not arrive in time.
  #[error("{what} exceeded {limit:?}")]
  Timeout {
    /// What was being waited for.
    what: &'static str,
    /// The timeout that expired.
    limit: Duration,
  },
  /// The body brought fewer bytes than the limit during one window of the watchdog.
  #[error("transfer stalled: fewer than {limit} B in {window:?}")]
  Stalled {
    /// Bytes expected per window.
    limit: u64,
    /// The window.
    window: Duration,
  },
  /// The request or reading its body failed.
  #[error("{0}")]
  Http(#[source] net::Error),
  /// The server answered with a status other than 200 or 206.
  #[error(
    "HTTP status {status}{}",
    if body.is_empty() { String::new() } else { format!(": {body}") }
  )]
  Status {
    /// The status.
    status: StatusCode,
    /// The start of the response body, at most 512 bytes, trimmed.
    body: String,
  },
  /// A 206 response does not run from the end of the partial file to the end of the
  /// file; the partial file is removed.
  #[error("Content-Range {range:?} does not run from byte {offset} to the end")]
  Range {
    /// Size of the partial file the response had to continue.
    offset: u64,
    /// The `Content-Range` header, if it was there and was text.
    range: Option<String>,
  },
  /// The body of a 206 response ended before or after the end of its range; the
  /// partial file is kept for the next attempt to resume or drop.
  #[error("partial file has {received} B instead of {expected} B")]
  Size {
    /// Size the partial file had to reach.
    expected: u64,
    /// Size it reached.
    received: u64,
  },
  /// The SHA-256 of the downloaded file differs from the expected one.
  #[error("sha256 mismatch: expected {expected}, received {received}")]
  Digest {
    /// The expected checksum in lowercase.
    expected: String,
    /// The checksum of the downloaded file.
    received: String,
  },
  /// A file operation failed.
  #[error("{action} {}: {source}", .path.display())]
  Io {
    /// What was being done.
    action: &'static str,
    /// The file.
    path: PathBuf,
    /// The cause reported by the operating system.
    source: io::Error,
  },
}

/// Result of [`Download::run`].
pub type Result<T> = std::result::Result<T, Error>;

/// Result of one attempt, which tells the retries whether to go on.
type Attempt = std::result::Result<(), Failure<Error>>;

/// Failure of the work of one attempt and whether the retries must stop.
struct Halt {
  err: Error,
  stop: bool,
}

impl From<Error> for Halt {
  fn from(err: Error) -> Self {
    Self { err, stop: false }
  }
}

impl From<net::Error> for Halt {
  fn from(err: net::Error) -> Self {
    Error::from(err).into()
  }
}

impl From<net::Error> for Error {
  fn from(mut err: net::Error) -> Self {
    // A GET without a body never gives `Sent`, which fails only once a body started.
    if let net::Error::Http(inner) | net::Error::Redirected(inner) = &mut err
      && let Some(url) = inner.url_mut()
    {
      // Signed links carry their tokens in the query, and the text reaches the logs; a
      // redirect may also carry a user name.
      url.set_query(None);
      let _ = url.set_password(None);
      let _ = url.set_username("");
    }
    match err {
      net::Error::Canceled => Self::Canceled { last: None },
      net::Error::Invalid(what) => Self::Invalid(what.to_owned()),
      net::Error::Timeout { what, limit } => Self::Timeout { what, limit },
      err => Self::Http(err),
    }
  }
}

/// Partial file being written: the default is a Tokio file, tests put in a failing one.
pub(crate) trait PartFile: AsyncWrite + Unpin + Send {
  /// Flushes the data to the disk.
  fn sync(&mut self) -> Pin<Box<dyn Future<Output = io::Result<()>> + Send + '_>>;
}

impl PartFile for File {
  fn sync(&mut self) -> Pin<Box<dyn Future<Output = io::Result<()>> + Send + '_>> {
    // A Tokio file reports a failed background write only to `flush`, while `sync_all`
    // drops it, so a write that ran out of space would pass unnoticed.
    Box::pin(async move {
      let flushed = self.flush().await;
      let synced = self.sync_all().await;
      flushed.and(synced)
    })
  }
}

/// Opens the partial file, appending (`true`) or truncating it; a test seam.
pub(crate) type OpenPart =
  Arc<dyn Fn(&Path, bool) -> io::Result<Box<dyn PartFile>> + Send + Sync>;

/// Changes the mode of a file; a test seam over [`std::fs::set_permissions`].
pub(crate) type SetMode = Arc<dyn Fn(&Path, Permissions) -> io::Result<()> + Send + Sync>;

/// Opens the partial file for real and leaves it readable by its owner only.
///
/// A fresh file is created with `O_EXCL` after removing the old path, which never
/// follows a link planted there. A file being resumed may come from a run with another
/// mode, so it is made private again.
fn open_part(path: &Path, append: bool) -> io::Result<Box<dyn PartFile>> {
  let mut options = OpenOptions::new();
  if append {
    options.append(true);
  } else {
    match std::fs::remove_file(path) {
      Err(err) if err.kind() != io::ErrorKind::NotFound => return Err(err),
      _ => {}
    }
    options.write(true).create_new(true).mode(PART_MODE);
  }
  let file = options.open(path).and_then(|file| {
    file.set_permissions(Permissions::from_mode(PART_MODE)).map(|()| file)
  })?;
  Ok(Box::new(File::from_std(file)))
}

/// Builder of a download of one URL into a file; [`Download::run`] performs it.
pub struct Download {
  url: String,
  dest: PathBuf,
  name: Option<String>,
  mode: u32,
  sha256: Option<String>,
  headers: HeaderMap,
  connect_timeout: Duration,
  stall_timeout: Duration,
  stall_limit: u64,
  backoff: Backoff,
  ci_mode: Option<bool>,
  no_progress: bool,
  stderr: Output,
  proxy: Proxy,
  pub(crate) open_part: OpenPart,
  pub(crate) set_mode: SetMode,
}

impl Download {
  /// Starts a builder of a download of `url` into `dest`, whose directory must exist.
  #[must_use]
  pub fn new(url: impl Into<String>, dest: impl Into<PathBuf>) -> Self {
    Self {
      url: url.into(),
      dest: dest.into(),
      name: None,
      mode: DEFAULT_MODE,
      sha256: None,
      headers: HeaderMap::new(),
      connect_timeout: net::DEFAULT_CONNECT_TIMEOUT,
      stall_timeout: DEFAULT_STALL_TIMEOUT,
      stall_limit: DEFAULT_STALL_LIMIT,
      backoff: Backoff::default(),
      ci_mode: None,
      no_progress: false,
      stderr: Output::Inherit,
      proxy: Proxy::System,
      open_part: Arc::new(open_part),
      set_mode: Arc::new(|path, mode| std::fs::set_permissions(path, mode)),
    }
  }

  /// Sets the label of the progress bar and of the log lines; the file name of the
  /// destination by default.
  #[must_use]
  pub fn name(mut self, name: impl Into<String>) -> Self {
    self.name = Some(name.into());
    self
  }

  /// Sets the mode of the downloaded file, [`DEFAULT_MODE`] by default; any value,
  /// zero included, is used as is.
  #[must_use]
  pub fn mode(mut self, mode: u32) -> Self {
    self.mode = mode;
    self
  }

  /// Sets the expected SHA-256 of the file as 64 hex digits in any case; without it the
  /// file is not verified.
  #[must_use]
  pub fn sha256(mut self, digest: impl Into<String>) -> Self {
    self.sha256 = Some(digest.into());
    self
  }

  /// Sets headers sent with every attempt.
  ///
  /// `Range` is dropped, because the download sets it itself to resume a partial file.
  /// `Authorization` and `Proxy-Authorization` are marked sensitive. A missing
  /// `User-Agent` becomes `rust-lib-ci/<version>`.
  #[must_use]
  pub fn headers(mut self, mut headers: HeaderMap) -> Self {
    headers.remove(header::RANGE);
    for (name, value) in &mut headers {
      if name == header::AUTHORIZATION || name == header::PROXY_AUTHORIZATION {
        value.set_sensitive(true);
      }
    }
    self.headers = headers;
    self
  }

  /// Sets the connect timeout, 11 s by default; it is also the separate header timeout,
  /// which `net` counts from the start of each request. Headers of every redirect wait
  /// up to both, 22 s by default. The chain has no time limit.
  ///
  /// Zero and a value longer than 100 years, such as `Duration::MAX`, are invalid.
  #[must_use]
  pub fn connect_timeout(mut self, timeout: Duration) -> Self {
    self.connect_timeout = timeout;
    self
  }

  /// Sets the window of the low-speed watchdog, [`DEFAULT_STALL_TIMEOUT`] by default;
  /// zero and a window longer than 100 years, such as `Duration::MAX`, disable the
  /// watchdog.
  #[must_use]
  pub fn stall_timeout(mut self, window: Duration) -> Self {
    self.stall_timeout = window;
    self
  }

  /// Sets the bytes the body must bring during every window of the watchdog,
  /// [`DEFAULT_STALL_LIMIT`] by default; zero is invalid.
  #[must_use]
  pub fn stall_limit(mut self, limit: u64) -> Self {
    self.stall_limit = limit;
    self
  }

  /// Sets the schedule and the budget of retries; [`Backoff::default`] otherwise.
  #[must_use]
  pub fn backoff(mut self, backoff: Backoff) -> Self {
    self.backoff = backoff;
    self
  }

  /// Forces CI lines (`true`) or the terminal renderer (`false`) of the progress bar
  /// instead of the detection; see [`Progress::ci_mode`].
  #[must_use]
  pub fn ci_mode(mut self, on: bool) -> Self {
    self.ci_mode = Some(on);
    self
  }

  /// Disables the progress bar; the log lines stay.
  #[must_use]
  pub fn no_progress(mut self, on: bool) -> Self {
    self.no_progress = on;
    self
  }

  /// Sets where the progress bar, the watchdog line and the retry log go,
  /// [`Output::Inherit`] by default.
  #[must_use]
  pub fn stderr(mut self, stderr: Output) -> Self {
    self.stderr = stderr;
    self
  }

  /// Sets the proxy source; `ghted` downloads pass the one of their client.
  #[must_use]
  pub(crate) fn proxy(mut self, proxy: Proxy) -> Self {
    self.proxy = proxy;
    self
  }

  /// Downloads the URL into the destination.
  ///
  /// Every failure of an attempt is retried within the budget, HTTP 4xx included, with
  /// the line `==> <name>: download failed: …` before each retry. The exceptions are a
  /// checksum mismatch of a file downloaded from its start, which no retry fixes, and
  /// invalid settings, checked before any request. A user name and password in the URL
  /// go to the server as `Authorization: Basic`, unless the headers have an
  /// `Authorization`; error texts keep the URL without them and without its query.
  ///
  /// # Errors
  ///
  /// [`Error::Invalid`] for a URL that does not parse or is not HTTP or HTTPS, a
  /// destination without a file name, a malformed checksum, a zero stall limit, connect
  /// timeout or backoff step, block size or cap, a connect timeout longer than 100
  /// years; [`Error::Canceled`] when the token is canceled; otherwise the failure of the
  /// last attempt.
  pub async fn run(self, token: &CancellationToken) -> Result<()> {
    let url = Url::parse(&self.url)
      .map_err(|err| Error::Invalid(format!("URL does not parse: {err}")))?;
    if !matches!(url.scheme(), "http" | "https") {
      return Err(Error::Invalid(format!("URL scheme {} is not HTTP", url.scheme())));
    }
    let mut url = url;
    let (part, file_name) = part_path(&self.dest)
      .ok_or_else(|| Error::Invalid("the destination has no file name".to_owned()))?;
    let sha256 = self.sha256.as_deref().map(parse_digest).transpose()?;
    if self.stall_limit == 0 {
      return Err(Error::Invalid("zero stall limit".to_owned()));
    }
    // Deadlines near the end of `Instant` make the timers of Tokio panic.
    if self.connect_timeout > LONGEST {
      return Err(Error::Invalid("connect timeout is longer than 100 years".to_owned()));
    }
    let timeouts = Timeouts {
      connect: self.connect_timeout,
      response_header: self.connect_timeout,
      ..Timeouts::default()
    };
    let client = net::api_client_with(&timeouts, self.proxy)?;
    let mut headers = self.headers;
    take_userinfo(&mut url, &mut headers);
    headers.entry(header::USER_AGENT).or_insert(HeaderValue::from_static(AGENT));
    let name = self.name.filter(|name| !name.is_empty()).unwrap_or(file_name);
    let retries = Retry::new(format!("{name}: download")).backoff(self.backoff);
    let job = Job {
      stale: AtomicBool::new(sha256.is_none()),
      client,
      timeouts,
      url,
      headers,
      dest: self.dest,
      part,
      name,
      mode: self.mode,
      sha256,
      stall_timeout: self.stall_timeout,
      stall_limit: self.stall_limit,
      ci_mode: self.ci_mode,
      no_progress: self.no_progress,
      stderr: SharedOutput::stderr(self.stderr),
      open_part: self.open_part,
      set_mode: self.set_mode,
    };
    let retries = retries.stderr(job.log_output());
    retries.run(token, || job.attempt(token)).await.map_err(|err| match err {
      retry::Error::Canceled { last } => Error::Canceled { last: last.map(Box::new) },
      retry::Error::Failed(err) => err,
      retry::Error::Invalid(what) => Error::Invalid(format!("backoff: {what}")),
    })
  }
}

/// Moves the credentials of the URL into `Authorization: Basic`, unless the headers have
/// one, and removes them from the URL, whose text reaches errors and logs.
fn take_userinfo(url: &mut Url, headers: &mut HeaderMap) {
  if url.username().is_empty() && url.password().is_none() {
    return;
  }
  if !headers.contains_key(header::AUTHORIZATION) {
    let mut credentials = percent_decode_str(url.username()).collect::<Vec<u8>>();
    credentials.push(b':');
    credentials.extend(percent_decode_str(url.password().unwrap_or("")));
    let mut value = HeaderValue::from_str(&format!("Basic {}", base64(&credentials)))
      .expect("base64 is a valid header value");
    value.set_sensitive(true);
    headers.insert(header::AUTHORIZATION, value);
  }
  url.set_username("").expect("an HTTP URL has a host");
  url.set_password(None).expect("an HTTP URL has a host");
}

/// Encodes `data` as base64 of RFC 4648 with padding.
fn base64(data: &[u8]) -> String {
  const DIGITS: &[u8; 64] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  let mut text = String::with_capacity(data.len().div_ceil(3) * 4);
  for group in data.chunks(3) {
    let at = |index: usize| u32::from(group.get(index).copied().unwrap_or(0));
    let bits = at(0) << 16 | at(1) << 8 | at(2);
    for index in 0..4 {
      if index > group.len() {
        text.push('=');
      } else {
        text.push(char::from(DIGITS[(bits >> (18 - 6 * index) & 63) as usize]));
      }
    }
  }
  text
}

/// Returns the partial file of `dest` and the file name of `dest`, or `None` when `dest`
/// has no file name.
fn part_path(dest: &Path) -> Option<(PathBuf, String)> {
  let file_name = dest.file_name()?;
  let mut part = OsString::from(".");
  part.push(file_name);
  part.push(".part");
  Some((dest.with_file_name(part), file_name.to_string_lossy().into_owned()))
}

/// Checks that `digest` is 64 hex digits and returns it in lowercase.
fn parse_digest(digest: &str) -> Result<String> {
  if digest.len() == 64 && digest.bytes().all(|byte| byte.is_ascii_hexdigit()) {
    return Ok(digest.to_ascii_lowercase());
  }
  Err(Error::Invalid("sha256 must be 64 hex digits".to_owned()))
}

/// Removes a partial file left by an earlier run.
fn remove_stale(part: &Path) -> Result<()> {
  match std::fs::remove_file(part) {
    Err(err) if err.kind() != io::ErrorKind::NotFound => {
      Err(io_error("remove stale partial file", part, err))
    }
    _ => Ok(()),
  }
}

/// Wraps a failure of a file operation.
fn io_error(action: &'static str, path: &Path, source: io::Error) -> Error {
  Error::Io { action, path: path.to_owned(), source }
}

/// Returns the size of the partial file, 0 when it is missing, not a regular file, has
/// more than one hard link, is not owned by the user `owner` or cannot be made private;
/// then a fresh file replaces it.
///
/// A link is not followed and a file with another hard link is not resumed, so neither
/// changes a file elsewhere. A file of another user, even if it is writable here, could
/// bring the bytes of someone else into the download, so it is never resumed. A file
/// left with the final mode, even without write access, becomes private before it is
/// resumed or published.
fn partial_size(part: &Path, owner: u32) -> u64 {
  let own =
    |meta: &std::fs::Metadata| meta.is_file() && meta.nlink() == 1 && meta.uid() == owner;
  let private = |_: &std::fs::Metadata| {
    std::fs::set_permissions(part, Permissions::from_mode(PART_MODE)).is_ok()
  };
  let meta = std::fs::symlink_metadata(part).ok().filter(own);
  meta.filter(private).map_or(0, |meta| meta.len())
}

/// Returns the full size for the progress bar, 0 when it is unknown.
///
/// A resumed download takes the total of `Content-Range` and falls back to the length
/// of the rest plus the partial file.
fn resolve_total(
  resume: bool,
  existing: u64,
  length: Option<u64>,
  range: Option<&str>,
) -> u64 {
  if !resume {
    return length.unwrap_or(0);
  }
  range
    .and_then(content_range_total)
    .or_else(|| length.map(|length| length.saturating_add(existing)))
    .unwrap_or(0)
}

/// Returns the total of `Content-Range: bytes <start>-<end>/<total>`.
fn content_range_total(range: &str) -> Option<u64> {
  range.rsplit_once('/')?.1.trim().parse().ok()
}

/// Returns the size the partial file reaches with `Content-Range: bytes
/// <start>-<end>/<total>`, or `None` unless the range starts at `offset` and runs to the
/// end of the file; an unknown total `*` proves no end, so it gives `None` too.
fn range_end(range: &str, offset: u64) -> Option<u64> {
  let (span, total) = strip_unit(range, "bytes ")?.split_once('/')?;
  let (start, end) = span.split_once('-')?;
  let size = end.trim().parse::<u64>().ok()?.checked_add(1)?;
  let ends = total.trim().parse::<u64>() == Ok(size);
  (start.trim().parse::<u64>() == Ok(offset) && size > offset && ends).then_some(size)
}

/// Returns the size of `Content-Range: bytes */<size>` of a 416 response.
fn unsatisfied_size(range: &str) -> Option<u64> {
  strip_unit(range, "bytes */")?.trim().parse().ok()
}

/// Removes the leading `unit` of a `Content-Range` header, whose case does not matter.
fn strip_unit<'a>(range: &'a str, unit: &str) -> Option<&'a str> {
  let (head, rest) = range.split_at_checked(unit.len())?;
  head.eq_ignore_ascii_case(unit).then_some(rest)
}

/// Settings of one run shared by its attempts.
struct Job {
  /// A partial file of an earlier run is still to be removed; the attempts try it
  /// until it succeeds, after the retries have checked the backoff and the token.
  stale: AtomicBool,
  client: ApiClient,
  timeouts: Timeouts,
  url: Url,
  headers: HeaderMap,
  dest: PathBuf,
  part: PathBuf,
  name: String,
  mode: u32,
  sha256: Option<String>,
  stall_timeout: Duration,
  stall_limit: u64,
  ci_mode: Option<bool>,
  no_progress: bool,
  stderr: SharedOutput,
  open_part: OpenPart,
  set_mode: SetMode,
}

impl Job {
  /// Runs one attempt under its own progress bar, drawn from before the request so
  /// that the wave shows the wait for the server.
  async fn attempt(&self, token: &CancellationToken) -> Attempt {
    let stale = self.remove_stale_part();
    let mut progress = Progress::new()
      .name(self.name.clone())
      .no_progress(self.no_progress)
      .stderr(self.stderr.output());
    if let Some(on) = self.ci_mode {
      progress = progress.ci_mode(on);
    }
    let bar = progress.start(token);
    let result = match stale {
      Ok(()) => self.transfer(token, &bar).await,
      Err(err) => Err(err.into()),
    };
    let error = result.as_ref().err().map(|halt| &halt.err as &dyn std::error::Error);
    bar.finish(error);
    // The token is judged once, last: the removal of the old part, the transfer and the
    // final bar line, which writes to the caller's stderr, may each cancel it, and a
    // canceled token ends the run whatever failed the attempt, at any retry budget.
    let result = match result {
      Err(_) if token.is_cancelled() => {
        Err(Halt { err: Error::Canceled { last: None }, stop: true })
      }
      result => result,
    };
    result
      .map_err(|Halt { err, stop }| if stop { Failure::Stop(err) } else { err.into() })
  }

  /// Removes the partial file of an earlier run until it succeeds.
  fn remove_stale_part(&self) -> Result<()> {
    if self.stale.load(Ordering::Relaxed) {
      // Resuming a part this run cannot vouch for would mix two versions of the file.
      remove_stale(&self.part)?;
      self.stale.store(false, Ordering::Relaxed);
    }
    Ok(())
  }

  /// Requests the rest of the file, writes it into the partial file and publishes it.
  async fn transfer(
    &self,
    token: &CancellationToken,
    bar: &Bar,
  ) -> std::result::Result<(), Halt> {
    let existing = partial_size(&self.part, geteuid().as_raw());
    let mut headers = self.headers.clone();
    if existing > 0 {
      let range = HeaderValue::from_str(&format!("bytes={existing}-"))
        .expect("a byte range is a valid header value");
      headers.insert(header::RANGE, range);
    }
    let url = self.url.clone();
    let request = Request { method: Method::GET, url, headers, body: Body::Empty };
    let mut response = net::send(token, &self.client, request, &self.timeouts).await?;
    let status = response.status();
    let range = response
      .headers()
      .get(header::CONTENT_RANGE)
      .and_then(|value| value.to_str().ok())
      .map(str::to_owned);
    if status == StatusCode::RANGE_NOT_SATISFIABLE {
      // A failure between the end of the body and the replacement leaves a complete
      // partial file, and the next request for its rest gets 416.
      // The failure may have been the sync itself, so the file is synced again.
      if existing > 0 && range.as_deref().and_then(unsatisfied_size) == Some(existing) {
        bar.set_total(existing);
        bar.add_bytes(existing);
        self.sync(self.open(true)?).await?;
        return self.publish(token, true).await;
      }
      return Err(self.discard(Error::Status { status, body: String::new() }));
    }
    let mut watchdog = self.watchdog(bar);
    if status != StatusCode::OK && status != StatusCode::PARTIAL_CONTENT {
      let body = watchdog.snippet(&mut response).await;
      return Err(Error::Status { status, body }.into());
    }
    let resume = status == StatusCode::PARTIAL_CONTENT;
    let mut expected = None;
    if resume {
      let size = range.as_deref().and_then(|range| range_end(range, existing));
      if size.is_none() {
        return Err(self.discard(Error::Range { offset: existing, range }));
      }
      expected = size;
    }
    // Only a range the request asked for continues the file; a 206 to a request without
    // one starts a fresh file, which never follows a link at the path.
    let append = resume && existing > 0;
    let length = response.content_length();
    let total = resolve_total(resume, existing, length, range.as_deref());
    let mut file = self.open(append)?;
    bar.set_total(total);
    let mut received = if append { existing } else { 0 };
    bar.add_bytes(received);
    let copied = self.copy_body(&mut response, &mut watchdog, &mut *file, bar).await;
    // The file is synced after any failure too: a Tokio file still writes in the
    // background once dropped, and the next attempt would measure the partial file
    // before that write and resume from the wrong offset. Canceling the token drops the
    // attempt instead, and the next run is not an attempt of this one.
    let synced = self.sync(file).await;
    received += copied?;
    synced?;
    // A 206 body may agree with its own length and still stop short of its range.
    if let Some(expected) = expected
      && received != expected
    {
      return Err(Error::Size { expected, received }.into());
    }
    self.publish(token, append).await
  }

  /// Writes the body of `response` into `file` and returns the number of bytes written.
  async fn copy_body(
    &self,
    response: &mut Response,
    watchdog: &mut Watchdog,
    file: &mut dyn PartFile,
    bar: &Bar,
  ) -> std::result::Result<u64, Halt> {
    let mut written = 0;
    while let Some(chunk) = watchdog.chunk(response).await? {
      bar.add_bytes(chunk.len() as u64);
      written += chunk.len() as u64;
      file
        .write_all(&chunk)
        .await
        .map_err(|err| io_error("write partial file", &self.part, err))?;
    }
    Ok(written)
  }

  /// Opens the partial file, appending (`true`) or as a fresh file.
  fn open(&self, append: bool) -> std::result::Result<Box<dyn PartFile>, Halt> {
    (self.open_part)(&self.part, append)
      .map_err(|err| io_error("open partial file", &self.part, err).into())
  }

  /// Flushes the partial file to the disk and closes it.
  async fn sync(&self, mut file: Box<dyn PartFile>) -> std::result::Result<(), Halt> {
    file.sync().await.map_err(|err| io_error("sync partial file", &self.part, err).into())
  }

  /// Removes the partial file that the next attempt must not resume and returns `err`,
  /// or the failure of the removal, since the next attempt would resume the file again.
  fn discard(&self, err: Error) -> Halt {
    match std::fs::remove_file(&self.part) {
      Err(source) if source.kind() != io::ErrorKind::NotFound => {
        io_error("remove partial file", &self.part, source).into()
      }
      _ => err.into(),
    }
  }

  /// Verifies the complete partial file, gives it the final mode and replaces the
  /// destination with it.
  ///
  /// A mismatch of a resumed file is retried from the start, because the old part may
  /// come from another version of the file; a mismatch of a file downloaded from its
  /// start stops the retries. The file operations after the checksum do not yield, so
  /// the token checked right before the replacement is the one of its moment, and a
  /// canceled or failed replacement makes the partial file private again.
  async fn publish(
    &self,
    token: &CancellationToken,
    resumed: bool,
  ) -> std::result::Result<(), Halt> {
    if let Some(expected) = &self.sha256 {
      let received = sha256_file(&self.part)
        .await
        .map_err(|err| io_error("hash partial file", &self.part, err))?;
      if &received != expected {
        let err = Error::Digest { expected: expected.clone(), received };
        let mut halt = self.discard(err);
        // A partial file that could not be removed is resumed by the next attempt, so
        // only a removed one proves that the file came from the start.
        halt.stop = !resumed && matches!(halt.err, Error::Digest { .. });
        return Err(halt);
      }
    }
    (self.set_mode)(&self.part, Permissions::from_mode(self.mode))
      .map_err(|err| io_error("set mode of partial file", &self.part, err))?;
    if token.is_cancelled() {
      let _ = std::fs::set_permissions(&self.part, Permissions::from_mode(PART_MODE));
      return Err(Halt { err: Error::Canceled { last: None }, stop: true });
    }
    if let Err(err) = std::fs::rename(&self.part, &self.dest) {
      let _ = std::fs::set_permissions(&self.part, Permissions::from_mode(PART_MODE));
      return Err(io_error("replace the destination", &self.dest, err).into());
    }
    Ok(())
  }

  fn log_output(&self) -> Output {
    let output = self.stderr.output();
    if self.ci_mode == Some(false) {
      crate::progress::terminal_log_output(output)
    } else {
      output
    }
  }

  /// Returns the watchdog of one response body.
  fn watchdog(&self, bar: &Bar) -> Watchdog {
    let window = self.stall_timeout;
    Watchdog {
      window,
      limit: self.stall_limit,
      deadline: window_end(window),
      received: 0,
      alarm: format!(
        "==> {}: transfer stalled (<{} B in {window:?}), aborting\n",
        self.name, self.stall_limit
      ),
      log: bar.log_output(|| self.log_output()),
    }
  }
}

/// Low-speed watchdog of a response body: it fails a read when a window passes with
/// fewer bytes than the limit. It runs only while the body is read, so the work on the
/// file after the body never trips it.
struct Watchdog {
  window: Duration,
  limit: u64,
  deadline: Option<Instant>,
  received: u64,
  alarm: String,
  log: Output,
}

impl Watchdog {
  /// Judges every window that ended by the clock.
  ///
  /// As in Go, every window needs `limit` bytes, and a consumer that writes slowly lowers
  /// the speed too. The clock is read because a body that is always ready never lets the
  /// timer fire on a single-threaded runtime. The windows lie on a fixed grid, so a pause
  /// of several windows judges each of them by its own bytes, and the empty ones after
  /// the first fail.
  fn judge(&mut self) -> Result<()> {
    while let Some(end) = self.deadline
      && Instant::now() >= end
    {
      if self.received < self.limit {
        crate::progress::log_line(&mut self.log, &self.alarm);
        return Err(Error::Stalled { limit: self.limit, window: self.window });
      }
      self.received = 0;
      self.deadline = Some(end + self.window);
    }
    Ok(())
  }

  /// Returns the next chunk of the body or `None` at its end.
  async fn chunk(&mut self, response: &mut Response) -> Result<Option<Bytes>> {
    loop {
      self.judge()?;
      let deadline = self.deadline;
      let tick = async move {
        match deadline {
          Some(at) => sleep_until(at).await,
          None => std::future::pending().await,
        }
      };
      // The timer goes first: a chunk that becomes ready together with the end of the
      // window, say after a scheduler delay, belongs to the next window.
      tokio::select! {
        biased;
        () = tick => {}
        chunk = response.chunk() => {
          // The timer is rounded up to a millisecond, so the result may be ready after
          // the true end of the window but before the timer: the window ended first,
          // whatever the read returned.
          self.judge()?;
          let chunk = chunk.map_err(|err| Error::from(net::Error::Http(err)))?;
          self.received += chunk.as_ref().map_or(0, |chunk| chunk.len() as u64);
          return Ok(chunk);
        }
      }
    }
  }

  /// Reads up to 512 bytes of an error response body as trimmed text; a failed read
  /// ends it early, as the status is the error that matters.
  async fn snippet(&mut self, response: &mut Response) -> String {
    let mut text = Vec::new();
    while text.len() < ERROR_BODY_LIMIT {
      match self.chunk(response).await {
        Ok(Some(chunk)) => text.extend_from_slice(&chunk),
        _ => break,
      }
    }
    text.truncate(ERROR_BODY_LIMIT);
    String::from_utf8_lossy(&text).trim().to_owned()
  }
}

/// Returns the end of a watchdog window starting now; a zero window disables the
/// watchdog, and so does one longer than [`LONGEST`], such as `Duration::MAX`.
fn window_end(window: Duration) -> Option<Instant> {
  let window = Some(window).filter(|window| !window.is_zero() && *window <= LONGEST);
  window.map(|window| Instant::now() + window)
}

/// Returns the SHA-256 of the file at `path` in lowercase hex.
pub(crate) async fn sha256_file(path: &Path) -> io::Result<String> {
  let mut file = File::open(path).await?;
  let mut hasher = Sha256::new();
  let mut buf = vec![0; 64 * 1024];
  loop {
    let read = file.read(&mut buf).await?;
    if read == 0 {
      return Ok(hex::encode(hasher.finalize()));
    }
    hasher.update(&buf[..read]);
  }
}

#[cfg(test)]
mod tests;
