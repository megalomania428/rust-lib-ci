//! Download one release asset by exact file name with [`Client::download`].
//!
//! The release lookup uses the client's GitHub rate limits. The asset transfer has
//! its own retry budget with the same backoff, even for 403 and 429. It ignores
//! `Retry-After` and may retry before GitHub's requested time.
//!
//! Use a trusted directory and one writer per destination. Only regular files, not
//! final symlinks, qualify for reuse. A new download can replace a symlink. A skip or
//! fallback leaves permissions alone. Diagnostic write failures do not affect results.
//! File system limits also apply to the temporary name `.<name>.part` used by `fetch`.
// cspell:ignore ghted reqwest thiserror tokio octet hexdigit
use super::{Asset, Client, Session, Tag};
use crate::{Output, SharedOutput, fetch, net};
use reqwest::Url;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::fs;
use tokio_util::sync::CancellationToken;
/// Result of a GitHub asset download.
pub type Result<T> = std::result::Result<T, Error>;
/// Failures of [`Client::download`].
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
  /// The token was canceled. `last`, when present, is the failure of an earlier attempt
  /// of the release lookup or the transfer; a cancellation during a pause between
  /// attempts always has it. `last` is never `Canceled`.
  #[error("release asset download canceled")]
  Canceled {
    /// The failure the download was going to repeat after.
    #[source]
    last: Option<Box<Error>>,
  },
  /// The response headers or the whole response body took too long.
  #[error("{what} exceeded {limit:?}")]
  Timeout {
    /// What was being waited for.
    what: &'static str,
    /// The timeout that expired.
    limit: Duration,
  },
  /// The body brought fewer bytes than the limit during one window of the watchdog. A
  /// release lookup that got no byte for `window` reports a `limit` of 1.
  #[error("transfer stalled: fewer than {limit} B in {window:?}")]
  Stalled {
    /// Bytes expected per window.
    limit: u64,
    /// The window.
    window: Duration,
  },
  /// An argument or a client setting is invalid; a lower setting keeps its own text.
  #[error("invalid release download: {0}")]
  Invalid(String),
  /// Reading the release failed.
  #[error("release lookup: {0}")]
  Release(#[source] super::Error),
  /// No asset had the requested name.
  #[error("asset {name:?} not found in release {tag:?} of {repo}")]
  AssetNotFound {
    /// Requested file name.
    name: String,
    /// Requested tag or `latest`.
    tag: String,
    /// Repository in `owner/name` form.
    repo: String,
  },
  /// The release supplied a malformed or unsupported digest.
  #[error("expected an asset digest of sha256: followed by 64 hex digits")]
  InvalidDigest,
  /// The asset API URL is missing, invalid, carries credentials or changes origin.
  #[error("expected an asset URL on the configured API origin without credentials")]
  InvalidUrl,
  /// Transferring, verifying or installing the asset failed.
  #[error("asset download: {0}")]
  Fetch(#[source] fetch::Error),
  /// Resolving or creating the destination directory failed.
  #[error("prepare download directory: {0}")]
  Io(#[from] io::Error),
}
impl From<super::Error> for Error {
  fn from(error: super::Error) -> Self {
    match error {
      super::Error::Canceled { last } => {
        Self::Canceled { last: last.map(|last| Box::new(Self::from(*last))) }
      }
      super::Error::Timeout { what, limit } => Self::Timeout { what, limit },
      super::Error::Stalled(window) => Self::Stalled { limit: 1, window },
      super::Error::Invalid(_) => Self::Invalid(error.to_string()),
      _ => Self::Release(error),
    }
  }
}
impl From<fetch::Error> for Error {
  fn from(error: fetch::Error) -> Self {
    match error {
      fetch::Error::Canceled { last } => {
        Self::Canceled { last: last.map(|last| Box::new(Self::from(*last))) }
      }
      fetch::Error::Timeout { what, limit } => Self::Timeout { what, limit },
      fetch::Error::Stalled { limit, window } => Self::Stalled { limit, window },
      fetch::Error::Invalid(_) => Self::Invalid(error.to_string()),
      _ => Self::Fetch(error),
    }
  }
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
  Dir,
  Selected,
  Stat,
  Hash,
  Fallback,
  Cached,
}
type Tap = fn(&CancellationToken, Stage);
type Observe = Arc<dyn Fn(Stage, bool) + Send + Sync>;
/// Options for one [`Client::download`] call. Repeated settings replace earlier ones.
pub struct Download {
  name: String,
  tag: Option<String>,
  dir: PathBuf,
  mode: u32,
  skip_verify: bool,
  fallback: bool,
  connect_timeout: Duration,
  stall_timeout: Duration,
  stall_limit: u64,
  ci_mode: Option<bool>,
  stdout: Output,
  cwd: Box<dyn Fn() -> io::Result<PathBuf> + Send + Sync>,
  tap: Tap,
  observe: Option<Observe>,
}
impl Download {
  /// Selects one exact file name from the latest release. Empty names, `.` and `..`,
  /// slashes and NUL bytes are invalid.
  #[must_use]
  pub fn new(name: impl Into<String>) -> Self {
    Self {
      name: name.into(),
      tag: None,
      dir: PathBuf::new(),
      mode: fetch::DEFAULT_MODE,
      skip_verify: false,
      fallback: false,
      connect_timeout: net::DEFAULT_CONNECT_TIMEOUT,
      stall_timeout: fetch::DEFAULT_STALL_TIMEOUT,
      stall_limit: fetch::DEFAULT_STALL_LIMIT,
      ci_mode: None,
      stdout: Output::Inherit,
      cwd: Box::new(std::env::current_dir),
      tap: |_, _| {},
      observe: None,
    }
  }
  /// Selects a named tag, even for the literal `latest`. Empty tags are invalid.
  #[must_use]
  pub fn tag(mut self, tag: impl Into<String>) -> Self {
    self.tag = Some(tag.into());
    self
  }
  /// Sets the target directory. Empty or omitted means the current directory.
  #[must_use]
  pub fn dest_dir(mut self, dir: impl Into<PathBuf>) -> Self {
    self.dir = dir.into();
    self
  }
  /// Sets permissions for a new download, by default `0o755`.
  #[must_use]
  pub fn mode(mut self, mode: u32) -> Self {
    self.mode = mode;
    self
  }
  /// Ignores the release digest and always downloads. With no checksum, partial files
  /// from previous runs are discarded. Verification is enabled by default.
  #[must_use]
  pub fn skip_verify(mut self, skip: bool) -> Self {
    self.skip_verify = skip;
    self
  }
  /// Allows a stale local copy after a final lookup or transfer failure, including a
  /// checksum mismatch. Off by default. Cancellation, invalid settings, directory
  /// preparation and rejected asset metadata do not fall back. The URL is not checked
  /// when a verified local copy matches; `skip_verify` also ignores the digest.
  #[must_use]
  pub fn fallback_to_existing(mut self, allow: bool) -> Self {
    self.fallback = allow;
    self
  }
  /// Sets the asset connection timeout (11 seconds by default). For each request,
  /// including redirects, the total deadline to response headers is twice this value
  /// (22 seconds by default), counted from the request start. The chain has no deadline.
  #[must_use]
  pub fn connect_timeout(mut self, timeout: Duration) -> Self {
    self.connect_timeout = timeout;
    self
  }
  /// Sets the asset watchdog window (30 seconds). Zero disables it.
  #[must_use]
  pub fn stall_timeout(mut self, window: Duration) -> Self {
    self.stall_timeout = window;
    self
  }
  /// Requires at least this many bytes per window (one by default, never zero).
  #[must_use]
  pub fn stall_limit(mut self, bytes: u64) -> Self {
    self.stall_limit = bytes;
    self
  }
  /// Overrides progress mode detection. The client's `no_progress` takes precedence.
  #[must_use]
  pub fn ci_mode(mut self, on: bool) -> Self {
    self.ci_mode = Some(on);
    self
  }
  /// Sends the up-to-date notice here. Defaults to inherited standard output.
  #[must_use]
  pub fn stdout(mut self, output: Output) -> Self {
    self.stdout = output;
    self
  }
  fn directory(&self) -> Result<PathBuf> {
    if let Some(tag) = &self.tag
      && (tag.is_empty() || !super::valid_segment(tag))
    {
      return Err(Error::Invalid("invalid release tag".into()));
    }
    if matches!(self.name.as_str(), "" | "." | "..") || self.name.contains(['/', '\0']) {
      return Err(Error::Invalid("expected a single asset file name".into()));
    }
    if self.connect_timeout.is_zero()
      || self.connect_timeout > Duration::from_hours(876_000)
    {
      return Err(Error::Invalid("connect timeout outside (0, 100 years]".into()));
    }
    if self.stall_limit == 0 {
      return Err(Error::Invalid("zero stall limit".into()));
    }
    let mut dir = self.dir.clone();
    if dir.is_relative() {
      dir = (self.cwd)()?.join(dir);
    }
    Ok(dir)
  }
  fn transfer(
    &self,
    session: &Session<'_>,
    dest: &Path,
    url: &str,
    digest: Option<&str>,
  ) -> Result<fetch::Download> {
    let parsed = Url::parse(url).map_err(|_| Error::InvalidUrl)?;
    if !matches!(parsed.scheme(), "http" | "https")
      || parsed.origin() != session.api.origin()
      || !parsed.username().is_empty()
      || parsed.password().is_some()
    {
      return Err(Error::InvalidUrl);
    }
    let client = session.client;
    let mut job = fetch::Download::new(url, dest)
      .headers(session.headers("application/octet-stream"))
      .mode(self.mode)
      .backoff(client.backoff)
      .proxy(client.proxy)
      .connect_timeout(self.connect_timeout)
      .stall_timeout(self.stall_timeout)
      .stall_limit(self.stall_limit)
      .no_progress(client.no_progress)
      .stderr(client.stderr.output());
    if let Some(hex) = digest {
      job = job.sha256(hex);
    }
    if let Some(ci) = self.ci_mode {
      job = job.ci_mode(ci);
    }
    Ok(job)
  }
}
fn digest(raw: &str, skip: bool) -> Result<Option<&str>> {
  if skip || raw.is_empty() {
    return Ok(None);
  }
  raw
    .strip_prefix("sha256:")
    .filter(|hex| hex.len() == 64 && hex.bytes().all(|b| b.is_ascii_hexdigit()))
    .map(Some)
    .ok_or(Error::InvalidDigest)
}
fn label(name: &str) -> String {
  let mut result = String::new();
  for ch in name.chars() {
    if ch.is_control() {
      result.extend(ch.escape_debug());
    } else {
      result.push(ch);
    }
  }
  result
}
fn active(token: &CancellationToken) -> Result<()> {
  if token.is_cancelled() { Err(Error::Canceled { last: None }) } else { Ok(()) }
}
async fn regular(path: &Path, stage: Stage, observe: Option<Observe>) -> bool {
  dependency(fs::symlink_metadata(path), stage, observe)
    .await
    .is_ok_and(|meta| meta.is_file())
}
async fn current(
  path: &Path,
  hex: &str,
  hash: impl Future<Output = io::Result<String>>,
  observe: Option<Observe>,
) -> bool {
  regular(path, Stage::Stat, observe.clone()).await
    && dependency(hash, Stage::Hash, observe)
      .await
      .is_ok_and(|sum| sum.eq_ignore_ascii_case(hex))
}
async fn dependency<T>(
  work: impl Future<Output = T>,
  stage: Stage,
  observe: Option<Observe>,
) -> T {
  let mut work = std::pin::pin!(work);
  let mut started = false;
  std::future::poll_fn(|cx| {
    if !started {
      if let Some(observe) = &observe {
        observe(stage, false);
      }
      started = true;
    }
    let result = work.as_mut().poll(cx);
    if result.is_pending()
      && let Some(observe) = &observe
    {
      observe(stage, true);
    }
    result
  })
  .await
}
async fn local<T>(token: &CancellationToken, work: impl Future<Output = T>) -> Result<T> {
  let value =
    token.run_until_cancelled(work).await.ok_or(Error::Canceled { last: None })?;
  active(token)?;
  Ok(value)
}
async fn lookup(
  session: &Session<'_>,
  token: &CancellationToken,
  name: &str,
  tag: Option<&str>,
) -> Result<Asset> {
  let release = session.release(token, tag.map_or(Tag::Latest, Tag::Name)).await?;
  release.assets.into_iter().find(|asset| asset.name == name).ok_or_else(|| {
    Error::AssetNotFound {
      name: name.to_owned(),
      tag: tag.unwrap_or("latest").to_owned(),
      repo: session.client.repo.clone(),
    }
  })
}
impl Client {
  /// Downloads the first matching asset, returning its absolute path. A matching
  /// local SHA-256 skips the asset request. An absent digest permits unverified
  /// downloads; otherwise only `sha256:` and 64 hex digits are accepted by default.
  ///
  /// Use [`Client::anonymous`] for access without a token. The first asset URL must
  /// have the configured API origin. Redirects to storage lose credentials when the
  /// origin changes. Retry, progress and fallback messages use the client's stderr.
  ///
  /// # Errors
  ///
  /// Returns an [`Error`] for cancellation, invalid input, directory errors, failed
  /// release lookup or transfer, unless [`Download::fallback_to_existing`] applies.
  /// Invalid asset metadata is not a transfer failure and does not permit fallback.
  pub async fn download(
    &self,
    token: &CancellationToken,
    options: Download,
  ) -> Result<PathBuf> {
    active(token)?;
    let session = self.session()?;
    let parent = options.directory()?;
    let dest = parent.join(&options.name);
    let mut dirs = fs::DirBuilder::new();
    dirs.recursive(true).mode(0o755);
    (options.tap)(token, Stage::Dir);
    local(token, dependency(dirs.create(parent), Stage::Dir, options.observe.clone()))
      .await??;
    let asset = match lookup(&session, token, &options.name, options.tag.as_deref()).await
    {
      Ok(asset) => asset,
      Err(err) => {
        return self
          .fallback(
            token,
            dest,
            options.fallback,
            (options.tap, options.observe),
            err,
            "API",
          )
          .await;
      }
    };
    (options.tap)(token, Stage::Selected);
    active(token)?;
    let hex = digest(&asset.digest, options.skip_verify)?;
    if let Some(sum) = hex
      && {
        (options.tap)(token, Stage::Hash);
        local(
          token,
          current(&dest, sum, fetch::sha256_file(&dest), options.observe.clone()),
        )
        .await?
      }
    {
      let mut out = SharedOutput::stdout(options.stdout);
      let line = format!("==> {}: up to date, skipping download\n", label(&options.name));
      let _ = out.write_all(line.as_bytes());
      active(token)?;
      return Ok(dest);
    }
    let job = options.transfer(&session, &dest, &asset.url, hex)?;
    match job.run(token).await {
      Ok(()) => Ok(dest),
      Err(err) => {
        self
          .fallback(
            token,
            dest,
            options.fallback,
            (options.tap, options.observe),
            err.into(),
            "download",
          )
          .await
      }
    }
  }
  async fn fallback(
    &self,
    token: &CancellationToken,
    dest: PathBuf,
    fallback: bool,
    hooks: (Tap, Option<Observe>),
    error: Error,
    phase: &str,
  ) -> Result<PathBuf> {
    let (tap, wait) = hooks;
    if matches!(error, Error::Canceled { .. } | Error::Invalid(_)) {
      return Err(error);
    }
    tap(token, Stage::Fallback);
    active(token)?;
    if !fallback {
      return Err(error);
    }
    tap(token, Stage::Cached);
    if !local(token, regular(&dest, Stage::Cached, wait)).await? {
      return Err(error);
    }
    let mut out = SharedOutput::stderr(self.stderr.output());
    let name = dest.file_name().and_then(|name| name.to_str()).unwrap_or_default();
    let line = format!("==> {}: {phase} failed, using existing binary\n", label(name));
    let _ = out.write_all(line.as_bytes());
    active(token)?;
    Ok(dest)
  }
}
#[cfg(test)]
pub(crate) mod tests;
