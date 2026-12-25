//! Release asset downloads against local GitHub and storage servers.
// cspell:ignore ghted tokio reqwest octet tempfile serde symlink ratelimit
use super::{Download, Error, Stage, digest, regular};
use crate::exec::tests::{PATIENCE, eventually};
use crate::ghted::tests::{Sequence, Step, fast, test_client};
use crate::net::tests::{Server, slow, text};
use crate::retry::Backoff;
use crate::tests::{FailingWriter, SharedBuf};
use crate::{Output, fetch, ghted};
use futures_util::FutureExt;
use serde_json::json;
use sha2::{Digest as _, Sha256};
use std::cell::Cell;
use std::error::Error as _;
use std::fs;
use std::io;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;
const LATEST: &str = "/repos/o/r/releases/latest";
const TAG: &str = "/repos/o/r/releases/tags/v2";
const NAME: &str = "tool.bin";
const URL: &str = "{base}/asset";
const DATA: &str = "release contents";
fn workspace() -> TempDir {
  TempDir::new().expect("temporary download directory")
}
fn options(dir: &TempDir) -> Download {
  Download::new(NAME).dest_dir(dir.path())
}
fn checksum() -> String {
  format!("sha256:{}", hex::encode(Sha256::digest(DATA)))
}
fn release(path: &str, url: &str, hash: &str) -> Step {
  let body = json!({"assets": [
    {"name": "Tool.bin"}, {"name": NAME, "url": url, "digest": hash}, {"name": NAME}
  ]});
  Step::new("GET", path, 200, &body.to_string())
}
fn asset(status: u16, body: &str) -> Step {
  Step::new("GET", "/asset", status, body).accept("application/octet-stream")
}
async fn slow_asset_server(chunks: Option<usize>, every: Duration) -> Server {
  Server::start(move |req| {
    async move {
      if req.uri().path() == LATEST {
        let host = req.headers()["host"].to_str().unwrap();
        let url = format!("http://{host}/asset"); // DevSkim: ignore DS137138
        text(200, &json!({"assets": [{"name": NAME, "url": url}]}).to_string())
      } else {
        slow(200, chunks, every)
      }
    }
    .boxed()
  })
  .await
}
fn cached(dir: &TempDir) -> PathBuf {
  let path = dir.path().join(NAME);
  fs::write(&path, "old").expect("cached file");
  path
}
fn mode(path: &Path) -> u32 {
  fs::metadata(path).expect("file metadata").permissions().mode() & 0o777
}
/// Backoff whose first pause of a minute outlasts any test, so a cancellation on the
/// failure line always lands in the pause.
pub(crate) fn long_pause() -> Backoff {
  Backoff::new()
    .max_retries_time(Duration::from_secs(600))
    .initial(Duration::from_secs(60))
    .cap(Duration::from_secs(60))
}
/// Runs `work` and cancels `token` once a line of `log` holds `failure` and the pause
/// that `retry` announces just before it sleeps; a fallback line has no pause.
pub(crate) async fn cancel_on_line<T>(
  token: &CancellationToken,
  log: &SharedBuf,
  failure: &str,
  work: impl std::future::Future<Output = T>,
) -> T {
  let cancel = async {
    let paused = || {
      let text = log.text();
      text.lines().any(|line| line.contains(failure) && line.contains(", sleep "))
    };
    assert!(eventually(paused).await, "no pause after {failure:?}: {}", log.text());
    token.cancel();
  };
  // The line has its own patience inside, the end of the canceled work another one.
  let joined = tokio::time::timeout(PATIENCE * 2, async { tokio::join!(work, cancel) });
  joined.await.expect("in time").0
}
#[test]
fn digest_requires_a_supported_algorithm_and_complete_hex() {
  let hash = checksum();
  for (raw, skip, expected) in [
    ("", false, None),
    (hash.as_str(), false, Some(&hash[7..])),
    ("sha256:abc", true, None),
    (hash.as_str(), true, None),
  ] {
    assert_eq!(digest(raw, skip).unwrap(), expected);
  }
  let bad = format!("sha256:{}", "x".repeat(64));
  let wrong_algorithm = format!("sha3-256:{}", &hash[7..]);
  for raw in
    ["sha256:abc", "sha256:", "sha512:abc", "abc", &bad, &hash[7..], &wrong_algorithm]
  {
    assert!(matches!(digest(raw, false), Err(Error::InvalidDigest)), "{raw}");
  }
}
struct SendWriter(Cell<usize>);
impl io::Write for SendWriter {
  fn write(&mut self, data: &[u8]) -> io::Result<usize> {
    self.0.set(self.0.get() + data.len());
    Ok(data.len())
  }
  fn flush(&mut self) -> io::Result<()> {
    Ok(())
  }
}
#[tokio::test]
async fn download_future_is_send_with_a_non_sync_writer() {
  fn assert_send<T: Send>(_: &T) {}
  let dir = workspace();
  let seq =
    Sequence::start(vec![release(LATEST, URL, &checksum()), asset(200, DATA)]).await;
  let client = test_client(&seq.url("/"));
  let token = CancellationToken::new();
  let job = options(&dir).stdout(Output::writer(SendWriter(Cell::new(0))));
  let future = client.download(&token, job);
  assert_send(&future);
  let path = future.await.unwrap();
  assert_eq!(fs::read_to_string(path).unwrap(), DATA);
  seq.check();
}
#[tokio::test]
async fn selects_the_first_exact_match_and_passes_github_headers() {
  for (path, tag, private) in [(LATEST, None, true), (TAG, Some("v2"), false)] {
    let dir = workspace();
    let target = dir.path().join("new/bin");
    let seq = Sequence::start(vec![release(path, URL, &checksum()), asset(200, DATA)])
      .await
      .auth(private.then_some("Bearer token"));
    let base = seq.url("/");
    let mut client = test_client(&base).api_url(format!("{base}/").as_str());
    let mut job = options(&dir).dest_dir(&target).ci_mode(true);
    if let Some(tag) = tag {
      client = client.token("").anonymous(true);
      job = job.tag("old").tag(tag).mode(0o640);
    }
    let dest = client.download(&CancellationToken::new(), job).await.unwrap();
    assert_eq!(dest, target.join(NAME));
    assert_eq!(fs::read_to_string(&dest).unwrap(), DATA);
    assert_eq!(mode(&dest), if private { 0o755 } else { 0o640 });
    seq.check();
  }
}
#[tokio::test]
async fn client_progress_and_stderr_apply_to_asset_transfer() {
  for disabled in [false, true] {
    let server = slow_asset_server(Some(6), Duration::from_millis(100)).await;
    let dir = workspace();
    let output = SharedBuf::default();
    let client = test_client(&server.url("/"))
      .no_progress(disabled)
      .stderr(Output::writer(output.clone()));
    let path = client
      .download(&CancellationToken::new(), options(&dir).ci_mode(true))
      .await
      .unwrap();
    assert_eq!(fs::read_to_string(path).unwrap(), "xxxxxx");
    if disabled {
      assert!(output.text().is_empty(), "{}", output.text());
    } else {
      assert!(output.text().contains('B'), "{}", output.text());
    }
  }
}
#[tokio::test]
async fn storage_redirect_drops_bearer_and_old_assets_need_no_digest() {
  let storage = Sequence::start(vec![asset(200, DATA)]).await.auth(None);
  let redirect = asset(302, "").header("location", storage.url("/asset").to_string());
  let seq = Sequence::start(vec![release(LATEST, URL, ""), redirect]).await;
  let dir = workspace();
  let job = options(&dir).connect_timeout(Duration::from_secs(8));
  let client = test_client(&seq.url("/"));
  let path = client.download(&CancellationToken::new(), job).await.unwrap();
  assert_eq!(fs::read_to_string(path).unwrap(), DATA);
  seq.check();
  storage.check();
}
#[tokio::test]
async fn rejects_settings_and_unusable_directories_before_requests() {
  let dir = workspace();
  let seq = Sequence::start(vec![]).await;
  let client = test_client(&seq.url("/"));
  let token = CancellationToken::new();
  let target = dir.path().join("new");
  for name in ["", ".", "..", "a/b", "a/", "../x", "/abs", "a\0b"] {
    let result = client.download(&token, Download::new(name).dest_dir(&target)).await;
    assert!(matches!(result, Err(Error::Invalid(_))));
    assert!(!target.exists());
  }
  for job in [
    options(&dir).tag("").dest_dir(&target),
    options(&dir).tag("..").dest_dir(&target),
    options(&dir).connect_timeout(Duration::ZERO),
    options(&dir).connect_timeout(Duration::MAX),
    options(&dir).stall_limit(0),
  ] {
    let result = client.download(&token, job.fallback_to_existing(true)).await;
    assert!(matches!(result, Err(Error::Invalid(_))));
  }
  assert!(!target.exists());
  for bad in [ghted::Client::new(""), ghted::Client::new("org"), client.token("")] {
    let result = bad.download(&token, options(&dir)).await;
    assert!(matches!(result, Err(Error::Invalid(_))));
  }
  let file = cached(&dir);
  let job = options(&dir).dest_dir(file.join("sub"));
  let result = test_client(&seq.url("/")).download(&token, job).await;
  assert!(matches!(result, Err(Error::Io(_))));
  seq.check();
}
#[test]
fn working_directory_is_used_only_for_relative_destinations() {
  let cwd = std::env::current_dir().unwrap();
  let mut job = Download::new(NAME);
  assert_eq!(job.directory().unwrap(), cwd);
  job = job.dest_dir("bin");
  assert_eq!(job.directory().unwrap(), cwd.join("bin"));
  job.cwd = Box::new(|| Err(io::Error::other("no cwd")));
  assert!(matches!(job.directory(), Err(Error::Io(_))));
  assert!(matches!(job.dest_dir("").directory(), Err(Error::Io(_))));
}
#[tokio::test]
async fn download_resolves_default_and_relative_directories_against_cwd() {
  for relative in [None, Some("bin")] {
    let dir = workspace();
    let cwd = dir.path().to_owned();
    let expected = relative.map_or_else(|| cwd.clone(), |part| cwd.join(part)).join(NAME);
    let seq =
      Sequence::start(vec![release(LATEST, URL, &checksum()), asset(200, DATA)]).await;
    let mut job = Download::new(NAME);
    if let Some(part) = relative {
      job = job.dest_dir(part);
    }
    job.cwd = Box::new(move || Ok(cwd.clone()));
    let actual =
      test_client(&seq.url("/")).download(&CancellationToken::new(), job).await.unwrap();
    assert_eq!(actual, expected);
    assert!(actual.is_absolute());
    assert_eq!(fs::read_to_string(actual).unwrap(), DATA);
    seq.check();
  }
}
#[tokio::test]
async fn reports_the_missing_asset_with_its_release_label() {
  for (path, tag, body) in [
    (LATEST, None, "{}"),
    (TAG, Some("v2"), "{}"),
    (LATEST, None, r#"{"assets":[{"name":"other"},{"name":"Tool.bin"}]}"#),
    (TAG, Some("v2"), r#"{"assets":[{"name":"other"},{"name":"Tool.bin"}]}"#),
  ] {
    let seq = Sequence::start(vec![Step::new("GET", path, 200, body)]).await;
    let dir = workspace();
    let mut job = options(&dir);
    if let Some(name) = tag {
      job = job.tag(name);
    }
    let result =
      test_client(&seq.url("/")).download(&CancellationToken::new(), job).await;
    let Err(Error::AssetNotFound { name, tag: label, repo }) = result else {
      panic!("expected a missing asset, got {result:?}");
    };
    assert_eq!(name, NAME);
    assert_eq!(label, tag.unwrap_or("latest"));
    assert_eq!(repo, "o/r");
    seq.check();
  }
}
#[tokio::test]
async fn matching_local_digest_skips_before_url_and_leaves_mode_alone() {
  let dir = workspace();
  let path = dir.path().join(NAME);
  fs::write(&path, DATA).unwrap();
  fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
  let hash = format!("sha256:{}", checksum()[7..].to_ascii_uppercase());
  let out = SharedBuf::default();
  for sink in [Output::writer(out.clone()), Output::writer(FailingWriter)] {
    let seq = Sequence::start(vec![release(LATEST, "", &hash)]).await;
    let client = test_client(&seq.url("/"));
    let job = options(&dir).stdout(sink);
    assert_eq!(client.download(&CancellationToken::new(), job).await.unwrap(), path);
    assert_eq!(mode(&path), 0o600);
    seq.check();
  }
  assert!(out.text().contains("up to date"));
}
#[tokio::test]
async fn disabling_verification_always_downloads_and_ignores_checksums() {
  let dir = workspace();
  let path = dir.path().join(NAME);
  fs::write(&path, DATA).unwrap();
  for hash in [checksum(), "broken".to_owned()] {
    let seq = Sequence::start(vec![release(LATEST, URL, &hash), asset(200, "new")]).await;
    let client = test_client(&seq.url("/"));
    let job = options(&dir).skip_verify(true);
    assert_eq!(client.download(&CancellationToken::new(), job).await.unwrap(), path);
    assert_eq!(fs::read_to_string(&path).unwrap(), "new");
    seq.check();
  }
}
#[tokio::test]
async fn invalid_asset_metadata_is_not_a_fallback_or_an_outbound_request() {
  let dir = workspace();
  let path = cached(&dir);
  let other = Sequence::start(vec![]).await;
  let foreign = other.url("/secret");
  for (url, hash) in [
    ("", ""),
    ("relative", ""),
    (foreign.as_str(), ""),
    ("blob:{base}/a", ""),
    (URL, "sha256:abc"),
    (URL, "sha512:abc"),
  ] {
    let seq = Sequence::start(vec![release(LATEST, url, hash)]).await;
    let job = options(&dir).fallback_to_existing(true);
    let result =
      test_client(&seq.url("/")).download(&CancellationToken::new(), job).await;
    if hash.is_empty() {
      assert!(matches!(result, Err(Error::InvalidUrl)));
    } else {
      assert!(matches!(result, Err(Error::InvalidDigest)));
    }
    seq.check();
  }
  assert_eq!(fs::read_to_string(path).unwrap(), "old");
  other.check();
}
#[tokio::test]
async fn asset_url_must_not_supply_credentials() {
  let mut url = reqwest::Url::parse("https://example.org/asset").unwrap();
  let client = test_client(&url);
  let session = client.session().unwrap();
  for user in ["login", ""] {
    url.set_username(user).unwrap();
    url.set_password(Some("pass")).unwrap();
    let result =
      Download::new(NAME).transfer(&session, Path::new(NAME), url.as_str(), None);
    assert!(matches!(result, Err(Error::InvalidUrl)));
  }
}
#[tokio::test]
async fn fallback_covers_final_lookup_and_transfer_errors_only_with_a_file() {
  let log = SharedBuf::default();
  let token = CancellationToken::new();
  for steps in [
    vec![Step::new("GET", LATEST, 500, "down")],
    vec![Step::new("GET", LATEST, 404, "missing")],
    vec![Step::new("GET", LATEST, 200, "{")],
    vec![Step::new("GET", LATEST, 200, "{}")],
    vec![release(LATEST, URL, ""), asset(500, "down")],
    vec![release(LATEST, URL, &checksum()), asset(200, "wrong")],
  ] {
    let seq = Sequence::start(steps).await;
    let dir = workspace();
    let path = cached(&dir);
    let client = test_client(&seq.url("/")).stderr(Output::writer(log.clone()));
    let job = options(&dir).fallback_to_existing(true);
    assert_eq!(client.download(&token, job).await.unwrap(), path);
    assert_eq!(fs::read_to_string(path).unwrap(), "old");
    seq.check();
  }
  assert!(log.text().contains("API failed, using existing"));
  assert!(log.text().contains("download failed, using existing"));
  for existing in [false, true] {
    let dir = workspace();
    let seq = Sequence::start(vec![Step::new("GET", LATEST, 500, "down")]).await;
    if existing {
      cached(&dir);
    }
    let client = test_client(&seq.url("/")).stderr(Output::writer(FailingWriter));
    let result = client.download(&token, options(&dir).fallback_to_existing(true)).await;
    if existing {
      assert_eq!(result.unwrap(), dir.path().join(NAME));
    } else {
      assert!(matches!(
        result,
        Err(Error::Release(ghted::Error::Api { status: 500, .. }))
      ));
    }
    seq.check();
  }
}
#[tokio::test]
async fn wrong_fresh_download_fails_without_replacing_the_old_file() {
  let seq =
    Sequence::start(vec![release(TAG, URL, &checksum()), asset(200, "wrong")]).await;
  let dir = workspace();
  let path = cached(&dir);
  let client = test_client(&seq.url("/")).backoff(fast());
  let result = client.download(&CancellationToken::new(), options(&dir).tag("v2")).await;
  assert!(matches!(result, Err(Error::Fetch(fetch::Error::Digest { .. }))));
  assert_eq!(fs::read_to_string(path).unwrap(), "old");
  seq.check();
}
#[tokio::test]
async fn exhausts_retries_before_falling_back() {
  for api in [true, false] {
    let mut steps = Vec::new();
    if !api {
      steps.push(release(LATEST, URL, ""));
    }
    for _ in 0..2 {
      steps.push(if api {
        Step::new("GET", LATEST, 500, "down")
      } else {
        asset(500, "down")
      });
    }
    let seq = Sequence::start(steps).await;
    let dir = workspace();
    let path = cached(&dir);
    let backoff = fast().max_retries_time(Duration::from_micros(1500));
    let client = test_client(&seq.url("/")).backoff(backoff);
    let job = options(&dir).fallback_to_existing(true);
    assert_eq!(client.download(&CancellationToken::new(), job).await.unwrap(), path);
    seq.check();
  }
}
#[tokio::test]
async fn retries_asset_rate_limits_with_plain_backoff() {
  let seq = Sequence::start(vec![
    release(LATEST, URL, ""),
    asset(429, "busy").header("retry-after", "3600"),
    asset(403, "busy").header("x-ratelimit-remaining", "0"),
    asset(200, DATA),
  ])
  .await;
  let dir = workspace();
  let client = test_client(&seq.url("/")).backoff(fast());
  let path = client.download(&CancellationToken::new(), options(&dir)).await.unwrap();
  assert_eq!(fs::read_to_string(path).unwrap(), DATA);
  seq.check();
}
#[tokio::test]
async fn only_regular_files_can_be_reused() {
  let dir = workspace();
  let path = dir.path().join(NAME);
  let target = dir.path().join("target");
  fs::write(&target, DATA).unwrap();
  symlink(&target, &path).unwrap();
  assert!(!regular(dir.path(), Stage::Cached, None).await);
  assert!(!regular(&path, Stage::Cached, None).await);
  let seq = Sequence::start(vec![
    Step::new("GET", LATEST, 500, "down"),
    release(LATEST, URL, &checksum()),
    asset(200, DATA),
  ])
  .await;
  let client = test_client(&seq.url("/"));
  let token = CancellationToken::new();
  assert!(
    client.download(&token, options(&dir).fallback_to_existing(true)).await.is_err()
  );
  assert_eq!(client.download(&token, options(&dir)).await.unwrap(), path);
  assert!(!path.is_symlink());
  assert_eq!(fs::read_to_string(target).unwrap(), DATA);
  seq.check();
}
#[tokio::test]
async fn watchdog_settings_reach_the_asset_body() {
  let server = slow_asset_server(None, Duration::from_millis(50)).await;
  let dir = workspace();
  let window = Duration::from_secs(2);
  let job = options(&dir).stall_timeout(window).stall_limit(1024);
  let client = test_client(&server.url("/"));
  let error = tokio::time::timeout(
    Duration::from_secs(30),
    client.download(&CancellationToken::new(), job),
  )
  .await
  .expect("asset watchdog fires")
  .unwrap_err();
  assert!(
    matches!(error, Error::Stalled { limit: 1024, window: actual } if actual == window),
    "wrong error: {error}"
  );
}
#[tokio::test]
async fn cancellation_never_returns_a_cached_file() {
  let token = CancellationToken::new();
  let signal = token.clone();
  let server = Server::start(move |_| {
    signal.cancel();
    async { text(500, "down") }.boxed()
  })
  .await;
  let dir = workspace();
  cached(&dir);
  let client = test_client(&server.url("/"));
  for _ in 0..2 {
    let result = client.download(&token, options(&dir).fallback_to_existing(true)).await;
    assert!(matches!(result, Err(Error::Canceled { .. })));
  }
  assert_eq!(server.accepted(), 1);
}
#[tokio::test]
async fn local_wait_observes_cancellation_and_read_errors_are_cache_misses() {
  let dir = workspace();
  let file = cached(&dir);
  let failed = std::future::ready(Err(io::Error::other("read failed")));
  assert!(!super::current(&file, "abc", failed, None).await);
  for (cancel, ready) in [(true, true), (true, false), (false, true)] {
    let token = CancellationToken::new();
    let work = async {
      if cancel {
        token.cancel();
      }
      if !ready {
        std::future::pending::<()>().await;
      }
    };
    let result = super::local(&token, work).await;
    assert_eq!(matches!(result, Err(Error::Canceled { last: None })), cancel);
    assert_eq!(result.is_ok(), !cancel);
  }
}
struct CancelOnWrite(CancellationToken);
impl io::Write for CancelOnWrite {
  fn write(&mut self, data: &[u8]) -> io::Result<usize> {
    self.0.cancel();
    Ok(data.len())
  }
  fn flush(&mut self) -> io::Result<()> {
    Ok(())
  }
}
#[tokio::test]
async fn cancellation_from_a_diagnostic_writer_beats_local_success() {
  let dir = workspace();
  fs::write(dir.path().join(NAME), DATA).unwrap();
  for step in [release(LATEST, URL, &checksum()), Step::new("GET", LATEST, 500, "down")] {
    let seq = Sequence::start(vec![step]).await;
    let token = CancellationToken::new();
    let writer = || Output::writer(CancelOnWrite(token.clone()));
    let client = test_client(&seq.url("/")).stderr(writer());
    let job = options(&dir).stdout(writer()).fallback_to_existing(true);
    assert!(matches!(client.download(&token, job).await, Err(Error::Canceled { .. })));
    assert!(token.is_cancelled());
    seq.check();
  }
}
#[test]
fn typed_failures_carry_the_fields_of_both_layers() {
  let limit = Duration::from_secs(1);
  let window = Duration::from_secs(2);
  let what = "headers";
  for err in [
    Error::from(ghted::Error::Timeout { what, limit }),
    Error::from(fetch::Error::Timeout { what, limit }),
  ] {
    assert!(matches!(err, Error::Timeout { what: "headers", limit: l } if l == limit));
    assert_eq!(err.to_string(), "headers exceeded 1s");
    assert!(err.source().is_none());
  }
  let stalled = Error::from(ghted::Error::Stalled(window));
  assert!(matches!(stalled, Error::Stalled { limit: 1, window: w } if w == window));
  assert_eq!(stalled.to_string(), "transfer stalled: fewer than 1 B in 2s");
  let stalled = Error::from(fetch::Error::Stalled { limit: 1024, window });
  assert!(matches!(stalled, Error::Stalled { limit: 1024, window: w } if w == window));
  assert_eq!(stalled.to_string(), "transfer stalled: fewer than 1024 B in 2s");
  let invalid = Error::from(ghted::Error::Invalid("blank token"));
  let setting = "invalid GitHub client setting: blank token";
  assert!(matches!(&invalid, Error::Invalid(text) if text == setting), "{invalid}");
  assert_eq!(invalid.to_string(), format!("invalid release download: {setting}"));
  let invalid = Error::from(fetch::Error::Invalid("bad value".to_owned()));
  let setting = "invalid download settings: bad value";
  assert!(matches!(&invalid, Error::Invalid(text) if text == setting), "{invalid}");
  for err in [
    Error::from(ghted::Error::Canceled { last: None }),
    Error::from(fetch::Error::Canceled { last: None }),
  ] {
    assert!(matches!(err, Error::Canceled { last: None }), "{err}");
    assert!(err.source().is_none());
  }
  let lookup = Box::new(ghted::Error::Stalled(window));
  let err = Error::from(ghted::Error::Canceled { last: Some(lookup) });
  let Error::Canceled { last: Some(last) } = &err else { panic!("{err}") };
  assert!(matches!(**last, Error::Stalled { limit: 1, window: w } if w == window));
  assert_eq!(err.source().expect("the source").to_string(), last.to_string());
  let transfer = Box::new(fetch::Error::Timeout { what, limit });
  let err = Error::from(fetch::Error::Canceled { last: Some(transfer) });
  let Error::Canceled { last: Some(last) } = &err else { panic!("{err}") };
  assert!(matches!(**last, Error::Timeout { what: "headers", limit: l } if l == limit));
  assert_eq!(err.source().expect("the source").to_string(), "headers exceeded 1s");
}
#[tokio::test]
async fn canceling_a_pause_keeps_the_typed_last_failure() {
  for api in [true, false] {
    let steps = if api {
      vec![Step::new("GET", LATEST, 500, "down")]
    } else {
      vec![release(LATEST, URL, ""), asset(500, "down")]
    };
    let line = if api { "GitHub GET failed: " } else { "tool.bin: download failed: " };
    let seq = Sequence::start(steps).await;
    let dir = workspace();
    let path = cached(&dir);
    let log = SharedBuf::default();
    let output = Output::writer(log.clone());
    let client = test_client(&seq.url("/")).backoff(long_pause()).stderr(output);
    let token = CancellationToken::new();
    let job = options(&dir).fallback_to_existing(true);
    let result = cancel_on_line(&token, &log, line, client.download(&token, job)).await;
    let err = result.expect_err("canceled");
    let Error::Canceled { last: Some(last) } = &err else {
      panic!("want the cancellation with the last failure, got {err}");
    };
    if api {
      assert!(matches!(**last, Error::Release(ghted::Error::Api { status: 500, .. })));
    } else {
      assert!(matches!(**last, Error::Fetch(fetch::Error::Status { .. })), "{last}");
    }
    assert_eq!(err.source().expect("the source").to_string(), last.to_string());
    assert_eq!(fs::read_to_string(path).unwrap(), "old");
    seq.check();
  }
}
#[test]
fn all_error_displays_include_their_meaning_and_fields() {
  let errors = [
    (Error::Canceled { last: None }, vec!["cancel"]),
    (
      Error::Timeout { what: "headers", limit: Duration::from_secs(3) },
      vec!["headers", "3s"],
    ),
    (Error::Stalled { limit: 512, window: Duration::from_secs(4) }, vec!["512 B", "4s"]),
    (Error::Invalid("invalid cause".into()), vec!["invalid", "invalid cause"]),
    (
      Error::Release(ghted::Error::Invalid("release cause")),
      vec!["release", "release cause"],
    ),
    (
      Error::AssetNotFound {
        name: "artifact".into(),
        tag: "v7".into(),
        repo: "owner/repo".into(),
      },
      vec!["artifact", "v7", "owner/repo"],
    ),
    (Error::InvalidDigest, vec!["digest", "sha256"]),
    (Error::InvalidUrl, vec!["URL", "origin"]),
    (
      Error::Fetch(fetch::Error::Invalid("transfer cause".into())),
      vec!["download", "transfer cause"],
    ),
    (
      Error::Io(io::Error::other("filesystem cause")),
      vec!["directory", "filesystem cause"],
    ),
  ];
  for (error, parts) in errors {
    let text = error.to_string();
    assert_ne!(text, "");
    for part in parts {
      assert!(text.contains(part), "{text:?} does not contain {part:?}");
    }
  }
}
fn cancel_at<const AT: u8>(token: &CancellationToken, stage: Stage) {
  if stage as u8 == AT {
    token.cancel();
  }
}
async fn cancellation_after_selection(url: &str, hash: &str) {
  for fallback in [false, true] {
    let dir = workspace();
    let path = cached(&dir);
    let seq = Sequence::start(vec![release(LATEST, url, hash)]).await;
    let mut job = options(&dir).fallback_to_existing(fallback);
    job.tap = cancel_at::<{ Stage::Selected as u8 }>;
    let result =
      test_client(&seq.url("/")).download(&CancellationToken::new(), job).await;
    assert!(matches!(result, Err(Error::Canceled { .. })), "{result:?}");
    assert_eq!(fs::read_to_string(path).unwrap(), "old");
    seq.check();
  }
}
#[tokio::test]
async fn cancellation_after_selection_precedes_invalid_digest() {
  cancellation_after_selection(URL, "sha256:abc").await;
}
#[tokio::test]
async fn cancellation_after_selection_precedes_invalid_url() {
  cancellation_after_selection("", "").await;
}
#[derive(Clone, Default)]
struct RecordingWrites(Arc<Mutex<Vec<Vec<u8>>>>);
impl io::Write for RecordingWrites {
  fn write(&mut self, data: &[u8]) -> io::Result<usize> {
    self.0.lock().unwrap().push(data.to_vec());
    Ok(data.len())
  }
  fn flush(&mut self) -> io::Result<()> {
    Ok(())
  }
}
async fn diagnostic_is_one_write(name: &str, stage: u8) {
  let dir = workspace();
  let parent = dir.path().join("dir\nname");
  fs::create_dir(&parent).unwrap();
  let path = parent.join(name);
  fs::write(&path, DATA).unwrap();
  let body = json!({"assets": [{"name": name, "url": URL, "digest": checksum()}]});
  let steps = match stage {
    0 => vec![Step::new("GET", LATEST, 200, &body.to_string())],
    1 => vec![Step::new("GET", LATEST, 404, "missing")],
    _ => {
      let body = json!({"assets": [{"name": name, "url": URL}]});
      vec![Step::new("GET", LATEST, 200, &body.to_string()), asset(404, "missing")]
    }
  };
  let seq = Sequence::start(steps).await;
  let writes = RecordingWrites::default();
  let client = test_client(&seq.url("/")).stderr(Output::writer(writes.clone()));
  let job = Download::new(name)
    .dest_dir(&parent)
    .fallback_to_existing(true)
    .stdout(Output::writer(writes.clone()));
  assert_eq!(client.download(&CancellationToken::new(), job).await.unwrap(), path);
  let label = name.replace('\n', "\\n");
  let suffix = match stage {
    0 => "up to date, skipping download",
    1 => "API failed, using existing binary",
    _ => "download failed, using existing binary",
  };
  let expected = format!("==> {label}: {suffix}\n");
  assert_eq!(*writes.0.lock().unwrap(), vec![expected.into_bytes()]);
  seq.check();
}
#[tokio::test]
async fn skip_diagnostic_is_one_write() {
  for name in [NAME, "tool\nfile"] {
    diagnostic_is_one_write(name, 0).await;
  }
}
#[tokio::test]
async fn api_fallback_diagnostic_is_one_write() {
  for name in [NAME, "tool\nfile"] {
    diagnostic_is_one_write(name, 1).await;
  }
}
#[tokio::test]
async fn transfer_fallback_diagnostic_is_one_write() {
  for name in [NAME, "tool\nfile"] {
    diagnostic_is_one_write(name, 2).await;
  }
}
#[test]
fn pending_local_dependencies_are_interrupted_by_cancellation() {
  for stage in [Stage::Dir, Stage::Stat, Stage::Hash, Stage::Cached] {
    let runtime = tokio::runtime::Builder::new_current_thread()
      .enable_all()
      .max_blocking_threads(1)
      .build()
      .unwrap();
    runtime.block_on(async move {
      let dir = workspace();
      let path = cached(&dir);
      let steps = match stage {
        Stage::Dir => vec![],
        Stage::Stat | Stage::Hash => vec![release(LATEST, URL, &checksum())],
        _ => vec![Step::new("GET", LATEST, 404, "missing")],
      };
      let seq = Sequence::start(steps).await;
      let (release, blocked) = std::sync::mpsc::channel::<()>();
      let blocked = Mutex::new(Some(blocked));
      let (started_tx, started_rx) = tokio::sync::oneshot::channel();
      let started_tx = Mutex::new(Some(started_tx));
      let (pending_tx, pending_rx) = tokio::sync::oneshot::channel();
      let pending_tx = Mutex::new(Some(pending_tx));
      let handle = Arc::new(Mutex::new(None));
      let join_slot = Arc::clone(&handle);
      let mut job = options(&dir).fallback_to_existing(true);
      job.observe = Some(Arc::new(move |current, pending| {
        if current == stage {
          if pending {
            if let Some(tx) = pending_tx.lock().unwrap().take() {
              let _ = tx.send(());
            }
          } else if let Some(rx) = blocked.lock().unwrap().take() {
            let tx = started_tx.lock().unwrap().take().unwrap();
            *join_slot.lock().unwrap() = Some(tokio::task::spawn_blocking(move || {
              let _ = tx.send(());
              let _ = rx.recv();
            }));
          }
        }
      }));
      let token = CancellationToken::new();
      let client = test_client(&seq.url("/"));
      let future = client.download(&token, job);
      tokio::pin!(future);
      tokio::select! {
        result = &mut future => panic!("completed before pending: {result:?}"),
        result = tokio::time::timeout(PATIENCE, async {
          started_rx.await.unwrap();
          pending_rx.await.unwrap();
        }) => result.expect("dependency did not become pending"),
      }
      assert!(!token.is_cancelled());
      assert!(future.as_mut().now_or_never().is_none());
      token.cancel();
      let result = tokio::time::timeout(PATIENCE, &mut future)
        .await
        .expect("cancellation did not interrupt the dependency");
      assert!(matches!(result, Err(Error::Canceled { .. })));
      assert_eq!(fs::read_to_string(path).unwrap(), "old");
      seq.check();
      drop(release);
      let handle = handle.lock().unwrap().take().unwrap();
      let finished = tokio::time::timeout(PATIENCE, handle).await;
      finished.expect("fixture task hangs").unwrap();
    });
  }
}
#[tokio::test]
async fn cancellation_during_each_local_wait_is_reported() {
  let release = || release(LATEST, URL, &checksum());
  for (tap, steps) in [
    (cancel_at::<{ Stage::Dir as u8 }> as super::Tap, vec![]),
    (cancel_at::<{ Stage::Hash as u8 }>, vec![release()]),
    (cancel_at::<{ Stage::Fallback as u8 }>, vec![Step::new("GET", LATEST, 500, "down")]),
    (cancel_at::<{ Stage::Cached as u8 }>, vec![Step::new("GET", LATEST, 500, "down")]),
  ] {
    let dir = workspace();
    cached(&dir);
    let seq = Sequence::start(steps).await;
    let mut job = options(&dir).fallback_to_existing(true);
    job.tap = tap;
    let token = CancellationToken::new();
    let result = test_client(&seq.url("/")).download(&token, job).await;
    assert!(matches!(result, Err(Error::Canceled { .. })));
    assert_eq!(fs::read_to_string(dir.path().join(NAME)).unwrap(), "old");
    seq.check();
  }
}
