//! Release publishing: find, create and update releases, list, upload and delete assets.
//!
//! Every operation is a method of [`Client`] that takes the cancellation token first and
//! a builder of this module: `client.ensure_release(&token, EnsureRelease::new(tag))`.
//! Values are checked before any request: an empty or unusable tag, an ID of 0, an
//! unusable asset name or a file that is not a regular file give an error and send
//! nothing.
//!
//! Finding and listing work without a token in [`Client::anonymous`] mode; creating,
//! updating, uploading and deleting need a token even there, since GitHub refuses
//! anonymous writes.
//!
//! [`Client::find_release`] returns `None` for an absent published release, or the
//! lowest-ID matching draft across all pages. [`Client::ensure_release`] updates only
//! explicitly set name and body that differ, empty strings included, keeps omitted
//! fields of an existing release and leaves them out when creating one.
//!
//! When a published release appears between the lookup and the creation, the release
//! that won is updated instead. Concurrent creators of a draft converge by deleting
//! their newer duplicate, but only when the list after the creation already shows the
//! other draft: a creator that does not see it yet keeps its own draft.
//!
//! [`Client::upload_asset`] can first delete the assets with the same name, and only
//! them: the old asset is gone before the new one is sent, so a failed upload leaves
//! the release without it, and the call is to be repeated. With replacing, a 422
//! `already_exists` repeats the deletion and the upload, for at most three uploads.
//!
//! Replacing compares names exactly, while GitHub renames a name with special
//! characters, such as a space or a leading period, when it stores the asset. For such
//! a file, [`UploadAsset::name`] has to give the name GitHub stores, or replacing finds
//! nothing and the upload ends with the 422.
//!
//! The file is opened anew for every attempt, so rate limits and connections that were
//! never made repeat the upload with a full body. Other failures, a 408 and a 5xx stop,
//! as does a connection broken after the body may have been sent, since GitHub may
//! already have the asset.
//!
//! The file must stay a regular file at least as long as at the start; the bytes after
//! that length are not sent, and a file that fails while it is sent gives
//! [`Error::Io`]. A file whose reported length does not match its data, as with files
//! in `/proc` and `/sys`, is refused. The progress bar of an upload fills from the
//! right and uses the stderr of the client.
//!
//! [`Client::delete_asset`] and [`Client::delete_release`] take a 404 as done. A canceled
//! token stops the operation between and during requests without undoing what is done:
//! a created draft or deleted assets stay. The unrelated assets of a draft are never
//! removed.
// cspell:ignore ghted reqwest tokio octet NONBLOCK commitish rustix
use super::{
  Asset, Attempt, BodyFactory, Call, Client, Error, FromJson, Payload, Release, Result,
  Session, Tag, valid_segment,
};
use crate::exec::SharedOutput;
use crate::net;
use crate::progress::{self, Bar, Progress};
use bytes::Bytes;
use futures_util::FutureExt;
use futures_util::stream::{self, BoxStream, StreamExt, TryStreamExt};
use reqwest::{Method, Url};
use serde_json::{Map, Value, json};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tokio::fs::{File, OpenOptions};
use tokio::io::AsyncReadExt;
use tokio_util::sync::CancellationToken;
// Linux x86 and Arm, as in telegram. A named pipe must not wait for a writer before the
// descriptor can be checked. The crate does not enable the rustix fs feature.
const O_NONBLOCK: i32 = 0o4000;
const UPLOAD_CYCLES: u32 = 3;
const CHUNK: u64 = 64 * 1024;
/// Starts the bar of one upload attempt; tests replace it to see `finish`.
type Bars = Arc<dyn Fn(Progress, &CancellationToken) -> Bar + Send + Sync>;
/// Finds a release with [`Client::find_release`].
pub struct FindRelease {
  tag: String,
  draft: bool,
}
impl FindRelease {
  /// Finds the published release with this tag.
  #[must_use]
  pub fn new(tag: impl Into<String>) -> Self {
    Self { tag: tag.into(), draft: false }
  }
  /// Finds the draft with the lowest ID among the drafts with the tag instead.
  #[must_use]
  pub fn draft(mut self, on: bool) -> Self {
    self.draft = on;
    self
  }
}
/// Finds a release and updates it, or creates it, with [`Client::ensure_release`].
pub struct EnsureRelease {
  tag: String,
  name: Option<String>,
  body: Option<String>,
  draft: bool,
  target: String,
}
impl EnsureRelease {
  /// Ensures the published release with this tag.
  #[must_use]
  pub fn new(tag: impl Into<String>) -> Self {
    Self { tag: tag.into(), name: None, body: None, draft: false, target: String::new() }
  }
  /// Sets the title; an empty one clears it. Left unset, the title is kept.
  #[must_use]
  pub fn name(mut self, name: impl Into<String>) -> Self {
    self.name = Some(name.into());
    self
  }
  /// Sets the notes; empty ones clear them. Left unset, the notes are kept.
  #[must_use]
  pub fn body(mut self, body: impl Into<String>) -> Self {
    self.body = Some(body.into());
    self
  }
  /// Looks for and creates a draft instead of a published release.
  #[must_use]
  pub fn draft(mut self, on: bool) -> Self {
    self.draft = on;
    self
  }
  /// Sets the commit-ish a new release tags; it does not change an existing release.
  /// Empty, the default, leaves the choice to GitHub.
  #[must_use]
  pub fn target(mut self, commitish: impl Into<String>) -> Self {
    self.target = commitish.into();
    self
  }
}
/// Lists the assets of a release with [`Client::list_assets`].
pub struct ListAssets {
  release: u64,
}
impl ListAssets {
  /// Lists the assets of the release with this ID.
  #[must_use]
  pub fn new(release: u64) -> Self {
    Self { release }
  }
}
/// Uploads a file as a release asset with [`Client::upload_asset`].
pub struct UploadAsset {
  release: u64,
  path: PathBuf,
  name: Option<String>,
  replace: bool,
  /// Starts the bar of every attempt; tests record the results with it.
  pub(crate) bars: Bars,
}
impl UploadAsset {
  /// Uploads the file at `path` to the release with this ID, named as the file.
  #[must_use]
  pub fn new(release: u64, path: impl Into<PathBuf>) -> Self {
    Self {
      release,
      path: path.into(),
      name: None,
      replace: false,
      bars: Arc::new(Progress::start),
    }
  }
  /// Sets the asset name instead of the file name.
  #[must_use]
  pub fn name(mut self, name: impl Into<String>) -> Self {
    self.name = Some(name.into());
    self
  }
  /// Deletes the assets with exactly the same name before every upload; names that
  /// GitHub renames are described in the module documentation.
  #[must_use]
  pub fn replace(mut self, on: bool) -> Self {
    self.replace = on;
    self
  }
}
/// Deletes a release asset with [`Client::delete_asset`].
pub struct DeleteAsset {
  id: u64,
}
impl DeleteAsset {
  /// Deletes the asset with this ID.
  #[must_use]
  pub fn new(id: u64) -> Self {
    Self { id }
  }
}
/// Deletes a release with [`Client::delete_release`].
pub struct DeleteRelease {
  id: u64,
}
impl DeleteRelease {
  /// Deletes the release with this ID.
  #[must_use]
  pub fn new(id: u64) -> Self {
    Self { id }
  }
}
impl Client {
  /// Finds a release by tag: the published one, or the draft with the lowest ID.
  ///
  /// # Errors
  ///
  /// [`Error::Invalid`] for invalid settings or tag, before any request;
  /// [`Error::Canceled`] when the token is canceled; otherwise the failure of the last
  /// request. A 404 of a published release is `Ok(None)`, a 404 of the list of drafts is
  /// an error.
  pub async fn find_release(
    &self,
    token: &CancellationToken,
    options: FindRelease,
  ) -> Result<Option<Release>> {
    let FindRelease { tag, draft } = options;
    let session = self.session()?;
    find(&session, token, &tag, draft).await
  }
  /// Updates the release with the tag, or creates it when there is none, and returns
  /// the release as GitHub has it.
  ///
  /// # Errors
  ///
  /// [`Error::Invalid`] for invalid settings or tag and without a token, before any
  /// request; [`Error::Canceled`] when the token is canceled; otherwise the failure of
  /// the last request. Steps done before a failure are not undone.
  pub async fn ensure_release(
    &self,
    token: &CancellationToken,
    options: EnsureRelease,
  ) -> Result<Release> {
    let EnsureRelease { tag, name, body, draft, target } = options;
    let fields = (name.as_deref(), body.as_deref());
    let session = self.writer()?;
    if let Some(found) = find(&session, token, &tag, draft).await? {
      return update(&session, token, found, fields).await;
    }
    let created = match create(&session, token, (&tag, draft, &target), fields).await {
      Ok(created) => created,
      Err(error) if !draft && conflict(&error) => {
        return match find(&session, token, &tag, false).await? {
          Some(found) => update(&session, token, found, fields).await,
          None => Err(error),
        };
      }
      Err(error) => return Err(error),
    };
    if !draft {
      return Ok(created);
    }
    if let Some(lowest) = find(&session, token, &tag, true).await?
      && lowest.id < created.id
    {
      delete(&session, token, session.repo_url(&["releases", &created.id.to_string()]))
        .await?;
      return update(&session, token, lowest, fields).await;
    }
    Ok(created)
  }
  /// Lists all assets of a release.
  ///
  /// # Errors
  ///
  /// [`Error::Invalid`] for invalid settings or an ID of 0, before any request;
  /// [`Error::Canceled`] when the token is canceled; otherwise the failure of the last
  /// request.
  pub async fn list_assets(
    &self,
    token: &CancellationToken,
    options: ListAssets,
  ) -> Result<Vec<Asset>> {
    let ListAssets { release } = options;
    let session = self.session()?;
    session.pages(token, assets_url(&session, nonzero(release, "release ID is 0")?)).await
  }
  /// Uploads a file as an asset of a release and returns the new asset.
  ///
  /// # Errors
  ///
  /// [`Error::Invalid`] for invalid settings, an ID of 0, an unusable name and without a
  /// token, and [`Error::Io`] when the file cannot be opened or is not a regular file,
  /// all before any request; [`Error::Io`] also when the file fails while it is sent;
  /// [`Error::Canceled`] when the token is canceled; otherwise the failure of the last
  /// request. Assets deleted before a failure stay deleted.
  pub async fn upload_asset(
    &self,
    token: &CancellationToken,
    options: UploadAsset,
  ) -> Result<Asset> {
    let UploadAsset { release, path, name, replace, bars } = options;
    let session = self.writer()?;
    let release = nonzero(release, "release ID is 0")?;
    let name = asset_name(&path, name)?;
    let (_, size) = open(&path).await?;
    let mut url = session.upload_repo_url(&["releases", &release.to_string(), "assets"]);
    url.query_pairs_mut().append_pair("name", &name);
    let label = path.file_name().unwrap_or_default().to_string_lossy().into_owned();
    let upload = Arc::new(Upload {
      path,
      size,
      label,
      no_progress: self.no_progress,
      stderr: SharedOutput::stderr(self.stderr.output()),
      bars,
      token: token.clone(),
      failed: Arc::default(),
    });
    let mut cycle = 1;
    loop {
      if replace {
        remove(&session, token, release, &name).await?;
      }
      let call = Call {
        method: Method::POST,
        payload: Payload::Stream(factory(&upload)),
        ..Call::get(url.clone())
      };
      match session.send(token, call).await {
        Ok(reply) => return Asset::from_json(&reply.json),
        Err(error) if replace && cycle < UPLOAD_CYCLES && conflict(&error) => cycle += 1,
        Err(error) => return Err(upload.error(error)),
      }
    }
  }
  /// Deletes a release asset; a 404 counts as deleted.
  ///
  /// # Errors
  ///
  /// [`Error::Invalid`] for invalid settings, an ID of 0 and without a token, before any
  /// request; [`Error::Canceled`] when the token is canceled; otherwise the failure of
  /// the last request.
  pub async fn delete_asset(
    &self,
    token: &CancellationToken,
    options: DeleteAsset,
  ) -> Result<()> {
    let DeleteAsset { id } = options;
    let session = self.writer()?;
    let id = nonzero(id, "asset ID is 0")?;
    delete(&session, token, asset_url(&session, id)).await
  }
  /// Deletes a release, but not its tag; a 404 counts as deleted.
  ///
  /// # Errors
  ///
  /// [`Error::Invalid`] for invalid settings, an ID of 0 and without a token, before any
  /// request; [`Error::Canceled`] when the token is canceled; otherwise the failure of
  /// the last request.
  pub async fn delete_release(
    &self,
    token: &CancellationToken,
    options: DeleteRelease,
  ) -> Result<()> {
    let DeleteRelease { id } = options;
    let session = self.writer()?;
    let id = nonzero(id, "release ID is 0")?;
    delete(&session, token, session.repo_url(&["releases", &id.to_string()])).await
  }
  /// Checks the settings of an operation that changes the repository.
  fn writer(&self) -> Result<Session<'_>> {
    let session = self.session()?;
    if session.auth.is_none() {
      return Err(Error::Invalid("changing releases needs a token"));
    }
    Ok(session)
  }
}
/// What every attempt of one upload needs.
struct Upload {
  path: PathBuf,
  size: u64,
  label: String,
  no_progress: bool,
  stderr: SharedOutput,
  bars: Bars,
  token: CancellationToken,
  /// A failure of the file while it is sent, which the HTTP layer reports as its own.
  failed: Arc<Mutex<Option<io::Error>>>,
}
impl Upload {
  /// Opens the file anew and starts a new bar for one attempt.
  async fn attempt(&self) -> Result<Attempt> {
    // A file failure of an earlier attempt must not replace the error of a later one.
    *self.failed.lock().expect("no panic holds the lock") = None;
    let (file, length) = open(&self.path).await?;
    if length < self.size {
      let message = format!("{}: shorter than {} bytes", self.path.display(), self.size);
      return Err(Error::Io(io::Error::new(io::ErrorKind::UnexpectedEof, message)));
    }
    let progress = Progress::new()
      .name(self.label.clone())
      .total(self.size)
      .reverse(true)
      .disabled(self.no_progress)
      .stderr(self.stderr.output());
    let bar = (self.bars)(progress, &self.token);
    let failed = Arc::clone(&self.failed);
    let stream = file_stream(bar.wrap_reader(file), self.size, self.path.clone())
      .inspect_err(move |error| {
        let copy = io::Error::new(error.kind(), error.to_string());
        *failed.lock().expect("no panic holds the lock") = Some(copy);
      })
      .boxed();
    Ok(Attempt {
      body: net::Body::Stream { stream, length: Some(self.size) },
      content_type: "application/octet-stream",
      finish: Box::new(move |error| {
        bar.finish(error.map(|error| error as &dyn std::error::Error));
      }),
    })
  }
  /// The error of the upload: the HTTP layer reports a failure of the file in the last
  /// attempt as a broken request; a cancellation and other errors stand as they are.
  fn error(&self, error: Error) -> Error {
    let failed = self.failed.lock().expect("no panic holds the lock").take();
    match failed {
      Some(failure) if matches!(error, Error::Http(_)) => Error::Io(failure),
      _ => error,
    }
  }
}
/// Makes the body of every attempt of an upload.
fn factory(upload: &Arc<Upload>) -> BodyFactory {
  let upload = Arc::clone(upload);
  Box::new(move || {
    let upload = Arc::clone(&upload);
    async move { upload.attempt().await }.boxed()
  })
}
async fn find(
  session: &Session<'_>,
  token: &CancellationToken,
  tag: &str,
  draft: bool,
) -> Result<Option<Release>> {
  if tag.is_empty() {
    return Err(Error::Invalid("release tag is empty"));
  }
  if !valid_segment(tag) || tag.chars().any(char::is_control) {
    return Err(Error::Invalid(
      "release tag must not be . or .. or contain control characters",
    ));
  }
  if draft {
    let mut url = session.repo_url(&["releases"]);
    url.query_pairs_mut().append_pair("per_page", "100");
    let releases: Vec<Release> = session.pages(token, url).await?;
    let drafts =
      releases.into_iter().filter(|release| release.draft && release.tag_name == tag);
    return Ok(drafts.min_by_key(|release| release.id));
  }
  match session.release(token, Tag::Name(tag)).await {
    Ok(release) => Ok(Some(release)),
    Err(Error::Api { status: 404, .. }) => Ok(None),
    Err(error) => Err(error),
  }
}
async fn create(
  session: &Session<'_>,
  token: &CancellationToken,
  (tag, draft, target): (&str, bool, &str),
  (name, body): (Option<&str>, Option<&str>),
) -> Result<Release> {
  let mut payload = json!({ "tag_name": tag, "draft": draft });
  if let Some(name) = name {
    payload["name"] = json!(name);
  }
  if let Some(body) = body {
    payload["body"] = json!(body);
  }
  if !target.is_empty() {
    payload["target_commitish"] = json!(target);
  }
  let call = Call {
    method: Method::POST,
    payload: Payload::Json(payload),
    ..Call::get(session.repo_url(&["releases"]))
  };
  Release::from_json(&session.send(token, call).await?.json)
}
async fn update(
  session: &Session<'_>,
  token: &CancellationToken,
  release: Release,
  (name, body): (Option<&str>, Option<&str>),
) -> Result<Release> {
  let mut changes = Map::new();
  if let Some(name) = name.filter(|name| *name != release.name) {
    changes.insert("name".to_owned(), json!(name));
  }
  if let Some(body) = body.filter(|body| *body != release.body) {
    changes.insert("body".to_owned(), json!(body));
  }
  if changes.is_empty() {
    return Ok(release);
  }
  let call = Call {
    method: Method::PATCH,
    payload: Payload::Json(Value::Object(changes)),
    ..Call::get(session.repo_url(&["releases", &release.id.to_string()]))
  };
  Release::from_json(&session.send(token, call).await?.json)
}
/// Deletes the assets of the release named `name`.
async fn remove(
  session: &Session<'_>,
  token: &CancellationToken,
  release: u64,
  name: &str,
) -> Result<()> {
  let assets: Vec<Asset> = session.pages(token, assets_url(session, release)).await?;
  for asset in assets.iter().filter(|asset| asset.name == name) {
    delete(session, token, asset_url(session, asset.id)).await?;
  }
  Ok(())
}
async fn delete(
  session: &Session<'_>,
  token: &CancellationToken,
  url: Url,
) -> Result<()> {
  let call = Call { method: Method::DELETE, read: false, ..Call::get(url) };
  match session.send(token, call).await {
    Ok(_) | Err(Error::Api { status: 404, .. }) => Ok(()),
    Err(error) => Err(error),
  }
}
fn assets_url(session: &Session<'_>, release: u64) -> Url {
  let mut url = session.repo_url(&["releases", &release.to_string(), "assets"]);
  url.query_pairs_mut().append_pair("per_page", "100");
  url
}
fn asset_url(session: &Session<'_>, id: u64) -> Url {
  session.repo_url(&["releases", "assets", &id.to_string()])
}
/// Tells whether GitHub refused a creation because the name or tag is taken.
fn conflict(error: &Error) -> bool {
  let Error::Api { status: 422, message } = error else { return false };
  message.contains("already_exists")
}
fn nonzero(id: u64, what: &'static str) -> Result<u64> {
  if id == 0 { Err(Error::Invalid(what)) } else { Ok(id) }
}
/// Returns the asset name: the set one or the file name, which must be UTF-8.
fn asset_name(path: &Path, name: Option<String>) -> Result<String> {
  let name = match name {
    Some(name) => name,
    None => path
      .file_name()
      .ok_or(Error::Invalid("asset path has no file name"))?
      .to_str()
      .ok_or(Error::Invalid("asset file name is not UTF-8"))?
      .to_owned(),
  };
  if name.is_empty() {
    return Err(Error::Invalid("asset name is empty"));
  }
  if name.chars().any(char::is_control) {
    return Err(Error::Invalid("asset name contains control characters"));
  }
  Ok(name)
}
/// Opens a regular file and returns it with its length.
async fn open(path: &Path) -> Result<(File, u64)> {
  let file = OpenOptions::new()
    .read(true)
    .custom_flags(O_NONBLOCK)
    .open(path)
    .await
    .map_err(|error| file_error(path, &error))?;
  let length = regular(file.metadata().await, path)?;
  // jscpd:ignore-start
  // Virtual files report 0 or a whole page; probing the last advertised byte (the first
  // for an empty file) catches both before the old asset is deleted.
  let file = file.into_std().await;
  let (file, read) = tokio::task::spawn_blocking(move || {
    let read = file.read_at(&mut [0], length.saturating_sub(1));
    (file, read)
  })
  .await
  .expect("a single positional read does not panic");
  // jscpd:ignore-end
  sized(read, length, path)?;
  Ok((File::from_std(file), length))
}
/// Returns the length of a regular file from its metadata.
fn regular(info: io::Result<std::fs::Metadata>, path: &Path) -> Result<u64> {
  let info = info.map_err(|error| file_error(path, &error))?;
  if !info.is_file() {
    let message = format!("{}: not a regular file", path.display());
    return Err(Error::Io(io::Error::new(io::ErrorKind::InvalidInput, message)));
  }
  Ok(info.len())
}
/// Checks the probe of the last advertised byte: one byte, or none for length 0.
fn sized(read: io::Result<usize>, length: u64, path: &Path) -> Result<()> {
  if read.map_err(|error| file_error(path, &error))? != usize::from(length != 0) {
    let message = format!("{}: data does not match the length {length}", path.display());
    return Err(Error::Io(io::Error::new(io::ErrorKind::InvalidData, message)));
  }
  Ok(())
}
fn file_error(path: &Path, error: &io::Error) -> Error {
  Error::Io(path_error(path, error))
}
fn path_error(path: &Path, error: &io::Error) -> io::Error {
  io::Error::new(error.kind(), format!("{}: {error}", path.display()))
}
// Exactly `length` bytes: an early end is an error, bytes appended later are not sent.
fn file_stream(
  file: progress::Reader<File>,
  length: u64,
  path: PathBuf,
) -> BoxStream<'static, io::Result<Bytes>> {
  stream::try_unfold((file, length, path), |(mut file, left, path)| async move {
    if left == 0 {
      return Ok(None);
    }
    let size = left.min(CHUNK);
    let mut buffer = vec![0; usize::try_from(size).expect("64 KiB fits usize")];
    file.read_exact(&mut buffer).await.map_err(|error| path_error(&path, &error))?;
    Ok(Some((Bytes::from(buffer), (file, left - size, path))))
  })
  .boxed()
}
#[cfg(test)]
mod tests;
