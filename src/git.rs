//! Git operations through the external `git` program.
//!
//! Every operation is a builder: [`Clone`](struct@Clone) clones one tag or branch,
//! [`ChangedFiles`] lists the files that differ between two revisions, [`PreviousTag`]
//! finds the tag before a revision, and [`Diff`], [`Log`] and [`Show`] return the text
//! of `git diff`, `git log` and `git show`. Revisions follow `--end-of-options` and
//! paths follow `--`, so a revision that looks like an option is never taken for one.
//! An empty value is an [`Error::Invalid`] before Git runs.
//!
//! Colors, external diff drivers and decorations of the Git configuration are turned
//! off for the text results. The program inherits the environment of the current
//! process, so `GIT_DIR`, `GIT_WORK_TREE` and similar variables redirect every operation
//! to the repository they name. A shallow clone may lack older tags, and then
//! [`PreviousTag`] finds none.

// cspell:ignore abbrev oneline pathspecs

use std::ffi::{OsStr, OsString};
use std::io::{self, Write};
use std::mem;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use tokio_util::sync::CancellationToken;

use crate::Output;
use crate::exec::{self, Command};

/// Beginnings of the diagnostic lines of `git describe` that mean that no tag matches.
const NO_TAG: [&str; 2] = ["fatal: No names found", "fatal: No tags can describe"];

/// Errors of the Git operations.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
  /// The token was canceled.
  #[error("canceled")]
  Canceled,
  /// A value is empty; Git was not run.
  #[error("invalid git settings: {0}")]
  Invalid(String),
  /// `git` did not start or failed.
  #[error("{0}")]
  Exec(#[source] exec::Error),
  /// `git describe` failed for another reason than a missing tag.
  #[error("describe {rev}: {diagnostic}: {source}")]
  Describe {
    /// The revision to describe.
    rev: String,
    /// The standard error of `git describe`, trimmed.
    diagnostic: String,
    /// The failure of the program.
    source: exec::Error,
  },
}

impl From<exec::Error> for Error {
  fn from(err: exec::Error) -> Self {
    match err {
      exec::Error::Canceled => Self::Canceled,
      err => Self::Exec(err),
    }
  }
}

/// Result of the Git operations.
pub type Result<T> = std::result::Result<T, Error>;

/// Builder of `git clone` of one tag or branch; [`run`](Self::run) performs it.
pub struct Clone {
  url: String,
  rev: String,
  dir: PathBuf,
  depth: u32,
  bare: bool,
  filter: Option<String>,
  program: PathBuf,
  stdout: Output,
  stderr: Output,
}

/// Builder of the list of files changed between two revisions;
/// [`ChangedFiles::output`] returns it.
pub struct ChangedFiles {
  base: String,
  head: String,
  merge_base: bool,
  dir: PathBuf,
  program: PathBuf,
  stderr: Output,
}

/// Builder of the search of the tag before a revision; [`PreviousTag::output`]
/// returns it.
pub struct PreviousTag {
  rev: String,
  pattern: String,
  dir: PathBuf,
  program: PathBuf,
}

/// Builder of `git diff` between two revisions; [`Diff::output`] returns its text.
pub struct Diff {
  base: String,
  head: String,
  paths: Vec<PathBuf>,
  dir: PathBuf,
  program: PathBuf,
  stderr: Output,
}

/// Builder of `git log` of a range of revisions; [`Log::output`] returns its text.
pub struct Log {
  base: String,
  head: String,
  paths: Vec<PathBuf>,
  max_count: u32,
  dir: PathBuf,
  program: PathBuf,
  stderr: Output,
}

/// Builder of `git show` of a file at a revision; [`Show::output`] returns its text.
pub struct Show {
  rev: String,
  path: PathBuf,
  dir: PathBuf,
  program: PathBuf,
  stderr: Output,
}

/// Defines setters shared by the builders.
macro_rules! setters {
  ($builder:ident: $($setter:ident),+) => {
    impl $builder {
      $(setters!(@ $setter);)+
    }
  };
  (@ program) => {
    /// Sets the Git program: a path or a name looked up in `PATH`, `git` by default. A
    /// path with a directory part is looked up from the directory set by `dir`, as in
    /// [`exec::Command`].
    #[must_use]
    pub fn program(mut self, program: impl Into<PathBuf>) -> Self {
      self.program = program.into();
      self
    }
  };
  (@ dir) => {
    /// Sets the directory of the repository to run in, the current one by default.
    #[must_use]
    pub fn dir(mut self, dir: impl Into<PathBuf>) -> Self {
      self.dir = dir.into();
      self
    }
  };
  (@ stderr) => {
    /// Sets the standard error of `git`, inherited by default.
    #[must_use]
    pub fn stderr(mut self, stderr: Output) -> Self {
      self.stderr = stderr;
      self
    }
  };
  (@ head) => {
    /// Sets the newer revision, `HEAD` by default.
    #[must_use]
    pub fn head(mut self, head: impl Into<String>) -> Self {
      self.head = head.into();
      self
    }
  };
  (@ paths) => {
    /// Limits the result to `paths`, Git pathspecs relative to the directory; all files
    /// by default. A new call replaces the list.
    #[must_use]
    pub fn paths<I, P>(mut self, paths: I) -> Self
    where
      I: IntoIterator<Item = P>,
      P: Into<PathBuf>,
    {
      self.paths = paths.into_iter().map(Into::into).collect();
      self
    }
  };
}

setters!(Clone: program, stderr);
setters!(ChangedFiles: program, dir, stderr, head);
setters!(PreviousTag: program, dir);
setters!(Diff: program, dir, stderr, head, paths);
setters!(Log: program, dir, stderr, head, paths);
setters!(Show: program, dir, stderr);

impl Clone {
  /// Starts a builder of a clone of the tag or branch `rev` of the repository at `url`
  /// into the current directory.
  #[must_use]
  pub fn new(url: impl Into<String>, rev: impl Into<String>) -> Self {
    Self {
      url: url.into(),
      rev: rev.into(),
      dir: PathBuf::from("."),
      depth: 0,
      bare: false,
      filter: None,
      program: PathBuf::from("git"),
      stdout: Output::Inherit,
      stderr: Output::Inherit,
    }
  }

  /// Sets the directory to clone into, the current one by default; Git needs it
  /// missing or empty.
  #[must_use]
  pub fn dir(mut self, dir: impl Into<PathBuf>) -> Self {
    self.dir = dir.into();
    self
  }

  /// Limits the history to the last `depth` commits; 0, the default, clones all of it.
  #[must_use]
  pub fn depth(mut self, depth: u32) -> Self {
    self.depth = depth;
    self
  }

  /// Makes a bare clone, without a working tree, when `bare` is true.
  #[must_use]
  pub fn bare(mut self, bare: bool) -> Self {
    self.bare = bare;
    self
  }

  /// Sets the filter of a partial clone, such as `blob:none`; a server that does not
  /// support filters and a clone of a local path ignore it.
  #[must_use]
  pub fn filter(mut self, filter: impl Into<String>) -> Self {
    self.filter = Some(filter.into());
    self
  }

  /// Sets the standard output of `git`, inherited by default.
  #[must_use]
  pub fn stdout(mut self, stdout: Output) -> Self {
    self.stdout = stdout;
    self
  }

  /// Clones with:
  ///
  /// ```text
  /// git clone --branch <rev> [--depth <depth>] [--bare] [--filter=<filter>] -- \
  ///   <url> <dir>
  /// ```
  ///
  /// # Errors
  ///
  /// [`Error::Invalid`] for an empty URL, revision, directory or filter;
  /// [`Error::Canceled`] when the token is canceled; [`Error::Exec`] when `git` does not
  /// start or fails.
  pub async fn run(self, token: &CancellationToken) -> Result<()> {
    let mut values = vec![
      ("URL", OsStr::new(&self.url)),
      ("revision", OsStr::new(&self.rev)),
      ("directory", self.dir.as_os_str()),
    ];
    if let Some(filter) = &self.filter {
      values.push(("filter", OsStr::new(filter)));
    }
    require(&values, &[])?;
    let mut args = vec![OsString::from("clone"), "--branch".into(), self.rev.into()];
    if self.depth > 0 {
      args.extend(["--depth".into(), self.depth.to_string().into()]);
    }
    if self.bare {
      args.push("--bare".into());
    }
    if let Some(filter) = self.filter {
      args.push(format!("--filter={filter}").into());
    }
    args.extend(["--".into(), self.url.into(), self.dir.into_os_string()]);
    let command = Command::new(self.program).args(args);
    command.stdout(self.stdout).stderr(self.stderr).run(token).await?;
    Ok(())
  }
}

impl ChangedFiles {
  /// Starts a builder of the list of files changed from the revision `base` to `HEAD`.
  #[must_use]
  pub fn new(base: impl Into<String>) -> Self {
    Self {
      base: base.into(),
      head: String::from("HEAD"),
      merge_base: false,
      dir: PathBuf::from("."),
      program: PathBuf::from("git"),
      stderr: Output::Inherit,
    }
  }

  /// Compares the head with the merge base of both revisions instead of the base
  /// itself when `merge_base` is true.
  #[must_use]
  pub fn merge_base(mut self, merge_base: bool) -> Self {
    self.merge_base = merge_base;
    self
  }

  /// Lists the changed files with the command below, with `...` instead of `..` after
  /// [`ChangedFiles::merge_base`]:
  ///
  /// ```text
  /// git diff --name-only --no-relative --no-renames -z --end-of-options \
  ///   <base>..<head> --
  /// ```
  ///
  /// A renamed file is listed under its old and its new path. `--no-relative` keeps a
  /// `diff.relative` setting of the user from changing the paths, which are relative to
  /// the top of the repository and kept byte for byte, spaces and non-UTF-8 bytes
  /// included.
  ///
  /// # Errors
  ///
  /// [`Error::Invalid`] for an empty revision or directory; [`Error::Canceled`] when the
  /// token is canceled; [`Error::Exec`] when `git` does not start or fails.
  pub async fn output(self, token: &CancellationToken) -> Result<Vec<PathBuf>> {
    require_range(&self.base, &self.head, &self.dir, &[])?;
    let separator = if self.merge_base { "..." } else { ".." };
    let range = format!("{}{separator}{}", self.base, self.head);
    let names = Arc::new(Mutex::new(Vec::new()));
    let args = [
      "diff",
      "--name-only",
      "--no-relative",
      "--no-renames",
      "-z",
      "--end-of-options",
      range.as_str(),
      "--",
    ];
    Command::new(self.program)
      .args(args)
      .current_dir(self.dir)
      .stdout(Output::writer(Capture(Arc::clone(&names))))
      .stderr(self.stderr)
      .run(token)
      .await?;
    let names = mem::take(&mut *names.lock().unwrap_or_else(PoisonError::into_inner));
    Ok(
      names
        .split(|byte| *byte == 0)
        .filter(|name| !name.is_empty())
        .map(|name| PathBuf::from(OsStr::from_bytes(name)))
        .collect(),
    )
  }
}

impl PreviousTag {
  /// Starts a builder of the search of the nearest tag matching the glob `pattern` that
  /// is reachable from the revision `rev`, other than the tag `rev` itself.
  #[must_use]
  pub fn new(rev: impl Into<String>, pattern: impl Into<String>) -> Self {
    Self {
      rev: rev.into(),
      pattern: pattern.into(),
      dir: PathBuf::from("."),
      program: PathBuf::from("git"),
    }
  }

  /// Finds the tag with `LC_ALL=C` and:
  ///
  /// ```text
  /// git describe --tags --abbrev=0 --match <pattern> --exclude <tag> \
  ///   --end-of-options <rev>
  /// ```
  ///
  /// Here `<tag>` is `rev` without `refs/tags/` and with glob characters escaped.
  /// Another tag of the same commit as `rev` may be the result.
  ///
  /// No matching tag is an empty string, not an error: Git exits with 128 and says
  /// `No names found` or `No tags can describe`. The standard error of Git goes into the
  /// error text and nowhere else.
  ///
  /// # Errors
  ///
  /// [`Error::Invalid`] for an empty revision, pattern or directory; [`Error::Canceled`]
  /// when the token is canceled; [`Error::Describe`] for any other failure of `git`.
  pub async fn output(self, token: &CancellationToken) -> Result<String> {
    require(
      &[
        ("revision", OsStr::new(&self.rev)),
        ("pattern", OsStr::new(&self.pattern)),
        ("directory", self.dir.as_os_str()),
      ],
      &[],
    )?;
    let exclude = escape_glob(self.rev.strip_prefix("refs/tags/").unwrap_or(&self.rev));
    let diagnostic = Arc::new(Mutex::new(Vec::new()));
    let args = [
      "describe",
      "--tags",
      "--abbrev=0",
      "--match",
      self.pattern.as_str(),
      "--exclude",
      exclude.as_str(),
      "--end-of-options",
      self.rev.as_str(),
    ];
    let result = Command::new(self.program)
      .args(args)
      .current_dir(self.dir)
      .env("LC_ALL", "C")
      .stderr(Output::writer(Capture(Arc::clone(&diagnostic))))
      .output(token)
      .await;
    let bytes =
      mem::take(&mut *diagnostic.lock().unwrap_or_else(PoisonError::into_inner));
    let diagnostic = String::from_utf8_lossy(&bytes).trim().to_owned();
    match result {
      Ok(tag) => Ok(tag.trim().to_owned()),
      Err(exec::Error::Exit { code: 128, .. })
        if diagnostic
          .lines()
          .any(|line| NO_TAG.iter().any(|text| line.starts_with(text))) =>
      {
        Ok(String::new())
      }
      Err(exec::Error::Canceled) => Err(Error::Canceled),
      Err(source) => Err(Error::Describe { rev: self.rev, diagnostic, source }),
    }
  }
}

impl Diff {
  /// Starts a builder of `git diff` from the revision `base` to `HEAD`.
  #[must_use]
  pub fn new(base: impl Into<String>) -> Self {
    Self {
      base: base.into(),
      head: String::from("HEAD"),
      paths: Vec::new(),
      dir: PathBuf::from("."),
      program: PathBuf::from("git"),
      stderr: Output::Inherit,
    }
  }

  /// Returns the text of:
  ///
  /// ```text
  /// git diff --no-color --no-ext-diff --end-of-options <base> <head> -- <paths>
  /// ```
  ///
  /// # Errors
  ///
  /// [`Error::Invalid`] for an empty revision, directory or path; [`Error::Canceled`]
  /// when the token is canceled; [`Error::Exec`] when `git` does not start or fails or
  /// its output is not UTF-8.
  pub async fn output(self, token: &CancellationToken) -> Result<String> {
    require_range(&self.base, &self.head, &self.dir, &self.paths)?;
    let mut args = vec![
      OsString::from("diff"),
      "--no-color".into(),
      "--no-ext-diff".into(),
      "--end-of-options".into(),
      self.base.into(),
      self.head.into(),
      "--".into(),
    ];
    args.extend(self.paths.into_iter().map(PathBuf::into_os_string));
    text(self.program, args, self.dir, self.stderr, token).await
  }
}

impl Log {
  /// Starts a builder of `git log` of the commits after the revision `base` up to
  /// `HEAD`.
  #[must_use]
  pub fn new(base: impl Into<String>) -> Self {
    Self {
      base: base.into(),
      head: String::from("HEAD"),
      paths: Vec::new(),
      max_count: 0,
      dir: PathBuf::from("."),
      program: PathBuf::from("git"),
      stderr: Output::Inherit,
    }
  }

  /// Limits the log to the newest `max_count` commits; 0, the default, lists all.
  #[must_use]
  pub fn max_count(mut self, max_count: u32) -> Self {
    self.max_count = max_count;
    self
  }

  /// Returns the text of:
  ///
  /// ```text
  /// git log --oneline --no-merges --no-color --no-decorate [-n <max_count>] \
  ///   --end-of-options <base>..<head> -- <paths>
  /// ```
  ///
  /// # Errors
  ///
  /// [`Error::Invalid`] if the revision, the directory or a path is empty;
  /// [`Error::Canceled`] if the token is canceled; [`Error::Exec`] if `git` does not
  /// start, fails or prints bytes that are not UTF-8.
  pub async fn output(self, token: &CancellationToken) -> Result<String> {
    require_range(&self.base, &self.head, &self.dir, &self.paths)?;
    let mut args = vec![
      OsString::from("log"),
      "--oneline".into(),
      "--no-merges".into(),
      "--no-color".into(),
      "--no-decorate".into(),
    ];
    if self.max_count > 0 {
      args.extend(["-n".into(), self.max_count.to_string().into()]);
    }
    let range = format!("{}..{}", self.base, self.head);
    args.extend(["--end-of-options".into(), range.into(), "--".into()]);
    args.extend(self.paths.into_iter().map(PathBuf::into_os_string));
    text(self.program, args, self.dir, self.stderr, token).await
  }
}

impl Show {
  /// Starts a builder of `git show` of the file `path` at the revision `rev`; the path
  /// is relative to the top of the repository, or to the directory with a leading
  /// `./`.
  #[must_use]
  pub fn new(rev: impl Into<String>, path: impl Into<PathBuf>) -> Self {
    Self {
      rev: rev.into(),
      path: path.into(),
      dir: PathBuf::from("."),
      program: PathBuf::from("git"),
      stderr: Output::Inherit,
    }
  }

  /// Returns the text of:
  ///
  /// ```text
  /// git show --no-color --no-ext-diff --end-of-options <rev>:<path>
  /// ```
  ///
  /// # Errors
  ///
  /// [`Error::Invalid`] for an empty revision, path or directory; [`Error::Canceled`]
  /// when the token is canceled; [`Error::Exec`] when `git` does not start or fails or
  /// its output is not UTF-8.
  pub async fn output(self, token: &CancellationToken) -> Result<String> {
    require(
      &[
        ("revision", OsStr::new(&self.rev)),
        ("path", self.path.as_os_str()),
        ("directory", self.dir.as_os_str()),
      ],
      &[],
    )?;
    let mut object = OsString::from(self.rev);
    object.push(":");
    object.push(self.path);
    let args = [
      OsString::from("show"),
      "--no-color".into(),
      "--no-ext-diff".into(),
      "--end-of-options".into(),
      object,
    ];
    text(self.program, args, self.dir, self.stderr, token).await
  }
}

/// Writer that collects bytes for a caller holding another handle on them.
struct Capture(Arc<Mutex<Vec<u8>>>);

impl Write for Capture {
  fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
    self.0.lock().unwrap_or_else(PoisonError::into_inner).extend_from_slice(buf);
    Ok(buf.len())
  }

  fn flush(&mut self) -> io::Result<()> {
    Ok(())
  }
}

/// Fails with [`Error::Invalid`] naming the first empty value or path.
fn require(values: &[(&str, &OsStr)], paths: &[PathBuf]) -> Result<()> {
  let paths = paths.iter().map(|path| ("path", path.as_os_str()));
  match values.iter().copied().chain(paths).find(|(_, value)| value.is_empty()) {
    Some((name, _)) => Err(Error::Invalid(format!("{name} is empty"))),
    None => Ok(()),
  }
}

/// Escapes the characters that `--exclude` would take for a glob.
fn escape_glob(name: &str) -> String {
  let mut escaped = String::with_capacity(name.len());
  for symbol in name.chars() {
    if matches!(symbol, '*' | '?' | '[' | '\\') {
      escaped.push('\\');
    }
    escaped.push(symbol);
  }
  escaped
}

/// Fails with [`Error::Invalid`] naming the first empty revision, directory or path.
fn require_range(base: &str, head: &str, dir: &Path, paths: &[PathBuf]) -> Result<()> {
  require(
    &[
      ("base", OsStr::new(base)),
      ("head", OsStr::new(head)),
      ("directory", dir.as_os_str()),
    ],
    paths,
  )
}

/// Runs `program` with `args` and returns its standard output.
async fn text(
  program: PathBuf,
  args: impl IntoIterator<Item = OsString>,
  dir: PathBuf,
  stderr: Output,
  token: &CancellationToken,
) -> Result<String> {
  let command = Command::new(program).args(args).current_dir(dir);
  Ok(command.stderr(stderr).output(token).await?)
}

#[cfg(test)]
mod tests;
