//! Installing Debian packages with apt.
//!
//! [`Ensure`] checks the dpkg status database for a list of packages and installs the
//! missing ones with `sudo DEBIAN_FRONTEND=noninteractive apt-get update` and
//! `apt-get install --no-install-recommends -y`. A package counts as installed when its
//! status is `install ok installed` or `hold ok installed`. Names are bare Debian
//! package names: no architecture, version or release suffix, and no `-` at the end,
//! which `apt-get` reads as a request to remove the package.
//!
//! Concurrent callers, also in other processes and in Go programs of go-lib-ci, take
//! turns through an advisory lock of a file: [`Ensure::lock_path`], else the variable
//! [`APT_LOCK_PATH_ENV`], else [`DEFAULT_APT_LOCK_PATH`]. The status is read again under
//! the lock, so a caller that waited does not install what the previous one did. A new
//! lock file, and an empty regular one of the current user with another mode, is made
//! writable for everybody, so that other users can take it too; a file system that
//! refuses the mode gives [`Error::Lock`] on every call until the mode is fixed. The
//! mode is set only when the path itself is that file, never through a symbolic link.
//! A non-empty file, a file of another user and the target of a symbolic link are used
//! as they are, and a path that is not a regular file, such as a directory or a named
//! pipe, gives [`Error::Lock`] at once, without waiting and without a mode change. The
//! same error comes when the path, followed through symbolic links, no longer names the
//! opened file, with the same device and inode, because it was swapped while the lock
//! file was opened, and when the metadata of the path cannot be read.
//!
//! `sudo` must allow setting `DEBIAN_FRONTEND`, as `NOPASSWD: ALL` does; otherwise its
//! error is returned as is. Without a terminal `sudo` fails at once instead of asking
//! for a password. Canceling the token kills `sudo` only: `apt-get`, running as root,
//! may go on after the lock is released, and then the next caller may fail on the lock
//! of dpkg.

// cspell:ignore dpkg noninteractive NOPASSWD rustix

use std::collections::HashSet;
use std::ffi::{OsStr, OsString};
use std::fs::{self, File, Metadata, OpenOptions, Permissions, TryLockError};
use std::io::{self, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::Duration;

use rustix::process::geteuid;
use tokio_util::sync::CancellationToken;

use crate::Output;
use crate::SharedOutput;
use crate::exec::{self, Command};
use crate::retry;

#[cfg(test)]
mod tests;

/// Default lock file, the same as in go-lib-ci.
pub const DEFAULT_APT_LOCK_PATH: &str = "/var/lock/go-lib-ci-apt.lock";
/// Variable with the lock file, the same as in go-lib-ci.
pub const APT_LOCK_PATH_ENV: &str = "CI_APT_LOCK_PATH";

/// Status database of dpkg.
const DEFAULT_STATUS_FILE: &str = "/var/lib/dpkg/status";
/// Program that runs `apt-get` as root.
const DEFAULT_SUDO: &str = "sudo";
/// Program that installs packages.
const DEFAULT_APT_GET: &str = "apt-get";
/// `O_NONBLOCK` of Linux (`asm-generic`, x86 and arm), as neither `libc` nor
/// `rustix::fs` is a dependency; with it opening a named pipe does not wait for a writer.
const O_NONBLOCK: i32 = 0o4000;
/// Pause between two tries to take a busy lock.
const LOCK_POLL: Duration = Duration::from_millis(100);

/// Errors of installing packages.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
  /// The token was canceled.
  #[error("apt install canceled")]
  Canceled,
  /// A package name is empty or not a bare Debian package name; nothing was done.
  #[error("{0}")]
  Invalid(String),
  /// Reading the dpkg status database failed.
  #[error("read dpkg status {}: {source}", .path.display())]
  Status {
    /// The status file.
    path: PathBuf,
    /// The failure.
    source: io::Error,
  },
  /// Opening or locking the lock file failed.
  #[error("acquire apt lock {}: {source}", .path.display())]
  Lock {
    /// The lock file.
    path: PathBuf,
    /// The failure.
    source: io::Error,
  },
  /// `apt-get update` failed.
  #[error("apt-get update: {0}")]
  Update(#[source] exec::Error),
  /// `apt-get install` failed.
  #[error("apt-get install: {0}")]
  Install(#[source] exec::Error),
}

/// Result of installing packages.
pub type Result<T> = std::result::Result<T, Error>;

/// Source of environment variables; tests replace the process environment.
type EnvLookup = Box<dyn Fn(&OsStr) -> Option<OsString> + Send + Sync>;

/// Packages to install unless they are installed already.
///
/// The package list is required; other settings are optional, and setting one again
/// replaces it. For every package a line `==> package [<name>]… exist` or `… install`
/// goes to the standard output, ahead of the output of `apt-get`.
#[must_use = "packages are installed only by run"]
pub struct Ensure {
  packages: Vec<String>,
  status_file: PathBuf,
  lock_path: Option<PathBuf>,
  stdout: Output,
  stderr: Output,
  sudo: PathBuf,
  apt_get: OsString,
  env: EnvLookup,
}

impl Ensure {
  /// Starts a builder for `packages`; repeated names count once.
  pub fn new(packages: impl IntoIterator<Item = impl Into<String>>) -> Self {
    Self {
      packages: packages.into_iter().map(Into::into).collect(),
      status_file: PathBuf::from(DEFAULT_STATUS_FILE),
      lock_path: None,
      stdout: Output::Inherit,
      stderr: Output::Inherit,
      sudo: PathBuf::from(DEFAULT_SUDO),
      apt_get: OsString::from(DEFAULT_APT_GET),
      env: Box::new(process_env),
    }
  }

  /// Sets the dpkg status database; `/var/lib/dpkg/status` otherwise, and for an empty
  /// path.
  pub fn status_file(mut self, path: impl Into<PathBuf>) -> Self {
    self.status_file = Some(path.into())
      .filter(|path| !path.as_os_str().is_empty())
      .unwrap_or_else(|| PathBuf::from(DEFAULT_STATUS_FILE));
    self
  }

  /// Sets the lock file, which wins over [`APT_LOCK_PATH_ENV`] and
  /// [`DEFAULT_APT_LOCK_PATH`]; an empty path leaves the choice to them.
  pub fn lock_path(mut self, path: impl Into<PathBuf>) -> Self {
    self.lock_path = Some(path.into()).filter(|path| !path.as_os_str().is_empty());
    self
  }

  /// Sets where the package lines and the standard output of `apt-get` go.
  pub fn stdout(mut self, stdout: Output) -> Self {
    self.stdout = stdout;
    self
  }

  /// Sets where the standard error of `apt-get` goes.
  pub fn stderr(mut self, stderr: Output) -> Self {
    self.stderr = stderr;
    self
  }

  /// Sets the program that runs `apt-get` as root; `sudo` otherwise, and for an empty
  /// path.
  pub fn sudo(mut self, program: impl Into<PathBuf>) -> Self {
    self.sudo = Some(program.into())
      .filter(|program| !program.as_os_str().is_empty())
      .unwrap_or_else(|| PathBuf::from(DEFAULT_SUDO));
    self
  }

  /// Sets the program that `sudo` runs; `apt-get` otherwise, and for an empty name.
  pub fn apt_get(mut self, program: impl Into<OsString>) -> Self {
    self.apt_get = Some(program.into())
      .filter(|program| !program.is_empty())
      .unwrap_or_else(|| OsString::from(DEFAULT_APT_GET));
    self
  }

  /// Installs the packages that are missing.
  ///
  /// An empty list runs nothing, and neither does a list of installed packages, which
  /// only gets its lines: then neither the lock nor the token is looked at.
  ///
  /// # Errors
  ///
  /// [`Error::Invalid`] for a bad name, [`Error::Status`] when the status database is
  /// unreadable, [`Error::Lock`] when the lock file fails, [`Error::Update`] and
  /// [`Error::Install`] when a command fails and [`Error::Canceled`] when the token is
  /// canceled while waiting for the lock or running a command.
  pub async fn run(self, token: &CancellationToken) -> Result<()> {
    let names = names(&self.packages)?;
    if names.is_empty() {
      return Ok(());
    }
    let mut stdout = SharedOutput::stdout(self.stdout);
    let installed = read_installed(&self.status_file)?;
    for name in &names {
      let state = if installed.contains(*name) { "exist" } else { "install" };
      // The lines only decorate the output, so a broken stream must not stop the work.
      let _ = writeln!(stdout, "==> package [{name}]… {state}");
    }
    if names.iter().all(|name| installed.contains(*name)) {
      return Ok(());
    }
    let path = lock_path(self.lock_path, (self.env)(OsStr::new(APT_LOCK_PATH_ENV)));
    let _lock = lock(token, &path, File::try_lock).await?;
    let installed = read_installed(&self.status_file)?;
    let missing: Vec<&str> =
      names.into_iter().filter(|name| !installed.contains(*name)).collect();
    if missing.is_empty() {
      return Ok(());
    }
    let stderr = SharedOutput::stderr(self.stderr);
    let apt = |args: &[&str]| {
      let mut argv =
        vec![OsString::from("DEBIAN_FRONTEND=noninteractive"), self.apt_get.clone()];
      argv.extend(args.iter().map(OsString::from));
      Command::new(&self.sudo).args(argv).stdout(stdout.output()).stderr(stderr.output())
    };
    apt(&["update"]).run(token).await.map_err(|error| step(error, Error::Update))?;
    let mut install = vec!["install", "--no-install-recommends", "-y", "--"];
    install.extend(missing);
    apt(&install).run(token).await.map_err(|error| step(error, Error::Install))
  }
}

/// Checks the names and drops repeated ones, keeping the order.
fn names(packages: &[String]) -> Result<Vec<&str>> {
  let mut names = Vec::new();
  for name in packages {
    if name.is_empty() {
      return Err(Error::Invalid("empty package name provided".to_owned()));
    }
    if !valid_name(name) {
      return Err(Error::Invalid(format!("bad package name {name:?}")));
    }
    if !names.contains(&name.as_str()) {
      names.push(name.as_str());
    }
  }
  Ok(names)
}

/// Tells whether `name` matches `[a-z0-9][a-z0-9+.-]*` and does not end with `-`, which
/// `apt-get` takes for a removal.
fn valid_name(name: &str) -> bool {
  let mut bytes = name.bytes();
  !name.ends_with('-')
    && bytes
      .next()
      .is_some_and(|first| first.is_ascii_lowercase() || first.is_ascii_digit())
    && bytes.all(|byte| {
      byte.is_ascii_lowercase()
        || byte.is_ascii_digit()
        || matches!(byte, b'+' | b'-' | b'.')
    })
}

/// Picks the lock file: the setting, else a non-empty `env`, else the default.
fn lock_path(setting: Option<PathBuf>, env: Option<OsString>) -> PathBuf {
  setting
    .or_else(|| env.filter(|value| !value.is_empty()).map(PathBuf::from))
    .unwrap_or_else(|| PathBuf::from(DEFAULT_APT_LOCK_PATH))
}

/// Turns a cancellation of a command into [`Error::Canceled`] and wraps other failures.
fn step(error: exec::Error, wrap: fn(exec::Error) -> Error) -> Error {
  match error {
    exec::Error::Canceled => Error::Canceled,
    error => wrap(error),
  }
}

fn read_installed(path: &Path) -> Result<HashSet<String>> {
  let status = std::fs::read(path)
    .map_err(|source| Error::Status { path: path.to_owned(), source })?;
  Ok(installed(&status))
}

/// Returns the installed packages of a dpkg status database.
///
/// Records are separated by empty lines, a field is `<name>:<value>` with any spaces
/// around the value, and lines that start with a space or a tab continue the previous
/// field. Bytes are read as they are: a value that is not UTF-8 matters only in the
/// field `Package`.
fn installed(status: &[u8]) -> HashSet<String> {
  let mut found = HashSet::new();
  let (mut package, mut state) = (None, false);
  for line in status.split(|&byte| byte == b'\n').chain([&b""[..]]) {
    if line.trim_ascii().is_empty() {
      if let Some(name) = package.take().filter(|_| state) {
        found.insert(name);
      }
      state = false;
    } else if !line.starts_with(b" ") && !line.starts_with(b"\t") {
      let Some(colon) = line.iter().position(|&byte| byte == b':') else {
        continue;
      };
      let (field, value) = (line[..colon].trim_ascii(), line[colon + 1..].trim_ascii());
      if field.eq_ignore_ascii_case(b"Package") {
        package = std::str::from_utf8(value).ok().map(str::to_owned);
      } else if field.eq_ignore_ascii_case(b"Status") {
        state = installed_state(value);
      }
    }
  }
  found
}

/// Tells whether a `Status` value means an installed package: `install ok installed` or
/// `hold ok installed`.
fn installed_state(value: &[u8]) -> bool {
  let words: Vec<&[u8]> =
    value.split(u8::is_ascii_whitespace).filter(|word| !word.is_empty()).collect();
  matches!(words.as_slice(), [b"install" | b"hold", b"ok", b"installed"])
}

/// Takes the lock of `path`, waiting for it while another holder keeps it; closing the
/// file releases it. `try_lock` is [`File::try_lock`] except in tests.
async fn lock(
  token: &CancellationToken,
  path: &Path,
  try_lock: fn(&File) -> std::result::Result<(), TryLockError>,
) -> Result<File> {
  let failed = |source| Error::Lock { path: path.to_owned(), source };
  if token.is_cancelled() {
    return Err(Error::Canceled);
  }
  let file = open_lock(
    path,
    File::set_permissions,
    File::metadata,
    followed_metadata,
    path_metadata,
  )
  .map_err(failed)?;
  loop {
    match try_lock(&file) {
      Ok(()) => return Ok(file),
      Err(TryLockError::WouldBlock) => {}
      Err(TryLockError::Error(source)) => return Err(failed(source)),
    }
    if !retry::wait(token, LOCK_POLL).await {
      return Err(Error::Canceled);
    }
  }
}

/// Reads a variable of the process environment.
fn process_env(key: &OsStr) -> Option<OsString> {
  std::env::var_os(key)
}

/// Metadata of what the path names, following symbolic links.
fn followed_metadata(path: &Path) -> io::Result<Metadata> {
  fs::metadata(path)
}

/// Metadata of the path itself, even when it is a symbolic link.
fn path_metadata(path: &Path) -> io::Result<Metadata> {
  fs::symlink_metadata(path)
}

/// Creates the lock file, or opens an existing one for reading, which is enough for a
/// lock. Both opens do not block, so a named pipe, also one that replaced the path just
/// now, is opened at once; an opened object that is not a regular file, such as a
/// directory, a pipe or a device, is an error before the mode is touched. The path,
/// followed through symbolic links, must still name the opened file, with the same
/// device and inode, and metadata of the path that cannot be read is an error; this is
/// the last check, after the mode is changed, so no swap before it goes unseen. A path
/// that is itself an empty regular file of the current user gets mode 0666; any other
/// regular file, including the target of a symbolic link, is used as it is.
/// `chmod` is [`File::set_permissions`], `fstat` is [`File::metadata`], `stat` is
/// [`followed_metadata`] and `lstat` is [`path_metadata`] except in tests.
fn open_lock(
  path: &Path,
  chmod: fn(&File, Permissions) -> io::Result<()>,
  fstat: fn(&File) -> io::Result<Metadata>,
  stat: fn(&Path) -> io::Result<Metadata>,
  lstat: fn(&Path) -> io::Result<Metadata>,
) -> io::Result<File> {
  let opened = match OpenOptions::new()
    .write(true)
    .create_new(true)
    .mode(0o666)
    .custom_flags(O_NONBLOCK)
    .open(path)
  {
    Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
      OpenOptions::new().read(true).custom_flags(O_NONBLOCK).open(path)
    }
    opened => opened,
  };
  let file = opened?;
  let meta = fstat(&file)?;
  if !meta.is_file() {
    return Err(io::Error::other("not a regular file"));
  }
  // The umask cuts the mode of a new file, and an earlier call may have failed to set
  // it; only the owner can change it, a file with data is not a lock file, and the
  // target of a link is not ours to change.
  let own = meta.uid() == geteuid().as_raw() && meta.len() == 0;
  if own && meta.mode() & 0o777 != 0o666 {
    let itself = lstat(path)?;
    if itself.is_file() && (itself.dev(), itself.ino()) == (meta.dev(), meta.ino()) {
      chmod(&file, Permissions::from_mode(0o666))?;
    }
  }
  let named = stat(path)?;
  if (named.dev(), named.ino()) != (meta.dev(), meta.ino()) {
    return Err(io::Error::other("the lock path was replaced"));
  }
  Ok(file)
}
