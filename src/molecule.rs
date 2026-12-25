//! Molecule test setup of the Ansible role repositories of `raven428`.
//!
//! [`Prepare`] makes the host ready for `molecule`: it installs `moreutils` on request,
//! downloads the Ansible `AppImage` from the latest or a tagged release of
//! `raven428/container-images` into `<home>/bin`, picks `ANSIBLE_ROLES_PATH` and the
//! prefix of `ANSIBLE_LOG_PATH`, and links the source of the role into the roles path.
//! [`Create`] and [`RunGroup`] run `molecule create` and the converge and idempotence
//! group of a scenario.
//!
//! [`CloneRoleRefs`] replaces roles that Ansible Galaxy installed with git branches or
//! tags named by environment variables. It passes the ref to `git clone --branch`, so a
//! commit hash fails the clone, as in the Go library. It removes the old role before
//! cloning, so after a failed clone the old role is gone, and a canceled clone may leave
//! a partial one.
//!
//! The release is read with the token of [`GITHUB_TOKEN_ENV`], else of `GITHUB_TOKEN`,
//! both trimmed; without a token it is read anonymously. Runs that share a home
//! directory share `<home>/bin`, and parallel downloads into it are not supported.
//!
//! Only a regular file `<home>/bin/<asset>` serves as an earlier copy; a symbolic link
//! there is never reused. The copy is kept without a transfer when it matches the digest
//! of the release, and it is used, even an outdated one, when the release lookup or the
//! transfer fails. Any other failure, such as cancellation, a malformed digest or a bad
//! address of the asset, fails the run even with the copy.
//!
//! Without [`Prepare::isolated`] the roles path is `/tmp/ansible/roles2test`, shared by
//! every run on the host: a run replaces whatever has the name of the role there – the
//! link of another run or even a directory, as in the Go library. The source of the role
//! is not checked, so a missing one leaves a dangling link.
//!
//! An isolated run creates a fresh directory `<base>/<prefix>-tests-<uuid>` with mode
//! `0700` for its roles and logs. The caller removes it after the tests; a failed
//! [`Prepare::run`] removes it itself and ignores a failure of that removal.
//!
//! The lines the module prints – banners, the link, the git refs – only decorate the
//! output, so a failed write does not fail the operation. Canceling the token kills the
//! program being run but not its children, as in [`exec::Command`].

// cspell:ignore appimage ghted idempotence moreutils raven428 roles2test dpkg

use std::ffi::OsString;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use tokio::fs;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::Output;
use crate::SharedOutput;
use crate::exec::{self, Command};
use crate::ghted::Client;
use crate::ghted::download::{self, Download};
use crate::git;
use crate::packages::{self, Ensure};

#[cfg(test)]
mod tests;

/// Variable of the GitHub token that [`Prepare::require_github_token`] demands; it wins
/// over `GITHUB_TOKEN`.
pub const GITHUB_TOKEN_ENV: &str = "ANSIBLE_GITHUB_TOKEN";

/// Variable of the token used when [`GITHUB_TOKEN_ENV`] is empty.
const FALLBACK_TOKEN_ENV: &str = "GITHUB_TOKEN";

/// Asset downloaded when no name is set.
const DEFAULT_APP_IMAGE_NAME: &str = "ansible-11-001.AppImage";

/// Repository whose releases carry the Ansible `AppImage`.
const APP_IMAGE_REPO: &str = "raven428/container-images";

/// Base of the paths of the runs that are not isolated.
const SHARED_BASE: &str = "/tmp";

/// Roles path of the runs that are not isolated, in [`SHARED_BASE`].
const SHARED_ROLES_PATH: &str = "ansible/roles2test";

/// Log prefix of the runs that are not isolated, in [`SHARED_BASE`], before `-<uuid>`.
const SHARED_LOG_BASE: &str = "molecule";

/// Base of an isolated directory when neither the setting nor `RUNNER_TEMP` gives one.
const DEFAULT_ISOLATED_BASE: &str = "/var/tmp";

/// Variable of the job directory of GitHub Actions.
const RUNNER_TEMP_ENV: &str = "RUNNER_TEMP";

/// Variable of the Ansible roles path.
const ROLES_PATH_ENV: &str = "ANSIBLE_ROLES_PATH";

/// Variable of the Ansible log file.
const LOG_PATH_ENV: &str = "ANSIBLE_LOG_PATH";

/// Package that [`Prepare::ensure_moreutils`] installs.
const MOREUTILS: &str = "moreutils";

/// Stages and modes of [`RunGroup`], in order.
const STEPS: [(&str, &str); 5] = [
  ("converge", "check"),
  ("converge", "action"),
  ("idempotence", "action"),
  ("converge", "check"),
  ("idempotence", "check"),
];

/// Errors of the molecule operations.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
  /// The token was canceled. `last`, when present, is the failure of an earlier attempt
  /// of the `AppImage` download; a cancellation during a pause between its attempts
  /// always has it. `last` is never `Canceled`.
  #[error("canceled")]
  Canceled {
    /// The failure the download was going to repeat after.
    #[source]
    last: Option<Box<Error>>,
  },
  /// A setting or a variable is empty or malformed; nothing was changed.
  #[error("invalid molecule settings: {0}")]
  Invalid(String),
  /// A file system operation failed.
  #[error("{what}: {source}")]
  Io {
    /// The operation and its path.
    what: String,
    /// The failure.
    source: io::Error,
  },
  /// Installing the packages failed.
  #[error("install packages: {0}")]
  Packages(#[source] packages::Error),
  /// Downloading the `AppImage` failed, and no earlier copy could be used in its place.
  #[error("fetch ansible AppImage: {0}")]
  Download(#[source] download::Error),
  /// `molecule` did not start or failed.
  #[error("{0}")]
  Exec(#[source] exec::Error),
  /// `git clone` did not start or failed.
  #[error("{0}")]
  Git(#[source] git::Error),
}

impl From<packages::Error> for Error {
  fn from(err: packages::Error) -> Self {
    match err {
      packages::Error::Canceled => Self::Canceled { last: None },
      err => Self::Packages(err),
    }
  }
}

impl From<download::Error> for Error {
  fn from(err: download::Error) -> Self {
    match err {
      download::Error::Canceled { last } => {
        Self::Canceled { last: last.map(|last| Box::new(Self::from(*last))) }
      }
      err => Self::Download(err),
    }
  }
}

impl From<exec::Error> for Error {
  fn from(err: exec::Error) -> Self {
    match err {
      exec::Error::Canceled => Self::Canceled { last: None },
      err => Self::Exec(err),
    }
  }
}

impl From<git::Error> for Error {
  fn from(err: git::Error) -> Self {
    match err {
      git::Error::Canceled => Self::Canceled { last: None },
      err => Self::Git(err),
    }
  }
}

/// Result of the molecule operations.
pub type Result<T> = std::result::Result<T, Error>;

/// Reads a variable; tests pass their own so that they never change the process.
type Lookup = dyn Fn(&str) -> Option<OsString> + Send + Sync;

/// Owned [`Lookup`] of a builder.
type Env = Box<Lookup>;

/// Changes the default client of [`Prepare`]; tests point it at a local server.
type Adjust = Box<dyn Fn(Client) -> Client + Send + Sync>;

/// Reads a variable of the current process.
fn process_env(key: &str) -> Option<OsString> {
  std::env::var_os(key)
}

/// Returns a variable as text, empty when it is not set.
fn text(env: &Lookup, key: &str) -> String {
  env(key).map(|value| value.to_string_lossy().into_owned()).unwrap_or_default()
}

/// Keeps a path only when it is not empty.
fn non_empty(path: PathBuf) -> Option<PathBuf> {
  (!path.as_os_str().is_empty()).then_some(path)
}

/// Returns the first non-empty value, or an empty one.
fn first_non_empty<'a>(values: &[&'a str]) -> &'a str {
  values.iter().copied().find(|value| !value.is_empty()).unwrap_or_default()
}

/// Accepts one plain file name: a path in it could remove files outside the roles path.
fn check_name(what: &str, name: &str) -> Result<()> {
  if name.is_empty() || name == "." || name == ".." || name.contains(['/', '\0']) {
    return Err(Error::Invalid(format!("bad {what} {name:?}")));
  }
  Ok(())
}

/// Packages that [`Prepare`] installs first.
enum Packages {
  /// None.
  Off,
  /// `moreutils` with the outputs of [`Prepare`].
  Moreutils,
  /// The caller's own.
  Custom(Box<Ensure>),
}

/// Builder of the molecule setup of one role; [`run`](Self::run) performs it.
///
/// Required parameters go to [`Prepare::new`], optional ones are chained; calling a
/// method again overwrites the value.
pub struct Prepare {
  role_dir: String,
  source_dir: Option<PathBuf>,
  app_image_name: String,
  release: String,
  require_token: bool,
  packages: Packages,
  isolated: Option<String>,
  tmp_base: Option<PathBuf>,
  home_dir: Option<PathBuf>,
  client: Option<Client>,
  stdout: Output,
  stderr: Output,
  env: Env,
  /// Gives the current directory; tests make it fail.
  cwd: fn() -> io::Result<PathBuf>,
  /// Gives the unique part of the paths; tests fix it.
  id: fn() -> String,
  /// Status database of dpkg for `moreutils`; tests point it at their own file.
  dpkg_status: Option<PathBuf>,
  adjust: Option<Adjust>,
  /// Base of the shared paths; tests move it into their own directory.
  shared_base: PathBuf,
}

/// Paths that [`Prepare::run`] set up.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct PrepareResult {
  /// The downloaded `AppImage`, an absolute path; pass it to [`Create`] and [`RunGroup`].
  pub app_image_bin: PathBuf,
  /// The value for `ANSIBLE_ROLES_PATH`, which holds the link of the role.
  pub roles_path: PathBuf,
  /// The prefix of the log files of `molecule`.
  pub log_base: PathBuf,
  /// The directory of an isolated run, which the caller removes; `None` otherwise.
  pub isolated_dir: Option<PathBuf>,
}

impl Prepare {
  /// Starts a setup that links the role as `role_dir`, one plain directory name, in the
  /// roles path.
  #[must_use]
  pub fn new(role_dir: impl Into<String>) -> Self {
    Self {
      role_dir: role_dir.into(),
      source_dir: None,
      app_image_name: String::new(),
      release: String::new(),
      require_token: false,
      packages: Packages::Off,
      isolated: None,
      tmp_base: None,
      home_dir: None,
      client: None,
      stdout: Output::Inherit,
      stderr: Output::Inherit,
      env: Box::new(process_env),
      cwd: std::env::current_dir,
      id: new_id,
      dpkg_status: None,
      adjust: None,
      shared_base: PathBuf::from(SHARED_BASE),
    }
  }

  /// Sets the source of the role that the link points to, the current directory when
  /// empty or unset; a relative path is taken from the current directory.
  #[must_use]
  pub fn source_dir(mut self, dir: impl Into<PathBuf>) -> Self {
    self.source_dir = non_empty(dir.into());
    self
  }

  /// Sets the asset name of the `AppImage`, `ansible-11-001.AppImage` when empty or
  /// unset.
  #[must_use]
  pub fn app_image_name(mut self, name: impl Into<String>) -> Self {
    self.app_image_name = name.into();
    self
  }

  /// Sets the release tag of the `AppImage`; empty, unset and `latest` mean the latest
  /// release.
  #[must_use]
  pub fn release(mut self, release: impl Into<String>) -> Self {
    self.release = release.into();
    self
  }

  /// Fails the setup before any action when [`GITHUB_TOKEN_ENV`] is empty after
  /// trimming; off by default.
  #[must_use]
  pub fn require_github_token(mut self, on: bool) -> Self {
    self.require_token = on;
    self
  }

  /// Installs `moreutils`, which gives `sponge`, once the settings are checked and before
  /// any other action; off by default.
  #[must_use]
  pub fn ensure_moreutils(mut self, on: bool) -> Self {
    self.packages = if on { Packages::Moreutils } else { Packages::Off };
    self
  }

  /// Runs `ensure` once the settings are checked and before any other action, instead of
  /// the default installation of `moreutils`; it is used as it is, with its own packages
  /// and outputs.
  #[must_use]
  pub fn packages(mut self, ensure: Ensure) -> Self {
    self.packages = Packages::Custom(Box::new(ensure));
    self
  }

  /// Isolates the run in a fresh directory `<base>/<prefix>-tests-<uuid>`, where
  /// `prefix` is one plain name; shared paths by default.
  #[must_use]
  pub fn isolated(mut self, prefix: impl Into<String>) -> Self {
    self.isolated = Some(prefix.into());
    self
  }

  /// Sets the base of the isolated directory; when empty or unset, `RUNNER_TEMP`, else
  /// `/var/tmp`.
  #[must_use]
  pub fn tmp_base(mut self, dir: impl Into<PathBuf>) -> Self {
    self.tmp_base = non_empty(dir.into());
    self
  }

  /// Sets the home directory whose `bin` receives the `AppImage`, `HOME` when unset; an
  /// empty path fails [`run`](Self::run).
  #[must_use]
  pub fn home_dir(mut self, dir: impl Into<PathBuf>) -> Self {
    self.home_dir = Some(dir.into());
    self
  }

  /// Downloads with `client` as it is, with its repository, token and address. The
  /// default is a client of `raven428/container-images` with the token of the
  /// environment, anonymous without one, writing to the standard error of the setup.
  #[must_use]
  pub fn client(mut self, client: Client) -> Self {
    self.client = Some(client);
    self
  }

  /// Sets the standard output of the setup and its package installation, inherited by
  /// default.
  #[must_use]
  pub fn stdout(mut self, stdout: Output) -> Self {
    self.stdout = stdout;
    self
  }

  /// Sets the standard error of the setup, its package installation and its default
  /// client, inherited by default.
  #[must_use]
  pub fn stderr(mut self, stderr: Output) -> Self {
    self.stderr = stderr;
    self
  }

  /// Installs the packages, picks the paths, downloads the `AppImage` and links the
  /// role, in this order.
  ///
  /// # Errors
  ///
  /// [`Error::Invalid`] for a bad role name or prefix, an empty home directory or a
  /// missing required token, before any action; [`Error::Packages`] when the
  /// installation fails; [`Error::Download`] when the download fails and the module
  /// documentation allows no earlier copy in its place; [`Error::Io`] when a directory
  /// or the link cannot be made; [`Error::Canceled`] when the token is canceled.
  pub async fn run(self, token: &CancellationToken) -> Result<PrepareResult> {
    let Self {
      role_dir,
      source_dir,
      app_image_name,
      release,
      require_token,
      packages,
      isolated,
      tmp_base,
      home_dir,
      client,
      stdout,
      stderr,
      env,
      cwd,
      id,
      dpkg_status,
      adjust,
      shared_base,
    } = self;
    check_name("role directory", &role_dir)?;
    if let Some(prefix) = &isolated {
      check_name("isolated directory prefix", prefix)?;
    }
    let home =
      home_dir.unwrap_or_else(|| env("HOME").map(PathBuf::from).unwrap_or_default());
    if home.as_os_str().is_empty() {
      return Err(Error::Invalid("empty home directory".to_owned()));
    }
    let ansible_token = text(&env, GITHUB_TOKEN_ENV).trim().to_owned();
    if require_token && ansible_token.is_empty() {
      return Err(Error::Invalid(format!(
        "mandatory variable [{GITHUB_TOKEN_ENV}] not found"
      )));
    }
    let mut stdout = SharedOutput::stdout(stdout);
    let stderr = SharedOutput::stderr(stderr);
    let ensure = match packages {
      Packages::Off => None,
      Packages::Moreutils => Some(moreutils(dpkg_status, &stdout, &stderr)),
      Packages::Custom(ensure) => Some(*ensure),
    };
    if let Some(ensure) = ensure {
      Box::pin(ensure.run(token)).await?;
    }
    let (roles_path, log_base, isolated_dir) =
      locations(isolated.as_deref(), tmp_base, &env, &id(), &shared_base);
    if let Some(dir) = &isolated_dir {
      create_isolated(dir).await.map_err(|source| Error::Io {
        what: format!("create isolated directory {}", dir.display()),
        source,
      })?;
    }
    let client = client.unwrap_or_else(|| {
      let fallback = text(&env, FALLBACK_TOKEN_ENV);
      let token = first_non_empty(&[ansible_token.as_str(), fallback.trim()]);
      adjust
        .iter()
        .fold(default_client(token, stderr.output()), |client, adjust| adjust(client))
    });
    let linked = async {
      let bin =
        fetch(&client, token, &app_image_name, &release, &home, stdout.output()).await?;
      link_role(&roles_path, &role_dir, source_dir, cwd, &mut stdout).await?;
      Ok::<_, Error>(bin)
    }
    .await;
    match linked {
      Ok(app_image_bin) => {
        Ok(PrepareResult { app_image_bin, roles_path, log_base, isolated_dir })
      }
      Err(error) => {
        if let Some(dir) = isolated_dir {
          // The failure of the setup matters more than a directory left behind.
          let _ = fs::remove_dir_all(dir).await;
        }
        Err(error)
      }
    }
  }
}

/// Gives a version 7 UUID, which sorts by creation time.
fn new_id() -> String {
  Uuid::now_v7().to_string()
}

/// Builds the default installation of `moreutils`.
fn moreutils(
  status: Option<PathBuf>,
  stdout: &SharedOutput,
  stderr: &SharedOutput,
) -> Ensure {
  let ensure = Ensure::new([MOREUTILS]).stdout(stdout.output()).stderr(stderr.output());
  status.into_iter().fold(ensure, Ensure::status_file)
}

/// Builds the default client; an empty token reads the public releases anonymously.
fn default_client(token: &str, stderr: Output) -> Client {
  let client = Client::new(APP_IMAGE_REPO).stderr(stderr);
  if token.is_empty() { client.anonymous(true) } else { client.token(token) }
}

/// Returns the roles path, the log prefix and the isolated directory, if any.
fn locations(
  prefix: Option<&str>,
  tmp_base: Option<PathBuf>,
  env: &Lookup,
  id: &str,
  shared: &Path,
) -> (PathBuf, PathBuf, Option<PathBuf>) {
  let Some(prefix) = prefix else {
    let log_base = shared.join(format!("{SHARED_LOG_BASE}-{id}"));
    return (shared.join(SHARED_ROLES_PATH), log_base, None);
  };
  let base = tmp_base
    .or_else(|| env(RUNNER_TEMP_ENV).map(PathBuf::from).and_then(non_empty))
    .unwrap_or_else(|| PathBuf::from(DEFAULT_ISOLATED_BASE));
  let dir = base.join(format!("{prefix}-tests-{id}"));
  (dir.join("roles2test"), dir.join(format!("molecule-{id}")), Some(dir))
}

/// Creates the base when it is missing and then `dir` itself, which must not exist: an
/// existing directory may belong to somebody else.
async fn create_isolated(dir: &Path) -> io::Result<()> {
  let base = dir.parent().expect("an isolated directory is joined to its base");
  fs::DirBuilder::new().recursive(true).mode(0o700).create(base).await?;
  fs::DirBuilder::new().mode(0o700).create(dir).await
}

/// Downloads the `AppImage` into `<home>/bin`, falling back to an earlier copy.
async fn fetch(
  client: &Client,
  token: &CancellationToken,
  name: &str,
  release: &str,
  home: &Path,
  stdout: Output,
) -> Result<PathBuf> {
  let name = if name.is_empty() { DEFAULT_APP_IMAGE_NAME } else { name };
  let mut download = Download::new(name)
    .dest_dir(home.join("bin"))
    .fallback_to_existing(true)
    .stdout(stdout);
  if !release.is_empty() && release != "latest" {
    download = download.tag(release);
  }
  Box::pin(client.download(token, download)).await.map_err(Error::from)
}

/// Replaces `<roles>/<role_dir>` with a link to `source`, taken from `cwd` when it is
/// missing or relative.
async fn link_role(
  roles: &Path,
  role_dir: &str,
  source: Option<PathBuf>,
  cwd: fn() -> io::Result<PathBuf>,
  stdout: &mut (dyn Write + Send),
) -> Result<()> {
  let source = match source {
    Some(path) if path.is_absolute() => path,
    relative => {
      let dir = cwd().map_err(|source| Error::Io {
        what: "resolve working directory".to_owned(),
        source,
      })?;
      match relative {
        Some(path) => dir.join(path),
        None => dir,
      }
    }
  };
  fs::DirBuilder::new().recursive(true).mode(0o755).create(roles).await.map_err(
    |source| Error::Io { what: format!("create roles path {}", roles.display()), source },
  )?;
  let target = roles.join(role_dir);
  remove_all(&target).await.map_err(|source| Error::Io {
    what: format!("remove stale role link {}", target.display()),
    source,
  })?;
  fs::symlink(&source, &target).await.map_err(|source_error| Error::Io {
    what: format!("link role {} -> {}", target.display(), source.display()),
    source: source_error,
  })?;
  // The line only reports progress, so a broken stream must not fail the setup.
  let _ =
    writeln!(stdout, "==> role linked [{}] -> [{}]", target.display(), source.display());
  Ok(())
}

/// Removes a file, a link or a directory tree; a missing path is not an error. A link
/// is removed itself, never followed.
async fn remove_all(path: &Path) -> io::Result<()> {
  match fs::remove_file(path).await {
    // Linux refuses to unlink a directory with EISDIR.
    Err(err) if err.kind() == io::ErrorKind::IsADirectory => {
      fs::remove_dir_all(path).await
    }
    Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
    result => result,
  }
}

/// Fails on an empty program, scenario or log prefix: they would give `-s ""` and log
/// files in the current directory.
fn check_run(binary: &Path, scenario: &str, log_base: &Path) -> Result<()> {
  if binary.as_os_str().is_empty() {
    return Err(Error::Invalid("empty molecule program".to_owned()));
  }
  if scenario.is_empty() {
    return Err(Error::Invalid("empty scenario".to_owned()));
  }
  if log_base.as_os_str().is_empty() {
    return Err(Error::Invalid("empty log prefix".to_owned()));
  }
  Ok(())
}

/// One program shared by the steps of [`Create`] and [`RunGroup`].
struct Molecule<'a> {
  binary: &'a Path,
  roles_path: Option<&'a Path>,
  env: &'a Lookup,
  stdout: SharedOutput,
  stderr: SharedOutput,
}

impl<'a> Molecule<'a> {
  fn new(
    binary: &'a Path,
    roles_path: Option<&'a Path>,
    env: &'a Lookup,
    stdout: Output,
    stderr: Output,
  ) -> Self {
    Self {
      binary,
      roles_path,
      env,
      stdout: SharedOutput::stdout(stdout),
      stderr: SharedOutput::stderr(stderr),
    }
  }

  /// Prints `title` after three empty lines and runs the program with `args`, logging
  /// into `log` and putting the roles path before the inherited one.
  async fn step(
    &mut self,
    token: &CancellationToken,
    title: &str,
    log: OsString,
    args: Vec<String>,
  ) -> Result<()> {
    // The banner only decorates the output, so a broken stream must not fail the step.
    let _ = write!(self.stdout, "\n\n\n{title}\n");
    let mut command = Command::new(self.binary).args(args).env(LOG_PATH_ENV, log);
    if let Some(roles) = self.roles_path {
      let mut value = roles.as_os_str().to_owned();
      if let Some(existing) = (self.env)(ROLES_PATH_ENV).filter(|value| !value.is_empty())
      {
        value.push(":");
        value.push(existing);
      }
      command = command.env(ROLES_PATH_ENV, value);
    }
    let command = command.stdout(self.stdout.output()).stderr(self.stderr.output());
    command.run(token).await.map_err(Error::from)
  }
}

/// Builder of `molecule create`; [`run`](Self::run) performs it.
pub struct Create {
  binary: PathBuf,
  scenario: String,
  log_base: PathBuf,
  roles_path: Option<PathBuf>,
  stdout: Output,
  stderr: Output,
  env: Env,
}

/// Builder of the converge and idempotence group of a scenario; [`run`](Self::run)
/// performs it.
pub struct RunGroup<'a> {
  binary: PathBuf,
  scenario: String,
  log_base: PathBuf,
  counter: &'a mut u32,
  tag: String,
  roles_path: Option<PathBuf>,
  stdout: Output,
  stderr: Output,
  env: Env,
}

/// Defines setters shared by [`Create`] and [`RunGroup`].
macro_rules! setters {
  ($builder:ty) => {
    impl $builder {
      /// Puts `path` before the inherited `ANSIBLE_ROLES_PATH`; when empty or unset,
      /// the inherited value is used as it is.
      #[must_use]
      pub fn roles_path(mut self, path: impl Into<PathBuf>) -> Self {
        self.roles_path = non_empty(path.into());
        self
      }

      /// Sets the standard output of the banners and of `molecule`, inherited by
      /// default.
      #[must_use]
      pub fn stdout(mut self, stdout: Output) -> Self {
        self.stdout = stdout;
        self
      }

      /// Sets the standard error of `molecule`, inherited by default.
      #[must_use]
      pub fn stderr(mut self, stderr: Output) -> Self {
        self.stderr = stderr;
        self
      }
    }
  };
}

setters!(Create);
setters!(RunGroup<'_>);

impl Create {
  /// Starts `molecule create` of `scenario` with the program `binary`, usually
  /// [`PrepareResult::app_image_bin`], logging into `<log_base>-0create`.
  #[must_use]
  pub fn new(
    binary: impl Into<PathBuf>,
    scenario: impl Into<String>,
    log_base: impl Into<PathBuf>,
  ) -> Self {
    Self {
      binary: binary.into(),
      scenario: scenario.into(),
      log_base: log_base.into(),
      roles_path: None,
      stdout: Output::Inherit,
      stderr: Output::Inherit,
      env: Box::new(process_env),
    }
  }

  /// Prints the banner and runs `<binary> molecule -v create -s <scenario>`.
  ///
  /// # Errors
  ///
  /// [`Error::Invalid`] for an empty program, scenario or log prefix; [`Error::Exec`]
  /// when the program does not start or fails; [`Error::Canceled`] when the token is
  /// canceled.
  pub async fn run(self, token: &CancellationToken) -> Result<()> {
    check_run(&self.binary, &self.scenario, &self.log_base)?;
    let mut log = self.log_base.into_os_string();
    log.push("-0create");
    let mut molecule = Molecule::new(
      &self.binary,
      self.roles_path.as_deref(),
      &self.env,
      self.stdout,
      self.stderr,
    );
    let args = molecule_args(&self.scenario, "create", Vec::new());
    molecule.step(token, "molecule [create] action", log, args).await
  }
}

impl<'a> RunGroup<'a> {
  /// Starts the group of `scenario` with the program `binary`. `counter` numbers the
  /// log files `<log_base>-<NN><stage>…`: it grows after every successful step, so
  /// after a failure it is the number of the failed step, and the next group goes on
  /// from it.
  #[must_use]
  pub fn new(
    binary: impl Into<PathBuf>,
    scenario: impl Into<String>,
    log_base: impl Into<PathBuf>,
    counter: &'a mut u32,
  ) -> Self {
    Self {
      binary: binary.into(),
      scenario: scenario.into(),
      log_base: log_base.into(),
      counter,
      tag: String::new(),
      roles_path: None,
      stdout: Output::Inherit,
      stderr: Output::Inherit,
      env: Box::new(process_env),
    }
  }

  /// Limits the plays to the Ansible tags `tag`, all plays when empty; its part after
  /// the last `-` goes into the log names, so `/` is not allowed.
  #[must_use]
  pub fn tag(mut self, tag: impl Into<String>) -> Self {
    self.tag = tag.into();
    self
  }

  /// Runs converge with `--check`, then converge and idempotence, first as they are
  /// and then with `--check`, stopping at the first failure.
  ///
  /// # Errors
  ///
  /// [`Error::Invalid`] for an empty program, scenario or log prefix and for a tag with
  /// `/` or NUL; [`Error::Exec`] when a step does not start or fails; [`Error::Canceled`]
  /// when the token is canceled.
  pub async fn run(self, token: &CancellationToken) -> Result<()> {
    check_run(&self.binary, &self.scenario, &self.log_base)?;
    if self.tag.contains(['/', '\0']) {
      return Err(Error::Invalid(format!("bad tag {:?}", self.tag)));
    }
    let suffix = tag_suffix(&self.tag);
    let label = if self.tag.is_empty() { "empty" } else { self.tag.as_str() };
    let mut molecule = Molecule::new(
      &self.binary,
      self.roles_path.as_deref(),
      &self.env,
      self.stdout,
      self.stderr,
    );
    for (index, (stage, mode)) in STEPS.into_iter().enumerate() {
      let title = if index == 0 {
        format!("molecule [{stage}] {label} {mode}")
      } else {
        format!("molecule [{stage}] {mode} {label}")
      };
      let step = *self.counter;
      let mut log = self.log_base.clone().into_os_string();
      log.push(format!("-{step:02}{stage}{suffix}-{mode}"));
      let extra =
        if mode == "check" { check_args(&self.tag) } else { action_args(&self.tag) };
      molecule
        .step(token, &title, log, molecule_args(&self.scenario, stage, extra))
        .await?;
      *self.counter += 1;
    }
    Ok(())
  }
}

/// Returns the part of `tag` after its last `-` with a leading `-`, or nothing when that
/// part is empty, as `${tag##*-}` in the shell scripts.
fn tag_suffix(tag: &str) -> String {
  let last = tag.rsplit('-').next().unwrap_or_default();
  if last.is_empty() { String::new() } else { format!("-{last}") }
}

/// Returns the arguments after `--` of a step with `--check`.
fn check_args(tag: &str) -> Vec<String> {
  if tag.is_empty() {
    vec!["--check".to_owned()]
  } else {
    vec!["-t".to_owned(), tag.to_owned(), "--check".to_owned()]
  }
}

/// Returns the arguments after `--` of a step without `--check`.
fn action_args(tag: &str) -> Vec<String> {
  if tag.is_empty() { Vec::new() } else { vec!["-t".to_owned(), tag.to_owned()] }
}

/// Returns the arguments of the program: `molecule -v <stage> -s <scenario>`, then `--`
/// and `extra` only when `extra` is not empty.
fn molecule_args(scenario: &str, stage: &str, extra: Vec<String>) -> Vec<String> {
  let mut args: Vec<String> =
    ["molecule", "-v", stage, "-s", scenario].map(str::to_owned).into();
  if !extra.is_empty() {
    args.push("--".to_owned());
    args.extend(extra);
  }
  args
}

/// A role to clone from git instead of the one Ansible Galaxy installed.
#[derive(Clone, Debug)]
pub struct RoleRef {
  env_var: String,
  repo_url: String,
  role_dir: String,
}

impl RoleRef {
  /// Clones the branch or tag named by the variable `env_var` from `repo_url` into the
  /// directory `role_dir`, one plain name in the roles path.
  #[must_use]
  pub fn new(
    env_var: impl Into<String>,
    repo_url: impl Into<String>,
    role_dir: impl Into<String>,
  ) -> Self {
    Self { env_var: env_var.into(), repo_url: repo_url.into(), role_dir: role_dir.into() }
  }
}

/// Builder of the replacement of roles with git refs; [`run`](Self::run) performs it.
pub struct CloneRoleRefs {
  roles_path: PathBuf,
  refs: Vec<RoleRef>,
  git: PathBuf,
  stdout: Output,
  stderr: Output,
  env: Env,
}

impl CloneRoleRefs {
  /// Starts a replacement of roles in `roles_path`, usually after [`Create`] installed
  /// the dependencies from Ansible Galaxy.
  #[must_use]
  pub fn new(roles_path: impl Into<PathBuf>) -> Self {
    Self {
      roles_path: roles_path.into(),
      refs: Vec::new(),
      git: PathBuf::from("git"),
      stdout: Output::Inherit,
      stderr: Output::Inherit,
      env: Box::new(process_env),
    }
  }

  /// Adds a role; roles are handled in the order of the calls.
  #[must_use]
  pub fn role_ref(mut self, role: RoleRef) -> Self {
    self.refs.push(role);
    self
  }

  /// Sets the Git program, looked up as `git::Clone` does; `git` when empty or unset.
  #[must_use]
  pub fn git(mut self, program: impl Into<PathBuf>) -> Self {
    self.git = non_empty(program.into()).unwrap_or_else(|| PathBuf::from("git"));
    self
  }

  /// Sets the standard output of the lines and of `git`, inherited by default.
  #[must_use]
  pub fn stdout(mut self, stdout: Output) -> Self {
    self.stdout = stdout;
    self
  }

  /// Sets the standard error of `git`, inherited by default.
  #[must_use]
  pub fn stderr(mut self, stderr: Output) -> Self {
    self.stderr = stderr;
    self
  }

  /// For every role whose variable is set, prints `<VAR>=<ref>`, removes the role and
  /// clones the ref into its place; a role whose variable is empty or unset gets
  /// `<VAR> input missed` and stays.
  ///
  /// # Errors
  ///
  /// [`Error::Invalid`] for an empty roles path, a bad role name or an empty variable
  /// name or repository URL, before any action; [`Error::Io`] when the old role cannot
  /// be removed; [`Error::Git`] when the clone fails; [`Error::Canceled`] when the token
  /// is canceled, and a token canceled before a role is removed leaves that role.
  pub async fn run(self, token: &CancellationToken) -> Result<()> {
    if self.roles_path.as_os_str().is_empty() {
      return Err(Error::Invalid("empty roles path".to_owned()));
    }
    for role in &self.refs {
      check_name("role directory", &role.role_dir)?;
      if role.env_var.is_empty() || role.repo_url.is_empty() {
        let what = format!("empty variable or repository URL of role {}", role.role_dir);
        return Err(Error::Invalid(what));
      }
    }
    let mut stdout = SharedOutput::stdout(self.stdout);
    let stderr = SharedOutput::stderr(self.stderr);
    for role in self.refs {
      let value = text(&self.env, &role.env_var);
      // The lines only report progress, so a broken stream must not stop the work.
      if value.is_empty() {
        let _ = writeln!(stdout, "{} input missed", role.env_var);
        continue;
      }
      let _ = writeln!(stdout, "{}={value}", role.env_var);
      // The old role goes only for a clone that can still start.
      if token.is_cancelled() {
        return Err(Error::Canceled { last: None });
      }
      let target = self.roles_path.join(&role.role_dir);
      remove_all(&target).await.map_err(|source| Error::Io {
        what: format!("remove stale role {}", target.display()),
        source,
      })?;
      let clone = git::Clone::new(role.repo_url, value).dir(target).program(&self.git);
      clone.stdout(stdout.output()).stderr(stderr.output()).run(token).await?;
    }
    Ok(())
  }
}
