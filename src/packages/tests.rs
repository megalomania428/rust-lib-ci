//! Tests of installing packages with fake `sudo` programs and status files in temporary
//! directories.

// cspell:ignore dpkg noninteractive jammy reinstreq deinstall libc

use std::ffi::{OsStr, OsString};
use std::fs::{self, File, Metadata, Permissions, TryLockError};
use std::io;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::time::Duration;

use futures_util::FutureExt;
use tempfile::TempDir;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;

use super::{
  APT_LOCK_PATH_ENV, DEFAULT_APT_LOCK_PATH, DEFAULT_STATUS_FILE, Ensure, Error,
  followed_metadata, installed, lock, lock_path, open_lock, path_metadata,
};
use crate::exec::tests::{PATIENCE, Release, eventually, hold, script};
use crate::tests::{FailingWriter, SharedBuf};
use crate::{Output, exec};

const DPKG_SAMPLE: &str = "Package: bash
Status: install ok installed
Version: 5.2

Package: fuse3
Status: install ok installed
Version: 3.14

Package: jq
Status: deinstall ok config-files
Version: 1.6
";

/// Temporary directory with the sample status file `status`.
struct Host {
  dir: TempDir,
}

impl Host {
  fn new() -> Self {
    let dir = TempDir::new().expect("temp dir");
    fs::write(dir.path().join("status"), DPKG_SAMPLE).expect("status is written");
    Self { dir }
  }

  fn path(&self, name: &str) -> PathBuf {
    self.dir.path().join(name)
  }

  /// A fake `sudo` that prints its arguments and exits with `code`.
  fn sudo(&self, code: i32) -> PathBuf {
    script(
      self.dir.path(),
      &format!("sudo-{code}"),
      &format!("echo \"sudo: $*\"\nexit {code}"),
    )
  }

  /// Packages with the status file and the lock file of this host.
  fn ensure(&self, packages: &[&str]) -> Ensure {
    Ensure::new(packages.iter().copied())
      .status_file(self.path("status"))
      .lock_path(self.path("apt.lock"))
      .stdout(Output::Null)
      .stderr(Output::Null)
  }
}

fn set(names: &[&str]) -> std::collections::HashSet<String> {
  names.iter().map(|&name| name.to_owned()).collect()
}

const UPDATE: &str = "sudo: DEBIAN_FRONTEND=noninteractive apt-get update\n";

// Go: TestReadInstalledPackages and Test_readInstalledPackages, plus the fixed parser.
#[test]
fn the_status_database_is_parsed() {
  let mut odd =
    b"Package: odd\nStatus: install ok installed\nX: \xff\n\nPackage: \xff\n".to_vec();
  odd.extend_from_slice(b"Status: install ok installed\n");
  let long =
    format!("Package: big\nStatus: install ok installed\nX: {}\n", "a".repeat(2 << 20));
  let tests: Vec<(&str, Vec<u8>, Vec<&str>)> = vec![
    ("sample skips config-files", DPKG_SAMPLE.into(), vec!["bash", "fuse3"]),
    (
      "last record without a blank line",
      b"Package: curl\nStatus: install ok installed".to_vec(),
      vec!["curl"],
    ),
    ("held package", b"Package: vim\nStatus: hold ok installed\n".to_vec(), vec!["vim"]),
    (
      "half installed",
      b"Package: vim\nStatus: install ok half-configured\n".to_vec(),
      vec![],
    ),
    (
      "reinstall required",
      b"Package: vim\nStatus: install reinstreq installed\n".to_vec(),
      vec![],
    ),
    ("unknown want", b"Package: vim\nStatus: purge ok installed\n".to_vec(), vec![]),
    (
      "tabs and case",
      b"package:\tvim\r\nSTATUS:  install  ok  installed\r\n".to_vec(),
      vec!["vim"],
    ),
    (
      "continuation lines",
      b"Package: vim\nDescription: x\n Status: hold ok installed\n".to_vec(),
      vec![],
    ),
    (
      "status without package",
      b"Status: install ok installed\n\nPackage: vim\n".to_vec(),
      vec![],
    ),
    (
      "line without a colon",
      b"Package: vim\ngarbage\nStatus: install ok installed\n".to_vec(),
      vec!["vim"],
    ),
    ("bytes that are not UTF-8", odd, vec!["odd"]),
    ("a line longer than 1 MiB", long.into_bytes(), vec!["big"]),
  ];
  for (name, status, want) in tests {
    assert_eq!(installed(&status), set(&want), "{name}");
  }
}

// Go: TestEnsurePackages "empty package list returns nil" and "all packages already
// installed", TestEnsurePackagesDefaultsStdoutStderr.
#[tokio::test]
async fn nothing_runs_when_nothing_is_missing() {
  let host = Host::new();
  let out = SharedBuf::default();
  let sudo = host.sudo(0);
  let none: [&str; 0] = [];
  let empty = host.ensure(&none).sudo(&sudo).stdout(Output::writer(out.clone()));
  empty.run(&CancellationToken::new()).await.expect("empty list");
  assert_eq!(out.text(), "");
  let token = CancellationToken::new();
  token.cancel();
  let ensure =
    host.ensure(&["bash", "fuse3"]).sudo(&sudo).stdout(Output::writer(out.clone()));
  ensure.run(&token).await.expect("all installed");
  assert_eq!(out.text(), "==> package [bash]… exist\n==> package [fuse3]… exist\n");
  assert!(!host.path("apt.lock").exists());
  let failing = host.ensure(&["bash"]).stdout(Output::writer(FailingWriter));
  failing.run(&CancellationToken::new()).await.expect("broken stdout is ignored");
}

// Go: TestEnsurePackages "install missing via fake sudo", "duplicate packages
// deduplicated", Test_runAptGet "successful run captures stdout".
#[tokio::test]
async fn missing_packages_are_installed_once() {
  let host = Host::new();
  let (out, err) = (SharedBuf::default(), SharedBuf::default());
  host
    .ensure(&["bash", "missing-pkg", "bash", "other", "missing-pkg"])
    .sudo(host.sudo(0))
    .stdout(Output::writer(out.clone()))
    .stderr(Output::writer(err.clone()))
    .run(&CancellationToken::new())
    .await
    .expect("installed");
  let want = format!(
    "{}{}{}{UPDATE}{}",
    "==> package [bash]… exist\n",
    "==> package [missing-pkg]… install\n",
    "==> package [other]… install\n",
    concat!(
      "sudo: DEBIAN_FRONTEND=noninteractive apt-get install --no-install-recommends -y",
      " -- missing-pkg other\n",
    ),
  );
  assert_eq!(out.text(), want);
  assert_eq!(err.text(), "");
  assert!(host.path("apt.lock").exists());
}

// Go: TestEnsurePackages "empty package name returns error", plus names apt would not
// find in the status database.
#[tokio::test]
async fn bad_names_fail_before_anything_runs() {
  let host = Host::new();
  let out = SharedBuf::default();
  let sudo = host.sudo(0);
  let tests = [
    ("", "empty package name provided"),
    ("foo:amd64", "bad package name \"foo:amd64\""),
    ("foo=1.0", "bad package name \"foo=1.0\""),
    ("foo/jammy", "bad package name \"foo/jammy\""),
    ("Foo", "bad package name \"Foo\""),
    ("-y", "bad package name \"-y\""),
    ("foo bar", "bad package name \"foo bar\""),
    ("curl-", "bad package name \"curl-\""),
    ("a-", "bad package name \"a-\""),
    ("lib.x--", "bad package name \"lib.x--\""),
  ];
  for (name, want) in tests {
    for status in ["status", "none"] {
      let ensure = host
        .ensure(&["bash", name])
        .status_file(host.path(status))
        .sudo(&sudo)
        .stdout(Output::writer(out.clone()));
      let err = ensure.run(&CancellationToken::new()).await.expect_err(name);
      assert!(matches!(err, Error::Invalid(_)), "{name:?} {status}: {err:?}");
      assert_eq!(err.to_string(), want);
    }
  }
  assert_eq!(out.text(), "");
  let ok =
    host.ensure(&["g++", "libc6", "0ad", "lib.x-y"]).status_file(host.path("none"));
  let err = ok.run(&CancellationToken::new()).await.expect_err("valid names, no status");
  assert!(matches!(err, Error::Status { .. }), "{err:?}");
}

// Go: TestEnsurePackages "dpkg status unreadable", Test_readInstalledPackages "missing
// file returns error"; a directory replaces the scanner error of Go.
#[tokio::test]
async fn an_unreadable_status_database_fails() {
  let host = Host::new();
  fs::create_dir(host.path("dir")).expect("dir is made");
  for name in ["missing", "dir"] {
    let ensure = host.ensure(&["bash"]).status_file(host.path(name));
    let err = ensure.run(&CancellationToken::new()).await.expect_err(name);
    assert!(
      matches!(&err, Error::Status { path, .. } if *path == host.path(name)),
      "{err:?}"
    );
    assert!(err.to_string().starts_with("read dpkg status "), "{err}");
  }
}

// Go: TestEnsurePackages "update failure propagates apt-get error",
// TestEnsurePackagesInstallError, Test_runAptGet "missing sudo binary errors" and
// "non-zero exit returns error".
#[tokio::test]
async fn failing_commands_are_reported() {
  let host = Host::new();
  let out = SharedBuf::default();
  let ensure =
    host.ensure(&["missing-pkg"]).sudo(host.sudo(7)).stdout(Output::writer(out.clone()));
  let err = ensure.run(&CancellationToken::new()).await.expect_err("update fails");
  assert!(matches!(err, Error::Update(exec::Error::Exit { code: 7, .. })), "{err:?}");
  assert!(err.to_string().starts_with("apt-get update: "), "{err}");
  assert!(out.text().ends_with(UPDATE), "{}", out.text());
  let body = "echo \"sudo: $*\"\necho \"err: $*\" >&2\n[[ \"$3\" != install ]] || exit 9";
  let sudo = script(host.dir.path(), "sudo-install", body);
  let (out, err_out) = (SharedBuf::default(), SharedBuf::default());
  let err = host
    .ensure(&["missing-pkg"])
    .sudo(sudo)
    .stdout(Output::writer(out.clone()))
    .stderr(Output::writer(err_out.clone()))
    .run(&CancellationToken::new())
    .await
    .expect_err("install");
  assert!(matches!(err, Error::Install(exec::Error::Exit { code: 9, .. })), "{err:?}");
  assert!(err.to_string().starts_with("apt-get install: "), "{err}");
  let install = concat!(
    "sudo: DEBIAN_FRONTEND=noninteractive apt-get install --no-install-recommends -y",
    " -- missing-pkg\n",
  );
  assert!(out.text().ends_with(&format!("{UPDATE}{install}")), "{}", out.text());
  let echoed = err_out.text();
  assert!(echoed.starts_with("err: DEBIAN_FRONTEND=noninteractive apt-get update\n"));
  assert!(echoed.contains("apt-get install --no-install-recommends"), "{echoed}");
  let missing = host.ensure(&["missing-pkg"]).sudo(host.path("no-sudo"));
  let err = missing.run(&CancellationToken::new()).await.expect_err("no sudo");
  assert!(matches!(err, Error::Update(exec::Error::Spawn { .. })), "{err:?}");
}

// Go: Test_runAptGetCancel; only the cancellation case of Test_runAptGetCancelKillError
// has a counterpart, the kill seam does not.
#[tokio::test]
async fn cancellation_stops_a_running_command() {
  let host = Host::new();
  let started = host.path("started");
  let release = Release(host.path("release"));
  let body = format!(": > '{}'\n{}", started.display(), hold(&release.0));
  let sudo = script(host.dir.path(), "sudo-slow", &body);
  let token = CancellationToken::new();
  let run = host.ensure(&["missing-pkg"]).sudo(sudo).run(&token);
  let cancel = async {
    assert!(eventually(|| started.exists()).await, "sudo did not start");
    token.cancel();
  };
  // The start has its own patience inside, the end of the canceled run another one.
  let (result, ()) =
    tokio::time::timeout(PATIENCE * 2, async { tokio::join!(run, cancel) })
      .await
      .expect("in time");
  let err = result.expect_err("canceled");
  assert!(matches!(err, Error::Canceled), "{err:?}");
  assert_eq!(err.to_string(), "apt install canceled");
}

// Go: TestEnsurePackagesLockPathEnv, TestEnsurePackagesDefaultLockPath; the variable
// is passed in, as a test must not change the environment of the process.
#[test]
fn the_lock_path_comes_from_the_setting_the_variable_or_the_default() {
  let setting = Some(PathBuf::from("/set.lock"));
  let env = Some(OsString::from("/env.lock"));
  assert_eq!(lock_path(setting, env.clone()), PathBuf::from("/set.lock"));
  assert_eq!(lock_path(None, env), PathBuf::from("/env.lock"));
  assert_eq!(
    lock_path(None, Some(OsString::new())),
    PathBuf::from(DEFAULT_APT_LOCK_PATH)
  );
  assert_eq!(lock_path(None, None), PathBuf::from(DEFAULT_APT_LOCK_PATH));
  assert_eq!(DEFAULT_APT_LOCK_PATH, "/var/lock/go-lib-ci-apt.lock");
}

// Go: TestEnsurePackagesLockPathEnv, for `run`: the variable it reads comes from the
// environment seam of the builder, and the setting wins over it. The lock file shows
// which path was taken.
#[tokio::test]
async fn the_variable_of_the_lock_file_is_used_by_run() {
  let host = Host::new();
  let env_lock = host.path("env.lock");
  let from_env = move |key: &OsStr| {
    (key == APT_LOCK_PATH_ENV).then(|| OsString::from(env_lock.clone()))
  };
  let ensure = Ensure::new(["missing-pkg"])
    .status_file(host.path("status"))
    .sudo(host.sudo(0))
    .stdout(Output::Null)
    .stderr(Output::Null);
  let ensure = Ensure { env: Box::new(from_env.clone()), ..ensure };
  ensure.run(&CancellationToken::new()).await.expect("installs");
  fs::remove_file(host.path("env.lock")).expect("the variable's file was taken");
  let own = host.ensure(&["missing-pkg"]).sudo(host.sudo(0));
  let own = Ensure { env: Box::new(from_env), ..own };
  own.run(&CancellationToken::new()).await.expect("installs");
  assert!(host.path("apt.lock").exists());
  assert!(!host.path("env.lock").exists());
}

// Go: TestEnsurePackagesDefaultStatusFile, TestEnsurePackagesDefaultBinaries and
// TestEnsurePackagesDefaultsStdoutStderr, as defaults of the builder: running them
// would touch the host.
#[test]
fn settings_have_the_defaults_of_go() {
  let ensure = Ensure::new(["bash"]);
  assert_eq!(ensure.status_file, Path::new(DEFAULT_STATUS_FILE));
  assert_eq!(DEFAULT_STATUS_FILE, "/var/lib/dpkg/status");
  assert_eq!(ensure.sudo, Path::new("sudo"));
  assert_eq!(ensure.apt_get, OsString::from("apt-get"));
  assert!(ensure.lock_path.is_none());
  assert!(std::env::var_os("PATH").is_some(), "the test needs a variable to compare");
  assert_eq!((ensure.env)(OsStr::new("PATH")), std::env::var_os("PATH"));
  assert!(matches!(ensure.stdout, Output::Inherit));
  assert!(matches!(ensure.stderr, Output::Inherit));
  let ensure = Ensure::new(["bash"]).apt_get("apt");
  assert_eq!(ensure.apt_get, OsString::from("apt"));
}

// Go: empty StatusFile, LockPath, SudoBinary and AptGetBinary mean the defaults.
#[test]
fn empty_settings_mean_the_defaults() {
  let set = Ensure::new(["bash"])
    .status_file("/s")
    .lock_path("/l")
    .sudo("/x/sudo")
    .apt_get("/x/apt-get");
  assert_eq!(set.status_file, Path::new("/s"));
  assert_eq!(set.lock_path.as_deref(), Some(Path::new("/l")));
  assert_eq!(set.sudo, Path::new("/x/sudo"));
  assert_eq!(set.apt_get, OsString::from("/x/apt-get"));
  let empty = set.status_file("").lock_path("").sudo("").apt_get("");
  assert_eq!(empty.status_file, Path::new(DEFAULT_STATUS_FILE));
  assert!(empty.lock_path.is_none());
  assert_eq!(empty.sudo, Path::new("sudo"));
  assert_eq!(empty.apt_get, OsString::from("apt-get"));
  let fresh = Ensure::new(["bash"]).status_file("").lock_path("").sudo("").apt_get("");
  assert_eq!(fresh.status_file, Path::new(DEFAULT_STATUS_FILE));
  assert!(fresh.lock_path.is_none());
}

// Go: TestEnsurePackagesLockAcquireFails and Test_acquireFileLock "open failure
// returns error", plus a lock file in a missing directory.
#[tokio::test]
async fn an_unusable_lock_file_fails() {
  let host = Host::new();
  fs::write(host.path("blocker"), "").expect("blocker is written");
  for name in ["blocker/sub.lock", "missing/sub.lock"] {
    let ensure =
      host.ensure(&["missing-pkg"]).sudo(host.sudo(0)).lock_path(host.path(name));
    let err = ensure.run(&CancellationToken::new()).await.expect_err(name);
    assert!(
      matches!(&err, Error::Lock { path, .. } if *path == host.path(name)),
      "{err:?}"
    );
    assert!(err.to_string().starts_with("acquire apt lock "), "{err}");
  }
}

// Go: Test_acquireFileLock "acquires and releases flock"; dropping the file releases it,
// which replaces Test_acquireFileLockIdempotent.
#[tokio::test(start_paused = true)]
async fn a_lock_is_released_with_its_file() {
  let host = Host::new();
  let token = CancellationToken::new();
  let path = host.path("apt.lock");
  drop(lock(&token, &path, File::try_lock).await.expect("first"));
  drop(lock(&token, &path, File::try_lock).await.expect("again"));
  let mode = fs::metadata(&path).expect("lock file exists").permissions().mode();
  assert_eq!(mode & 0o777, 0o666);
  fs::set_permissions(&path, Permissions::from_mode(0o444)).expect("mode is set");
  drop(lock(&token, &path, File::try_lock).await.expect("read-only file"));
  let mode = fs::metadata(&path).expect("lock file exists").permissions().mode();
  assert_eq!(mode & 0o777, 0o666, "the owner restores the mode");
}

// Go: Test_acquireFileLock "context canceled before flock aborts".
#[tokio::test(start_paused = true)]
async fn a_canceled_token_takes_no_lock() {
  let host = Host::new();
  let token = CancellationToken::new();
  token.cancel();
  let err =
    lock(&token, &host.path("apt.lock"), File::try_lock).await.expect_err("canceled");
  assert!(matches!(err, Error::Canceled), "{err:?}");
  assert!(!host.path("apt.lock").exists());
}

// Go: Test_acquireFileLockContention: the second caller waits until the first is done.
// The time is real: a child forked by a parallel test may hold a copy of the descriptor
// for a moment, which virtual time would turn into many failed tries.
#[tokio::test]
async fn a_second_caller_waits_for_the_lock() {
  let host = Host::new();
  let path = host.path("apt.lock");
  let token = CancellationToken::new();
  let first = tokio::time::timeout(PATIENCE, lock(&token, &path, File::try_lock))
    .await
    .expect("the first lock hangs")
    .expect("first");
  let mut second = std::pin::pin!(lock(&token, &path, File::try_lock));
  // The first poll tries the lock before it can wait, so a pending poll is a refusal.
  assert!(second.as_mut().now_or_never().is_none(), "the second caller waits");
  drop(first);
  // A start of a program in a parallel test holds a copy of the descriptor until its
  // exec, and under load such a start stalls for longer than PATIENCE.
  let waited = tokio::time::timeout(PATIENCE * 2, second).await;
  waited.expect("in time").expect("second");
}

// The status may change while waiting for the lock, so it is read again under it.
#[tokio::test]
async fn the_status_is_read_again_under_the_lock() {
  let host = Host::new();
  let (lock_file, status) = (host.path("apt.lock"), host.path("status"));
  let held = tokio::time::timeout(
    PATIENCE,
    lock(&CancellationToken::new(), &lock_file, File::try_lock),
  )
  .await
  .expect("the first lock hangs")
  .expect("held");
  let out = SharedBuf::default();
  let token = CancellationToken::new();
  let ensure = host.ensure(&["missing-pkg"]).sudo(host.sudo(0));
  let run = ensure.stdout(Output::writer(out.clone())).run(&token);
  let change = async {
    assert!(eventually(|| out.text().contains("install")).await, "no install line");
    fs::remove_file(&status).expect("status is removed");
    drop(held);
  };
  // The line has its own patience inside; the run after the release gets twice as
  // much, since a copy of the descriptor in a parallel test delays the release.
  let (result, ()) =
    tokio::time::timeout(PATIENCE * 3, async { tokio::join!(run, change) })
      .await
      .expect("in time");
  let err = result.expect_err("status is gone");
  assert!(matches!(&err, Error::Status { path, .. } if *path == status), "{err:?}");
}

#[tokio::test(start_paused = true)]
async fn cancellation_ends_the_wait_for_a_lock() {
  let host = Host::new();
  let path = host.path("apt.lock");
  let first =
    lock(&CancellationToken::new(), &path, File::try_lock).await.expect("first");
  let token = CancellationToken::new();
  let cancel = token.clone();
  tokio::spawn(async move {
    sleep(Duration::from_secs(1)).await;
    cancel.cancel();
  });
  let err = lock(&token, &path, File::try_lock).await.expect_err("canceled");
  assert!(matches!(err, Error::Canceled), "{err:?}");
  drop(first);
}

fn failing_lock(_: &File) -> Result<(), TryLockError> {
  Err(TryLockError::Error(io::Error::other("injected flock error")))
}

// Go: Test_acquireFileLockFlockError.
#[tokio::test(start_paused = true)]
async fn a_lock_failure_is_reported() {
  let host = Host::new();
  let path = host.path("apt.lock");
  let err =
    lock(&CancellationToken::new(), &path, failing_lock).await.expect_err("fails");
  let Error::Lock { source, .. } = &err else {
    panic!("a lock error: {err:?}");
  };
  assert_eq!(source.to_string(), "injected flock error");
}

fn failing_chmod(_: &File, _: Permissions) -> io::Result<()> {
  Err(io::Error::other("injected chmod error"))
}

#[expect(clippy::unnecessary_wraps, reason = "the seam has the type of chmod")]
fn skipped_chmod(_: &File, _: Permissions) -> io::Result<()> {
  Ok(())
}

// A file system may refuse the mode; a file left behind by such a call stays an error.
// The file is made by hand: the mode of a new one depends on the umask of the test.
#[test]
fn a_refused_mode_is_reported() {
  let host = Host::new();
  let path = host.path("apt.lock");
  write_with_mode(&path, "", 0o600);
  for attempt in ["first", "again"] {
    let err =
      open_lock(&path, failing_chmod, File::metadata, followed_metadata, path_metadata)
        .expect_err(attempt);
    assert_eq!(err.to_string(), "injected chmod error");
  }
}

fn failing_fstat(_: &File) -> io::Result<Metadata> {
  Err(io::Error::other("injected fstat error"))
}

#[test]
fn a_failed_fstat_is_reported() {
  let host = Host::new();
  let path = host.path("apt.lock");
  let err = open_lock(
    &path,
    File::set_permissions,
    failing_fstat,
    followed_metadata,
    path_metadata,
  )
  .expect_err("fails");
  assert_eq!(err.to_string(), "injected fstat error");
}

fn write_with_mode(path: &Path, content: &str, mode: u32) {
  fs::write(path, content).expect("file is written");
  fs::set_permissions(path, Permissions::from_mode(mode)).expect("mode is set");
}

// The mode of what the path points at stays as it was when it is not a lock file.
fn assert_mode_kept(path: &Path, mode: u32) {
  let kept = fs::metadata(path).expect("path exists").permissions().mode();
  assert_eq!(kept & 0o777, mode);
}

#[tokio::test(start_paused = true)]
async fn a_directory_is_not_a_lock_file() {
  let host = Host::new();
  let path = host.path("dir");
  fs::create_dir(&path).expect("directory is made");
  fs::set_permissions(&path, Permissions::from_mode(0o755)).expect("mode is set");
  let err = lock(&CancellationToken::new(), &path, File::try_lock)
    .await
    .expect_err("a directory");
  let Error::Lock { source, .. } = &err else {
    panic!("a lock error: {err:?}");
  };
  assert_eq!(source.to_string(), "not a regular file");
  assert_mode_kept(&path, 0o755);
}

#[tokio::test(start_paused = true)]
async fn a_file_with_data_keeps_its_mode() {
  let host = Host::new();
  let path = host.path("data");
  write_with_mode(&path, "secret", 0o600);
  drop(lock(&CancellationToken::new(), &path, File::try_lock).await.expect("locked"));
  assert_mode_kept(&path, 0o600);
}

// A lock is taken through a link and the mode of the target stays as it was.
async fn assert_link_keeps_the_mode(content: &str) {
  let host = Host::new();
  let (target, link) = (host.path("target"), host.path("apt.lock"));
  write_with_mode(&target, content, 0o600);
  symlink(&target, &link).expect("link is made");
  drop(lock(&CancellationToken::new(), &link, File::try_lock).await.expect("locked"));
  assert_mode_kept(&target, 0o600);
}

#[tokio::test(start_paused = true)]
async fn the_target_of_a_symlink_with_data_keeps_its_mode() {
  assert_link_keeps_the_mode("secret").await;
}

// A blocking open of a pipe cannot be interrupted, so a regression is caught by a timer
// of a thread that is left behind.
#[test]
fn a_named_pipe_is_not_a_lock_file() {
  let host = Host::new();
  let path = host.path("apt.fifo");
  let made = std::process::Command::new("mkfifo").arg(&path).status();
  assert!(made.expect("mkfifo runs").success());
  fs::set_permissions(&path, Permissions::from_mode(0o600)).expect("mode is set");
  let (sender, receiver) = mpsc::channel();
  let worker = path.clone();
  std::thread::spawn(move || {
    let result = open_lock(
      &worker,
      File::set_permissions,
      File::metadata,
      followed_metadata,
      path_metadata,
    );
    sender.send(result.map(drop)).expect("the test waits");
  });
  let err =
    receiver.recv_timeout(PATIENCE).expect("the open does not hang").expect_err("a pipe");
  assert_eq!(err.to_string(), "not a regular file");
  assert_mode_kept(&path, 0o600);
}

#[tokio::test(start_paused = true)]
async fn a_symlink_to_an_empty_file_keeps_the_mode_of_its_target() {
  assert_link_keeps_the_mode("").await;
}

fn directory_fstat(_: &File) -> io::Result<Metadata> {
  fs::metadata("/proc/self")
}

fn failing_lstat(_: &Path) -> io::Result<Metadata> {
  Err(io::Error::other("injected lstat error"))
}

// The path of a lock file that cannot be examined is an error, not a silent skip of the
// mode.
#[test]
fn a_failed_lstat_is_reported() {
  let host = Host::new();
  let path = host.path("apt.lock");
  write_with_mode(&path, "", 0o600);
  let err = open_lock(
    &path,
    File::set_permissions,
    File::metadata,
    followed_metadata,
    failing_lstat,
  )
  .expect_err("fails");
  assert_eq!(err.to_string(), "injected lstat error");
  assert_mode_kept(&path, 0o600);
}

fn failing_stat(_: &Path) -> io::Result<Metadata> {
  Err(io::Error::other("injected stat error"))
}

// Metadata of the path that cannot be read is an error whatever the mode, the owner and
// the size: an empty file of another mode, an empty file that needs no mode change and a
// file with data.
#[test]
fn a_failed_stat_is_reported_for_every_file() {
  let host = Host::new();
  for (name, content, mode) in [("own", "", 0o600), ("full", "data", 0o600)]
    .into_iter()
    .chain([("open", "", 0o666), ("open-full", "data", 0o666)])
  {
    let path = host.path(name);
    write_with_mode(&path, content, mode);
    let err =
      open_lock(&path, skipped_chmod, File::metadata, failing_stat, path_metadata)
        .expect_err(name);
    assert_eq!(err.to_string(), "injected stat error", "{name}");
    assert_mode_kept(&path, mode);
  }
}

fn swap_for_file(path: &Path) -> io::Result<Metadata> {
  fs::remove_file(path)?;
  fs::write(path, "")?;
  fs::metadata(path)
}

fn swap_for_directory(path: &Path) -> io::Result<Metadata> {
  fs::remove_file(path)?;
  fs::create_dir(path)?;
  fs::metadata(path)
}

fn swap_for_pipe(path: &Path) -> io::Result<Metadata> {
  fs::remove_file(path)?;
  let made = std::process::Command::new("mkfifo").arg(path).status()?;
  assert!(made.success());
  fs::metadata(path)
}

// The path names another file, a directory or a named pipe after the open: the opened
// file is not the lock of that path, and the mode is not touched.
#[test]
fn a_path_replaced_after_the_open_is_an_error() {
  type Swap = fn(&Path) -> io::Result<Metadata>;
  let swaps: [(&str, Swap); 3] =
    [("file", swap_for_file), ("directory", swap_for_directory), ("pipe", swap_for_pipe)];
  let host = Host::new();
  for (name, swap) in swaps {
    let path = host.path(name);
    write_with_mode(&path, "", 0o600);
    let err = open_lock(&path, skipped_chmod, File::metadata, swap, path_metadata)
      .expect_err(name);
    assert_eq!(err.to_string(), "the lock path was replaced", "{name}");
  }
}

fn open_with_real_mode(
  path: &Path,
  stat: fn(&Path) -> io::Result<Metadata>,
  lstat: fn(&Path) -> io::Result<Metadata>,
) -> io::Result<File> {
  open_lock(path, File::set_permissions, File::metadata, stat, lstat)
}

fn other_file_after_mode(path: &Path) -> io::Result<Metadata> {
  if fs::metadata(path)?.permissions().mode() & 0o777 == 0o666 {
    return fs::metadata("/proc/self/exe");
  }
  fs::metadata(path)
}

// The path is swapped for a pipe after the first checks, which hides the file from the
// mode change: the last check of the path still sees the swap.
#[test]
fn a_path_swapped_for_a_pipe_after_the_lstat_is_an_error() {
  let host = Host::new();
  let path = host.path("apt.lock");
  write_with_mode(&path, "", 0o600);
  let err =
    open_with_real_mode(&path, followed_metadata, swap_for_pipe).expect_err("a pipe");
  assert_eq!(err.to_string(), "the lock path was replaced");
}

// The path names another file once the mode is changed: the path is checked after the
// change, not before it.
#[test]
fn a_path_swapped_after_the_mode_change_is_an_error() {
  let host = Host::new();
  let path = host.path("apt.lock");
  write_with_mode(&path, "", 0o600);
  let err = open_with_real_mode(&path, other_file_after_mode, path_metadata)
    .expect_err("another file");
  assert_eq!(err.to_string(), "the lock path was replaced");
}

fn other_file_lstat(_: &Path) -> io::Result<Metadata> {
  fs::metadata("/proc/self/exe")
}

// The path was replaced by another regular file after the open: the opened file, the
// former target of a link, is not ours to change.
#[test]
fn a_path_swapped_after_the_open_keeps_the_mode_of_the_opened_file() {
  let host = Host::new();
  let (target, link) = (host.path("target"), host.path("apt.lock"));
  write_with_mode(&target, "", 0o600);
  symlink(&target, &link).expect("link is made");
  open_lock(&link, failing_chmod, File::metadata, followed_metadata, other_file_lstat)
    .expect("no mode");
  assert_mode_kept(&target, 0o600);
}

// The type is taken from the opened descriptor, so a path swapped for a directory after
// the open is an error before the mode changes; a directory of procfs is empty and
// ours, so only its type is against the change.
#[test]
fn an_object_swapped_in_after_the_open_is_not_a_lock_file() {
  let host = Host::new();
  let path = host.path("apt.lock");
  write_with_mode(&path, "", 0o600);
  let err =
    open_lock(&path, failing_chmod, directory_fstat, followed_metadata, path_metadata)
      .expect_err("a directory");
  assert_eq!(err.to_string(), "not a regular file");
  assert_mode_kept(&path, 0o600);
}

// A socket is refused by the open, a device is opened and refused by its type; neither
// waits.
#[test]
fn a_socket_and_a_device_are_not_lock_files() {
  let host = Host::new();
  let path = host.path("apt.sock");
  let _socket = UnixListener::bind(&path).expect("socket is bound");
  open_lock(
    &path,
    File::set_permissions,
    File::metadata,
    followed_metadata,
    path_metadata,
  )
  .expect_err("a socket");
  let err = open_lock(
    Path::new("/dev/null"),
    File::set_permissions,
    File::metadata,
    followed_metadata,
    path_metadata,
  )
  .expect_err("a device");
  assert_eq!(err.to_string(), "not a regular file");
}

// Concurrent calls take turns, and the second one finds the package installed by the
// first under the lock.
#[tokio::test]
async fn concurrent_calls_install_once() {
  let host = Host::new();
  let (calls, status) = (host.path("calls"), host.path("status"));
  let record = r"'\nPackage: %s\nStatus: install ok installed\n'";
  let log = format!("echo \"$*\" >> '{}'", calls.display());
  let add = format!(
    "[[ \"$3\" != install ]] || printf {record} \"${{@:7}}\" >> '{}'",
    status.display(),
  );
  let body = format!("{log}\n{add}");
  let sudo = script(host.dir.path(), "sudo-installs", &body);
  let token = CancellationToken::new();
  let first = host.ensure(&["missing-pkg"]).sudo(&sudo).run(&token);
  let second = host.ensure(&["missing-pkg"]).sudo(&sudo).run(&token);
  let (first, second) = tokio::join!(first, second);
  first.expect("first");
  second.expect("second");
  let calls = fs::read_to_string(calls).expect("calls are logged");
  let want = concat!(
    "DEBIAN_FRONTEND=noninteractive apt-get update\n",
    "DEBIAN_FRONTEND=noninteractive apt-get install --no-install-recommends -y --",
    " missing-pkg\n",
  );
  assert_eq!(calls, want);
}
