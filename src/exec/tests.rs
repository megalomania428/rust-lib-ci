//! Tests of running external commands and fake programs for tests of other modules.

// cspell:ignore ETXTBSY pipefail rsplit tempfile envs pwd prog procps basicauth nocapture
// cspell:ignore readlink argv nonblocking NOEXEC rustix BADF

use std::fs;
use std::io::{self, BufWriter, Cursor, Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::Duration;

use tempfile::TempDir;
use tokio_util::sync::CancellationToken;

use super::{
  Command, Error, Identity, SharedOutput, Stdin, find_program, spawn_first,
  write_unbuffered,
};
use crate::Output;
use crate::tests::{FailingWriter, SharedBuf};

/// Writes an executable bash script `name` with `body` into `dir` and returns its path.
///
/// Executing a file fails with `ETXTBSY` while a process holds it open for writing, and a
/// fork in another test thread copies such descriptors of this process. So the final file
/// is written by `install` in its own process.
pub(crate) fn script(dir: &Path, name: &str, body: &str) -> PathBuf {
  install_executable(
    dir,
    name,
    &format!("#!/usr/bin/env bash\nset -euo pipefail\n{body}\n"),
  )
}

/// Installs the executable file `name` with the exact `text` into `dir`; see [`script`]
/// for why `install` writes it.
fn install_executable(dir: &Path, name: &str, text: &str) -> PathBuf {
  let path = dir.join(name);
  let draft = dir.join(format!("{name}.draft"));
  fs::write(&draft, text).expect("the draft script is written");
  let status = std::process::Command::new("install")
    .args(["-m", "0755"])
    .arg(&draft)
    .arg(&path)
    .status()
    .expect("install starts");
  assert!(status.success(), "install failed: {status}");
  fs::remove_file(&draft).expect("the draft script is removed");
  path
}

/// Reader whose every read fails.
pub(crate) struct FailingReader;

impl Read for FailingReader {
  fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
    Err(io::Error::other("read failed"))
  }
}

/// Reader that is interrupted once before it gives its bytes.
struct InterruptedReader {
  interrupted: bool,
  bytes: Cursor<&'static [u8]>,
}

impl Read for InterruptedReader {
  fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
    if !self.interrupted {
      self.interrupted = true;
      return Err(io::ErrorKind::Interrupted.into());
    }
    self.bytes.read(buf)
  }
}

/// Reader that gives `abc` and then panics.
struct PanickingReader(bool);

impl Read for PanickingReader {
  fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
    assert!(!self.0, "the reader panics");
    self.0 = true;
    buf[..3].copy_from_slice(b"abc");
    Ok(3)
  }
}

/// Reader that blocks until the test drops the sender of its channel.
struct BlockingReader(std::sync::mpsc::Receiver<()>);

impl Read for BlockingReader {
  fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
    // The receive fails once the sender is gone, and that ends the input.
    let _ = self.0.recv();
    Ok(0)
  }
}

/// Reader that waits until the program has closed its input and then gives bytes without
/// end; dropping it creates `release`, which lets the program exit.
struct LateReader {
  closed: PathBuf,
  release: PathBuf,
}

impl Read for LateReader {
  fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
    // The patience ends a test whose program never closes its input, and the error fails
    // it.
    if !eventually_blocking(|| self.closed.exists()) {
      return Err(io::Error::other("the program did not close its input"));
    }
    buf.fill(b'x');
    Ok(buf.len())
  }
}

impl Drop for LateReader {
  fn drop(&mut self) {
    let _ = fs::write(&self.release, "");
  }
}

/// Command, its name and the check of its error for table tests.
type Case = (&'static str, Command, fn(&Error) -> bool);

/// Body of a fake program that publishes its PID into the file given as `$1`. It starts
/// no program: an `mv` that no other test runs once took 36 s on a loaded host.
const PUBLISH_PID: &str = "echo $$ > \"$1\"";

/// Real time a test waits for an event of a socket, a program, a file or a lock. It only
/// catches a hang, so it stays far above the time of the event on a loaded host.
pub(crate) const PATIENCE: Duration = Duration::from_secs(30);

// jscpd:ignore-start
/// Checks `ready` every 10 ms for up to [`PATIENCE`] of real time, also under paused
/// tokio time, and returns whether it came true in time.
pub(crate) async fn eventually(mut ready: impl FnMut() -> bool) -> bool {
  let deadline = std::time::Instant::now() + PATIENCE;
  loop {
    let found = ready();
    // A check that ends after the deadline fails, whatever it found.
    if std::time::Instant::now() >= deadline {
      return false;
    }
    if found {
      return true;
    }
    tokio::time::sleep(Duration::from_millis(10)).await;
  }
}

/// [`eventually`] for code that runs outside the runtime and may block its thread.
pub(crate) fn eventually_blocking(mut ready: impl FnMut() -> bool) -> bool {
  let deadline = std::time::Instant::now() + PATIENCE;
  loop {
    let found = ready();
    // A check that ends after the deadline fails, whatever it found.
    if std::time::Instant::now() >= deadline {
      return false;
    }
    if found {
      return true;
    }
    std::thread::sleep(Duration::from_millis(10));
  }
}
// jscpd:ignore-end

/// Bash line that keeps a fake program alive until `release` exists. The program ends by
/// the event of its test, not by a timer that could beat that event; two minutes of real
/// time end a program whose test died before it created the file, however slow the host
/// makes each poll.
pub(crate) fn hold(release: &Path) -> String {
  format!(
    "while ((SECONDS < 120)); do [[ -e '{}' ]] && exit 0; sleep 0.1; done; exit 1",
    release.display()
  )
}

/// Creates its file when dropped, so programs held by [`hold`] end with their test, even
/// when it panics.
pub(crate) struct Release(pub(crate) PathBuf);

impl Drop for Release {
  fn drop(&mut self) {
    let _ = fs::write(&self.0, "");
  }
}

/// Waits until a fake program publishes its PID into `path`, with the final newline.
async fn wait_for_pid(path: &Path) -> i32 {
  let mut text = None;
  let found = eventually(|| {
    text = fs::read_to_string(path).ok().filter(|text| text.ends_with('\n'));
    text.is_some()
  })
  .await;
  let text =
    text.filter(|_| found).unwrap_or_else(|| panic!("no PID in {}", path.display()));
  text.trim().parse().expect("the file holds a PID")
}

/// Whether the process is gone or a zombie right now.
fn gone(pid: i32) -> bool {
  let Ok(stat) = fs::read_to_string(format!("/proc/{pid}/stat")) else {
    return true;
  };
  stat.rsplit_once(") ").is_some_and(|(_, state)| state.starts_with('Z'))
}

/// Whether the process is gone or a zombie within [`PATIENCE`].
async fn finished(pid: i32) -> bool {
  eventually(|| gone(pid)).await
}

#[tokio::test]
async fn run_passes_dir_env_stdin_and_streams() {
  let scripts = TempDir::new().expect("temp dir");
  let dir = TempDir::new().expect("temp dir");
  let program = script(
    scripts.path(),
    "command",
    concat!(
      "printf '%s:%s:%s:' \"$(pwd -P)\" \"$CI_TEST_ONE\" \"$CI_TEST_TWO\";",
      " cat; printf warning >&2",
    ),
  );
  let (out, diagnostic) = (SharedBuf::default(), SharedBuf::default());
  Command::new(&program)
    .current_dir(dir.path())
    .env("CI_TEST_ONE", "one")
    .env("CI_TEST_TWO", "two")
    .stdin(Stdin::reader(Cursor::new("input")))
    .stdout(Output::writer(out.clone()))
    .stderr(Output::writer(diagnostic.clone()))
    .run(&CancellationToken::new())
    .await
    .expect("the command succeeds");
  let dir = dir.path().canonicalize().expect("the dir exists");
  assert_eq!(out.text(), format!("{}:one:two:input", dir.display()));
  assert_eq!(diagnostic.text(), "warning");
}

#[tokio::test]
async fn run_reports_failures() {
  let dir = TempDir::new().expect("temp dir");
  let missing = dir.path().join("missing");
  let exit = script(dir.path(), "exit", "exit 7");
  let cases: Vec<Case> = vec![
    ("exit code", Command::new(&exit).args(["arg"]), |error| {
      matches!(error, Error::Exit { code: 7, .. })
    }),
    ("missing program", Command::new(&missing), |error| {
      matches!(error, Error::Spawn { .. })
    }),
    (
      "missing dir",
      Command::new("bash").args(["-c", "echo x"]).current_dir(&missing),
      |error| matches!(error, Error::Spawn { .. }),
    ),
    (
      "failing stdout",
      Command::new("bash").args(["-c", "echo x"]).stdout(Output::writer(FailingWriter)),
      |error| matches!(error, Error::Io { .. }),
    ),
    (
      "failing stdin",
      Command::new("bash").args(["-c", "cat"]).stdin(Stdin::reader(FailingReader)),
      |error| matches!(error, Error::Io { .. }),
    ),
  ];
  for (name, command, expected) in cases {
    let error = command.run(&CancellationToken::new()).await.expect_err(name);
    assert!(expected(&error), "{name}: {error}");
  }
}

#[tokio::test]
async fn run_with_canceled_token_does_not_start() {
  let dir = TempDir::new().expect("temp dir");
  let marker = dir.path().join("started");
  let program = script(dir.path(), "command", "touch \"$1\"");
  let token = CancellationToken::new();
  token.cancel();
  let result = Command::new(&program).args([&marker]).run(&token).await;
  assert!(matches!(result, Err(Error::Canceled)), "{result:?}");
  assert!(!marker.exists());
}

#[tokio::test]
async fn run_uses_default_and_null_streams() {
  let token = CancellationToken::new();
  assert!(matches!(Stdin::default(), Stdin::Null));
  Command::new("bash").args(["-c", "true"]).run(&token).await.expect("defaults");
  Command::new("bash")
    .args(["-c", "true"])
    .stdout(Output::default())
    .stderr(Output::default())
    .run(&token)
    .await
    .expect("explicit defaults");
  Command::new("bash")
    .args(["-c", "echo out; echo err >&2"])
    .stdin(Stdin::Inherit)
    .stdout(Output::Null)
    .stderr(Output::Null)
    .run(&token)
    .await
    .expect("null outputs");
}

#[tokio::test]
async fn run_error_names_the_program_and_status_but_not_arguments() {
  let dir = TempDir::new().expect("temp dir");
  let program = script(dir.path(), "command", "exit 7");
  let error = Command::new(&program)
    .args([
      // secretlint-disable-next-line @secretlint/secretlint-rule-basicauth -- fake
      "https://user:secret-token@example.com/private.git",
      "--password=another-secret",
    ])
    .run(&CancellationToken::new())
    .await
    .expect_err("the command exits with 7");
  let text = error.to_string();
  assert_eq!(text, format!("run {}: exit status 7", program.display()));
  let rest = text.replace(&program.display().to_string(), "");
  for secret in ["user", "secret-token", "another-secret", "private.git"] {
    assert!(!rest.contains(secret), "argument leaked: {text}");
  }
  assert!(matches!(error, Error::Exit { code: 7, .. }), "{error:?}");
}

#[tokio::test]
async fn run_reports_signals_by_name_or_number() {
  let dir = TempDir::new().expect("temp dir");
  for (signal, name) in [(9, "SIGKILL"), (35, "35")] {
    let body = format!("kill -{signal} $$");
    let program = script(dir.path(), &format!("kill{signal}"), &body);
    let error = Command::new(&program)
      .run(&CancellationToken::new())
      .await
      .expect_err("the program kills itself");
    let killed = matches!(error, Error::Signal { signal: got, .. } if got == signal);
    assert!(killed, "{error:?}");
    assert_eq!(error.to_string(), format!("run {}: signal {name}", program.display()));
  }
}

#[tokio::test]
async fn output_captures_stdout_and_ignores_the_stdout_output() {
  let ignored = SharedBuf::default();
  let out = Command::new("bash")
    .args(["-c", "printf hello"])
    .stdout(Output::writer(ignored.clone()))
    .stderr(Output::Null)
    .output(&CancellationToken::new())
    .await
    .expect("the command succeeds");
  assert_eq!(out, "hello");
  assert_eq!(ignored.text(), "");
}

#[tokio::test]
async fn output_reports_failures() {
  let token = CancellationToken::new();
  let error =
    Command::new("bash").args(["-c", "exit 2"]).output(&token).await.expect_err("exit 2");
  assert!(matches!(error, Error::Exit { code: 2, .. }), "{error:?}");
  let error = Command::new("bash")
    .args(["-c", "printf '\\377'"])
    .output(&token)
    .await
    .expect_err("the output is not UTF-8");
  let Error::Utf8 { source, .. } = error else {
    panic!("not a UTF-8 error: {error:?}");
  };
  assert_eq!(source.into_bytes(), [0xff]);
}

#[tokio::test]
async fn repeated_args_replace_and_env_keys_keep_the_last_value() {
  let out = Command::new("bash")
    .args(["-c", "exit 1"])
    .args(["-c", "printf '%s:%s:%s' \"$ONE\" \"$TWO\" \"$0\"", "zero"])
    .env("ONE", "first")
    .env("ONE", "1")
    .envs([("TWO", "2")])
    .output(&CancellationToken::new())
    .await
    .expect("the command succeeds");
  assert_eq!(out, "1:2:zero");
}

#[tokio::test]
async fn program_is_looked_up_in_the_path_of_the_command() {
  let dir = TempDir::new().expect("temp dir");
  script(dir.path(), "fake-program", "printf found");
  let out = Command::new("fake-program")
    .env("PATH", format!("{}:/usr/bin:/bin", dir.path().display()))
    .output(&CancellationToken::new())
    .await
    .expect("the program is found");
  assert_eq!(out, "found");
}

#[tokio::test]
async fn stdin_reader_survives_interrupts_and_unread_input() {
  let token = CancellationToken::new();
  let bytes = Cursor::new(b"input".as_slice());
  let reader = InterruptedReader { interrupted: false, bytes };
  let out = Command::new("bash")
    .args(["-c", "cat"])
    .stdin(Stdin::reader(reader))
    .output(&token)
    .await
    .expect("cat succeeds");
  assert_eq!(out, "input");
  Command::new("bash")
    .args(["-c", "true"])
    .stdin(Stdin::reader(io::repeat(b'x').take(1 << 20)))
    .run(&token)
    .await
    .expect("unread input is not a failure");
}

// The program closes its input and stays until the reader is dropped. The reader is
// dropped once the feeding has ended, which endless input does only by a failed write,
// so the write fails before the program can exit.
#[tokio::test]
async fn a_failed_write_of_unread_input_ends_the_feeding() {
  let dir = TempDir::new().expect("temp dir");
  let (closed, release) = (dir.path().join("closed"), dir.path().join("release"));
  let body = format!("exec 0<&-\n: > \"$1\"\n{}", hold(&release));
  let program = script(dir.path(), "closes-input", &body);
  let reader = LateReader { closed: closed.clone(), release: release.clone() };
  // The reader has its own patience inside, the end of the program another one.
  let run = tokio::time::timeout(
    PATIENCE * 2,
    Command::new(&program)
      .args([&closed, &release])
      .stdin(Stdin::reader(reader))
      .run(&CancellationToken::new()),
  )
  .await;
  run.expect("in time").expect("unread input is not a failure");
}

#[tokio::test]
async fn stdin_reader_panic_is_not_the_end_of_input() {
  let error = Command::new("bash")
    .args(["-c", "cat"])
    .stdin(Stdin::reader(PanickingReader(false)))
    .output(&CancellationToken::new())
    .await
    .expect_err("truncated input fails");
  assert!(matches!(error, Error::Io { .. }), "{error:?}");
}

#[tokio::test]
async fn run_does_not_wait_for_a_blocked_stdin_reader() {
  let (release, blocked) = std::sync::mpsc::channel::<()>();
  let token = CancellationToken::new();
  let run = Command::new("bash")
    .args(["-c", "true"])
    .stdin(Stdin::reader(BlockingReader(blocked)))
    .run(&token);
  tokio::time::timeout(PATIENCE, run)
    .await
    .expect("a blocked reader does not hold the command")
    .expect("the command succeeds");
  drop(release);
}

#[tokio::test]
async fn cancel_kills_the_program_without_waiting_for_its_children() {
  let dir = TempDir::new().expect("temp dir");
  let pid_file = dir.path().join("pid");
  let child_file = dir.path().join("child");
  let release = Release(dir.path().join("release"));
  let program = script(
    dir.path(),
    "command",
    &format!("({}) &\necho $! > \"$2\"\n{PUBLISH_PID}\nwait", hold(&release.0)),
  );
  let token = CancellationToken::new();
  let run = Command::new(&program)
    .args([&pid_file, &child_file])
    .stdout(Output::writer(SharedBuf::default()))
    .run(&token);
  let cancel = async {
    let pid = wait_for_pid(&pid_file).await;
    token.cancel();
    pid
  };
  let both = async { tokio::join!(run, cancel) };
  // The PID has its own patience inside, the end of the canceled command another one.
  let (result, pid) = tokio::time::timeout(PATIENCE * 2, both)
    .await
    .expect("cancel does not wait for the output of children");
  let child: i32 = fs::read_to_string(&child_file)
    .expect("the child PID is written")
    .trim()
    .parse()
    .expect("the file holds a PID");
  let child_alive = !gone(child);
  // The image has no procps, so the kill builtin of bash does the cleanup.
  std::process::Command::new("bash")
    .args(["-c", &format!("kill -9 {child}")])
    .status()
    .expect("bash starts");
  assert!(matches!(result, Err(Error::Canceled)), "{result:?}");
  assert!(finished(pid).await, "process {pid} is alive");
  assert!(child_alive, "only the program itself is killed");
}

// jscpd:ignore-start
#[tokio::test]
async fn dropping_the_future_kills_the_program() {
  let dir = TempDir::new().expect("temp dir");
  let pid_file = dir.path().join("pid");
  let release = Release(dir.path().join("release"));
  let program =
    script(dir.path(), "command", &format!("{PUBLISH_PID}\n{}", hold(&release.0)));
  // jscpd:ignore-end
  let token = CancellationToken::new();
  let mut run = Box::pin(Command::new(&program).args([&pid_file]).run(&token));
  let pid = tokio::select! {
    result = &mut run => panic!("the command ended early: {result:?}"),
    pid = wait_for_pid(&pid_file) => pid,
  };
  drop(run);
  assert!(finished(pid).await, "process {pid} is alive");
}

#[tokio::test]
async fn shared_output_feeds_several_commands_and_own_lines() {
  let buf = SharedBuf::default();
  let mut shared = SharedOutput::stdout(Output::writer(buf.clone()));
  for word in ["one", "two"] {
    writeln!(shared, "> {word}").expect("the line is written");
    Command::new("bash")
      .args(["-c", "echo \"$0\"", word])
      .stdout(shared.output())
      .run(&CancellationToken::new())
      .await
      .expect("echo succeeds");
  }
  shared.flush().expect("the shared output flushes");
  assert_eq!(buf.text(), "> one\none\n> two\ntwo\n");
  let Output::Writer(mut writer) = shared.output() else {
    panic!("a shared writer gives writers");
  };
  writer.flush().expect("a command writer flushes");
}

const STDOUT_ORDER_CHILD: &str = "RLC_EXEC_STDOUT_ORDER_CHILD";

/// Runs only as the child of `shared_stdout_keeps_partial_lines_in_order`.
#[tokio::test]
async fn shared_stdout_order_child() {
  if std::env::var_os(STDOUT_ORDER_CHILD).is_none() {
    return;
  }
  let mut shared = SharedOutput::stdout(Output::Inherit);
  write!(shared, "fetch… ").expect("the part of the line is written");
  Command::new("bash")
    .args(["-c", "echo done"])
    .stdout(shared.output())
    .run(&CancellationToken::new())
    .await
    .expect("echo succeeds");
}

#[test]
fn shared_stdout_keeps_partial_lines_in_order() {
  // The descriptor 1 of the test process is shared by parallel tests, so a child test
  // binary gives a descriptor that only this scenario writes into.
  let output =
    std::process::Command::new(std::env::current_exe().expect("the test path"))
      .args(["--exact", "exec::tests::shared_stdout_order_child", "--nocapture"])
      .env(STDOUT_ORDER_CHILD, "1")
      .output()
      .expect("the test binary runs");
  let stdout = String::from_utf8_lossy(&output.stdout);
  assert!(output.status.success(), "child failed: {stdout}");
  assert!(stdout.contains("fetch… done\n"), "wrong order: {stdout:?}");
}

#[test]
fn shared_output_keeps_inherit_and_null() {
  for mut shared in [
    SharedOutput::stdout(Output::Inherit),
    SharedOutput::stderr(Output::Inherit),
    SharedOutput::stderr(Output::Null),
  ] {
    // An empty write reaches the process streams without printing into the test output.
    assert_eq!(shared.write(b"").expect("the write succeeds"), 0);
    shared.flush().expect("the flush succeeds");
  }
  assert!(matches!(SharedOutput::stdout(Output::Inherit).output(), Output::Inherit));
  assert!(matches!(SharedOutput::stderr(Output::Inherit).output(), Output::Inherit));
  assert!(matches!(SharedOutput::stdout(Output::Null).output(), Output::Null));
}

#[test]
fn errors_format_and_expose_sources() {
  let program = PathBuf::from("prog");
  let utf8 = String::from_utf8(vec![0xff]).expect_err("0xff is not UTF-8");
  let errors = [
    Error::Spawn { program: program.clone(), source: io::Error::other("spawn") },
    Error::Exit { program: program.clone(), code: 3 },
    Error::Signal { program: program.clone(), signal: 15 },
    Error::Io { program: program.clone(), source: io::Error::other("io") },
    Error::Utf8 { program, source: utf8 },
    Error::Canceled,
  ];
  let texts: Vec<String> = errors.iter().map(ToString::to_string).collect();
  assert_eq!(
    texts,
    [
      "run prog: spawn",
      "run prog: exit status 3",
      "run prog: signal SIGTERM",
      "run prog: io",
      "run prog: stdout is not valid UTF-8",
      "canceled",
    ]
  );
  let sources: Vec<bool> =
    errors.iter().map(|error| std::error::Error::source(error).is_some()).collect();
  assert_eq!(sources, [true, false, false, true, true, false]);
  assert!(format!("{errors:?}").contains("Canceled"));
}

/// Runs the test `name` of this binary as a child process and returns its result.
///
/// The child gets its own descriptors and, with `marker` set, does its work instead of
/// returning at once.
fn run_child(
  name: &str,
  marker: &str,
  dir: Option<&Path>,
  envs: &[(&str, &str)],
  stdin: Stdio,
) -> std::process::Output {
  let mut child = std::process::Command::new(std::env::current_exe().expect("test path"));
  child
    .args(["--exact", &format!("exec::tests::{name}"), "--nocapture"])
    .env(marker, "1")
    .envs(envs.iter().copied())
    .stdin(stdin);
  if let Some(dir) = dir {
    child.current_dir(dir);
  }
  child.output().expect("the test binary runs")
}

/// Whether the error is `Error::Spawn` with the given kind.
fn spawn_error(error: &Error, kind: io::ErrorKind) -> bool {
  matches!(error, Error::Spawn { source, .. } if source.kind() == kind)
}

#[tokio::test]
async fn program_from_an_absolute_path_element_wins_over_a_relative_one() {
  let absolute = TempDir::new().expect("temp dir");
  let cwd = TempDir::new().expect("temp dir");
  fs::create_dir(cwd.path().join("sub")).expect("the subdirectory is created");
  script(absolute.path(), "fake-tool", "printf absolute");
  script(cwd.path(), "fake-tool", "printf relative");
  script(&cwd.path().join("sub"), "fake-tool", "printf relative");
  let tail = format!("{}:/usr/bin:/bin", absolute.path().display());
  for head in ["", ".", "sub", "sub:."] {
    let out = Command::new("fake-tool")
      .current_dir(cwd.path())
      .env("PATH", format!("{head}:{tail}"))
      .output(&CancellationToken::new())
      .await
      .expect("the program is found");
    assert_eq!(out, "absolute", "PATH starts with {head:?}");
  }
}

#[tokio::test]
async fn program_found_only_relative_to_the_current_directory_is_not_run() {
  let marker_dir = TempDir::new().expect("temp dir");
  let marker = marker_dir.path().join("started");
  let cwd = TempDir::new().expect("temp dir");
  fs::create_dir(cwd.path().join("sub")).expect("the subdirectory is created");
  script(cwd.path(), "fake-tool", "touch \"$1\"");
  script(&cwd.path().join("sub"), "fake-tool", "touch \"$1\"");
  for path in [":/usr/bin:/bin", ".:/usr/bin:/bin", "sub:/usr/bin:/bin", "/usr/bin::/bin"]
  {
    let error = Command::new("fake-tool")
      .args([&marker])
      .current_dir(cwd.path())
      .env("PATH", path)
      .run(&CancellationToken::new())
      .await
      .expect_err("a relative path element does not start a program");
    assert!(spawn_error(&error, io::ErrorKind::Other), "{path}: {error:?}");
    assert!(error.to_string().contains("current directory"), "{path}: {error}");
    assert!(!marker.exists(), "{path}: the program started");
  }
}

#[tokio::test]
async fn program_the_process_cannot_execute_does_not_stop_the_search() {
  // Needs a user other than root: root runs a file with any execute bit.
  assert_ne!(Identity::current().uid, 0, "the tests run as an ordinary user");
  let token = CancellationToken::new();
  for mode in [0o010, 0o011, 0o001, 0o070, 0o007, 0o677, 0o000] {
    let blocked = TempDir::new().expect("temp dir");
    let working = TempDir::new().expect("temp dir");
    let program = script(blocked.path(), "fake-tool", "printf blocked");
    fs::set_permissions(&program, fs::Permissions::from_mode(mode))
      .expect("the mode is set");
    script(working.path(), "fake-tool", "printf working");
    // The scripts find `bash` through the same PATH.
    let path =
      format!("{}:{}:/usr/bin:/bin", blocked.path().display(), working.path().display());
    let out = Command::new("fake-tool").env("PATH", path).output(&token).await;
    assert_eq!(out.expect("the second program runs"), "working", "mode {mode:o}");
  }
}

#[test]
fn execute_permission_follows_the_owner_group_and_others_of_the_process() {
  let user = Identity { uid: 1000, gids: vec![100, 200] };
  let cases = [
    (0o100, 1000, 1, true),
    (0o077, 1000, 100, false),
    (0o710, 1000, 200, true),
    (0o010, 1, 200, true),
    (0o601, 1, 100, false),
    (0o070, 1, 2, false),
    (0o001, 1, 2, true),
    (0o110, 1, 2, false),
  ];
  for (mode, owner, group, allowed) in cases {
    let result = user.may_execute(mode, owner, group);
    assert_eq!(result, allowed, "mode {mode:o} owner {owner} group {group}");
  }
  let root = Identity { uid: 0, gids: vec![0] };
  assert!(root.may_execute(0o001, 1, 1));
  assert!(root.may_execute(0o100, 1, 1));
  assert!(!root.may_execute(0o666, 0, 0));
}

#[tokio::test]
async fn missing_program_is_not_found_in_any_path_element() {
  let empty = TempDir::new().expect("temp dir");
  let path = format!(":.:{}:/usr/bin:/bin", empty.path().display());
  let error = Command::new("fake-missing-tool")
    .current_dir(empty.path())
    .env("PATH", path)
    .run(&CancellationToken::new())
    .await
    .expect_err("nothing to start");
  assert!(spawn_error(&error, io::ErrorKind::NotFound), "{error:?}");
  let lookup = find_program(Path::new("fake-tool"), None, None);
  assert!(lookup.candidates.is_empty() && !lookup.relative, "no PATH, no candidates");
}

#[tokio::test]
async fn program_the_kernel_refuses_does_not_stop_the_search() {
  let broken = TempDir::new().expect("temp dir");
  let working = TempDir::new().expect("temp dir");
  install_executable(broken.path(), "fake-tool", "#!/nonexistent/interpreter\n");
  script(working.path(), "fake-tool", "printf working");
  let path =
    format!("{}:{}:/usr/bin:/bin", broken.path().display(), working.path().display());
  let out = Command::new("fake-tool")
    .env("PATH", path)
    .output(&CancellationToken::new())
    .await
    .expect("the second program runs");
  assert_eq!(out, "working");
}

#[tokio::test]
async fn other_failure_of_a_candidate_ends_the_search() {
  let broken = TempDir::new().expect("temp dir");
  let working = TempDir::new().expect("temp dir");
  let marker = working.path().join("started");
  install_executable(broken.path(), "fake-tool", "not a program\n");
  script(working.path(), "fake-tool", "touch \"$1\"");
  let path =
    format!("{}:{}:/usr/bin:/bin", broken.path().display(), working.path().display());
  let error = Command::new("fake-tool")
    .args([&marker])
    .env("PATH", path)
    .run(&CancellationToken::new())
    .await
    .expect_err("a file of unknown format is not skipped");
  let code = Some(rustix::io::Errno::NOEXEC.raw_os_error());
  assert!(
    matches!(&error, Error::Spawn { source, .. } if source.raw_os_error() == code),
    "{error:?}"
  );
  assert!(!marker.exists(), "the next candidate started");
}

/// Checks that `fake-tool`, searched only in `dir`, fails with a permission error.
async fn assert_only_path_element_is_denied(dir: &Path) {
  let error = Command::new("fake-tool")
    .env("PATH", dir)
    .run(&CancellationToken::new())
    .await
    .expect_err("nothing can run");
  assert!(spawn_error(&error, io::ErrorKind::PermissionDenied), "{error:?}");
}

#[tokio::test]
async fn only_candidate_the_kernel_denies_is_a_permission_error() {
  assert_ne!(Identity::current().uid, 0, "the tests run as an ordinary user");
  let dir = TempDir::new().expect("temp dir");
  let program = script(dir.path(), "fake-tool", "printf blocked");
  fs::set_permissions(&program, fs::Permissions::from_mode(0o010))
    .expect("the mode is set");
  assert_only_path_element_is_denied(dir.path()).await;
}

#[tokio::test]
async fn repeated_path_element_starts_its_candidate_once() {
  let broken = TempDir::new().expect("temp dir");
  let working = TempDir::new().expect("temp dir");
  let first =
    install_executable(broken.path(), "fake-tool", "#!/nonexistent/interpreter\n");
  let second = script(working.path(), "fake-tool", "printf working");
  let (broken, working) = (broken.path().display(), working.path().display());
  for path in [
    format!("{broken}:{working}:{broken}"),
    format!("{broken}:{broken}:{working}"),
    format!("{broken}:{working}:{broken}:{working}"),
  ] {
    let lookup = find_program(Path::new("fake-tool"), Some(path.as_ref()), None);
    assert_eq!(lookup.candidates, [first.clone(), second.clone()], "PATH {path}");
    let started = std::cell::RefCell::new(Vec::new());
    let mut child = spawn_first(&lookup, |candidate| {
      started.borrow_mut().push(candidate.to_path_buf());
      if candidate == first {
        return Err(io::ErrorKind::NotFound.into());
      }
      tokio::process::Command::new(candidate).spawn()
    })
    .expect("the second candidate starts");
    child.wait().await.expect("the program is reaped");
    assert_eq!(*started.borrow(), [first.clone(), second.clone()], "PATH {path}");
  }
  let lookup = find_program(
    Path::new("fake-tool"),
    Some(format!("{broken}:{broken}").as_ref()),
    None,
  );
  let started = std::cell::Cell::new(0);
  let error = spawn_first(&lookup, |_| {
    started.set(started.get() + 1);
    Err(io::ErrorKind::PermissionDenied.into())
  })
  .expect_err("nothing starts");
  assert_eq!((started.get(), error.kind()), (1, io::ErrorKind::PermissionDenied));
}

#[tokio::test]
async fn one_file_behind_different_path_elements_starts_by_each_path() {
  let dir = TempDir::new().expect("temp dir");
  let denied = dir.path().join("a");
  fs::create_dir(&denied).expect("dir");
  let first = script(&denied, "fake-tool", "printf working");
  let allowed = dir.path().join("b");
  fs::create_dir(&allowed).expect("dir");
  let second = allowed.join("fake-tool");
  fs::hard_link(&first, &second).expect("hard link");
  let path = format!("{}:{}", denied.display(), allowed.display());
  let lookup = find_program(Path::new("fake-tool"), Some(path.as_ref()), None);
  assert_eq!(lookup.candidates, [first.clone(), second.clone()]);
  let tried = std::cell::RefCell::new(Vec::new());
  let start = |candidate: &Path| {
    tried.borrow_mut().push(candidate.to_path_buf());
    if candidate.starts_with(&denied) {
      Err(io::ErrorKind::PermissionDenied.into())
    } else {
      tokio::process::Command::new(candidate).spawn()
    }
  };
  let mut child = spawn_first(&lookup, start).expect("the second path starts");
  child.wait().await.expect("the program is reaped");
  assert_eq!(*tried.borrow(), [first, second]);
}

/// Makes the directory unsearchable for the test and restores access when dropped, so
/// that its `TempDir` can be removed.
struct Unsearchable<'a>(&'a Path);

impl<'a> Unsearchable<'a> {
  fn new(dir: &'a Path) -> Self {
    fs::set_permissions(dir, fs::Permissions::from_mode(0o600)).expect("the mode is set");
    Self(dir)
  }
}

impl Drop for Unsearchable<'_> {
  fn drop(&mut self) {
    fs::set_permissions(self.0, fs::Permissions::from_mode(0o700))
      .expect("mode restored");
  }
}

#[tokio::test]
async fn directory_without_search_permission_does_not_stop_the_search() {
  assert_ne!(Identity::current().uid, 0, "the tests run as an ordinary user");
  let private = TempDir::new().expect("temp dir");
  let working = TempDir::new().expect("temp dir");
  script(private.path(), "fake-tool", "printf private");
  script(working.path(), "fake-tool", "printf working");
  let _closed = Unsearchable::new(private.path());
  let path =
    format!("{}:{}:/usr/bin:/bin", private.path().display(), working.path().display());
  let token = CancellationToken::new();
  let out = Command::new("fake-tool").env("PATH", path).output(&token).await;
  assert_eq!(out.expect("the second program runs"), "working");
}

#[tokio::test]
async fn only_directory_without_search_permission_is_a_permission_error() {
  assert_ne!(Identity::current().uid, 0, "the tests run as an ordinary user");
  let private = TempDir::new().expect("temp dir");
  script(private.path(), "fake-tool", "printf private");
  let _closed = Unsearchable::new(private.path());
  assert_only_path_element_is_denied(private.path()).await;
}

#[tokio::test]
async fn missing_working_directory_is_not_a_missing_program() {
  let dir = TempDir::new().expect("temp dir");
  let marker = dir.path().join("started");
  let program = script(dir.path(), "fake-tool", "touch \"$1\"");
  let file = dir.path().join("file");
  fs::write(&file, "").expect("the file is written");
  let token = CancellationToken::new();
  for (name, wrong) in [("missing", dir.path().join("missing")), ("file", file)] {
    let kind =
      if name == "file" { io::ErrorKind::NotADirectory } else { io::ErrorKind::NotFound };
    let by_path = Command::new(&program).args([&marker]).current_dir(&wrong);
    let error = by_path.run(&token).await.expect_err(name);
    assert!(spawn_error(&error, kind), "{name}: {error:?}");
    let by_name = Command::new("fake-tool")
      .args([&marker])
      .current_dir(&wrong)
      .env("PATH", dir.path());
    let error = by_name.run(&token).await.expect_err(name);
    assert!(spawn_error(&error, kind), "{name}: {error:?}");
    assert!(!marker.exists(), "{name}: the program started");
  }
}

#[tokio::test]
async fn program_gets_the_given_name_as_argv0() {
  // A script sees its own path as `$0`, so the program is a binary that shows `argv`.
  let token = CancellationToken::new();
  let by_name = Command::new("cat")
    .args(["/proc/self/cmdline"])
    .env("PATH", "/usr/bin:/bin")
    .output(&token)
    .await
    .expect("the program is found");
  assert_eq!(by_name, "cat\0/proc/self/cmdline\0");
  let by_path = Command::new("/bin/cat")
    .args(["/proc/self/cmdline"])
    .output(&token)
    .await
    .expect("the program runs");
  assert_eq!(by_path, "/bin/cat\0/proc/self/cmdline\0");
}

const PROCESS_PATH_CHILD: &str = "RLC_EXEC_PROCESS_PATH_CHILD";

/// Runs only as the child of `program_is_looked_up_in_the_path_of_the_process`.
#[tokio::test]
async fn process_path_child() {
  if std::env::var_os(PROCESS_PATH_CHILD).is_none() {
    return;
  }
  match Command::new("fake-tool").output(&CancellationToken::new()).await {
    Ok(out) => println!("RLC_EXEC_STARTED:{out}"),
    Err(error) => println!("RLC_EXEC_FAILED:{error}"),
  }
}

#[test]
fn program_is_looked_up_in_the_path_of_the_process() {
  let absolute = TempDir::new().expect("temp dir");
  let cwd = TempDir::new().expect("temp dir");
  script(cwd.path(), "fake-tool", "printf relative");
  let run = |path: String| {
    let output = run_child(
      "process_path_child",
      PROCESS_PATH_CHILD,
      Some(cwd.path()),
      &[("PATH", &path)],
      Stdio::null(),
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
  };
  let only_relative = run(".:/usr/bin:/bin".to_string());
  assert!(only_relative.contains("RLC_EXEC_FAILED:"), "started: {only_relative}");
  assert!(!only_relative.contains("RLC_EXEC_STARTED:"), "started: {only_relative}");
  script(absolute.path(), "fake-tool", "printf absolute");
  let both = run(format!(":{}:/usr/bin:/bin", absolute.path().display()));
  assert!(both.contains("RLC_EXEC_STARTED:absolute\n"), "wrong program: {both}");
}

#[tokio::test]
async fn flush_failure_at_the_end_of_the_output_is_an_error() {
  let shared = SharedOutput::stdout(Output::writer(BufWriter::new(FailingWriter)));
  let cases: Vec<(&str, Command)> = vec![
    (
      "stdout",
      Command::new("bash")
        .args(["-c", "echo x"])
        .stdout(Output::writer(BufWriter::new(FailingWriter)))
        .stderr(Output::Null),
    ),
    (
      "stderr",
      Command::new("bash")
        .args(["-c", "echo x >&2"])
        .stdout(Output::Null)
        .stderr(Output::writer(BufWriter::new(FailingWriter))),
    ),
    ("shared", Command::new("bash").args(["-c", "echo x"]).stdout(shared.output())),
  ];
  for (name, command) in cases {
    let error = command.run(&CancellationToken::new()).await.expect_err(name);
    assert!(matches!(error, Error::Io { .. }), "{name}: {error:?}");
  }
}

#[test]
fn unbuffered_write_flushes_the_buffer_first_and_returns_the_descriptor_result() {
  let sink = SharedBuf::default();
  let mut buffer = BufWriter::new(sink.clone());
  buffer.write_all(b"head ").expect("the head is buffered");
  assert_eq!(sink.text(), "", "the head waits in the buffer");
  let mut descriptor = sink.clone();
  let written = write_unbuffered(&mut buffer, |bytes| descriptor.write(bytes), b"tail");
  assert_eq!(written.expect("the write succeeds"), 4);
  assert_eq!(sink.text(), "head tail");
  let partial = write_unbuffered(&mut buffer, |bytes| Ok(bytes.len() - 1), b"xyz");
  assert_eq!(partial.expect("the descriptor took a part"), 2);
}

#[test]
fn unbuffered_write_accepts_nothing_when_the_buffer_flush_fails() {
  let mut buffer = BufWriter::new(FailingWriter);
  buffer.write_all(b"head ").expect("the head is buffered");
  let called = std::cell::Cell::new(false);
  let error = write_unbuffered(
    &mut buffer,
    |_| {
      called.set(true);
      Ok(1)
    },
    b"tail",
  )
  .expect_err("the flush fails");
  assert_eq!(error.to_string(), "write failed");
  assert!(!called.get(), "nothing is written behind a failed flush");
}

#[test]
fn unbuffered_write_fails_when_the_descriptor_write_fails() {
  let sink = SharedBuf::default();
  let mut buffer = BufWriter::new(sink.clone());
  buffer.write_all(b"head ").expect("the head is buffered");
  let error =
    write_unbuffered(&mut buffer, |_| Err(io::ErrorKind::WouldBlock.into()), b"tail")
      .expect_err("the descriptor refuses");
  assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
  assert_eq!(sink.text(), "head ", "the buffer was still flushed first");
}

#[test]
fn unbuffered_write_to_a_closed_descriptor_accepts_everything() {
  let sink = SharedBuf::default();
  let mut buffer = BufWriter::new(sink);
  let closed =
    || Err(io::Error::from_raw_os_error(rustix::io::Errno::BADF.raw_os_error()));
  let written = write_unbuffered(&mut buffer, |_| closed(), b"tail");
  assert_eq!(written.expect("a closed descriptor takes the bytes"), 4);
  let other =
    write_unbuffered(&mut buffer, |_| Err(io::ErrorKind::BrokenPipe.into()), b"x");
  assert_eq!(other.expect_err("other errors stay").kind(), io::ErrorKind::BrokenPipe);
}

const NONBLOCK_CHILD: &str = "RLC_EXEC_NONBLOCK_CHILD";

/// Runs only as the child of the full nonblocking pipe test below.
#[test]
fn shared_stdout_nonblocking_child() {
  if std::env::var_os(NONBLOCK_CHILD).is_none() {
    return;
  }
  print!("head ");
  let mut shared = SharedOutput::stdout(Output::Inherit);
  let payload = vec![b'x'; 4 << 20];
  let accepted = shared.write(&payload).expect("a part of the bytes is accepted");
  print!("tail ");
  let refused = shared.write(b"more").expect_err("the pipe is full");
  eprintln!("RLC_EXEC_ACCEPTED:{accepted}:{:?}", refused.kind());
  // The harness would print its result into the full pipe.
  std::process::exit(0);
}

#[tokio::test]
async fn shared_stdout_into_a_full_nonblocking_pipe_keeps_the_order() {
  let (sender, mut receiver) = tokio::net::unix::pipe::pipe().expect("a pipe is created");
  let stdout = sender.into_nonblocking_fd().expect("the write end is a descriptor");
  let output =
    std::process::Command::new(std::env::current_exe().expect("the test path"))
      .args(["--exact", "exec::tests::shared_stdout_nonblocking_child", "--nocapture"])
      .env(NONBLOCK_CHILD, "1")
      .stdout(Stdio::from(stdout))
      .stderr(Stdio::piped())
      .output()
      .expect("the test binary runs");
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert!(output.status.success(), "child failed: {stderr}");
  let report = stderr
    .lines()
    .find_map(|line| line.strip_prefix("RLC_EXEC_ACCEPTED:"))
    .unwrap_or_else(|| panic!("no report: {stderr}"));
  let (accepted, refused) = report.split_once(':').expect("the report has two fields");
  let accepted: usize = accepted.parse().expect("the count is a number");
  assert_eq!(refused, "WouldBlock");
  assert!(accepted > 0 && accepted < 4 << 20, "accepted {accepted}");
  let mut bytes = Vec::new();
  tokio::io::AsyncReadExt::read_to_end(&mut receiver, &mut bytes)
    .await
    .expect("the pipe is read");
  let head = bytes.windows(5).position(|window| window == b"head ").expect("the head");
  let expected = [b"head ".as_slice(), &vec![b'x'; accepted]].concat();
  assert!(bytes[head..] == expected[..], "the pipe holds more or less than accepted");
}

// jscpd:ignore-start
#[tokio::test]
async fn failed_reader_thread_ends_the_command_and_kills_the_program() {
  let dir = TempDir::new().expect("temp dir");
  let pid_file = dir.path().join("pid");
  let release = Release(dir.path().join("release"));
  let program =
    script(dir.path(), "command", &format!("{PUBLISH_PID}\n{}", hold(&release.0)));
  // jscpd:ignore-end
  let pid = AtomicI32::new(0);
  // The program must be alive when the start of the thread fails.
  let refuse = |_: Box<dyn FnOnce() + Send>| {
    let mut text = None;
    let found = eventually_blocking(|| {
      text = fs::read_to_string(&pid_file).ok().filter(|text| text.ends_with('\n'));
      text.is_some()
    });
    let text = text.filter(|_| found);
    let text = text.unwrap_or_else(|| panic!("no PID in {}", pid_file.display()));
    pid.store(text.trim().parse().expect("the file holds a PID"), Ordering::SeqCst);
    Err(io::Error::other("no threads"))
  };
  let token = CancellationToken::new();
  let run = Command::new(&program)
    .args([&pid_file])
    .stdin(Stdin::reader(Cursor::new("input")))
    .execute(&token, false, &refuse);
  // The callback waits for the PID with its own patience before the command can end.
  let error = tokio::time::timeout(PATIENCE * 2, run)
    .await
    .expect("the command ends at once")
    .expect_err("the thread does not start");
  assert!(matches!(error, Error::Io { .. }), "{error:?}");
  let pid = pid.load(Ordering::SeqCst);
  assert!(finished(pid).await, "process {pid} is alive");
}

#[tokio::test]
async fn env_adds_to_the_environment_of_the_process() {
  let dir = TempDir::new().expect("temp dir");
  let program = script(
    dir.path(),
    "command",
    "printf '%s:%s' \"$CARGO_MANIFEST_DIR\" \"$CI_TEST_ONE\"",
  );
  let inherited = std::env::var("CARGO_MANIFEST_DIR").expect("cargo sets the variable");
  let out = Command::new(&program)
    .env("CI_TEST_ONE", "one")
    .output(&CancellationToken::new())
    .await
    .expect("the command succeeds");
  assert_eq!(out, format!("{inherited}:one"));
}

#[tokio::test]
async fn io_failure_wins_over_the_exit_code_and_the_signal() {
  let dir = TempDir::new().expect("temp dir");
  for (name, body) in [("exit", "echo x\nexit 3"), ("signal", "echo x\nkill -9 $$")] {
    let program = script(dir.path(), name, body);
    let error = Command::new(&program)
      .stdout(Output::writer(FailingWriter))
      .run(&CancellationToken::new())
      .await
      .expect_err(name);
    assert!(matches!(error, Error::Io { .. }), "{name}: {error:?}");
  }
}

const DEFAULT_STREAMS_CHILD: &str = "RLC_EXEC_DEFAULT_STREAMS_CHILD";

/// Runs only as the child of `default_streams_are_null_stdin_and_process_outputs`.
#[tokio::test]
async fn default_streams_child() {
  if std::env::var_os(DEFAULT_STREAMS_CHILD).is_none() {
    return;
  }
  let dir = TempDir::new().expect("temp dir");
  let program = script(
    dir.path(),
    "command",
    concat!(
      "printf 'RLC_EXEC_STDOUT:%s\\n' \"$(readlink /proc/self/fd/0)\"\n",
      "echo RLC_EXEC_STDERR >&2",
    ),
  );
  Command::new(&program).run(&CancellationToken::new()).await.expect("defaults");
}

#[test]
fn default_streams_are_null_stdin_and_process_outputs() {
  // The stdin of the child is a pipe, so inheriting it cannot look like /dev/null.
  let output =
    run_child("default_streams_child", DEFAULT_STREAMS_CHILD, None, &[], Stdio::piped());
  let (stdout, stderr) =
    (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "child failed: {stdout}{stderr}");
  assert!(stdout.contains("RLC_EXEC_STDOUT:"), "no stdout of the program: {stdout}");
  assert!(stdout.contains("RLC_EXEC_STDOUT:/dev/null\n"), "stdin is not null: {stdout}");
  assert!(stderr.contains("RLC_EXEC_STDERR\n"), "no stderr of the program: {stderr}");
}
