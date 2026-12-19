//! Running external commands.
//!
//! [`Command`] runs a program with arguments, a working directory, extra environment
//! variables and three streams, waits for it and reports a failure with the program and
//! its exit code or signal. Arguments never appear in errors: they may carry credentials.
//!
//! Canceling the token or dropping the future kills the program with `SIGKILL` and
//! returns at once, without waiting for the rest of its output. Only the program itself
//! is killed: processes it started keep running, as with Go `os/exec`.
//!
//! A bare program name is looked up in the absolute elements of `PATH` only, and each
//! regular file found there is started for real, as `execvp` does: one that the kernel
//! refuses to run is skipped. A program found only through an empty, `.` or other
//! relative element is not run, as with Go `ErrDot`. Unlike `execvp`, a file that the
//! kernel does not take for an executable format (`ENOEXEC`) is not handed to `/bin/sh`
//! but is an [`Error::Spawn`], as in Go.
//!
//! [`SharedOutput`] hands one [`Output`] to several commands in a row.

// cspell:ignore SIGABRT SIGALRM SIGBUS SIGFPE SIGHUP SIGILL SIGPIPE SIGQUIT SIGSEGV
// cspell:ignore SIGTRAP SIGUSR envs ErrDot argv getegid geteuid getgroups rustix noexec
// cspell:ignore BADF

use std::ffi::{OsStr, OsString};
use std::fs;
use std::future::Future;
use std::io::{self, Read, Write};
use std::os::fd::AsFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::string::FromUtf8Error;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::{env, thread};

use rustix::io::Errno;
use rustix::process::{Gid, getegid, geteuid, getgroups};

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::process::{Child, ChildStdin};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::Output;

/// Size of one chunk copied between a stream and a pipe of the program.
const CHUNK: usize = 64 * 1024;

/// Linux numbers and names of the signals that a program usually dies from.
const SIGNALS: [(i32, &str); 15] = [
  (1, "SIGHUP"),
  (2, "SIGINT"),
  (3, "SIGQUIT"),
  (4, "SIGILL"),
  (5, "SIGTRAP"),
  (6, "SIGABRT"),
  (7, "SIGBUS"),
  (8, "SIGFPE"),
  (9, "SIGKILL"),
  (10, "SIGUSR1"),
  (11, "SIGSEGV"),
  (12, "SIGUSR2"),
  (13, "SIGPIPE"),
  (14, "SIGALRM"),
  (15, "SIGTERM"),
];

/// Starts the thread of the stdin reader; tests replace it to make the start fail. It
/// is `Sync` to keep the futures of [`Command::run`] and [`Command::output`] `Send`.
type Spawner<'a> = &'a (dyn Fn(Box<dyn FnOnce() + Send>) -> io::Result<()> + Sync);

/// Result of [`Command::run`] and [`Command::output`].
pub type Result<T> = std::result::Result<T, Error>;

/// Failure of [`Command::run`] or [`Command::output`].
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
  /// The program did not start: it is missing, no file of that name could be run, it was
  /// found only relative to the current directory, or the working directory is missing.
  #[error("run {}: {source}", .program.display())]
  Spawn {
    /// The program given to [`Command::new`].
    program: PathBuf,
    /// The cause reported by the operating system.
    source: io::Error,
  },
  /// The program exited with a nonzero code.
  #[error("run {}: exit status {code}", .program.display())]
  Exit {
    /// The program given to [`Command::new`].
    program: PathBuf,
    /// The exit code.
    code: i32,
  },
  /// The program was killed by a signal.
  #[error("run {}: signal {}", .program.display(), signal_name(*.signal))]
  Signal {
    /// The program given to [`Command::new`].
    program: PathBuf,
    /// The signal number.
    signal: i32,
  },
  /// Reading [`Stdin::Reader`] (see there when it counts), writing [`Output::Writer`] or
  /// waiting for the program failed. It wins over the exit status, which is often only
  /// its consequence, such as death by `SIGPIPE`.
  #[error("run {}: {source}", .program.display())]
  Io {
    /// The program given to [`Command::new`].
    program: PathBuf,
    /// The failure of the reader, the writer or the wait.
    source: io::Error,
  },
  /// The standard output captured by [`Command::output`] is not UTF-8.
  #[error("run {}: stdout is not valid UTF-8", .program.display())]
  Utf8 {
    /// The program given to [`Command::new`].
    program: PathBuf,
    /// The conversion failure; [`FromUtf8Error::into_bytes`] gives the output back.
    source: FromUtf8Error,
  },
  /// The token was canceled.
  #[error("canceled")]
  Canceled,
}

/// Name of a signal for error messages, or its number if it has no common name.
fn signal_name(signal: i32) -> String {
  SIGNALS
    .iter()
    .find(|(number, _)| *number == signal)
    .map_or_else(|| signal.to_string(), |(_, name)| (*name).to_string())
}

/// Source of the standard input of a program.
#[derive(Default)]
#[non_exhaustive]
pub enum Stdin {
  /// Empty input, as from `/dev/null`; the default, as in Go.
  #[default]
  Null,
  /// The standard input of the current process; the program gets the descriptor itself.
  Inherit,
  /// Everything read from the reader. It is read on its own thread; the command does not
  /// wait for a blocked read once the program has exited and closed its output or the
  /// token is canceled, so the thread may outlive the command until that read returns.
  ///
  /// A failure or a panic of the reader is [`Error::Io`], unless the command has already
  /// seen that the program takes no more input: a write into its closed standard input
  /// failed, or the program exited and closed its output. Such unread input is dropped
  /// together with any failure to read it.
  Reader(Box<dyn Read + Send>),
}

impl Stdin {
  /// Wraps a reader into [`Stdin::Reader`].
  #[must_use]
  pub fn reader(reader: impl Read + Send + 'static) -> Self {
    Self::Reader(Box::new(reader))
  }
}

/// An external program to run.
///
/// The program is required; other settings are optional, and setting one again replaces
/// it. [`Command::env`] and [`Command::envs`] replace only the variables with the same
/// keys. Streams default to [`Stdin::Null`] and [`Output::Inherit`], as in Go.
///
/// Writers of [`Output::Writer`] are called on the runtime thread, so one that blocks for
/// long also delays cancellation. Output is read until every process holding the pipe
/// closes it, including children of the program.
#[must_use = "a command does nothing until it is run"]
pub struct Command {
  program: PathBuf,
  args: Vec<OsString>,
  dir: Option<PathBuf>,
  env: Vec<(OsString, OsString)>,
  stdin: Stdin,
  stdout: Output,
  stderr: Output,
}

impl Command {
  /// Creates a command for `program`: a path or a name looked up in `PATH`. When
  /// [`Command::env`] sets `PATH`, that value is searched instead of the one of the
  /// current process.
  ///
  /// Only absolute elements of `PATH` start a program. Each regular file of that name is
  /// started in order, and one the kernel refuses with a permission, missing file or
  /// not-a-directory error (a `noexec` mount, an ACL, a missing script interpreter) is
  /// skipped. If none runs, the result is [`Error::Spawn`]: a name found just through a
  /// relative element fails like `exec.ErrDot` in Go, else the first permission error,
  /// else not found. A file in an unknown format (`ENOEXEC`) is not run through
  /// `/bin/sh` as `execvp` does: it is an [`Error::Spawn`], as in Go. The program gets
  /// the given name as `argv[0]`.
  pub fn new(program: impl Into<PathBuf>) -> Self {
    Self {
      program: program.into(),
      args: Vec::new(),
      dir: None,
      env: Vec::new(),
      stdin: Stdin::Null,
      stdout: Output::Inherit,
      stderr: Output::Inherit,
    }
  }

  /// Sets the arguments.
  pub fn args<I, S>(mut self, args: I) -> Self
  where
    I: IntoIterator<Item = S>,
    S: Into<OsString>,
  {
    self.args = args.into_iter().map(Into::into).collect();
    self
  }

  /// Sets the working directory; by default it is the one of the current process.
  pub fn current_dir(mut self, dir: impl Into<PathBuf>) -> Self {
    self.dir = Some(dir.into());
    self
  }

  /// Sets a variable on top of the environment of the current process.
  pub fn env(mut self, key: impl Into<OsString>, value: impl Into<OsString>) -> Self {
    self.env.push((key.into(), value.into()));
    self
  }

  /// Sets several variables, like [`Command::env`] for each pair in order.
  pub fn envs<I, K, V>(mut self, vars: I) -> Self
  where
    I: IntoIterator<Item = (K, V)>,
    K: Into<OsString>,
    V: Into<OsString>,
  {
    self.env.extend(vars.into_iter().map(|(key, value)| (key.into(), value.into())));
    self
  }

  /// Sets the standard input.
  pub fn stdin(mut self, stdin: Stdin) -> Self {
    self.stdin = stdin;
    self
  }

  /// Sets where the standard output goes.
  pub fn stdout(mut self, stdout: Output) -> Self {
    self.stdout = stdout;
    self
  }

  /// Sets where the standard error goes.
  pub fn stderr(mut self, stderr: Output) -> Self {
    self.stderr = stderr;
    self
  }

  /// Runs the program and waits for it and for the end of its output.
  ///
  /// # Errors
  ///
  /// [`Error::Spawn`] if the program does not start, [`Error::Io`] if the stdin reader
  /// fails as [`Stdin::Reader`] describes or an output writer fails, [`Error::Exit`] or
  /// [`Error::Signal`] if the program fails and [`Error::Canceled`] if the token is
  /// canceled first.
  pub async fn run(self, token: &CancellationToken) -> Result<()> {
    self.execute(token, false, &spawn_thread).await.map(drop)
  }

  /// Runs the program like [`Command::run`] and returns its standard output; the output
  /// set by [`Command::stdout`] is ignored.
  ///
  /// # Errors
  ///
  /// The errors of [`Command::run`] and [`Error::Utf8`] if the output is not UTF-8.
  pub async fn output(self, token: &CancellationToken) -> Result<String> {
    let program = self.program.clone();
    let stdout = self.execute(token, true, &spawn_thread).await?;
    String::from_utf8(stdout).map_err(|source| Error::Utf8 { program, source })
  }

  /// Runs the program; `capture` collects its standard output instead of sending it to
  /// [`Command::stdout`]; `spawner` starts the thread of the stdin reader.
  async fn execute(
    self,
    token: &CancellationToken,
    capture: bool,
    spawner: Spawner<'_>,
  ) -> Result<Vec<u8>> {
    if token.is_cancelled() {
      return Err(Error::Canceled);
    }
    let Self { program, args, dir, env, stdin, stdout, stderr } = self;
    let spawn_error = |source| Error::Spawn { program: program.clone(), source };
    // A missing directory must not look like a missing program.
    if let Some(dir) = &dir {
      check_dir(dir).map_err(spawn_error)?;
    }
    let lookup = resolve(&program, &env, dir.as_deref());
    let (stdin_link, reader) = match stdin {
      Stdin::Null => (Link::Null, None),
      Stdin::Inherit => (Link::Inherit, None),
      Stdin::Reader(reader) => (Link::Piped, Some(reader)),
    };
    let (stdout_link, stdout_target) = if capture {
      (Link::Piped, Some(Target::Capture(Vec::new())))
    } else {
      route(stdout)
    };
    let (stderr_link, stderr_target) = route(stderr);
    let start = |path: &Path| {
      let mut command = tokio::process::Command::new(path);
      command
        .arg0(&program)
        .args(&args)
        .envs(env.iter().map(|(key, value)| (key, value)))
        .stdin(stdin_link.stdio())
        .stdout(stdout_link.stdio())
        .stderr(stderr_link.stdio())
        .kill_on_drop(true);
      if let Some(dir) = &dir {
        command.current_dir(dir);
      }
      command.spawn()
    };
    let mut child = spawn_first(&lookup, start).map_err(spawn_error)?;
    let feeding = feed(child.stdin.take(), reader, spawner)
      .map_err(|source| Error::Io { program: program.clone(), source })?;
    let stdout_copy = copy(child.stdout.take(), stdout_target);
    let stderr_copy = copy(child.stderr.take(), stderr_target);
    let finished = {
      let work = async {
        let program_done = async { tokio::join!(stdout_copy, stderr_copy, child.wait()) };
        tokio::pin!(feeding, program_done);
        let mut fed = None;
        loop {
          tokio::select! {
            biased;
            result = &mut feeding, if fed.is_none() => fed = Some(result),
            (stdout, stderr, status) = &mut program_done => {
              // A reader still blocked after the program is gone has nobody to feed.
              break (fed.unwrap_or(Ok(())), stdout, stderr, status);
            }
          }
        }
      };
      tokio::select! {
        biased;
        finished = work => Some(finished),
        () = token.cancelled() => None,
      }
    };
    let Some((fed, stdout, stderr, status)) = finished else {
      // The program is gone either way: killed now, already reaped or reaped elsewhere.
      let _ = child.kill().await;
      return Err(Error::Canceled);
    };
    let (stdout, status) = fed
      .and(stderr)
      .and(stdout)
      .and_then(|stdout| status.map(|status| (stdout, status)))
      .map_err(|source| Error::Io { program: program.clone(), source })?;
    check(program, status)?;
    Ok(stdout)
  }
}

/// Checks that the working directory of a command exists and is a directory.
fn check_dir(dir: &Path) -> io::Result<()> {
  if fs::metadata(dir)?.is_dir() {
    Ok(())
  } else {
    Err(io::ErrorKind::NotADirectory.into())
  }
}

/// Files that may start a program, in the order to try them.
struct Lookup {
  /// Regular files to start one after another.
  candidates: Vec<PathBuf>,
  /// Whether a refusal moves on to the next candidate; a path is listed and started
  /// only once.
  search: bool,
  /// Whether an executable file was found only through a relative `PATH` element.
  relative: bool,
}

/// Finds the files to start for `program`; a name without `/` is looked up in `PATH`.
fn resolve(program: &Path, env: &[(OsString, OsString)], dir: Option<&Path>) -> Lookup {
  if program.as_os_str().as_bytes().contains(&b'/') {
    return Lookup {
      candidates: vec![program.to_path_buf()],
      search: false,
      relative: false,
    };
  }
  let from_command = env.iter().rev().find(|(key, _)| key == "PATH");
  let from_process = env::var_os("PATH");
  let path = from_command.map(|(_, value)| value).or(from_process.as_ref());
  find_program(program, path.map(OsString::as_os_str), dir)
}

/// Lists the regular files named `program` in the absolute elements of `path`, in order,
/// each path once. One file behind different paths, such as a symbolic link or a bind
/// mount, is tried by every path: mount flags like `noexec` belong to the path, as with
/// `execvp`.
///
/// A candidate whose directory the process may not search is listed too: the kernel
/// refuses it with a permission error, which the search then records in its place.
///
/// An executable file found only through a relative element is not a candidate, because
/// the current directory may be someone else's checkout; it makes the lookup fail with
/// an error instead. Whether a candidate runs is for the kernel to tell.
fn find_program(program: &Path, path: Option<&OsStr>, dir: Option<&Path>) -> Lookup {
  let user = Identity::current();
  let mut lookup = Lookup { candidates: Vec::new(), search: true, relative: false };
  for entry in path.into_iter().flat_map(env::split_paths) {
    if entry.is_absolute() {
      let candidate = entry.join(program);
      let found = match fs::metadata(&candidate) {
        Ok(metadata) => metadata.is_file(),
        Err(error) => error.kind() == io::ErrorKind::PermissionDenied,
      };
      if found && !lookup.candidates.contains(&candidate) {
        lookup.candidates.push(candidate);
      }
    } else {
      let base = dir.unwrap_or(Path::new(""));
      lookup.relative =
        lookup.relative || user.can_execute(&base.join(entry).join(program));
    }
  }
  lookup
}

/// Starts the first candidate that the kernel accepts, as `execvp` does, except that an
/// unknown executable format (`ENOEXEC`) is an error and not a shell script.
///
/// Permission, missing file and not-a-directory failures mean this candidate cannot be
/// run, so the next one is tried; any other failure ends the search. When nobody starts,
/// a relative find is the error, else the first permission failure, else not found.
fn spawn_first(
  lookup: &Lookup,
  start: impl Fn(&Path) -> io::Result<Child>,
) -> io::Result<Child> {
  let mut denied = None;
  for candidate in &lookup.candidates {
    let error = match start(candidate) {
      Ok(child) => return Ok(child),
      Err(error) if lookup.search => error,
      Err(error) => return Err(error),
    };
    match error.kind() {
      io::ErrorKind::PermissionDenied => {
        denied.get_or_insert(error);
      }
      io::ErrorKind::NotFound | io::ErrorKind::NotADirectory => {}
      _ => return Err(error),
    }
  }
  Err(if lookup.relative {
    io::Error::other("executable found relative to the current directory is not run")
  } else {
    denied.unwrap_or_else(|| io::ErrorKind::NotFound.into())
  })
}

/// Effective user and groups of the current process, which decide what it may execute.
struct Identity {
  uid: u32,
  gids: Vec<u32>,
}

impl Identity {
  /// Reads the identity of the process; a failure to list the extra groups leaves them
  /// out, so the check can only be stricter.
  fn current() -> Self {
    let groups = getgroups().unwrap_or_default();
    let gids = groups.into_iter().chain([getegid()]).map(Gid::as_raw);
    Self { uid: geteuid().as_raw(), gids: gids.collect() }
  }

  /// Whether the path is a regular file that the process may execute by its mode bits,
  /// as `access(X_OK)` with the effective ids tells. It only detects a relative find,
  /// which is never started, so ACLs and mounts do not matter here.
  fn can_execute(&self, path: &Path) -> bool {
    fs::metadata(path).is_ok_and(|metadata| {
      metadata.is_file()
        && self.may_execute(metadata.mode(), metadata.uid(), metadata.gid())
    })
  }

  /// Applies the permission bits of the owner, else of the group, else of the others;
  /// root needs any execute bit.
  fn may_execute(&self, mode: u32, owner: u32, group: u32) -> bool {
    let bits = if self.uid == 0 {
      mode & 0o111
    } else if owner == self.uid {
      mode & 0o100
    } else if self.gids.contains(&group) {
      mode & 0o010
    } else {
      mode & 0o001
    };
    bits != 0
  }
}

/// Where the bytes of a piped output stream go.
enum Target {
  /// The writer of [`Output::Writer`].
  Writer(Box<dyn Write + Send>),
  /// Memory, for [`Command::output`].
  Capture(Vec<u8>),
}

impl Target {
  /// Writes a chunk of the stream.
  fn write(&mut self, bytes: &[u8]) -> io::Result<()> {
    match self {
      Self::Writer(writer) => writer.write_all(bytes),
      Self::Capture(captured) => {
        captured.extend_from_slice(bytes);
        Ok(())
      }
    }
  }

  /// Flushes the writer; nothing to do for memory.
  fn flush(&mut self) -> io::Result<()> {
    match self {
      Self::Writer(writer) => writer.flush(),
      Self::Capture(_) => Ok(()),
    }
  }

  /// Returns the captured bytes, which are empty for a writer.
  fn into_captured(self) -> Vec<u8> {
    match self {
      Self::Writer(_) => Vec::new(),
      Self::Capture(captured) => captured,
    }
  }
}

/// How a standard stream is connected to the program; each start attempt builds its own
/// [`Stdio`] from it, because a `Stdio` is used up by one spawn.
#[derive(Clone, Copy)]
enum Link {
  Inherit,
  Null,
  Piped,
}

impl Link {
  fn stdio(self) -> Stdio {
    match self {
      Self::Inherit => Stdio::inherit(),
      Self::Null => Stdio::null(),
      Self::Piped => Stdio::piped(),
    }
  }
}

/// Splits an [`Output`] into the link of the program and the target of its pipe.
fn route(output: Output) -> (Link, Option<Target>) {
  match output {
    Output::Inherit => (Link::Inherit, None),
    Output::Null => (Link::Null, None),
    Output::Writer(writer) => (Link::Piped, Some(Target::Writer(writer))),
  }
}

/// Copies a piped output stream of the program into its target until EOF.
async fn copy(
  pipe: Option<impl AsyncRead + Unpin>,
  target: Option<Target>,
) -> io::Result<Vec<u8>> {
  let (Some(mut pipe), Some(mut target)) = (pipe, target) else {
    return Ok(Vec::new());
  };
  let mut buf = vec![0; CHUNK];
  loop {
    let read = pipe.read(&mut buf).await;
    let read = read.and_then(|read| target.write(&buf[..read]).map(|()| read))?;
    if read == 0 {
      // A buffering writer reports its failure only here; its drop would hide it.
      target.flush()?;
      return Ok(target.into_captured());
    }
  }
}

/// Starts a thread for the reader of [`Stdin::Reader`] and feeds its bytes into the
/// stdin pipe of the program.
///
/// The thread is started at once, so that a failure to start it ends the command while
/// the program has not got any input yet.
fn feed(
  pipe: Option<ChildStdin>,
  reader: Option<Box<dyn Read + Send>>,
  spawner: Spawner<'_>,
) -> io::Result<impl Future<Output = io::Result<()>>> {
  let source = if let (Some(pipe), Some(mut reader)) = (pipe, reader) {
    let (sender, receiver) = mpsc::channel(1);
    // The reader may block, so it must not hold the runtime thread.
    spawner(Box::new(move || pump(&mut *reader, &sender)))?;
    Some((pipe, receiver))
  } else {
    None
  };
  Ok(async move {
    let Some((mut pipe, mut receiver)) = source else {
      return Ok(());
    };
    loop {
      let Some(chunk) = receiver.recv().await else {
        return Err(io::Error::other("the stdin reader panicked"));
      };
      let chunk = chunk?;
      if chunk.is_empty() {
        return Ok(());
      }
      // Writing into the pipe fails only once the program has closed its end, and Go
      // `os/exec` does not treat unread input as a failure either.
      if pipe.write_all(&chunk).await.is_err() {
        return Ok(());
      }
    }
  })
}

/// Runs `job` on a new thread.
fn spawn_thread(job: Box<dyn FnOnce() + Send>) -> io::Result<()> {
  thread::Builder::new().spawn(job).map(drop)
}

/// Reads chunks for [`feed`] until EOF, a failure or a receiver that is gone.
fn pump(reader: &mut dyn Read, sender: &mpsc::Sender<io::Result<Vec<u8>>>) {
  let mut buf = vec![0; CHUNK];
  loop {
    let chunk = match reader.read(&mut buf) {
      Ok(read) => Ok(buf[..read].to_vec()),
      Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
      Err(error) => Err(error),
    };
    // The empty chunk of EOF is sent too, so that a panic is not taken for the end.
    let last = !matches!(&chunk, Ok(bytes) if !bytes.is_empty());
    if sender.blocking_send(chunk).is_err() || last {
      return;
    }
  }
}

/// Turns the exit status of the program into a result.
fn check(program: PathBuf, status: ExitStatus) -> Result<()> {
  match status.code() {
    Some(0) => Ok(()),
    Some(code) => Err(Error::Exit { program, code }),
    None => {
      let signal =
        status.signal().expect("a program without an exit code was killed by a signal");
      Err(Error::Signal { program, signal })
    }
  }
}

/// Writer shared by the commands of one [`SharedOutput`].
type SharedWriter = Arc<Mutex<Box<dyn Write + Send>>>;

/// One [`Output`] for several commands in a row and for lines written around them.
///
/// [`SharedOutput::output`] gives an [`Output`] to each command, and all of them lead to
/// the same place. Writing into the shared output itself goes there too, so lines of the
/// caller and of the commands keep their order.
///
/// A write to the standard output first flushes what the standard library buffered for
/// the caller, then goes straight into the descriptor without a buffer. It returns what
/// that single system call returned: the bytes it reports are already written, and an
/// error, including `WouldBlock` of a full nonblocking pipe, means none were accepted.
/// The exception is a closed descriptor (`EBADF`): the bytes are discarded and counted
/// as written, as `io::stdout()` does.
pub struct SharedOutput(Shared);

/// Destination behind a [`SharedOutput`].
enum Shared {
  /// The standard output of the current process.
  Stdout,
  /// The standard error of the current process.
  Stderr,
  /// Nowhere.
  Null,
  /// The writer of [`Output::Writer`].
  Writer(SharedWriter),
}

impl SharedOutput {
  /// Shares an output for standard output streams; [`Output::Inherit`] means the standard
  /// output of the current process.
  #[must_use]
  pub fn stdout(output: Output) -> Self {
    Self::new(output, Shared::Stdout)
  }

  /// Shares an output for standard error streams; [`Output::Inherit`] means the standard
  /// error of the current process.
  #[must_use]
  pub fn stderr(output: Output) -> Self {
    Self::new(output, Shared::Stderr)
  }

  /// Shares `output`, where [`Output::Inherit`] stands for `inherit`.
  fn new(output: Output, inherit: Shared) -> Self {
    Self(match output {
      Output::Inherit => inherit,
      Output::Null => Shared::Null,
      Output::Writer(writer) => Shared::Writer(Arc::new(Mutex::new(writer))),
    })
  }

  /// Returns an [`Output`] for one more command.
  ///
  /// [`Output::Inherit`] means the stream that receives it, so outputs of
  /// [`SharedOutput::stdout`] go only to [`Command::stdout`] and outputs of
  /// [`SharedOutput::stderr`] only to [`Command::stderr`].
  #[must_use]
  pub fn output(&self) -> Output {
    match &self.0 {
      Shared::Stdout | Shared::Stderr => Output::Inherit,
      Shared::Null => Output::Null,
      Shared::Writer(writer) => Output::writer(CommandWriter(Arc::clone(writer))),
    }
  }
}

impl Write for SharedOutput {
  fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
    match &mut self.0 {
      Shared::Stdout => {
        let handle = io::stdout();
        let descriptor = handle.as_fd();
        let mut buffer = handle.lock();
        write_unbuffered(
          &mut buffer,
          |bytes| rustix::io::write(descriptor, bytes).map_err(io::Error::from),
          buf,
        )
      }
      Shared::Stderr => io::stderr().write(buf),
      Shared::Null => Ok(buf.len()),
      Shared::Writer(writer) => lock(writer).write(buf),
    }
  }

  fn flush(&mut self) -> io::Result<()> {
    match &mut self.0 {
      Shared::Stdout => io::stdout().flush(),
      Shared::Stderr => io::stderr().flush(),
      Shared::Null => Ok(()),
      Shared::Writer(writer) => lock(writer).flush(),
    }
  }
}

/// Flushes `buffer`, then writes `buf` with one call of `write` that bypasses it.
///
/// A line-based buffer of the standard library would keep a partial line behind the
/// output of a command, and a failed flush of it later cannot be told to the caller as
/// a failure of bytes it was already told were accepted. So the bytes skip the buffer,
/// and the result of `write` is the result of the write: no byte is both accepted and
/// failed, and a flush failure accepts nothing. A closed descriptor (`EBADF`) accepts
/// everything, as the standard library treats it for `io::stdout()`.
fn write_unbuffered(
  buffer: &mut impl Write,
  write: impl FnOnce(&[u8]) -> io::Result<usize>,
  buf: &[u8],
) -> io::Result<usize> {
  buffer.flush()?;
  accept_closed(write(buf), buf.len())
}

/// Turns the `EBADF` of a closed descriptor into success for all `len` bytes. It is not
/// generic, so that the one copy is covered whatever `write_unbuffered` is used with.
fn accept_closed(result: io::Result<usize>, len: usize) -> io::Result<usize> {
  match result {
    Err(error) if error.raw_os_error() == Some(Errno::BADF.raw_os_error()) => Ok(len),
    result => result,
  }
}

/// Writer that [`SharedOutput::output`] gives to one command.
struct CommandWriter(SharedWriter);

impl Write for CommandWriter {
  fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
    lock(&self.0).write(buf)
  }

  fn flush(&mut self) -> io::Result<()> {
    lock(&self.0).flush()
  }
}

/// Locks a shared writer; a panic during an earlier write does not make it unusable.
fn lock(writer: &Mutex<Box<dyn Write + Send>>) -> MutexGuard<'_, Box<dyn Write + Send>> {
  writer.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
pub(crate) mod tests;
