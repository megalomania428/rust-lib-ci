//! CI/CD helpers for GitHub workflows, ported from go-lib-ci. The crate targets Linux
//! only.
//!
//! It installs apt packages under a lock shared between processes and downloads URLs and
//! GitHub release assets, public or private, with retries, a SHA-256 check, a progress
//! bar and a watchdog of slow transfers.
//!
//! It also publishes GitHub releases, sends Telegram posts, reads Vault secrets, runs
//! programs, Git, `patch` and archivers, and prepares `molecule` tests of Ansible roles.
//!
//! # Conventions
//!
//! Every operation is a builder named by a noun in its module, such as
//! [`exec::Command`] or [`fetch::Download`]. Required parameters go to `new`, optional
//! ones are chained, and calling a setter again overwrites the value, except for methods
//! that add an item, such as [`molecule::CloneRoleRefs::role_ref`] and
//! [`exec::Command::env`].
//!
//! The async method that starts the work takes a `CancellationToken` first: `run`
//! performs an action, `output` also captures the output, `send` sends a message.
//! Clients such as [`ghted::Client`] name their methods after the operation.
//!
//! Each module has its own `Error` and `Result`, except [`progress`], whose bars ignore
//! write errors. Output streams are [`Output`]; [`SharedOutput`] gives one of them to
//! several runs in a row.
//!
//! ```no_run
//! use ci::{Output, exec};
//! use tokio_util::sync::CancellationToken;
//!
//! # async fn example() -> exec::Result<()> {
//! let token = CancellationToken::new();
//! let fetch = exec::Command::new("git").args(["fetch", "--tags"]).stdout(Output::Null);
//! fetch.run(&token).await?;
//! let head = exec::Command::new("git").args(["rev-parse", "HEAD"]);
//! let head = head.output(&token).await?;
//! println!("{head}");
//! # Ok(())
//! # }
//! ```
//!
//! Capturing into a writer:
//!
//! ```
//! let output = ci::Output::writer(Vec::new());
//! assert!(matches!(output, ci::Output::Writer(_)));
//! ```
//!
//! # Progress bar
//!
//! [`progress::Progress`] builds a bar for any transfer; the elements of its line are any
//! subset of [`progress::Element`], an empty one included. [`progress::Progress::start`]
//! spawns a Tokio task, so it needs an active Tokio runtime unless the bar draws
//! nothing:
//!
//! ```no_run
//! use ci::progress::{Element, Progress};
//! use tokio_util::sync::CancellationToken;
//!
//! # async fn upload<W>(token: CancellationToken, size: u64, mut dst: W)
//! # -> std::io::Result<()>
//! # where
//! #   W: tokio::io::AsyncWrite + Unpin,
//! # {
//! let file = tokio::fs::File::open("package.deb").await?;
//! let bar = Progress::new()
//!   .total(size)
//!   .elements(&[Element::Elapsed, Element::Percent, Element::Eta])
//!   .start(&token);
//! let mut body = bar.wrap_reader(file);
//! let result = tokio::io::copy(&mut body, &mut dst).await;
//! bar.finish(result.as_ref().err().map(|e| e as &dyn std::error::Error));
//! result.map(drop)
//! # }
//! ```
//!
//! A canceled token stops the frames without a panic, every method of the bar stays safe
//! to call, and [`progress::Bar::finish`] does not wait for the frames task.

// cspell:ignore rustix BADF archivers doctests

use std::io::{self, Write};
use std::os::fd::AsFd;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use rustix::io::Errno;

pub mod archive;
pub mod env;
pub mod exec;
pub mod fetch;
pub mod ghted;
pub mod git;
pub mod molecule;
pub mod net;
pub mod packages;
pub mod patch;
pub mod progress;
pub mod retry;
pub mod telegram;
pub mod vault;

/// Destination of the standard output or standard error of an operation.
#[derive(Default)]
#[non_exhaustive]
pub enum Output {
  /// The stream of the current process; a child process gets the descriptor itself,
  /// and only this variant of stderr is checked for a terminal.
  #[default]
  Inherit,
  /// Everything written is discarded.
  Null,
  /// Everything is written into the writer; a progress bar renders in CI mode here
  /// unless `ci_mode(false)` asks for a terminal.
  Writer(Box<dyn Write + Send>),
}

impl Output {
  /// Wraps a writer into [`Output::Writer`].
  #[must_use]
  pub fn writer(writer: impl Write + Send + 'static) -> Self {
    Self::Writer(Box::new(writer))
  }
}

/// Writer shared by the runs of one [`SharedOutput`].
type SharedWriter = Arc<Mutex<Box<dyn Write + Send>>>;

/// One [`Output`] for several runs in a row and for lines written around them.
///
/// [`SharedOutput::output`] gives an [`Output`] to each run, and all of them lead to the
/// same place. Writing into the shared output itself goes there too, so lines of the
/// caller and of the runs keep their order.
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

  /// Returns an [`Output`] for one more run.
  ///
  /// [`Output::Inherit`] means the stream that receives it, so outputs of
  /// [`SharedOutput::stdout`] go only to standard output streams, such as
  /// [`exec::Command::stdout`], and outputs of [`SharedOutput::stderr`] only to standard
  /// error streams.
  #[must_use]
  pub fn output(&self) -> Output {
    match &self.0 {
      Shared::Stdout | Shared::Stderr => Output::Inherit,
      Shared::Null => Output::Null,
      Shared::Writer(writer) => Output::writer(RunWriter(Arc::clone(writer))),
    }
  }

  /// Writes `line` as a log line next to progress bars; a shared writer stays locked for
  /// the whole line, so lines of concurrent runs do not interleave. Without a
  /// [`Output::Writer`], even for [`SharedOutput::stdout`], the line goes to standard
  /// error of the process as a progress log line, or nowhere for [`Output::Null`].
  pub(crate) fn log_line(&self, line: &str) {
    match &self.0 {
      Shared::Writer(writer) => {
        let _ = lock(writer).write_all(line.as_bytes());
      }
      _ => crate::progress::log_line(&mut self.output(), line),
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

/// Writer that [`SharedOutput::output`] gives to one run.
struct RunWriter(SharedWriter);

impl Write for RunWriter {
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

/// The examples of `README.md`, compiled by `cargo test`.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;

#[cfg(test)]
mod tests;
