//! Applying patch files with the external `patch` program.
//!
//! [`Patches`] applies the regular files ending in `.diff` or `.patch` of a list of
//! directories: the directories in the given order, the files of each in byte order of
//! their names, every file with `patch --batch --forward`. Symbolic links, directories,
//! other files and files named just `.diff` or `.patch` are skipped. A missing directory
//! and a patch that does not apply, an already applied one included, are errors; an
//! empty directory is not.
//!
//! Every error after the start carries the patches applied before it. Nothing is rolled
//! back: a failed patch may leave its target partly changed, with the `.orig` and
//! `.rej` files of `patch`. The program must be installed by the caller, for example
//! through [`crate::packages`].

// cspell:ignore orig

use std::ffi::{OsStr, OsString};
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use tokio_util::sync::CancellationToken;

use crate::Output;
use crate::SharedOutput;
use crate::exec::{self, Command};

/// Function that makes a path absolute without resolving symbolic links.
type Absolute = fn(&Path) -> io::Result<PathBuf>;

/// Errors of [`Patches::run`].
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
  /// The token was canceled.
  #[error("canceled")]
  Canceled {
    /// Patches applied before the cancellation.
    applied: Vec<PathBuf>,
  },
  /// A setting is unusable; nothing was applied.
  #[error("invalid patch settings: {0}")]
  Invalid(String),
  /// A directory of patches could not be read.
  #[error("read patch directory {}: {source}", .dir.display())]
  ReadDir {
    /// The directory.
    dir: PathBuf,
    /// Patches applied before the failure.
    applied: Vec<PathBuf>,
    /// The cause reported by the operating system.
    source: io::Error,
  },
  /// The path of a patch could not be made absolute.
  #[error("resolve patch path {}: {source}", .path.display())]
  Resolve {
    /// The path of the patch.
    path: PathBuf,
    /// Patches applied before the failure.
    applied: Vec<PathBuf>,
    /// The cause reported by the operating system.
    source: io::Error,
  },
  /// The line about the next patch could not be written to the standard output.
  #[error("log patch: {source}")]
  Log {
    /// Patches applied before the failure.
    applied: Vec<PathBuf>,
    /// The failure of the writer.
    source: io::Error,
  },
  /// `patch` did not start or failed.
  #[error("apply {}: {source}", .file.display())]
  Apply {
    /// The absolute path of the patch.
    file: PathBuf,
    /// Patches applied before the failure.
    applied: Vec<PathBuf>,
    /// The failure of the program.
    source: exec::Error,
  },
}

/// Result of [`Patches::run`].
pub type Result<T> = std::result::Result<T, Error>;

/// Builder of applying the patches of a list of directories to a target directory;
/// [`Patches::run`] applies them.
pub struct Patches {
  target: PathBuf,
  dirs: Vec<PathBuf>,
  strip: u32,
  program: PathBuf,
  stdout: Output,
  stderr: Output,
  pub(crate) absolute: Absolute,
}

impl Patches {
  /// Starts a builder of applying the patches of `dirs` to the directory `target`.
  #[must_use]
  pub fn new<I, P>(target: impl Into<PathBuf>, dirs: I) -> Self
  where
    I: IntoIterator<Item = P>,
    P: Into<PathBuf>,
  {
    Self {
      target: target.into(),
      dirs: dirs.into_iter().map(Into::into).collect(),
      strip: 1,
      program: PathBuf::from("patch"),
      stdout: Output::Inherit,
      stderr: Output::Inherit,
      absolute,
    }
  }

  /// Sets how many leading path components `patch -p` strips from the file names in
  /// the patches, 1 by default.
  #[must_use]
  pub fn strip(mut self, strip: u32) -> Self {
    self.strip = strip;
    self
  }

  /// Sets the program: a path or a name looked up in `PATH`, `patch` by default.
  #[must_use]
  pub fn program(mut self, program: impl Into<PathBuf>) -> Self {
    self.program = program.into();
    self
  }

  /// Sets the standard output for the line `applying <patch>` before each patch and
  /// for the program, inherited by default.
  #[must_use]
  pub fn stdout(mut self, stdout: Output) -> Self {
    self.stdout = stdout;
    self
  }

  /// Sets the standard error of the program, inherited by default.
  #[must_use]
  pub fn stderr(mut self, stderr: Output) -> Self {
    self.stderr = stderr;
    self
  }

  /// Applies the patches, writing `applying <patch>` before each, and returns their
  /// absolute paths in the order of application. The command of each patch:
  ///
  /// ```text
  /// patch -d <target> -p<strip> --batch --forward -i <patch>
  /// ```
  ///
  /// # Errors
  ///
  /// [`Error::Canceled`] when the token is canceled, checked before the first
  /// directory too; [`Error::Invalid`] for an empty target, an empty list of
  /// directories or an empty directory path; [`Error::ReadDir`], [`Error::Resolve`],
  /// [`Error::Log`] and [`Error::Apply`] for the failures they describe. Every error but
  /// [`Error::Invalid`] carries the patches applied before it.
  pub async fn run(self, token: &CancellationToken) -> Result<Vec<PathBuf>> {
    if token.is_cancelled() {
      return Err(Error::Canceled { applied: Vec::new() });
    }
    self.check()?;
    let mut stdout = SharedOutput::stdout(self.stdout);
    let stderr = SharedOutput::stderr(self.stderr);
    let mut strip = OsString::from("-p");
    strip.push(self.strip.to_string());
    let mut applied = Vec::new();
    for dir in &self.dirs {
      let files = match patch_files(dir) {
        Ok(files) => files,
        Err(source) => return Err(Error::ReadDir { dir: dir.clone(), applied, source }),
      };
      for path in files {
        let file = match (self.absolute)(&path) {
          Ok(file) => file,
          Err(source) => return Err(Error::Resolve { path, applied, source }),
        };
        if let Err(source) = writeln!(stdout, "applying {}", file.display()) {
          return Err(Error::Log { applied, source });
        }
        let args: [&OsStr; 7] = [
          OsStr::new("-d"),
          self.target.as_os_str(),
          &strip,
          OsStr::new("--batch"),
          OsStr::new("--forward"),
          OsStr::new("-i"),
          file.as_os_str(),
        ];
        let command = Command::new(&self.program).args(args);
        match command.stdout(stdout.output()).stderr(stderr.output()).run(token).await {
          Ok(()) => applied.push(file),
          Err(exec::Error::Canceled) => return Err(Error::Canceled { applied }),
          Err(source) => return Err(Error::Apply { file, applied, source }),
        }
      }
    }
    Ok(applied)
  }

  /// Rejects settings that `patch` would misread.
  fn check(&self) -> Result<()> {
    if self.target.as_os_str().is_empty() {
      return Err(Error::Invalid(String::from("target directory is empty")));
    }
    if self.dirs.is_empty() {
      return Err(Error::Invalid(String::from("no patch directories")));
    }
    if self.dirs.iter().any(|dir| dir.as_os_str().is_empty()) {
      return Err(Error::Invalid(String::from("a patch directory path is empty")));
    }
    Ok(())
  }
}

/// Makes `path` absolute without touching the file system beyond the current directory.
fn absolute(path: &Path) -> io::Result<PathBuf> {
  std::path::absolute(path)
}

/// Returns the regular `.diff` and `.patch` files of `dir` in byte order of their names.
fn patch_files(dir: &Path) -> io::Result<Vec<PathBuf>> {
  let entries = fs::read_dir(dir).and_then(|entries| {
    entries
      .map(|entry| {
        entry.and_then(|entry| entry.file_type().map(|kind| (entry.path(), kind)))
      })
      .collect::<io::Result<Vec<_>>>()
  })?;
  let mut files: Vec<PathBuf> = entries
    .into_iter()
    .filter(|(path, kind)| kind.is_file() && is_patch(path))
    .map(|(path, _)| path)
    .collect();
  files.sort();
  Ok(files)
}

/// Whether the name of `path` ends in `.diff` or `.patch` after a stem.
fn is_patch(path: &Path) -> bool {
  matches!(path.extension().and_then(OsStr::to_str), Some("diff" | "patch"))
}

#[cfg(test)]
mod tests;
