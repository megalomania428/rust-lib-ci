//! Packing a file or a directory into an archive with the external `tar`, `xz` and `7z`
//! programs.
//!
//! [`TarXz`] writes a `.tar.xz` through `tar` and `xz -T0 -9e`, [`SevenZip`] writes a
//! `.7z` with LZMA2 at the highest level. Both store the source under its base name, not
//! its full path. The programs must be installed by the caller, for example through
//! [`crate::packages`].
//!
//! Both paths are made absolute with their `..` components dropped lexically, as in Go;
//! the path of the program is made absolute only, as `..` after a symbolic link is not
//! the parent of the link.
//! Nothing changes on disk until the checks pass: the source exists and has a base name,
//! the output has a file name and is not a directory, and neither the output nor its
//! partial file is the source or lies inside it, with symbolic links of both paths
//! resolved. The archive is written into `.<output file name>.part` next to the output
//! and replaces the output only after the program succeeds; a failure or cancellation
//! keeps the previous archive and removes the partial file. Concurrent runs into one
//! output are not supported: they share the partial file. After a cancellation of
//! [`TarXz`] the `tar` process ends, but the `xz` it started may keep working in the
//! background over the temporary file that is already removed.

// cspell:ignore lzma spd

use std::ffi::{OsStr, OsString};
use std::fs;
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::path::{Component, Path, PathBuf};

use tokio_util::sync::CancellationToken;

use crate::Output;
use crate::exec::{self, Command};

/// Function that makes a path absolute without resolving symbolic links.
type Absolute = fn(&Path) -> io::Result<PathBuf>;

/// Errors of [`TarXz::run`] and [`SevenZip::run`].
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
  /// The token was canceled.
  #[error("canceled")]
  Canceled,
  /// The source or the output is unusable; nothing was changed on disk.
  #[error("invalid archive settings: {0}")]
  Invalid(String),
  /// The program did not start or failed.
  #[error("{0}")]
  Exec(#[source] exec::Error),
  /// A file operation failed.
  #[error("{action} {}: {source}", .path.display())]
  Io {
    /// What was being done.
    action: &'static str,
    /// The file.
    path: PathBuf,
    /// The cause reported by the operating system.
    source: io::Error,
  },
}

/// Result of [`TarXz::run`] and [`SevenZip::run`].
pub type Result<T> = std::result::Result<T, Error>;

/// Builder of a `.tar.xz` archive; [`TarXz::run`] writes it.
pub struct TarXz(Archive);

/// Builder of a `.7z` archive; [`SevenZip::run`] writes it.
pub struct SevenZip(Archive);

/// Settings shared by both formats.
struct Archive {
  source: PathBuf,
  output: PathBuf,
  program: PathBuf,
  stdout: Output,
  stderr: Output,
  pub(crate) absolute: Absolute,
}

/// Paths of one run that passed the checks.
struct Plan {
  /// Directory that holds the source.
  parent: PathBuf,
  /// Base name of the source.
  name: OsString,
  /// Partial archive next to the output.
  part: PathBuf,
  /// Absolute output.
  output: PathBuf,
}

/// Defines the setters shared by the builders of both formats.
macro_rules! setters {
  ($builder:ident) => {
    impl $builder {
      /// Sets the program: a path or a name looked up in `PATH`; the constructor names
      /// the default.
      #[must_use]
      pub fn program(mut self, program: impl Into<PathBuf>) -> Self {
        self.0.program = program.into();
        self
      }

      /// Sets the standard output of the program, inherited by default.
      #[must_use]
      pub fn stdout(mut self, stdout: Output) -> Self {
        self.0.stdout = stdout;
        self
      }

      /// Sets the standard error of the program, inherited by default.
      #[must_use]
      pub fn stderr(mut self, stderr: Output) -> Self {
        self.0.stderr = stderr;
        self
      }
    }
  };
}

setters!(TarXz);
setters!(SevenZip);

impl TarXz {
  /// Starts a builder of an archive of `source`, a file or a directory, written to
  /// `output` by the program `tar`.
  #[must_use]
  pub fn new(source: impl Into<PathBuf>, output: impl Into<PathBuf>) -> Self {
    Self(Archive::new(source.into(), output.into(), "tar"))
  }

  /// Writes the archive into the partial file, then replaces the output with it.
  ///
  /// The command, where `<dir>` holds the source, `<name>` is its base name and `<part>`
  /// is the partial file:
  ///
  /// ```text
  /// tar -C <dir> --use-compress-program='xz -T0 -9e' -cf <part> -- <name>
  /// ```
  ///
  /// # Errors
  ///
  /// [`Error::Invalid`] when a check of the module documentation fails; [`Error::Io`]
  /// when a path cannot be made absolute, the source cannot be inspected, or the partial
  /// file cannot be removed or moved to the output; [`Error::Canceled`] when the token is
  /// canceled; [`Error::Exec`] when `tar` does not start or fails.
  pub async fn run(self, token: &CancellationToken) -> Result<()> {
    let plan = self.0.check(false)?;
    let args: [&OsStr; 7] = [
      OsStr::new("-C"),
      plan.parent.as_os_str(),
      OsStr::new("--use-compress-program=xz -T0 -9e"),
      OsStr::new("-cf"),
      plan.part.as_os_str(),
      OsStr::new("--"),
      &plan.name,
    ];
    let command = Command::new(&self.0.program).args(args);
    self.0.write(command, plan, token).await
  }
}

impl SevenZip {
  /// Starts a builder of an archive of `source`, a file or a directory, written to
  /// `output` by the program `7z`.
  #[must_use]
  pub fn new(source: impl Into<PathBuf>, output: impl Into<PathBuf>) -> Self {
    Self(Archive::new(source.into(), output.into(), "7z"))
  }

  /// Writes the archive into the partial file, then replaces the output with it.
  ///
  /// The command is `7z a -t7z -m0=lzma2 -mx=9 -spd <part> -- <name>`, run in the
  /// directory that holds the source, where `<name>` is the base name of the source and
  /// `<part>` is the partial file. `-spd` keeps `*` and `?` in the name literal. A
  /// program path with a directory part is made absolute first, as it would else be
  /// looked up from the source directory.
  ///
  /// # Errors
  ///
  /// [`Error::Invalid`] when a check of the module documentation fails or the source
  /// name starts with `@`, which `7z` of p7zip reads as a list file; [`Error::Io`] when a
  /// path cannot be made absolute, the source cannot be inspected, or the partial file
  /// cannot be removed or moved to the output; [`Error::Canceled`] when the token is
  /// canceled; [`Error::Exec`] when `7z` does not start or fails.
  pub async fn run(self, token: &CancellationToken) -> Result<()> {
    let plan = self.0.check(true)?;
    let program = if self.0.program.components().nth(1).is_some() {
      self.0.make_absolute(&self.0.program, "resolve program")?
    } else {
      self.0.program.clone()
    };
    let args: [&OsStr; 8] = [
      OsStr::new("a"),
      OsStr::new("-t7z"),
      OsStr::new("-m0=lzma2"),
      OsStr::new("-mx=9"),
      OsStr::new("-spd"),
      plan.part.as_os_str(),
      OsStr::new("--"),
      &plan.name,
    ];
    let command = Command::new(program).args(args).current_dir(&plan.parent);
    self.0.write(command, plan, token).await
  }
}

impl Archive {
  /// Settings of an archive of `source` written to `output` by `program`.
  fn new(source: PathBuf, output: PathBuf, program: &str) -> Self {
    Self {
      source,
      output,
      program: PathBuf::from(program),
      stdout: Output::Inherit,
      stderr: Output::Inherit,
      absolute,
    }
  }

  /// Checks the source and the output without changing anything on disk; `seven_zip`
  /// adds the check of a source name that `7z` takes for a list file.
  fn check(&self, seven_zip: bool) -> Result<Plan> {
    let source = clean(&self.make_absolute(&self.source, "resolve source")?);
    let output = clean(&self.make_absolute(&self.output, "resolve output")?);
    let (Some(parent), Some(name)) = (source.parent(), source.file_name()) else {
      return Err(Error::Invalid(format!(
        "source {} has no base name",
        source.display()
      )));
    };
    if seven_zip && name.as_bytes().starts_with(b"@") {
      let text = format!("7z reads source {} as a list file", source.display());
      return Err(Error::Invalid(text));
    }
    let (Some(output_parent), Some(output_name)) = (output.parent(), output.file_name())
    else {
      return Err(Error::Invalid(format!(
        "output {} has no file name",
        output.display()
      )));
    };
    fs::symlink_metadata(&source).map_err(|err| Error::Io {
      action: "inspect source",
      path: source.clone(),
      source: err,
    })?;
    if fs::symlink_metadata(&output).is_ok_and(|meta| meta.is_dir()) {
      return Err(Error::Invalid(format!("output {} is a directory", output.display())));
    }
    let mut part_name = OsString::from(".");
    part_name.push(output_name);
    part_name.push(".part");
    let real_source = resolve(&source);
    let entry = resolve(parent).join(name);
    let real_parent = resolve(output_parent);
    let candidates =
      [real_parent.join(output_name), resolve(&output), real_parent.join(&part_name)];
    for path in candidates {
      if path == entry || path.starts_with(&real_source) {
        return Err(Error::Invalid(format!(
          "{} is the source or lies inside it",
          path.display()
        )));
      }
    }
    let part = output_parent.join(part_name);
    Ok(Plan { parent: parent.to_path_buf(), name: name.to_owned(), part, output })
  }

  /// Makes `path` absolute through the seam, naming `action` in the error.
  fn make_absolute(&self, path: &Path, action: &'static str) -> Result<PathBuf> {
    (self.absolute)(path).map_err(|source| Error::Io {
      action,
      path: path.to_path_buf(),
      source,
    })
  }

  /// Runs `command` with the streams of the builder into the partial file of `plan`,
  /// then moves the partial file to the output.
  async fn write(
    self,
    command: Command,
    plan: Plan,
    token: &CancellationToken,
  ) -> Result<()> {
    remove_part(&plan.part)?;
    let result = match command.stdout(self.stdout).stderr(self.stderr).run(token).await {
      Ok(()) => fs::rename(&plan.part, &plan.output).map_err(|source| Error::Io {
        action: "replace archive",
        path: plan.output,
        source,
      }),
      Err(exec::Error::Canceled) => Err(Error::Canceled),
      Err(err) => Err(Error::Exec(err)),
    };
    if result.is_err() {
      // The first failure is the error to report; the partial file is removed on a
      // best-effort basis and a leftover one is removed by the next run.
      let _ = fs::remove_file(&plan.part);
    }
    result
  }
}

/// Makes `path` absolute without touching the file system beyond the current directory.
fn absolute(path: &Path) -> io::Result<PathBuf> {
  std::path::absolute(path)
}

/// Drops the `..` components of an absolute `path` lexically, as `filepath.Abs` of Go
/// does, so that `dir/..` has a base name; symbolic links are not resolved.
fn clean(path: &Path) -> PathBuf {
  let mut cleaned = PathBuf::new();
  for component in path.components() {
    if component == Component::ParentDir {
      cleaned.pop();
    } else {
      cleaned.push(component);
    }
  }
  cleaned
}

/// Resolves the symbolic links of `path`, or keeps it as it is when that fails, for
/// example because it does not exist yet.
fn resolve(path: &Path) -> PathBuf {
  fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

/// Removes a partial file left by an earlier run, if there is one.
fn remove_part(part: &Path) -> Result<()> {
  match fs::remove_file(part) {
    Err(source) if source.kind() != io::ErrorKind::NotFound => Err(Error::Io {
      action: "remove partial archive",
      path: part.to_path_buf(),
      source,
    }),
    _ => Ok(()),
  }
}

#[cfg(test)]
mod tests;
