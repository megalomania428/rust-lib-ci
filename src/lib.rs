//! CI/CD helpers for GitHub workflows, ported from go-lib-ci.
//!
//! The crate targets Linux only.
//!
//! # Conventions
//!
//! Every module exposes noun builders: required parameters go to `new`, optional ones
//! are chained, and the async method that starts the work takes a cancellation token
//! first. Each module has its own `Error` and `Result`. Output streams are [`Output`]:
//!
//! ```ignore
//! use ci::{Output, exec};
//! use tokio_util::sync::CancellationToken;
//!
//! let token = CancellationToken::new();
//! exec::Command::new("git").stdout(Output::Null).run(&token).await?;
//! ```
//!
//! Capturing into a writer:
//!
//! ```
//! let output = ci::Output::writer(Vec::new());
//! assert!(matches!(output, ci::Output::Writer(_)));
//! ```

use std::io::Write;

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
  /// Everything is written into the writer; a progress bar renders in CI mode here.
  Writer(Box<dyn Write + Send>),
}

impl Output {
  /// Wraps a writer into [`Output::Writer`].
  #[must_use]
  pub fn writer(writer: impl Write + Send + 'static) -> Self {
    Self::Writer(Box::new(writer))
  }
}

#[cfg(test)]
mod tests;
