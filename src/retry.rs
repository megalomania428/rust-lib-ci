//! Retries with backoff, stop and pause on demand, cancelable waits.
//!
//! [`Retry`] repeats any async operation – an HTTP request, a file copy, a program run –
//! until it succeeds, asks to stop or the budget of [`Backoff`] runs out. The operation
//! decides on every failure through [`Failure`]: retry on the schedule, stop at once or
//! retry after an extra pause it names, such as `Retry-After`. The schedule and the
//! pauses share one budget; the time of the attempts themselves is not counted. The
//! module does not depend on the network: the operation itself decides whether an HTTP
//! failure is safe to retry.

use std::fmt::Display;
use std::future::Future;
use std::io::{self, Write};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use crate::Output;

/// Default budget of all waits between attempts.
pub const DEFAULT_MAX_RETRIES_TIME: Duration = Duration::from_secs(111);
/// Default wait before the first retry.
pub const DEFAULT_BACKOFF_INITIAL: Duration = Duration::from_secs(1);
/// Default growth of the wait from one block of attempts to the next.
pub const DEFAULT_BACKOFF_STEP: Duration = Duration::from_secs(1);
/// Default number of attempts in a block with the same wait.
pub const DEFAULT_BACKOFF_STEP_ATTEMPTS: u32 = 3;
/// Default longest wait.
pub const DEFAULT_BACKOFF_CAP: Duration = Duration::from_secs(7);

/// Errors of [`Retry::run`].
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error<E> {
  /// The token was canceled before an attempt, during it or during a wait.
  #[error("canceled")]
  Canceled {
    /// The failure of the last finished attempt, if there was one.
    #[source]
    last: Option<E>,
  },
  /// The operation asked to stop or the budget ran out; this is its last failure, also
  /// given as the source.
  #[error("{0}")]
  Failed(#[source] E),
  /// The backoff has a zero step, block size or cap.
  #[error("invalid backoff: {0}")]
  Invalid(&'static str),
}

/// Result of [`Retry::run`].
pub type Result<T, E> = std::result::Result<T, Error<E>>;

/// How an attempt failed and what happens next.
#[derive(Debug)]
pub enum Failure<E> {
  /// Retry after the backoff wait; `?` on an `E` inside the operation gives this.
  Retry(E),
  /// Stop at once and return the error.
  Stop(E),
  /// Retry after the backoff wait plus this pause; both come out of the budget.
  Pause(E, Duration),
}

impl<E> From<E> for Failure<E> {
  fn from(err: E) -> Self {
    Self::Retry(err)
  }
}

/// Schedule of waits between attempts and their total budget.
///
/// The wait starts at `initial`, grows by `step` every `step_attempts` attempts up to
/// `cap`, stays at `cap` for one more block and then starts over. With the defaults it is
/// 1 s three times, 2 s three times, …, 6 s three times, 7 s six times, then 1 s again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Backoff {
  max_retries_time: Duration,
  initial: Duration,
  step: Duration,
  step_attempts: u32,
  cap: Duration,
}

impl Default for Backoff {
  fn default() -> Self {
    Self {
      max_retries_time: DEFAULT_MAX_RETRIES_TIME,
      initial: DEFAULT_BACKOFF_INITIAL,
      step: DEFAULT_BACKOFF_STEP,
      step_attempts: DEFAULT_BACKOFF_STEP_ATTEMPTS,
      cap: DEFAULT_BACKOFF_CAP,
    }
  }
}

impl Backoff {
  /// Returns the default schedule.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Sets the budget of all waits; zero disables retries.
  #[must_use]
  pub fn max_retries_time(mut self, budget: Duration) -> Self {
    self.max_retries_time = budget;
    self
  }

  /// Sets the wait before the first retry.
  #[must_use]
  pub fn initial(mut self, initial: Duration) -> Self {
    self.initial = initial;
    self
  }

  /// Sets the growth of the wait between blocks; zero is invalid.
  #[must_use]
  pub fn step(mut self, step: Duration) -> Self {
    self.step = step;
    self
  }

  /// Sets the number of attempts in a block; zero is invalid.
  #[must_use]
  pub fn step_attempts(mut self, step_attempts: u32) -> Self {
    self.step_attempts = step_attempts;
    self
  }

  /// Sets the longest wait; zero is invalid.
  #[must_use]
  pub fn cap(mut self, cap: Duration) -> Self {
    self.cap = cap;
    self
  }

  fn check(&self) -> std::result::Result<(), &'static str> {
    if self.step.is_zero() {
      return Err("zero step");
    }
    if self.step_attempts == 0 {
      return Err("zero step attempts");
    }
    if self.cap.is_zero() {
      return Err("zero cap");
    }
    Ok(())
  }

  /// Returns the wait after the failure of attempt `attempt`, counted from zero.
  fn delay(&self, attempt: u32) -> Duration {
    // Counting the rising blocks from `initial` keeps exactly one extra block at the cap
    // whatever `initial` is; go-lib-ci counted them from zero.
    let rising =
      self.cap.saturating_sub(self.initial).as_nanos().div_ceil(self.step.as_nanos());
    let cycle = rising.saturating_add(2).saturating_mul(u128::from(self.step_attempts));
    let block = u128::from(attempt) % cycle / u128::from(self.step_attempts);
    u32::try_from(block)
      .ok()
      .and_then(|block| self.step.checked_mul(block))
      .map_or(self.cap, |rise| self.initial.saturating_add(rise))
      .min(self.cap)
  }
}

/// Builder of a retried operation.
///
/// One `Retry` serves any number of [`Retry::run`] calls, also concurrent ones.
pub struct Retry {
  name: String,
  backoff: Backoff,
  stderr: Mutex<Output>,
  hook: Mutex<Option<Box<dyn FnMut() + Send>>>,
}

impl Retry {
  /// Starts a builder; `name` labels the log line of every retry.
  #[must_use]
  pub fn new(name: impl Into<String>) -> Self {
    Self {
      name: name.into(),
      backoff: Backoff::default(),
      stderr: Mutex::new(Output::Inherit),
      hook: Mutex::new(None),
    }
  }

  /// Sets the schedule and the budget; [`Backoff::default`] otherwise.
  #[must_use]
  pub fn backoff(mut self, backoff: Backoff) -> Self {
    self.backoff = backoff;
    self
  }

  /// Sets where the line about every retry goes; [`Output::Inherit`] otherwise.
  #[must_use]
  pub fn stderr(mut self, stderr: Output) -> Self {
    self.stderr = Mutex::new(stderr);
    self
  }

  /// Sets the hook called before every retry, once the wait fits the budget.
  #[must_use]
  pub fn before_retry(mut self, hook: impl FnMut() + Send + 'static) -> Self {
    self.hook = Mutex::new(Some(Box::new(hook)));
    self
  }

  /// Runs `operation` until it succeeds, asks to stop or the budget runs out.
  ///
  /// Before every retry it calls the hook, writes
  /// `==> <name> failed: <error>, sleep <wait>, elapsed <spent> of <budget>` and waits
  /// for the backoff plus the pause asked by the operation. Canceling the token drops a
  /// running attempt and ends a wait at once; with an already canceled token the
  /// operation is not called.
  ///
  /// # Errors
  ///
  /// [`Error::Canceled`] when the token is canceled, [`Error::Failed`] with the last
  /// failure when the operation stops or the next wait does not fit the budget, and
  /// [`Error::Invalid`] for a backoff with a zero step, block size or cap.
  pub async fn run<T, E, F, Fut>(
    &self,
    token: &CancellationToken,
    mut operation: F,
  ) -> Result<T, E>
  where
    E: Display,
    F: FnMut() -> Fut,
    Fut: Future<Output = std::result::Result<T, Failure<E>>>,
  {
    self.backoff.check().map_err(Error::Invalid)?;
    let budget = self.backoff.max_retries_time;
    let mut waited = Duration::ZERO;
    let mut last = None;
    let mut attempt = 0_u32;
    loop {
      if token.is_cancelled() {
        return Err(Error::Canceled { last });
      }
      // An attempt that ends together with the cancellation keeps its outcome, so a
      // finished operation is never reported as canceled.
      let outcome = tokio::select! {
        biased;
        outcome = operation() => outcome,
        () = token.cancelled() => return Err(Error::Canceled { last }),
      };
      let (err, pause) = match outcome {
        Ok(value) => return Ok(value),
        Err(Failure::Stop(err)) => return Err(Error::Failed(err)),
        Err(Failure::Retry(err)) => (err, Duration::ZERO),
        Err(Failure::Pause(err, pause)) => (err, pause),
      };
      // An overflowing sum is over any budget, so checked math instead of saturating.
      let Some((delay, total)) = self
        .backoff
        .delay(attempt)
        .checked_add(pause)
        .and_then(|delay| waited.checked_add(delay).map(|total| (delay, total)))
        .filter(|&(_, total)| !budget.is_zero() && total <= budget)
      else {
        return Err(Error::Failed(err));
      };
      {
        let mut hook = self.hook.lock().unwrap_or_else(PoisonError::into_inner);
        // A run that waited for the lock must not call the hook after its cancellation.
        if token.is_cancelled() {
          return Err(Error::Canceled { last: Some(err) });
        }
        if let Some(hook) = hook.as_mut() {
          hook();
        }
      }
      // A canceled hook means no retry: no log line and no wait.
      if token.is_cancelled() {
        return Err(Error::Canceled { last: Some(err) });
      }
      let name = &self.name;
      self.log(&format!(
        "==> {name} failed: {err}, sleep {delay:?}, elapsed {waited:?} of {budget:?}\n"
      ));
      if !wait(token, delay).await {
        return Err(Error::Canceled { last: Some(err) });
      }
      last = Some(err);
      waited = total;
      attempt = attempt.saturating_add(1);
    }
  }

  fn log(&self, line: &str) {
    let mut stderr = self.stderr.lock().unwrap_or_else(PoisonError::into_inner);
    // A broken log stream must not fail the operation it reports on.
    let _ = match &mut *stderr {
      Output::Inherit => io::stderr().write_all(line.as_bytes()),
      Output::Null => Ok(()),
      Output::Writer(writer) => writer.write_all(line.as_bytes()),
    };
  }
}

/// Waits for `delay` unless the token is canceled first.
///
/// Returns `true` when the delay elapsed and `false` when the token was canceled; an
/// already canceled token gives `false` at once.
#[must_use]
pub async fn wait(token: &CancellationToken, delay: Duration) -> bool {
  tokio::select! {
    biased;
    () = token.cancelled() => false,
    () = tokio::time::sleep(delay) => true,
  }
}

#[cfg(test)]
mod tests;
