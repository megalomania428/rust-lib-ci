//! Tests of the retry module; time is virtual in every async test.

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, mpsc};
use std::time::Duration;

use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::{
  Backoff, DEFAULT_BACKOFF_CAP, DEFAULT_BACKOFF_INITIAL, DEFAULT_BACKOFF_STEP,
  DEFAULT_BACKOFF_STEP_ATTEMPTS, DEFAULT_MAX_RETRIES_TIME, Error, Failure, Retry, wait,
};
use crate::Output;
use crate::exec::tests::PATIENCE;
use crate::tests::{FailingWriter, SharedBuf};

const MS: Duration = Duration::from_millis(1);
const SEC: Duration = Duration::from_secs(1);

/// Backoff of 1 ms before every retry within `budget`.
fn flat(budget: Duration) -> Backoff {
  Backoff::new().max_retries_time(budget).initial(MS).step(MS).step_attempts(1).cap(MS)
}

/// Retry with a flat backoff whose log goes into the returned buffer.
fn logged(name: &str, budget: Duration) -> (Retry, SharedBuf) {
  let buf = SharedBuf::default();
  let retry = Retry::new(name).backoff(flat(budget)).stderr(Output::writer(buf.clone()));
  (retry, buf)
}

#[test]
fn backoff_defaults_match_go() {
  let explicit = Backoff::new()
    .max_retries_time(DEFAULT_MAX_RETRIES_TIME)
    .initial(DEFAULT_BACKOFF_INITIAL)
    .step(DEFAULT_BACKOFF_STEP)
    .step_attempts(DEFAULT_BACKOFF_STEP_ATTEMPTS)
    .cap(DEFAULT_BACKOFF_CAP);
  assert_eq!(Backoff::default(), explicit);
  assert_eq!(DEFAULT_MAX_RETRIES_TIME, Duration::from_secs(111));
  assert_eq!(DEFAULT_BACKOFF_STEP_ATTEMPTS, 3);
  assert_eq!(DEFAULT_BACKOFF_CAP, Duration::from_secs(7));
}

#[test]
fn backoff_delay_schedule() {
  let tests: [(&str, Backoff, Vec<u64>); 3] = [
    (
      "defaults: three per level, two blocks at the cap, then over",
      Backoff::new(),
      vec![1, 1, 1, 2, 2, 2, 3, 3, 3, 4, 4, 4, 5, 5, 5, 6, 6, 6, 7, 7, 7, 7, 7, 7, 1, 1],
    ),
    (
      "initial above the step keeps one extra block at the cap",
      Backoff::new().initial(Duration::from_secs(5)).step_attempts(1),
      vec![5, 6, 7, 7, 5, 6],
    ),
    (
      "initial above the cap waits the cap",
      Backoff::new().initial(Duration::from_secs(9)).step_attempts(1),
      vec![7, 7, 7],
    ),
  ];
  for (name, backoff, want) in tests {
    let got: Vec<u64> = (0..want.len())
      .map(|attempt| {
        let attempt = u32::try_from(attempt).expect("attempt fits u32");
        backoff.delay(attempt).as_secs()
      })
      .collect();
    assert_eq!(got, want, "{name}");
  }
}

#[test]
fn backoff_delay_saturates_huge_values() {
  let huge = Backoff::new().initial(Duration::MAX).step(Duration::MAX).cap(Duration::MAX);
  assert_eq!(huge.delay(u32::MAX), Duration::MAX);
  let overflow = Backoff::new()
    .initial(Duration::ZERO)
    .step(Duration::MAX / 2 + SEC)
    .step_attempts(1)
    .cap(Duration::MAX);
  assert_eq!(overflow.delay(2), Duration::MAX);
}

/// Step of a scripted operation.
#[derive(Clone, Copy)]
enum Step {
  /// Succeed with the value.
  Done(u32),
  /// Fail with `Failure::Retry`.
  Retry(&'static str),
  /// Fail with `Failure::Stop`.
  Stop(&'static str),
  /// Fail with `Failure::Pause`.
  Pause(&'static str, Duration),
  /// Return the value or pass the error up with `?`.
  Parse(Result<u32, &'static str>),
  /// Cancel the token, then fail with `Failure::Retry`.
  Cancel(&'static str),
  /// Cancel the token as the attempt starts, before it is first polled, then succeed.
  CancelDone(u32),
  /// Never finish.
  Hang,
}

async fn attempt(
  step: Step,
  token: &CancellationToken,
) -> Result<u32, Failure<&'static str>> {
  match step {
    Step::Done(value) | Step::CancelDone(value) => Ok(value),
    Step::Retry(err) => Err(Failure::Retry(err)),
    Step::Stop(err) => Err(Failure::Stop(err)),
    Step::Pause(err, pause) => Err(Failure::Pause(err, pause)),
    Step::Parse(parsed) => Ok(parsed?),
    Step::Cancel(err) => {
      token.cancel();
      Err(Failure::Retry(err))
    }
    Step::Hang => std::future::pending().await,
  }
}

/// Runs `retry` over `steps`, the last step repeating, and counts the attempts.
///
/// Delegates to [`scripted_observed`], the only caller of `Retry::run` in the tests, so
/// the test build has a single instantiation of it and the coverage of its regions adds
/// up across the tests.
async fn scripted(
  retry: &Retry,
  token: &CancellationToken,
  steps: &[Step],
) -> (super::Result<u32, &'static str>, usize) {
  scripted_observed(retry, token, steps, &mut || {}).await
}

/// Like [`scripted`], and calls `observe` as every attempt starts.
async fn scripted_observed(
  retry: &Retry,
  token: &CancellationToken,
  steps: &[Step],
  observe: &mut (dyn FnMut() + Send),
) -> (super::Result<u32, &'static str>, usize) {
  let mut calls = 0;
  let result = retry
    .run(token, || {
      observe();
      let step = steps[calls.min(steps.len() - 1)];
      calls += 1;
      if matches!(step, Step::CancelDone(_)) {
        token.cancel();
      }
      attempt(step, token)
    })
    .await;
  (result, calls)
}

#[tokio::test(start_paused = true)]
async fn run_rejects_invalid_backoff() {
  let tests = [
    ("zero step", Backoff::new().step(Duration::ZERO)),
    ("zero step attempts", Backoff::new().step_attempts(0)),
    ("zero cap", Backoff::new().cap(Duration::ZERO)),
  ];
  for (want, backoff) in tests {
    let retry = Retry::new("invalid").backoff(backoff).stderr(Output::Null);
    let (result, calls) =
      scripted(&retry, &CancellationToken::new(), &[Step::Done(0)]).await;
    assert!(matches!(result, Err(Error::Invalid(got)) if got == want), "{want}");
    assert_eq!(calls, 0, "{want}");
  }
}

#[tokio::test(start_paused = true)]
async fn run_retries_errors_passed_with_question_mark() {
  let retry = Retry::new("question").backoff(flat(SEC)).stderr(Output::Null);
  let steps = [Step::Parse(Err("not yet")), Step::Parse(Ok(2))];
  let (result, calls) = scripted(&retry, &CancellationToken::new(), &steps).await;
  assert!(matches!(result, Ok(2)));
  assert_eq!(calls, 2);
}

/// What a scripted run returns.
#[derive(Debug, PartialEq)]
enum Want {
  Done(u32),
  Failed(&'static str),
  Canceled(Option<&'static str>),
}

/// One case of a table test.
struct Case {
  name: &'static str,
  label: &'static str,
  backoff: Backoff,
  /// The log goes to the inherited stderr, so it is not checked.
  inherit_stderr: bool,
  steps: Vec<Step>,
  canceled_before: bool,
  cancel_after: Option<Duration>,
  want: Want,
  calls: usize,
  hooks: u32,
  elapsed: Duration,
  log: Vec<&'static str>,
  log_lines: usize,
}

impl Case {
  fn new(name: &'static str, label: &'static str, steps: Vec<Step>) -> Self {
    Self {
      name,
      label,
      backoff: flat(SEC),
      inherit_stderr: false,
      steps,
      canceled_before: false,
      cancel_after: None,
      want: Want::Done(0),
      calls: 0,
      hooks: 0,
      elapsed: Duration::ZERO,
      log: vec![],
      log_lines: 0,
    }
  }
}

/// Case: a pause of a minute is canceled 20 ms into the wait.
fn canceled_during_wait(name: &'static str, label: &'static str) -> Case {
  Case {
    backoff: hour_budget_minute_waits(),
    cancel_after: Some(20 * MS),
    want: Want::Canceled(Some("limited")),
    calls: 1,
    hooks: 1,
    elapsed: 20 * MS,
    log_lines: 1,
    ..Case::new(name, label, vec![Step::Pause("limited", Duration::from_secs(60))])
  }
}

/// Waits of a minute within an hour, so a cancellation always comes during a wait.
fn hour_budget_minute_waits() -> Backoff {
  let minute = Duration::from_secs(60);
  Backoff::new().max_retries_time(Duration::from_secs(3600)).initial(minute).cap(minute)
}

/// Runs every case with its own `Retry` and checks the result, the attempts, the hook
/// calls, the virtual time and the log.
async fn run_cases(cases: Vec<Case>) {
  for case in cases {
    let name = case.name;
    let buf = SharedBuf::default();
    let hooks = Arc::new(AtomicU32::new(0));
    let counter = Arc::clone(&hooks);
    let stderr =
      if case.inherit_stderr { Output::Inherit } else { Output::writer(buf.clone()) };
    let retry = Retry::new(case.label).backoff(case.backoff).stderr(stderr).before_retry(
      move || {
        counter.fetch_add(1, Ordering::SeqCst);
      },
    );
    let token = CancellationToken::new();
    if case.canceled_before {
      token.cancel();
    }
    if let Some(after) = case.cancel_after {
      let canceler = token.clone();
      tokio::spawn(async move {
        tokio::time::sleep(after).await;
        canceler.cancel();
      });
    }
    let start = Instant::now();
    let (result, calls) = scripted(&retry, &token, &case.steps).await;
    let got = match result {
      Ok(value) => Want::Done(value),
      Err(Error::Failed(err)) => Want::Failed(err),
      Err(Error::Canceled { last }) => Want::Canceled(last),
      Err(Error::Invalid(why)) => panic!("{name}: invalid backoff: {why}"),
    };
    assert_eq!(got, case.want, "{name}");
    assert_eq!(calls, case.calls, "{name}");
    assert_eq!(hooks.load(Ordering::SeqCst), case.hooks, "{name}");
    assert_eq!(start.elapsed(), case.elapsed, "{name}");
    if !case.inherit_stderr {
      let log = buf.text();
      assert_eq!(log.lines().count(), case.log_lines, "{name}: {log}");
      for line in case.log {
        assert!(log.contains(line), "{name}: want {line:?} in {log}");
      }
    }
  }
}

/// Cases of `TestRetry` of go-lib-ci.
#[tokio::test(start_paused = true)]
async fn run_cases_of_test_retry() {
  run_cases(vec![
    Case {
      backoff: Backoff::new(),
      inherit_stderr: true,
      want: Want::Done(7),
      calls: 1,
      ..Case::new(
        "succeeds on first attempt with inherited stderr",
        "first",
        vec![Step::Done(7)],
      )
    },
    Case {
      want: Want::Done(3),
      calls: 3,
      hooks: 2,
      elapsed: 2 * MS,
      log: vec![
        "==> retry-ok failed: transient, sleep 1ms, elapsed 0ns of 1s\n",
        "==> retry-ok failed: transient, sleep 1ms, elapsed 1ms of 1s\n",
      ],
      log_lines: 2,
      ..Case::new(
        "succeeds after transient failures and logs",
        "retry-ok",
        vec![Step::Retry("transient"), Step::Retry("transient"), Step::Done(3)],
      )
    },
    Case {
      backoff: flat(3 * MS),
      want: Want::Failed("hard fail"),
      calls: 4,
      hooks: 3,
      elapsed: 3 * MS,
      log_lines: 3,
      ..Case::new(
        "budget bounds the number of attempts",
        "hard",
        vec![Step::Retry("hard fail")],
      )
    },
    Case {
      backoff: Backoff::new().max_retries_time(Duration::ZERO).initial(Duration::ZERO),
      want: Want::Failed("fail"),
      calls: 1,
      ..Case::new("zero budget disables retries", "once", vec![Step::Retry("fail")])
    },
    Case {
      backoff: Backoff::new(),
      canceled_before: true,
      want: Want::Canceled(None),
      ..Case::new(
        "already canceled token makes no attempt",
        "canceled",
        vec![Step::Done(0)],
      )
    },
    Case {
      backoff: Backoff::new()
        .max_retries_time(Duration::from_secs(60))
        .initial(Duration::from_secs(60))
        .step(Duration::from_secs(60))
        .cap(Duration::from_secs(60)),
      cancel_after: Some(20 * MS),
      want: Want::Canceled(Some("again")),
      calls: 1,
      hooks: 1,
      elapsed: 20 * MS,
      log_lines: 1,
      ..Case::new(
        "context canceled during backoff sleep surfaces",
        "cancel-during-sleep",
        vec![Step::Retry("again")],
      )
    },
  ])
  .await;
}

/// Cases of `Test_retryAPI` of go-lib-ci.
#[tokio::test(start_paused = true)]
async fn run_cases_of_test_retry_api() {
  let minute = Duration::from_secs(60);
  run_cases(vec![
    Case {
      want: Want::Done(1),
      calls: 1,
      ..Case::new("success", "api-success", vec![Step::Done(1)])
    },
    Case {
      want: Want::Failed("fatal"),
      calls: 1,
      ..Case::new("stop", "stop", vec![Step::Stop("fatal")])
    },
    Case {
      backoff: Backoff::new().initial(minute).step(minute).cap(minute),
      want: Want::Failed("limited"),
      calls: 1,
      ..Case::new(
        "pause and backoff exceed the budget",
        "pause",
        vec![Step::Pause("limited", minute)],
      )
    },
    Case {
      backoff: flat(7 * MS),
      want: Want::Failed("again"),
      calls: 3,
      hooks: 2,
      elapsed: 7 * MS,
      log: vec![
        "failed: limited, sleep 6ms, elapsed 0ns of 7ms\n",
        "failed: again, sleep 1ms, elapsed 6ms of 7ms\n",
      ],
      log_lines: 2,
      ..Case::new(
        "pause counts toward the budget and is not inherited",
        "pause",
        vec![Step::Pause("limited", 5 * MS), Step::Retry("again")],
      )
    },
    Case {
      want: Want::Done(2),
      calls: 2,
      hooks: 1,
      elapsed: MS,
      log_lines: 1,
      ..Case::new(
        "zero pause retries on the schedule",
        "zero",
        vec![Step::Pause("limited", Duration::ZERO), Step::Done(2)],
      )
    },
    canceled_during_wait("pause canceled", "pause-canceled"),
  ])
  .await;
}

#[tokio::test(start_paused = true)]
async fn run_overflowing_wait_is_over_any_budget() {
  let tests = [
    ("backoff plus pause", vec![Step::Pause("huge", Duration::MAX)]),
    (
      "spent plus wait",
      vec![Step::Retry("small"), Step::Pause("huge", Duration::MAX.saturating_sub(MS))],
    ),
  ];
  for (name, steps) in tests {
    let retry = Retry::new("overflow").backoff(flat(Duration::MAX)).stderr(Output::Null);
    let start = Instant::now();
    let (result, calls) = scripted(&retry, &CancellationToken::new(), &steps).await;
    assert!(matches!(result, Err(Error::Failed("huge"))), "{name}");
    assert_eq!(calls, steps.len(), "{name}");
    assert_eq!(start.elapsed(), MS * u32::try_from(steps.len() - 1).expect("few steps"));
  }
}

#[tokio::test(start_paused = true)]
async fn run_cancel_during_attempt_drops_it_and_keeps_last_failure() {
  let token = CancellationToken::new();
  let canceler = token.clone();
  tokio::spawn(async move {
    tokio::time::sleep(Duration::from_secs(5)).await;
    canceler.cancel();
  });
  let retry = Retry::new("hang").backoff(flat(SEC)).stderr(Output::Null);
  let start = Instant::now();
  let (result, calls) =
    scripted(&retry, &token, &[Step::Retry("first"), Step::Hang]).await;
  assert!(matches!(result, Err(Error::Canceled { last: Some("first") })));
  assert_eq!(calls, 2);
  assert_eq!(start.elapsed(), Duration::from_secs(5));
}

// jscpd:ignore-start
#[tokio::test(start_paused = true)]
async fn run_cancel_with_the_failure_skips_hook_and_log() {
  let hooks = Arc::new(AtomicU32::new(0));
  let counter = Arc::clone(&hooks);
  let (retry, buf) = logged("self-cancel", SEC);
  let retry = retry.before_retry(move || {
    counter.fetch_add(1, Ordering::SeqCst);
  });
  let token = CancellationToken::new();
  let (result, calls) =
    scripted(&retry, &token, &[Step::Cancel("canceled inside")]).await;
  assert!(matches!(result, Err(Error::Canceled { last: Some("canceled inside") })));
  assert_eq!(calls, 1);
  assert_eq!(hooks.load(Ordering::SeqCst), 0);
  assert_eq!(buf.text(), "");
}

#[tokio::test(start_paused = true)]
async fn run_cancel_in_the_hook_returns_without_log_or_wait() {
  let token = CancellationToken::new();
  let canceler = token.clone();
  let hooks = Arc::new(AtomicU32::new(0));
  let counter = Arc::clone(&hooks);
  let (retry, buf) = logged("hook-cancel", SEC);
  let retry = retry.before_retry(move || {
    counter.fetch_add(1, Ordering::SeqCst);
    canceler.cancel();
  });
  let start = Instant::now();
  let (result, calls) = scripted(&retry, &token, &[Step::Retry("transient")]).await;
  assert!(matches!(result, Err(Error::Canceled { last: Some("transient") })));
  assert_eq!(calls, 1);
  assert_eq!(hooks.load(Ordering::SeqCst), 1);
  assert_eq!(buf.text(), "");
  assert_eq!(start.elapsed(), Duration::ZERO);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_cancel_while_waiting_for_the_hook_lock_skips_log_without_hook() {
  let token = CancellationToken::new();
  let (retry, buf) = logged("no-hook", SEC);
  let retry = Arc::new(retry);
  let (attempted_tx, attempted_rx) = mpsc::channel();
  let lock = retry.hook.lock().expect("hook lock is not poisoned");
  let run = tokio::spawn({
    let (retry, token) = (Arc::clone(&retry), token.clone());
    async move {
      let mut observe = move || attempted_tx.send(()).expect("test waits for it");
      scripted_observed(&retry, &token, &[Step::Retry("transient")], &mut observe).await
    }
  });
  attempted_rx.recv_timeout(PATIENCE).expect("the attempt starts");
  token.cancel();
  drop(lock);
  let finished = tokio::time::timeout(PATIENCE, run).await;
  let (result, calls) = finished.expect("run hangs").expect("run does not panic");
  assert!(matches!(result, Err(Error::Canceled { last: Some("transient") })));
  assert_eq!(calls, 1);
  assert_eq!(buf.text(), "");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn run_cancel_while_another_run_holds_the_hook_skips_hook_and_log() {
  let hooks = Arc::new(AtomicU32::new(0));
  let (entered_tx, entered_rx) = mpsc::channel();
  let (release_tx, release_rx) = mpsc::channel::<()>();
  let (attempted_tx, attempted_rx) = mpsc::channel();
  let (retry, buf) = logged("parallel", SEC);
  let retry = Arc::new(retry.before_retry({
    let hooks = Arc::clone(&hooks);
    move || {
      hooks.fetch_add(1, Ordering::SeqCst);
      entered_tx.send(()).expect("test waits for it");
      // Dropping the sender releases every call; a lost release fails the first run.
      let released = release_rx.recv_timeout(PATIENCE);
      assert!(!matches!(released, Err(mpsc::RecvTimeoutError::Timeout)), "no release");
    }
  }));
  let (first_token, second_token) = (CancellationToken::new(), CancellationToken::new());
  let first = tokio::spawn({
    let (retry, token) = (Arc::clone(&retry), first_token.clone());
    async move {
      let steps = [Step::Retry("first"), Step::Done(1)];
      scripted(&retry, &token, &steps).await
    }
  });
  entered_rx.recv_timeout(PATIENCE).expect("the first hook starts");
  let second = tokio::spawn({
    let (retry, token) = (Arc::clone(&retry), second_token.clone());
    async move {
      let mut observe = move || attempted_tx.send(()).expect("test waits for it");
      scripted_observed(&retry, &token, &[Step::Retry("second")], &mut observe).await
    }
  });
  attempted_rx.recv_timeout(PATIENCE).expect("the second attempt starts");
  second_token.cancel();
  drop(release_tx);
  let finished = tokio::time::timeout(PATIENCE, first).await;
  let (first_result, _) = finished.expect("first run hangs").expect("first run panicked");
  let finished = tokio::time::timeout(PATIENCE, second).await;
  let (second_result, second_calls) =
    finished.expect("second run hangs").expect("second run panicked");
  assert!(matches!(first_result, Ok(1)));
  assert!(matches!(second_result, Err(Error::Canceled { last: Some("second") })));
  assert_eq!(second_calls, 1);
  assert_eq!(hooks.load(Ordering::SeqCst), 1);
  assert_eq!(buf.text(), "==> parallel failed: first, sleep 1ms, elapsed 0ns of 1s\n");
}

#[tokio::test(start_paused = true)]
async fn run_keeps_success_that_ends_together_with_the_cancellation() {
  let token = CancellationToken::new();
  let retry = Retry::new("late cancel").stderr(Output::Null);
  let (result, calls) = scripted(&retry, &token, &[Step::CancelDone(7)]).await;
  assert!(matches!(result, Ok(7)));
  assert_eq!(calls, 1);
}

#[tokio::test(start_paused = true)]
async fn run_ignores_a_failing_log_writer() {
  let retry =
    Retry::new("broken log").backoff(flat(SEC)).stderr(Output::writer(FailingWriter));
  let steps = [Step::Retry("transient"), Step::Done(2)];
  let (result, _) = scripted(&retry, &CancellationToken::new(), &steps).await;
  assert!(matches!(result, Ok(2)));
}

#[tokio::test(start_paused = true)]
async fn run_logs_to_inherited_stderr_and_null() {
  for stderr in [Output::Inherit, Output::Null] {
    let retry = Retry::new("streams").backoff(flat(SEC)).stderr(stderr);
    let steps = [Step::Retry("transient"), Step::Done(2)];
    let (result, _) = scripted(&retry, &CancellationToken::new(), &steps).await;
    assert!(matches!(result, Ok(2)));
  }
}
// jscpd:ignore-end

#[tokio::test(start_paused = true)]
async fn wait_elapses_or_stops_on_cancel() {
  let token = CancellationToken::new();
  let start = Instant::now();
  assert!(wait(&token, SEC).await);
  assert_eq!(start.elapsed(), SEC);
  token.cancel();
  assert!(!wait(&token, SEC).await);
  assert_eq!(start.elapsed(), SEC);
}

#[test]
fn error_display_and_source() {
  let canceled: Error<std::io::Error> =
    Error::Canceled { last: Some(std::io::Error::other("io")) };
  assert_eq!(canceled.to_string(), "canceled");
  let source =
    std::error::Error::source(&canceled).expect("canceled keeps the last failure");
  assert_eq!(source.to_string(), "io");
  let bare: Error<std::io::Error> = Error::Canceled { last: None };
  assert!(std::error::Error::source(&bare).is_none());
  let failed: Error<std::io::Error> = Error::Failed(std::io::Error::other("boom"));
  assert_eq!(failed.to_string(), "boom");
  let source = std::error::Error::source(&failed).expect("failed keeps the failure");
  assert_eq!(source.to_string(), "boom");
  let invalid: Error<std::io::Error> = Error::Invalid("zero cap");
  assert_eq!(invalid.to_string(), "invalid backoff: zero cap");
  assert!(std::error::Error::source(&invalid).is_none());
}
