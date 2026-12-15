//! Tests of the progress bar; time is virtual, CI frames are driven by hand.

// cspell:ignore Jnotice Jalarm Jline hellohello rustix سلام Jسلام bnext Kflush Kafter

use std::fmt::Write as _;
use std::io::{self, Write};
use std::pin::Pin;
use std::sync::atomic::{AtomicU16, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::time::{Instant, sleep};
use tokio_util::sync::CancellationToken;

use super::terminal::{Lines, Terminal, rows};
use super::{
  Bar, DEFAULT_REFRESH_RATE, Element, Elements, FRAME_PERIOD, Inner, LINE_WIDTH, Mode,
  Progress, Shared, State, Wave, bar, duration, human_bytes, mode,
};
use crate::Output;
use crate::tests::{FailingWriter, SharedBuf};

/// Errors given to `finish` of a recording bar, `None` for a success.
pub(crate) type Finishes = Arc<Mutex<Vec<Option<String>>>>;

/// Returns a bar that draws nothing and records every `finish` call, a double for code
/// that takes a bar factory as a test seam.
pub(crate) fn recording_bar() -> (Bar, Finishes) {
  let finishes = Finishes::default();
  (Bar { inner: Inner::Record(Arc::clone(&finishes)) }, finishes)
}

const ALL: [Element; 6] = [
  Element::Bytes,
  Element::Elapsed,
  Element::Speed,
  Element::Bar,
  Element::Percent,
  Element::Eta,
];

/// The speed of the go-lib-ci examples, `78.7 MiB/s`.
const SPEED: f64 = 82_523_750.0;

const MIB: u64 = 1 << 20;

fn ms(n: u64) -> Duration {
  Duration::from_millis(n)
}

fn shared(bar: &Bar) -> &Arc<Shared> {
  let Inner::Ci(shared) = &bar.inner else { panic!("the bar must draw CI lines") };
  shared
}

fn count(bar: &Bar) -> u64 {
  shared(bar).counter.load(Ordering::Relaxed)
}

/// Starts `progress` in CI mode into a buffer.
fn ci_with(progress: Progress) -> (Bar, SharedBuf) {
  let buf = SharedBuf::default();
  let bar = progress
    .ci_mode(true)
    .stderr(Output::writer(buf.clone()))
    .start(&CancellationToken::new());
  (bar, buf)
}

fn ci(total: u64, elements: &[Element]) -> (Bar, SharedBuf) {
  ci_with(Progress::new().total(total).elements(elements))
}

fn new_state(total: u64, elements: &[Element]) -> (State, SharedBuf, Instant) {
  let buf = SharedBuf::default();
  let start = Instant::now();
  let state =
    State::new(Box::new(buf.clone()), total, Elements::of(elements), false, start);
  (state, buf, start)
}

/// The go-lib-ci examples transfer `109` of `112 MiB` at `78.7 MiB/s`, one second in.
fn example(reverse: bool, elements: &[Element]) -> (State, Instant) {
  let (mut state, _, start) = new_state(112 * MIB, elements);
  state.speed = SPEED;
  state.reverse = reverse;
  (state, start + Duration::from_secs(1))
}

/// The first wave frame of a fresh bar, `width` columns wide.
fn wave_of(width: usize) -> String {
  Wave::new().render(width, true)
}

/// Calls every method of `bar` the way a transfer does; the wrappers must pass the data
/// through unchanged.
async fn exercise(bar: &Bar) {
  bar.add_bytes(3);
  bar.set_total(10);
  let mut reader = bar.wrap_reader(&b"abc"[..]);
  let mut read = Vec::new();
  reader.read_to_end(&mut read).await.expect("in-memory reads succeed");
  let mut writer = bar.wrap_writer(Vec::new());
  writer.write_all(b"abc").await.expect("in-memory writes succeed");
  writer.shutdown().await.expect("in-memory writers shut down");
  bar.finish(None);
  assert_eq!(read, b"abc");
  assert_eq!(writer.into_inner(), b"abc");
}

struct ErrReader;

impl AsyncRead for ErrReader {
  fn poll_read(
    self: Pin<&mut Self>,
    _: &mut Context<'_>,
    _: &mut ReadBuf<'_>,
  ) -> Poll<io::Result<()>> {
    Poll::Ready(Err(io::Error::other("ci-boom")))
  }
}

/// Reader that fills the buffer and then fails, like a read that breaks half way.
struct PartialErrReader;

impl AsyncRead for PartialErrReader {
  fn poll_read(
    self: Pin<&mut Self>,
    _: &mut Context<'_>,
    buf: &mut ReadBuf<'_>,
  ) -> Poll<io::Result<()>> {
    buf.put_slice(b"abc");
    Poll::Ready(Err(io::Error::other("half-way")))
  }
}

/// Sink that keeps every `write` call apart.
#[derive(Clone, Default)]
struct CallSink(Arc<Mutex<Vec<String>>>);

impl io::Write for CallSink {
  fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
    let call = String::from_utf8(buf.to_vec()).expect("test output is UTF-8");
    self.0.lock().expect("sink lock is not poisoned").push(call);
    Ok(buf.len())
  }

  fn flush(&mut self) -> io::Result<()> {
    Ok(())
  }
}

/// Sink that holds a reference, so its owner shows when the bar lets the sink go.
struct Held(
  #[expect(dead_code, reason = "only the reference count is observed")] Arc<()>,
);

impl io::Write for Held {
  fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
    Ok(buf.len())
  }

  fn flush(&mut self) -> io::Result<()> {
    Ok(())
  }
}

/// Writer that records what reaches it and can fail every write or take only part of it.
#[derive(Default)]
struct Probe {
  data: Vec<u8>,
  flushed: bool,
  shut: bool,
  fail: bool,
  limit: Option<usize>,
}

impl AsyncWrite for Probe {
  fn poll_write(
    self: Pin<&mut Self>,
    _: &mut Context<'_>,
    buf: &[u8],
  ) -> Poll<io::Result<usize>> {
    let this = self.get_mut();
    if this.fail {
      return Poll::Ready(Err(io::Error::other("write failed")));
    }
    let n = this.limit.map_or(buf.len(), |limit| limit.min(buf.len()));
    this.data.extend_from_slice(&buf[..n]);
    Poll::Ready(Ok(n))
  }

  fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
    self.get_mut().flushed = true;
    Poll::Ready(Ok(()))
  }

  fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
    self.get_mut().shut = true;
    Poll::Ready(Ok(()))
  }
}

#[test]
fn mode_prefers_the_explicit_choice_then_the_terminal() {
  let cases = [
    (Output::Inherit, Some(true), true, Mode::Ci),
    (Output::Inherit, Some(false), false, Mode::Terminal),
    (Output::writer(Vec::new()), Some(false), false, Mode::Terminal),
    (Output::writer(Vec::new()), None, true, Mode::Ci),
    (Output::Null, None, true, Mode::Ci),
    (Output::Inherit, None, false, Mode::Ci),
    (Output::Inherit, None, true, Mode::Terminal),
  ];
  for (stderr, ci_mode, terminal, want) in cases {
    assert_eq!(
      mode(&stderr, ci_mode, || terminal),
      want,
      "{ci_mode:?}, terminal {terminal}"
    );
  }
}

#[test]
fn elements_ignore_order_and_duplicates() {
  let cases: [(&[Element], u8); 9] = [
    (&[Element::Bytes], 1),
    (&[Element::Elapsed], 2),
    (&[Element::Speed], 4),
    (&[Element::Bar], 8),
    (&[Element::Percent], 16),
    (&[Element::Eta], 32),
    (&[], 0),
    (&[Element::Eta, Element::Bytes, Element::Eta], 33),
    (&ALL, 63),
  ];
  for (elements, want) in cases {
    assert_eq!(Elements::of(elements), Elements(want), "{elements:?}");
  }
  assert_eq!(Elements::of(&ALL), Elements::ALL);
}

/// What a builder holds, to compare with an expectation.
#[derive(Debug, PartialEq)]
struct Config {
  name: String,
  total: u64,
  stderr: &'static str,
  ci_mode: Option<bool>,
  disabled: bool,
  reverse: bool,
  refresh_rate: Duration,
  elements: Elements,
}

impl Config {
  fn of(progress: &Progress) -> Self {
    let stderr = match progress.stderr {
      Output::Inherit => "inherit",
      Output::Null => "null",
      Output::Writer(_) => "writer",
    };
    Self {
      name: progress.name.clone(),
      total: progress.total,
      stderr,
      ci_mode: progress.ci_mode,
      disabled: progress.disabled,
      reverse: progress.reverse,
      refresh_rate: progress.refresh_rate,
      elements: progress.elements,
    }
  }

  fn defaults() -> Self {
    Self {
      name: String::new(),
      total: 0,
      stderr: "inherit",
      ci_mode: None,
      disabled: false,
      reverse: false,
      refresh_rate: DEFAULT_REFRESH_RATE,
      elements: Elements::ALL,
    }
  }
}

/// A builder call: name, the call and the expected builder.
type ConfigCase = (&'static str, fn(Progress) -> Progress, Config);

#[test]
fn progress_has_defaults_and_the_last_call_wins() {
  let cases: Vec<ConfigCase> = vec![
    ("no options", |p| p, Config::defaults()),
    ("name", |p| p.name("pkg"), Config { name: "pkg".to_owned(), ..Config::defaults() }),
    ("total", |p| p.total(42), Config { total: 42, ..Config::defaults() }),
    (
      "last total wins",
      |p| p.total(42).total(7),
      Config { total: 7, ..Config::defaults() },
    ),
    (
      "stderr null",
      |p| p.stderr(Output::Null),
      Config { stderr: "null", ..Config::defaults() },
    ),
    (
      "stderr writer",
      |p| p.stderr(Output::writer(Vec::new())),
      Config { stderr: "writer", ..Config::defaults() },
    ),
    (
      "CI mode on",
      |p| p.ci_mode(true),
      Config { ci_mode: Some(true), ..Config::defaults() },
    ),
    (
      "CI mode off",
      |p| p.ci_mode(false),
      Config { ci_mode: Some(false), ..Config::defaults() },
    ),
    (
      "last CI mode wins, off after on",
      |p| p.ci_mode(true).ci_mode(false),
      Config { ci_mode: Some(false), ..Config::defaults() },
    ),
    (
      "last CI mode wins, on after off",
      |p| p.ci_mode(false).ci_mode(true),
      Config { ci_mode: Some(true), ..Config::defaults() },
    ),
    (
      "no progress bar",
      |p| p.no_progress(true),
      Config { disabled: true, ..Config::defaults() },
    ),
    ("reverse", |p| p.reverse(true), Config { reverse: true, ..Config::defaults() }),
    (
      "refresh rate",
      |p| p.refresh_rate(Duration::from_secs(1)),
      Config { refresh_rate: Duration::from_secs(1), ..Config::defaults() },
    ),
    (
      "a zero refresh rate is the default",
      |p| p.refresh_rate(ms(10)).refresh_rate(Duration::ZERO),
      Config::defaults(),
    ),
    (
      "elements",
      |p| p.elements(&[Element::Bar, Element::Bytes]),
      Config {
        elements: Elements::of(&[Element::Bytes, Element::Bar]),
        ..Config::defaults()
      },
    ),
    (
      "elements without arguments select an empty set",
      |p| p.elements(&[]),
      Config { elements: Elements(0), ..Config::defaults() },
    ),
    (
      "last elements call wins",
      |p| p.elements(&[Element::Bytes]).elements(&[Element::Eta]),
      Config { elements: Elements::of(&[Element::Eta]), ..Config::defaults() },
    ),
  ];
  for (name, build, want) in cases {
    assert_eq!(Config::of(&build(Progress::new())), want, "{name}");
  }
  assert_eq!(Config::of(&Progress::default()), Config::defaults());
}

#[tokio::test(start_paused = true)]
async fn bars_without_output_pass_data_through() {
  let token = CancellationToken::new();
  let buf = SharedBuf::default();
  let bars = [
    Progress::new().ci_mode(true).stderr(Output::writer(buf.clone())).elements(&[]),
    Progress::new().stderr(Output::writer(buf.clone())).no_progress(true).elements(&ALL),
    Progress::new().ci_mode(true).stderr(Output::Null),
  ]
  .map(|progress| progress.start(&token));
  for bar in &bars {
    assert!(matches!(bar.inner, Inner::Noop));
    exercise(bar).await;
    let mut writer = bar.wrap_writer(Probe::default());
    writer.write_all(b"hello").await.expect("the probe accepts writes");
    writer.shutdown().await.expect("the probe shuts down");
    let probe = writer.into_inner();
    assert_eq!((probe.data.as_slice(), probe.shut), (&b"hello"[..], true));
    bar.finish(Some(&io::Error::other("boom")));
  }
  tokio::time::sleep(Duration::from_secs(1)).await;
  assert_eq!(buf.text(), "");
}

#[tokio::test(start_paused = true)]
async fn start_draws_the_full_line_by_default() {
  let (bar, _) = ci_with(Progress::new());
  assert_eq!(shared(&bar).lock().elements, Elements::ALL);
  exercise(&bar).await;
}

#[tokio::test(start_paused = true)]
async fn inherited_stderr_is_checked_for_a_terminal() {
  let token = CancellationToken::new();
  let bar = Progress::new().start_with(&token, || false);
  assert!(matches!(bar.inner, Inner::Ci(_)));
  bar.finish(None);
  let terminal = Progress::new().start_with(&token, || true);
  assert!(matches!(terminal.inner, Inner::Terminal(..)));
  drop(terminal);
  let detected = Progress::new().start(&token);
  assert_eq!(
    matches!(detected.inner, Inner::Terminal(..)),
    io::IsTerminal::is_terminal(&io::stderr())
  );
  drop(detected);
  tokio::task::yield_now().await;
}

#[tokio::test(start_paused = true)]
async fn terminal_mode_draws_into_a_writer() {
  let buf = SharedBuf::default();
  let token = CancellationToken::new();
  let bar = Progress::new()
    .ci_mode(false)
    .total(10)
    .elements(&[Element::Bytes])
    .stderr(Output::writer(buf.clone()))
    .start(&token);
  bar.add_bytes(5);
  sleep(ms(149)).await;
  assert_eq!(buf.text(), "");
  sleep(ms(5)).await;
  assert_eq!(buf.text(), "5B/10B");
  bar.finish(None);
  tokio::task::yield_now().await;
  assert_eq!(buf.text(), "5B/10B\r\x1b[2K5B/10B\n");
}

tokio::task_local! {
  pub(super) static SCREEN: Terminal;
}

pub(crate) async fn with_test_stderr(
  out: SharedBuf,
  task: impl std::future::Future<Output = ()>,
) {
  SCREEN.scope(Terminal::new(Box::new(out), || Some(80)), task).await;
}

#[test]
fn terminal_line_rejects_invalid_utf8_without_writing() {
  let (screen, out, _) = display(20);
  let mut lines = Lines(screen);
  let error = lines.write(&[0xff]).expect_err("invalid UTF-8 is rejected");
  assert_eq!(error.kind(), io::ErrorKind::InvalidData);
  assert_eq!(out.text(), "");
}

#[tokio::test(start_paused = true)]
async fn process_lines_go_above_the_active_block() {
  let (screen, out, _) = display(20);
  SCREEN
    .scope(screen, async {
      let token = CancellationToken::new();
      let a = bytes("a").ci_mode(false).start(&token);
      let b = bytes("b").start_with(&token, || true);
      a.add_bytes(1);
      b.add_bytes(2);
      sleep(ms(155)).await;
      super::println("notice");
      super::log_line(&mut Output::Inherit, "alarm\n");
      let ci = bytes("unused").ci_mode(true).start(&token);
      ci.add_bytes(8);
      shared(&ci).frame(Instant::now());
      assert_eq!(
        out.text(),
        concat!(
          "a 1B\nb 2B",
          "\r\x1b[1A\x1b[Jnotice\na 1B\nb 2B",
          "\r\x1b[1A\x1b[Jalarm\na 1B\nb 2B",
          "\r\x1b[1A\x1b[J8B\na 1B\nb 2B",
        )
      );
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn retry_writes_above_the_inherited_terminal_block() {
  let (screen, out, _) = display(20);
  SCREEN
    .scope(screen, async {
      let token = CancellationToken::new();
      let bars: Vec<_> = [("a", 1), ("b", 2)]
        .into_iter()
        .map(|(name, count)| {
          let bar = bytes(name).ci_mode(false).start(&token);
          bar.add_bytes(count);
          bar
        })
        .collect();
      sleep(ms(155)).await;
      let backoff = crate::retry::Backoff::new()
        .initial(ms(1))
        .step(ms(1))
        .cap(ms(1))
        .max_retries_time(ms(1));
      assert_eq!(bars.len(), 2);
      let retry = crate::retry::Retry::new("operation").backoff(backoff);
      let mut count = 0;
      retry
        .run(&token, || {
          count += 1;
          let first = count == 1;
          async move {
            if first { Err(crate::retry::Failure::Retry("failure")) } else { Ok(()) }
          }
        })
        .await
        .expect("the retry succeeds");
      assert_eq!(
        out.text(),
        concat!(
          "a 1B\nb 2B\r\x1b[1A\x1b[J",
          "==> operation failed: failure, sleep 1ms, elapsed 0ns of 1ms\n",
          "a 1B\nb 2B"
        )
      );
    })
    .await;
}

#[tokio::test]
async fn forced_inherited_terminal_sanitizes_download_retry() {
  use crate::net::tests::{Server, text};
  use futures_util::FutureExt as _;
  let server =
    Server::start(|_| async { text(503, "bad\u{1b}[2J\r\nline") }.boxed()).await;
  let dir = tempfile::tempdir().unwrap();
  let (screen, out, _) = display(40);
  SCREEN
    .scope(screen, async {
      let backoff = crate::retry::Backoff::new()
        .initial(ms(1))
        .step(ms(1))
        .cap(ms(1))
        .max_retries_time(ms(1));
      let result =
        crate::fetch::Download::new(server.url("/").as_str(), dir.path().join("file"))
          .proxy(crate::net::Proxy::Direct)
          .name("name\u{1b}[31m\r\nline")
          .ci_mode(false)
          .backoff(backoff)
          .run(&CancellationToken::new())
          .await;
      assert!(result.is_err());
    })
    .await;
  let output = out.text();
  let retry = output.split("==> ").nth(1).expect("retry is logged");
  assert!(retry.starts_with("name [31m\nline: download failed:"), "{output:?}");
  assert!(retry.contains("bad [2J\nline, sleep"), "{output:?}");
}

#[test]
fn terminal_handles_idle_and_dropped_runtimes() {
  for cancel in [false, true] {
    let first =
      tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
    let second =
      tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
    let (screen, out, _) = display(20);
    let token = CancellationToken::new();
    let bar = first.block_on(async {
      tokio::time::pause();
      let bar = attach(bytes("a"), &screen, &token);
      bar.add_bytes(1);
      tokio::task::yield_now().await;
      bar
    });
    let neighbor = second.block_on(async {
      tokio::time::pause();
      let neighbor = attach(bytes("b"), &screen, &CancellationToken::new());
      neighbor.add_bytes(2);
      tokio::task::yield_now().await;
      sleep(ms(155)).await;
      neighbor
    });
    assert_eq!(out.text(), "a 1B\nb 2B");
    first.block_on(async {
      tokio::time::advance(ms(155)).await;
      tokio::task::yield_now().await;
    });
    assert_eq!(out.text(), "a 1B\nb 2B");
    if cancel {
      token.cancel();
      second.block_on(async {
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;
      });
    } else {
      drop(first);
    }
    bar.finish(None);
    let final_row = if cancel { "" } else { "a 1B\n" };
    assert_eq!(out.text(), format!("a 1B\nb 2B\r\x1b[1A\x1b[J{final_row}b 2B"));
    drop(neighbor);
  }
}

#[tokio::test(start_paused = true)]
async fn terminal_zero_bytes_finish_as_data_not_a_waiting_frame() {
  for failed in [false, true] {
    let (screen, out, _) = display(if failed { 22 } else { 13 });
    let config = Progress::new().elements(&[Element::Bytes, Element::Bar]);
    let bar = attach(config, &screen, &CancellationToken::new());
    let error = io::Error::other("failed");
    bar.finish(failed.then_some(&error as &dyn std::error::Error));
    let mark = if failed { " [failed]" } else { "" };
    assert_eq!(out.text(), format!("0B -#O=-     {mark}\n"));
  }
}

fn display(width: u16) -> (Terminal, SharedBuf, Arc<AtomicU16>) {
  let buf = SharedBuf::default();
  let cols = Arc::new(AtomicU16::new(width));
  let source = Arc::clone(&cols);
  let screen =
    Terminal::new(Box::new(buf.clone()), move || Some(source.load(Ordering::Relaxed)));
  (screen, buf, cols)
}

fn attach(config: Progress, screen: &Terminal, token: &CancellationToken) -> Bar {
  config.start_on(token, || true, |_| screen.clone())
}

fn bytes(name: &str) -> Progress {
  Progress::new().name(name).elements(&[Element::Bytes])
}

#[tokio::test(start_paused = true)]
async fn block_uses_the_shortest_period_and_moves_finals_above_neighbors() {
  let (screen, out, _) = display(20);
  let token = CancellationToken::new();
  let a = attach(bytes("a").refresh_rate(ms(200)), &screen, &token);
  a.add_bytes(1);
  sleep(ms(20)).await;
  let b = attach(bytes("b").refresh_rate(ms(50)), &screen, &token);
  b.add_bytes(2);
  screen.fire(b.data().unwrap());
  assert_eq!(out.text(), "");
  sleep(ms(35)).await;
  let mut want = String::from("a 1B\nb 2B");
  assert_eq!(out.text(), want);
  let c = attach(bytes("c").refresh_rate(ms(200)), &screen, &token);
  c.add_bytes(3);
  sleep(ms(50)).await;
  want.push_str("\r\x1b[1A\x1b[Ja 1B\nb 2B\nc 3B");
  assert_eq!(out.text(), want);
  screen.message("line\r\nnext\t\x1b\n", false);
  want.push_str("\r\x1b[2A\x1b[Jline\nnext  \na 1B\nb 2B\nc 3B");
  assert_eq!(out.text(), want);
  b.finish(None);
  b.finish(Some(&io::Error::other("too late")));
  want.push_str("\r\x1b[2A\x1b[Jb 2B\na 1B\nc 3B");
  sleep(ms(100)).await;
  assert_eq!(out.text(), want);
  drop(a);
  want.push_str("\r\x1b[1A\x1b[Jc 3B");
  c.add_bytes(1);
  sleep(ms(100)).await;
  want.push_str("\r\x1b[2Kc 4B");
  c.finish(None);
  want.push_str("\r\x1b[2Kc 4B\n");
  assert_eq!(out.text(), want);
  screen.message("after\t\n", false);
  want.push_str("after\t\n");
  let again = attach(bytes(""), &screen, &token);
  again.finish(None);
  assert_eq!(out.text(), want + "0B\n");
}

#[tokio::test(start_paused = true)]
async fn resize_reflows_the_old_text_and_drops_only_the_empty_bar() {
  let (screen, out, cols) = display(16);
  let config = Progress::new()
    .name("界e\u{301}")
    .total(10)
    .elements(&[Element::Bar, Element::Percent]);
  let bar = attach(config, &screen, &CancellationToken::new());
  bar.add_bytes(5);
  sleep(ms(155)).await;
  let mut want = String::from("界e\u{301} [==>--]  50%");
  assert_eq!(out.text(), want);
  for (width, repaint) in [
    (10, "\r\x1b[1A\x1b[J界e\u{301}  50%"),
    (4, "\r\x1b[1A\x1b[J界e\u{301}  50%"),
    (3, "\r\x1b[2A\x1b[J界e\u{301}  50%"),
    (16, "\r\x1b[2K界e\u{301} [==>--]  50%"),
    (0, "\r\x1b[2K界e\u{301} [==>--]  50%"),
  ] {
    cols.store(width, Ordering::Relaxed);
    sleep(ms(150)).await;
    want.push_str(repaint);
    assert_eq!(out.text(), want, "width {width}");
  }
  drop(bar);
  assert_eq!(out.text(), want + "\r\x1b[2K");
  for (line, width, n) in [
    ("界界界", 3, 3),
    ("aa界界", 3, 3),
    ("界界", 1, 2),
    ("e\u{301}e\u{301}", 1, 2),
    ("abcdef", 3, 2),
  ] {
    assert_eq!(rows(line, width), n, "{line}");
  }
}

#[test]
fn composed_emoji_groups_wrap_whole() {
  for (line, width, expected) in [
    ("👋🏽", 1, 1),
    ("👋🏽👋🏽", 1, 2),
    ("👋🏽👋🏽", 2, 2),
    ("👋🏽👋🏽", 3, 2),
    ("a👋🏽b", 1, 3),
    ("a👋🏽b", 2, 3),
    ("a👋🏽b", 3, 2),
    ("🏽a", 1, 2),
    ("👩‍💻", 1, 1),
    ("👩‍💻👩‍💻", 1, 2),
  ] {
    assert_eq!(rows(line, width), expected, "{line:?} at {width}");
  }
}

#[tokio::test(start_paused = true)]
async fn contextual_width_controls_redraw_after_resize() {
  assert_eq!(rows("سلام 1B", 3), 2);
  assert_eq!(rows("سلام", 2), 2);
  assert_eq!(rows("سلا", 2), 1);
  assert_eq!(rows("سلا界", 3), 2);
  assert_eq!(rows("e\u{301}界", 2), 2);
  for (line, width, expected) in [
    ("a⌚\u{fe0e}界", 2, 2),
    ("⌚\u{fe0e}a界", 2, 2),
    ("a⌚\u{fe0e}界", 1, 3),
    ("a⌚\u{fe0f}界", 2, 3),
    ("\u{301}a\u{301}界", 2, 2),
    ("界\u{301}a", 1, 2),
  ] {
    assert_eq!(rows(line, width), expected, "{line:?} at {width}");
  }
  for (name, initial, resized, repaint) in [
    ("سلام", 6, 3, "\r\x1b[3A\x1b[J"),
    ("a⌚\u{fe0e}界", 10, 2, "\r\x1b[5A\x1b[J"),
    ("👋🏽", 10, 1, "\r\x1b[7A\x1b[J"),
  ] {
    let (screen, out, cols) = display(initial);
    let token = CancellationToken::new();
    let bars = [name, "b"].map(|item| attach(bytes(item), &screen, &token));
    bars[0].add_bytes(1);
    bars[1].add_bytes(2);
    sleep(ms(155)).await;
    let frame = format!("{name} 1B\nb 2B");
    assert_eq!(out.text(), frame);
    cols.store(resized, Ordering::Relaxed);
    sleep(ms(150)).await;
    assert_eq!(out.text(), format!("{frame}{repaint}{frame}"));
  }
}

#[tokio::test(start_paused = true)]
async fn terminal_wave_survives_zero_columns_and_an_interleaved_ci_line() {
  let (screen, out, cols) = display(12);
  let token = CancellationToken::new();
  let config = Progress::new().name("z").elements(&[Element::Bytes, Element::Bar]);
  let bar = attach(config, &screen, &token);
  sleep(ms(155)).await;
  let mut want = String::from("z -#O=-     ");
  assert_eq!(out.text(), want);
  let mut ci =
    State::new(Box::new(Lines(screen.clone())), 4, Elements::ALL, false, Instant::now());
  ci.print("CI");
  want.push_str("\r\x1b[2KCI\nz -#O=-     ");
  assert_eq!(out.text(), want);
  cols.store(5, Ordering::Relaxed);
  bar.add_bytes(1);
  sleep(ms(150)).await;
  want.push_str("\r\x1b[2A\x1b[Jz 1B");
  assert_eq!(out.text(), want);
  cols.store(15, Ordering::Relaxed);
  sleep(ms(150)).await;
  want.push_str("\r\x1b[2Kz 1B -#O=-     ");
  assert_eq!(out.text(), want);
  bar.finish(None);
  assert_eq!(out.text(), want + "\r\x1b[2Kz 1B -#O=-     \n");
}

#[tokio::test(start_paused = true)]
async fn terminal_finals_use_current_bytes_total_and_failure_not_error_text() {
  let (screen, out, _) = display(12);
  let token = CancellationToken::new();
  let mut want = String::new();
  for (total, count, failed, line) in [
    (10, 10, false, "10B/10B\n"),
    (10, 0, true, "0B/10B [failed]\n"),
    (10_000, 5000, false, "4.9K/9.8K\n"),
    (200, 1, false, "1B/200B\n"),
    (0, 0, false, "0B\n"),
    (0, 2_147_483_657, false, "2.0G\n"),
  ] {
    let bar = attach(bytes(""), &screen, &token);
    bar.set_total(12);
    bar.set_total(total);
    bar.add_bytes(0);
    bar.add_bytes(count);
    let error = io::Error::other("private detail");
    bar.finish(failed.then_some(&error as &dyn std::error::Error));
    want.push_str(line);
    assert_eq!(out.text(), want);
  }
  let eta = || Progress::new().elements(&[Element::Eta]);
  attach(eta(), &screen, &token).finish(None);
  attach(eta().name("a\n\x1bb"), &screen, &token).finish(None);
  attach(eta(), &screen, &token).finish(Some(&io::Error::other("oops")));
  assert_eq!(out.text(), want + "a  b\n[failed]\n");
}

#[tokio::test(start_paused = true)]
async fn terminal_finals_keep_the_selected_elements_without_bar_or_bytes() {
  for (elements, present, absent) in [
    (
      &[Element::Percent, Element::Bytes][..],
      &["100B/100B", "100%"][..],
      &["[", "ETA"][..],
    ),
    (
      &[Element::Eta, Element::Bar, Element::Speed, Element::Elapsed][..],
      &["0:00:00", "[0B/s]", "[="][..],
      &["100B", "%", "ETA"][..],
    ),
  ] {
    let (screen, out, _) = display(40);
    let config = Progress::new().total(100).elements(elements);
    let bar = attach(config, &screen, &CancellationToken::new());
    bar.add_bytes(100);
    bar.finish(None);
    let result = out.text();
    for value in present {
      assert!(result.contains(value), "missing {value:?}: {result:?}");
    }
    for value in absent {
      assert!(!result.contains(value), "unexpected {value:?}: {result:?}");
    }
  }
}

#[tokio::test(start_paused = true)]
async fn terminal_streams_count_data_and_keep_the_speed_after_size_changes() {
  let (screen, out, _) = display(15);
  let token = CancellationToken::new();
  let config =
    Progress::new().name("up").reverse(true).total(10).elements(&[Element::Bar]);
  let bar = attach(config, &screen, &token);
  let mut reader = bar.wrap_reader(&b"hello"[..]);
  let mut payload = Vec::new();
  reader.read_to_end(&mut payload).await.unwrap();
  assert_eq!(payload, b"hello");
  sleep(ms(155)).await;
  let mut writer = bar.wrap_writer(Vec::new());
  writer.write_all(&payload).await.unwrap();
  assert_eq!(writer.into_inner(), payload);
  bar.finish(None);
  assert_eq!(out.text(), "up [----<=====]\r\x1b[2Kup [==========]\n");
  for use_writer in [false, true] {
    let (screen, output, _) = display(40);
    let config = Progress::new().refresh_rate(ms(1000)).elements(&[
      Element::Bytes,
      Element::Speed,
      Element::Percent,
    ]);
    let bar = attach(config, &screen, &token);
    let mut writer = bar.wrap_writer(Vec::new());
    for _ in 0..2 {
      if use_writer {
        writer.write_all(b"hello").await.unwrap();
      } else {
        bar.add_bytes(5);
      }
      tokio::task::yield_now().await;
      tokio::time::advance(ms(1000)).await;
      tokio::task::yield_now().await;
      bar.set_total(20);
    }
    bar.set_total(0);
    bar.finish(None);
    assert_eq!(
      output.text(),
      "5B [0B/s]\r\x1b[2K10B/20B [5B/s]  50%\r\x1b[2K10B [5B/s]\n"
    );
    if use_writer {
      assert_eq!(writer.into_inner(), b"hellohello");
    }
  }
}

#[tokio::test(start_paused = true)]
async fn canceled_terminal_registrations_leave_no_task_or_output() {
  let (screen, out, _) = display(10);
  for early in [true, false] {
    let token = CancellationToken::new();
    if early {
      token.cancel();
    }
    let bar = bytes("a").start_on(
      &token,
      || true,
      |_| {
        token.cancel();
        screen.clone()
      },
    );
    assert!(matches!(bar.inner, Inner::Noop));
    exercise(&bar).await;
  }
  for _ in 0..200 {
    let token = CancellationToken::new();
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let other = token.clone();
    let ready = Arc::clone(&barrier);
    let cancel = std::thread::spawn(move || {
      ready.wait();
      other.cancel();
    });
    barrier.wait();
    let bar = attach(bytes(""), &screen, &token);
    let state = bar.data().map(Arc::downgrade);
    cancel.join().unwrap();
    exercise(&bar).await;
    drop(bar);
    sleep(ms(1)).await;
    assert!(state.is_none_or(|state| state.upgrade().is_none()));
  }
  assert_eq!(out.text(), "");
  let (screen, out, _) = display(20);
  let neighbor = attach(bytes("neighbor"), &screen, &CancellationToken::new());
  neighbor.add_bytes(1);
  sleep(ms(155)).await;
  for _ in 0..200 {
    let token = CancellationToken::new();
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let ready = Arc::clone(&barrier);
    let other = token.clone();
    let cancel = std::thread::spawn(move || {
      ready.wait();
      other.cancel();
    });
    barrier.wait();
    let bar = attach(bytes("racing"), &screen, &token);
    cancel.join().unwrap();
    tokio::task::yield_now().await;
    drop(bar);
    screen.message("check\n", true);
    assert!(out.text().ends_with(concat!("\r\x1b[2K", "check\nneighbor 1B")));
  }
  drop(neighbor);
  let (screen, out, _) = display(10);
  let first = CancellationToken::new();
  let a = attach(bytes("a"), &screen, &first);
  let b = attach(bytes("b"), &screen, &CancellationToken::new());
  a.add_bytes(1);
  b.add_bytes(2);
  sleep(ms(155)).await;
  first.cancel();
  sleep(ms(5)).await;
  assert_eq!(out.text(), "a 1B\nb 2B\r\x1b[1A\x1b[Jb 2B");
  exercise(&a).await;
  drop(b);
  assert_eq!(out.text(), "a 1B\nb 2B\r\x1b[1A\x1b[Jb 2B\r\x1b[2K");
}

#[tokio::test(start_paused = true)]
async fn raw_terminal_starts_each_line_in_column_zero() {
  use super::terminal::needs_carriage_return;
  use rustix::termios::OutputModes;
  assert!(!needs_carriage_return(None));
  assert!(needs_carriage_return(Some(OutputModes::empty())));
  assert!(needs_carriage_return(Some(OutputModes::OPOST)));
  assert!(needs_carriage_return(Some(OutputModes::ONLCR)));
  assert!(!needs_carriage_return(Some(OutputModes::OPOST | OutputModes::ONLCR)));
  for raw in [false, true] {
    let out = SharedBuf::default();
    let screen = Terminal::with_raw_newlines(Box::new(out.clone()), || Some(4), raw);
    let token = CancellationToken::new();
    let a = attach(bytes("a"), &screen, &token);
    let b = attach(bytes("b"), &screen, &token);
    a.add_bytes(1);
    b.add_bytes(2);
    sleep(ms(155)).await;
    let nl = if raw { "\n\r" } else { "\n" };
    let mut expected = format!("a 1B{nl}b 2B");
    assert_eq!(out.text(), expected);
    let mut lines = Lines(screen.clone());
    lines.write_all(b"CI\n").unwrap();
    write!(expected, "\r\x1b[1A\x1b[JCI{nl}a 1B{nl}b 2B").unwrap();
    assert_eq!(out.text(), expected);
    a.finish(None);
    write!(expected, "\r\x1b[1A\x1b[Ja 1B{nl}b 2B").unwrap();
    assert_eq!(out.text(), expected);
    sleep(ms(150)).await;
    expected.push_str("\r\x1b[2Kb 2B");
    assert_eq!(out.text(), expected);
  }
}

#[derive(Clone)]
struct LimitedTerminalWriter {
  out: SharedBuf,
  remaining: Arc<std::sync::atomic::AtomicUsize>,
  fail_flush: Arc<std::sync::atomic::AtomicBool>,
}

impl Write for LimitedTerminalWriter {
  fn write(&mut self, data: &[u8]) -> io::Result<usize> {
    let left = self.remaining.load(Ordering::Relaxed);
    if left == 0 {
      return Err(io::Error::from(io::ErrorKind::WouldBlock));
    }
    let written = left.min(data.len());
    self.out.write_all(&data[..written])?;
    self.remaining.fetch_sub(written, Ordering::Relaxed);
    Ok(written)
  }

  fn flush(&mut self) -> io::Result<()> {
    if self.fail_flush.load(Ordering::Relaxed) {
      Err(io::Error::other("flush failed"))
    } else {
      Ok(())
    }
  }
}

struct LimitedTerminal {
  screen: Terminal,
  out: SharedBuf,
  remaining: Arc<std::sync::atomic::AtomicUsize>,
}

impl LimitedTerminal {
  fn new(limit: usize) -> Self {
    let out = SharedBuf::default();
    let remaining = Arc::new(std::sync::atomic::AtomicUsize::new(limit));
    let writer = LimitedTerminalWriter {
      out: out.clone(),
      remaining: Arc::clone(&remaining),
      fail_flush: Arc::new(std::sync::atomic::AtomicBool::new(false)),
    };
    Self { screen: Terminal::new(Box::new(writer), || Some(20)), out, remaining }
  }
}

struct InterruptedTerminalWriter {
  out: SharedBuf,
  calls: usize,
}

impl Write for InterruptedTerminalWriter {
  fn write(&mut self, data: &[u8]) -> io::Result<usize> {
    self.calls += 1;
    if self.calls == 1 || self.calls == 3 {
      return Err(io::Error::from(io::ErrorKind::Interrupted));
    }
    let count = data.len().min(2);
    self.out.write_all(&data[..count])?;
    Ok(count)
  }

  fn flush(&mut self) -> io::Result<()> {
    Ok(())
  }
}

#[test]
fn terminal_retries_interrupted_writes_without_repeating_prefixes() {
  let out = SharedBuf::default();
  let writer = InterruptedTerminalWriter { out: out.clone(), calls: 0 };
  let screen = Terminal::new(Box::new(writer), || Some(20));
  screen.message("hello\n", true);
  assert_eq!(out.text(), "hello\n");
}

#[tokio::test(start_paused = true)]
async fn interrupted_escape_is_canceled_before_message() {
  let LimitedTerminal { screen, out, remaining } = LimitedTerminal::new(usize::MAX);
  let bar = attach(bytes("a"), &screen, &CancellationToken::new());
  bar.add_bytes(1);
  sleep(ms(155)).await;
  remaining.store(2, Ordering::Relaxed);
  screen.message("ignored\n", true);
  remaining.store(usize::MAX, Ordering::Relaxed);
  screen.message("[2J\n", true);
  assert_eq!(out.text(), "a 1B\r\x1b\x18[2J\na 1B");
}

#[tokio::test(start_paused = true)]
async fn terminal_cancels_every_partial_control_sequence() {
  for (names, erase, partial) in [
    (&["a"][..], "\r\x1b[2K", &[2, 3, 4][..]),
    (&["a", "b"][..], "\r\x1b[1A\x1b[J", &[2, 3, 4, 6, 7][..]),
  ] {
    for count in 1..=erase.len() {
      let LimitedTerminal { screen, out, remaining } = LimitedTerminal::new(usize::MAX);
      let bars: Vec<_> = names
        .iter()
        .map(|name| {
          let bar = attach(bytes(name), &screen, &CancellationToken::new());
          bar.add_bytes(1);
          bar
        })
        .collect();
      sleep(ms(155)).await;
      let frame =
        names.iter().map(|name| format!("{name} 1B")).collect::<Vec<_>>().join("\n");
      assert_eq!(out.text(), frame);
      remaining.store(count, Ordering::Relaxed);
      screen.message("lost\n", true);
      remaining.store(0, Ordering::Relaxed);
      screen.message("also lost\n", true);
      remaining.store(usize::MAX, Ordering::Relaxed);
      screen.message("[2J\n", true);
      let prefix = &erase[..count];
      let cancel = if partial.contains(&count) { "\x18" } else { "" };
      assert_eq!(out.text(), format!("{frame}{prefix}{cancel}[2J\n{frame}"));
      drop(bars);
    }
  }
  let LimitedTerminal { screen, out, remaining } = LimitedTerminal::new(2);
  screen.message("hello\n", true);
  remaining.store(usize::MAX, Ordering::Relaxed);
  screen.message("next\n", true);
  assert_eq!(out.text(), concat!("he", "next\n"));
}

#[tokio::test(start_paused = true)]
async fn terminal_write_failures_preserve_only_known_geometry() {
  let out = SharedBuf::default();
  let remaining = Arc::new(std::sync::atomic::AtomicUsize::new(usize::MAX));
  let fail_flush = Arc::new(std::sync::atomic::AtomicBool::new(false));
  let mut writer = LimitedTerminalWriter {
    out: out.clone(),
    remaining: Arc::clone(&remaining),
    fail_flush: Arc::clone(&fail_flush),
  };
  let screen = Terminal::new(Box::new(writer.clone()), || Some(20));
  let token = CancellationToken::new();
  let bars: Vec<_> = [("a", 1), ("b", 2)]
    .into_iter()
    .map(|(name, count)| {
      let bar = attach(bytes(name), &screen, &token);
      bar.add_bytes(count);
      bar
    })
    .collect();
  sleep(ms(155)).await;
  assert_eq!(out.text(), "a 1B\nb 2B");
  remaining.store(0, Ordering::Relaxed);
  bars[0].finish(None);
  remaining.store(usize::MAX, Ordering::Relaxed);
  screen.message("ok\n", true);
  assert_eq!(out.text(), "a 1B\nb 2B\r\x1b[1A\x1b[Jok\nb 2B");
  remaining.store(2, Ordering::Relaxed);
  screen.message("partial\n", true);
  remaining.store(usize::MAX, Ordering::Relaxed);
  screen.message("next\n", true);
  assert_eq!(out.text(), "a 1B\nb 2B\r\x1b[1A\x1b[Jok\nb 2B\r\x1b\x18next\nb 2B");
  fail_flush.store(true, Ordering::Relaxed);
  screen.message("flush\n", true);
  fail_flush.store(false, Ordering::Relaxed);
  screen.message("after\n", true);
  assert!(out.text().ends_with("\r\x1b[2Kflush\nb 2B\r\x1b[2Kafter\nb 2B"));
  let out = SharedBuf::default();
  writer.out = out.clone();
  let screen = Terminal::new(Box::new(writer), || Some(20));
  attach(bytes("done"), &screen, &token).finish(None);
  let a = attach(bytes("a"), &screen, &token);
  let b = attach(bytes("b"), &screen, &token);
  a.add_bytes(1);
  b.add_bytes(2);
  remaining.store(0, Ordering::Relaxed);
  sleep(ms(155)).await;
  remaining.store(usize::MAX, Ordering::Relaxed);
  screen.message("ok\n", true);
  assert_eq!(out.text(), "done 0B\nok\na 1B\nb 2B");
}

#[tokio::test(start_paused = true)]
async fn terminal_writer_defaults_and_errors() {
  for missing in [None, Some(0)] {
    let buf = SharedBuf::default();
    let screen = Terminal::new(Box::new(buf.clone()), move || missing);
    let config = Progress::new().elements(&[Element::Percent]);
    let bar = attach(config, &screen, &CancellationToken::new());
    sleep(ms(155)).await;
    assert_eq!(buf.text(), wave_of(80));
    drop(bar);
  }
  let bar = bytes("")
    .ci_mode(false)
    .stderr(Output::writer(FailingWriter))
    .refresh_rate(Duration::MAX)
    .start(&CancellationToken::new());
  tokio::task::yield_now().await;
  bar.finish(None);
}

#[tokio::test(start_paused = true)]
async fn ci_switches_from_unknown_to_known_size() {
  let (bar, buf) = ci(0, &[Element::Percent, Element::Bytes]);
  let now = Instant::now();
  bar.add_bytes(512);
  shared(&bar).frame(now);
  shared(&bar).frame(now);
  bar.set_total(1024);
  shared(&bar).frame(now);
  bar.finish(None);
  tokio::task::yield_now().await;
  // go-lib-ci printed the last line a second time as the final one.
  assert_eq!(buf.text(), "512B\n512B/1.0K  50%\n");
}

#[tokio::test(start_paused = true)]
async fn forward_and_reverse_bars_mirror_each_other() {
  let mut outputs = Vec::new();
  for reverse in [false, true] {
    let (bar, buf) = ci_with(Progress::new().total(4096).reverse(reverse));
    let now = Instant::now();
    bar.add_bytes(1024);
    shared(&bar).frame(now);
    bar.add_bytes(1024);
    shared(&bar).frame(now);
    bar.finish(None);
    tokio::task::yield_now().await;
    outputs.push(buf.text());
  }
  let (forward, reverse) = (&outputs[0], &outputs[1]);
  assert_eq!(forward.lines().count(), reverse.lines().count());
  assert!(forward.contains("[===") && forward.contains(">-"), "{forward}");
  assert!(reverse.contains("-<") && reverse.contains("===]"), "{reverse}");
}

#[tokio::test(start_paused = true)]
async fn writer_wrapper_reaches_100_percent() {
  let (bar, buf) = ci(10_000, &ALL);
  let now = Instant::now();
  let mut writer = bar.wrap_writer(Vec::new());
  writer.write_all(&[b'y'; 5000]).await.expect("in-memory writes succeed");
  shared(&bar).frame(now);
  writer.write_all(&[b'y'; 5000]).await.expect("in-memory writes succeed");
  writer.shutdown().await.expect("in-memory writers shut down");
  shared(&bar).frame(now);
  bar.finish(None);
  let text = buf.text();
  assert!(text.lines().last().is_some_and(|line| line.contains("100%")), "{text}");
  assert_eq!(writer.into_inner().len(), 10_000);
}

#[tokio::test(start_paused = true)]
async fn tiny_transfers_print_no_lone_100_percent() {
  let (bar, buf) = ci(0, &ALL);
  bar.set_total(10);
  let mut reader = bar.wrap_reader(&b"0123456789"[..]);
  let mut data = Vec::new();
  reader.read_to_end(&mut data).await.expect("in-memory reads succeed");
  bar.finish(None);
  let (small, small_buf) = ci(10, &ALL);
  small.add_bytes(10);
  small.finish(None);
  tokio::task::yield_now().await;
  assert_eq!(data.len(), 10);
  assert!(!buf.text().contains("100%"), "{}", buf.text());
  assert!(!small_buf.text().contains("100%"), "{}", small_buf.text());
}

#[tokio::test(start_paused = true)]
async fn a_printed_100_percent_is_not_repeated() {
  let (bar, buf) = ci(4096, &ALL);
  let now = Instant::now();
  bar.add_bytes(1024);
  shared(&bar).frame(now);
  bar.add_bytes(3072);
  shared(&bar).frame(now);
  bar.finish(None);
  assert_eq!(buf.text().matches("100%").count(), 1, "{}", buf.text());
}

#[tokio::test(start_paused = true)]
async fn ticker_prints_a_frame_every_100_ms() {
  let (bar, buf) = ci(0, &ALL);
  tokio::task::yield_now().await;
  assert_eq!(buf.text(), "", "the first frame comes after a period");
  tokio::time::sleep(ms(250)).await;
  let mut wave = Wave::new();
  let first = wave.render(LINE_WIDTH, true);
  let second = wave.render(LINE_WIDTH, true);
  assert_eq!(buf.text(), format!("{first}\n{second}\n"));
  bar.finish(None);
}

#[tokio::test(start_paused = true)]
async fn frames_stop_on_cancel_finish_and_drop() {
  for stop in ["cancel", "finish", "drop"] {
    let token = CancellationToken::new();
    let buf = SharedBuf::default();
    let mut bar = Some(
      Progress::new().ci_mode(true).stderr(Output::writer(buf.clone())).start(&token),
    );
    let inner = Arc::clone(shared(bar.as_ref().expect("the bar is alive")));
    tokio::time::sleep(ms(150)).await;
    let before = buf.text();
    assert_eq!(before.lines().count(), 1, "{stop}");
    match stop {
      "cancel" => token.cancel(),
      "finish" => bar.as_ref().expect("the bar is alive").finish(None),
      _ => bar = None,
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(buf.text(), before, "{stop}");
    assert_eq!(
      inner.lock().stopped,
      stop != "cancel",
      "{stop}: a late tick must not draw"
    );
    if let Some(bar) = &bar {
      exercise(bar).await;
    }
  }
}

#[tokio::test(start_paused = true)]
async fn dropping_a_bar_ends_the_frames_task_and_releases_the_writer() {
  let held = Arc::new(());
  let bar = Progress::new()
    .ci_mode(true)
    .stderr(Output::writer(Held(Arc::clone(&held))))
    .start(&CancellationToken::new());
  tokio::time::sleep(ms(150)).await;
  assert_eq!(Arc::strong_count(&held), 2, "the bar holds the writer while it lives");
  drop(bar);
  tokio::time::sleep(FRAME_PERIOD).await;
  assert_eq!(Arc::strong_count(&held), 1, "the task is gone and so is the writer");
}

#[tokio::test(start_paused = true)]
async fn finishing_a_bar_ends_the_frames_task() {
  let (bar, _) = ci(0, &ALL);
  tokio::time::sleep(ms(150)).await;
  assert_eq!(Arc::strong_count(shared(&bar)), 2, "the task shares the state");
  bar.finish(None);
  tokio::time::sleep(FRAME_PERIOD).await;
  assert_eq!(Arc::strong_count(shared(&bar)), 1, "only the bar keeps the state");
}

#[tokio::test(start_paused = true)]
async fn a_stalled_runtime_gets_one_frame_not_a_burst() {
  let (bar, buf) = ci(0, &ALL);
  tokio::task::yield_now().await;
  tokio::time::advance(ms(1050)).await;
  for _ in 0..3 {
    tokio::task::yield_now().await;
  }
  assert_eq!(buf.text().lines().count(), 1, "{}", buf.text());
  tokio::time::advance(FRAME_PERIOD).await;
  for _ in 0..3 {
    tokio::task::yield_now().await;
  }
  assert_eq!(buf.text().lines().count(), 2, "frames go on every period: {}", buf.text());
  bar.finish(None);
}

#[tokio::test(start_paused = true)]
async fn lines_reach_a_buffered_writer_at_once() {
  let buf = SharedBuf::default();
  let bar = Progress::new()
    .ci_mode(true)
    .total(1024)
    .elements(&[Element::Bytes, Element::Percent])
    .stderr(Output::writer(io::BufWriter::new(buf.clone())))
    .start(&CancellationToken::new());
  bar.add_bytes(512);
  shared(&bar).frame(Instant::now());
  assert_eq!(buf.text(), "512B/1.0K  50%\n");
  bar.add_bytes(512);
  bar.finish(None);
  assert_eq!(buf.text(), "512B/1.0K  50%\n1.0K/1.0K 100%\n");
}

#[tokio::test(start_paused = true)]
async fn a_new_size_prints_a_line_in_the_next_frame() {
  let (bar, buf) = ci(1000, &[Element::Bytes, Element::Percent]);
  let now = Instant::now();
  bar.add_bytes(500);
  shared(&bar).frame(now);
  bar.add_bytes(500);
  bar.set_total(2000);
  shared(&bar).frame(now + ms(100));
  assert_eq!(buf.text(), "500B/1000B  50%\n1000B/2.0K  50%\n");
  bar.finish(None);
}

#[tokio::test(start_paused = true)]
async fn dropping_a_bar_with_bytes_prints_no_final_line() {
  let data: Vec<u8> = (0..=255).cycle().take(3072).collect();
  let (bar, buf) = ci(4096, &ALL);
  let mut body = bar.wrap_reader(&data[..]);
  bar.add_bytes(1024);
  shared(&bar).frame(Instant::now());
  let before = buf.text();
  assert_eq!(before.lines().count(), 1, "{before}");
  let mut got = vec![0_u8; 1024];
  body.read_exact(&mut got).await.expect("in-memory reads succeed");
  drop(bar);
  tokio::time::sleep(Duration::from_secs(1)).await;
  assert_eq!(buf.text(), before);
  body.read_to_end(&mut got).await.expect("reads pass after drop");
  assert_eq!(got, data);
  assert_eq!(buf.text(), before);
}

#[tokio::test(start_paused = true)]
async fn lines_are_written_whole_one_per_call() {
  let sink = CallSink::default();
  let bar = Progress::new()
    .ci_mode(true)
    .total(2048)
    .stderr(Output::writer(sink.clone()))
    .start(&CancellationToken::new());
  tokio::time::sleep(ms(150)).await;
  bar.add_bytes(1024);
  shared(&bar).frame(Instant::now());
  bar.add_bytes(1024);
  bar.finish(None);
  let calls = sink.0.lock().expect("sink lock is not poisoned").clone();
  assert!(calls.len() >= 3, "{calls:?}");
  for call in &calls {
    assert!(call.ends_with('\n') && call.matches('\n').count() == 1, "{call:?}");
  }
}

#[tokio::test(start_paused = true)]
async fn the_final_line_does_not_depend_on_the_error() {
  let failure = io::Error::other("boom");
  let cases = [
    ("a full transfer", 1024, 512, 512, "100%"),
    ("a partial transfer", 1024, 512, 256, " 75%"),
    ("an unknown size", 0, 512, 512, "1.0K "),
  ];
  for (name, total, first, more, last) in cases {
    let mut outputs = Vec::new();
    for error in [None, Some(&failure as &dyn std::error::Error)] {
      let (bar, buf) = ci(total, &ALL);
      bar.add_bytes(first);
      shared(&bar).frame(Instant::now());
      bar.add_bytes(more);
      bar.finish(error);
      outputs.push(buf.text());
    }
    assert_eq!(outputs[0].lines().count(), 2, "{name}: {}", outputs[0]);
    assert!(outputs[0].lines().last().is_some_and(|line| line.contains(last)), "{name}");
    assert_eq!(outputs[0], outputs[1], "{name}");
  }
}

#[tokio::test(start_paused = true)]
async fn ci_frames_ignore_the_refresh_rate() {
  let rates = [Some(ms(10)), None, Some(ms(150)), Some(Duration::from_secs(1))];
  for rate in rates {
    let progress =
      rate.map_or_else(Progress::new, |rate| Progress::new().refresh_rate(rate));
    let (bar, buf) = ci_with(progress);
    tokio::time::sleep(ms(1050)).await;
    assert_eq!(buf.text().lines().count(), 10, "{rate:?}: {}", buf.text());
    bar.finish(None);
  }
}

#[tokio::test(start_paused = true)]
async fn methods_stay_safe_on_a_canceled_token() {
  let token = CancellationToken::new();
  token.cancel();
  let buf = SharedBuf::default();
  let bar = Progress::new()
    .ci_mode(true)
    .total(100)
    .stderr(Output::writer(buf.clone()))
    .start(&token);
  exercise(&bar).await;
  bar.finish(None);
  let token = CancellationToken::new();
  let live =
    Progress::new().ci_mode(true).total(100).stderr(Output::writer(buf)).start(&token);
  live.add_bytes(50);
  token.cancel();
  tokio::time::sleep(Duration::from_secs(1)).await;
  exercise(&live).await;
}

#[tokio::test(start_paused = true)]
async fn reader_counts_bytes_and_passes_errors() {
  let (bar, _) = ci(0, &ALL);
  let mut reader = bar.wrap_reader(&b"hello"[..]);
  let mut buf = [0; 5];
  assert_eq!(reader.read(&mut buf).await.expect("in-memory reads succeed"), 5);
  assert_eq!(count(&bar), 5);
  assert_eq!(reader.read(&mut [0_u8; 0]).await.expect("empty reads succeed"), 0);
  assert_eq!(count(&bar), 5);
  assert_eq!(reader.into_inner(), b"");
  let error =
    bar.wrap_reader(ErrReader).read(&mut buf).await.expect_err("the reader fails");
  assert_eq!(error.to_string(), "ci-boom");
  assert_eq!(count(&bar), 5);
  bar.finish(None);
}

#[tokio::test(start_paused = true)]
async fn reader_ignores_bytes_of_a_failed_read() {
  let (bar, _) = ci(0, &ALL);
  let mut buf = [0; 8];
  let error =
    bar.wrap_reader(PartialErrReader).read(&mut buf).await.expect_err("the read fails");
  assert_eq!(error.to_string(), "half-way");
  assert_eq!(count(&bar), 0);
  bar.finish(None);
}

#[tokio::test(start_paused = true)]
async fn writer_counts_written_bytes_and_forwards_flush_and_shutdown() {
  let (bar, _) = ci(0, &ALL);
  let mut writer = bar.wrap_writer(Probe::default());
  writer.write_all(b"hello").await.expect("the probe accepts writes");
  writer.flush().await.expect("the probe flushes");
  writer.shutdown().await.expect("the probe shuts down");
  assert_eq!(count(&bar), 5);
  let probe = writer.into_inner();
  assert_eq!(
    (probe.data.as_slice(), probe.flushed, probe.shut),
    (&b"hello"[..], true, true)
  );
  let mut failing = bar.wrap_writer(Probe { fail: true, ..Probe::default() });
  failing.write_all(b"x").await.expect_err("the probe fails");
  assert_eq!(count(&bar), 5);
  bar.add_bytes(42);
  assert_eq!(count(&bar), 47);
  bar.add_bytes(u64::MAX);
  assert_eq!(count(&bar), u64::MAX, "the counter saturates");
  bar.set_total(555);
  assert_eq!(shared(&bar).lock().total, 555);
  bar.finish(None);
}

#[tokio::test(start_paused = true)]
async fn writer_counts_only_the_bytes_the_writer_accepted() {
  let (bar, _) = ci(0, &ALL);
  let mut writer = bar.wrap_writer(Probe { limit: Some(2), ..Probe::default() });
  assert_eq!(writer.write(b"hello").await.expect("the probe accepts writes"), 2);
  assert_eq!(count(&bar), 2);
  assert_eq!(writer.write(b"x").await.expect("the probe accepts writes"), 1);
  assert_eq!(count(&bar), 3);
  assert_eq!(writer.into_inner().data, b"hex");
  bar.finish(None);
}

#[test]
fn recording_bar_keeps_finish_errors() {
  let (bar, finishes) = recording_bar();
  bar.add_bytes(1);
  bar.set_total(2);
  assert!(bar.wrap_reader(&b""[..]).shared.is_none());
  bar.finish(None);
  bar.finish(Some(&io::Error::other("boom")));
  let finishes = finishes.lock().expect("finishes lock is not poisoned");
  assert_eq!(*finishes, [None, Some("boom".to_owned())]);
}

#[tokio::test(start_paused = true)]
async fn write_errors_are_ignored() {
  let token = CancellationToken::new();
  let bar = Progress::new()
    .ci_mode(true)
    .total(10)
    .stderr(Output::writer(FailingWriter))
    .start(&token);
  shared(&bar).frame(Instant::now());
  bar.add_bytes(5);
  shared(&bar).frame(Instant::now());
  bar.add_bytes(5);
  bar.finish(None);
  tokio::task::yield_now().await;
}

#[test]
fn new_state_writes_nothing() {
  for total in [0, 1024] {
    let (state, buf, start) = new_state(total, &ALL);
    assert_eq!(state.total, total);
    assert_eq!((state.wave.tick, state.wave.pos, state.wave.step), (150, 0, 1));
    assert_eq!(state.started_at, start);
    assert!(!state.stopped);
    assert_eq!(buf.text(), "");
  }
}

struct FinishCase {
  name: &'static str,
  total: u64,
  count: u64,
  printed: bool,
  complete: bool,
  shown: (u64, u64),
  compose: Option<u64>,
  elements: &'static [Element],
  want: &'static str,
}

const BYTES_PERCENT: &[Element] = &[Element::Bytes, Element::Percent];

const FINISH_CASES: [FinishCase; 11] = [
  FinishCase {
    name: "a full transfer after a partial line prints 100%",
    total: 1024,
    count: 1024,
    printed: true,
    complete: false,
    shown: (512, 1024),
    compose: None,
    elements: BYTES_PERCENT,
    want: "1.0K/1.0K 100%\n",
  },
  FinishCase {
    name: "a partial transfer that moved on prints its percentage",
    total: 1024,
    count: 768,
    printed: true,
    complete: false,
    shown: (512, 1024),
    compose: None,
    elements: BYTES_PERCENT,
    want: "768B/1.0K  75%\n",
  },
  FinishCase {
    name: "a partial transfer unchanged since the last line prints nothing",
    total: 1024,
    count: 512,
    printed: true,
    complete: false,
    shown: (512, 1024),
    compose: None,
    elements: BYTES_PERCENT,
    want: "",
  },
  FinishCase {
    name: "new bytes print a line that looks like the last one",
    total: 1000,
    count: 502,
    printed: true,
    complete: false,
    shown: (501, 1000),
    compose: None,
    elements: &[Element::Percent],
    want: " 50%\n",
  },
  FinishCase {
    name: "no bytes print nothing",
    total: 0,
    count: 0,
    printed: true,
    complete: false,
    shown: (0, 0),
    compose: Some(0),
    elements: BYTES_PERCENT,
    want: "",
  },
  FinishCase {
    name: "a known size without a prior line prints nothing",
    total: 1024,
    count: 1024,
    printed: false,
    complete: false,
    shown: (0, 0),
    compose: None,
    elements: BYTES_PERCENT,
    want: "",
  },
  FinishCase {
    name: "a printed 100% is not repeated",
    total: 1024,
    count: 1024,
    printed: true,
    complete: true,
    shown: (1024, 1024),
    compose: None,
    elements: BYTES_PERCENT,
    want: "",
  },
  FinishCase {
    name: "an empty final line is not printed",
    total: 1024,
    count: 1024,
    printed: true,
    complete: false,
    shown: (512, 1024),
    compose: None,
    elements: &[Element::Eta],
    want: "",
  },
  FinishCase {
    name: "an unknown size prints the bytes that changed",
    total: 0,
    count: 2048,
    printed: false,
    complete: false,
    shown: (0, 0),
    compose: Some(1024),
    elements: BYTES_PERCENT,
    want: "2.0K\n",
  },
  FinishCase {
    name: "an unknown size unchanged since the last line prints nothing",
    total: 0,
    count: 2048,
    printed: false,
    complete: false,
    shown: (0, 0),
    compose: Some(2048),
    elements: BYTES_PERCENT,
    want: "",
  },
  FinishCase {
    name: "an unknown size without a prior line prints nothing",
    total: 0,
    count: 2048,
    printed: false,
    complete: false,
    shown: (0, 0),
    compose: None,
    elements: BYTES_PERCENT,
    want: "",
  },
];

#[test]
fn finish_prints_a_final_line_only_when_it_adds_something() {
  for case in &FINISH_CASES {
    let (mut state, buf, start) = new_state(case.total, case.elements);
    state.last_print = case.printed.then_some(start);
    state.last_complete = case.complete;
    state.last_shown = case.shown;
    if let Some(bytes) = case.compose {
      state.last_compose = Some(start);
      state.last_compose_bytes = bytes;
    }
    state.finish(case.count, start);
    assert_eq!(buf.text(), case.want, "{}", case.name);
    state.finish(case.count + 1, start);
    state.frame(case.count + 1, start + Duration::from_secs(5));
    assert_eq!(buf.text(), case.want, "{}: nothing after the first finish", case.name);
  }
}

#[test]
fn a_new_size_after_100_percent_prints_its_own_progress() {
  let (mut state, buf, start) = new_state(10, BYTES_PERCENT);
  state.frame(5, start);
  state.frame(10, start);
  state.set_total(20);
  state.set_total(20);
  state.finish(20, start);
  assert_eq!(buf.text(), "5B/10B  50%\n10B/10B 100%\n20B/20B 100%\n");
}

#[test]
fn frame_picks_the_wave_the_unknown_or_the_known_size_line() {
  let bar = "[=================>-----------------]";
  let cases = [
    ("zero counter prints a wave line", 1024, 0, wave_of(LINE_WIDTH)),
    (
      "bytes with an unknown size print the bytes and a wave",
      0,
      512,
      format!("512B 0:00:00 [0B/s] {}", wave_of(59)),
    ),
    (
      // go-lib-ci prints `ETA 0:00:00` while the speed is unknown, q9.
      "bytes with a known size print a pv line",
      1024,
      512,
      format!("512B/1.0K 0:00:00 [0B/s] {bar}  50% ETA -:--:--"),
    ),
  ];
  for (name, total, count, want) in cases {
    let (mut state, buf, start) = new_state(total, &ALL);
    state.frame(count, start);
    assert_eq!(buf.text(), format!("{want}\n"), "{name}");
  }
}

/// A speed update: name, speed and base sample (offset in ms, bytes) before it, the
/// bytes and offset in ms of the update, and the expected speed, base offset and bytes.
type SpeedCase = (&'static str, f64, Option<(u64, u64)>, (u64, u64), (f64, u64, u64));

const SPEED_CASES: [SpeedCase; 7] = [
  ("the first call sets the base without a speed", 0.0, None, (0, 0), (0.0, 0, 0)),
  ("the first call keeps the bytes as the base", 0.0, None, (700, 0), (0.0, 0, 700)),
  ("zero dt leaves the speed untouched", 0.0, Some((0, 0)), (1000, 0), (0.0, 0, 0)),
  (
    "the first rate is taken as is",
    0.0,
    Some((0, 0)),
    (1000, 1000),
    (1000.0, 1000, 1000),
  ),
  (
    "a later rate is averaged with alpha 1 - e^-dt",
    500.0,
    Some((0, 1000)),
    (3000, 1000),
    (1_448.180_838_242_842_8, 1000, 3000),
  ),
  (
    "a longer dt weights the new rate more",
    500.0,
    Some((0, 0)),
    (2000, 2000),
    (932.332_358_372_432_3, 2000, 2000),
  ),
  (
    "a negative instantaneous rate only decays the speed",
    500.0,
    Some((0, 1000)),
    (0, 1000),
    (183.939_720_585_721_2, 1000, 0),
  ),
];

#[test]
fn speed_is_an_average_with_a_one_second_time_constant() {
  for (name, speed, base, (bytes, at), (want, want_at, want_bytes)) in SPEED_CASES {
    let (mut state, _, start) = new_state(0, &ALL);
    state.speed = speed;
    if let Some((base_at, base_bytes)) = base {
      state.speed_at = Some(start + ms(base_at));
      state.speed_bytes = base_bytes;
    }
    state.update_speed(bytes, start + ms(at));
    assert!((state.speed - want).abs() < 1e-6, "{name}: {}", state.speed);
    assert_eq!(state.speed_at, Some(start + ms(want_at)), "{name}");
    assert_eq!(state.speed_bytes, want_bytes, "{name}");
  }
}

#[test]
fn frames_show_the_go_speed_average_and_elapsed_time() {
  let (mut state, buf, start) = new_state(0, &[Element::Elapsed, Element::Speed]);
  for (at, bytes) in [(0, MIB), (1000, 2 * MIB), (2000, 5 * MIB), (3500, 23 * MIB / 4)] {
    state.frame(bytes, start + ms(at));
  }
  assert_eq!(
    buf.text(),
    "0:00:00 [0B/s]\n0:00:01 [1.0M/s]\n0:00:02 [2.3M/s]\n0:00:03 [915K/s]\n"
  );
}

#[test]
fn elapsed_time_counts_from_the_start_and_drops_fractions() {
  let (mut state, buf, start) = new_state(1024, &[Element::Bytes, Element::Elapsed]);
  state.frame(512, start + ms(1900));
  state.frame(600, start + ms(3000));
  state.finish(768, start + ms(3700));
  assert_eq!(buf.text(), "512B/1.0K 0:00:01\n600B/1.0K 0:00:03\n768B/1.0K 0:00:03\n");
  let (mut state, buf, start) = new_state(0, &[Element::Bytes, Element::Elapsed]);
  state.frame(2048, start + ms(1900));
  state.finish(4096, start + ms(3700));
  assert_eq!(buf.text(), "2.0K 0:00:01\n4.0K 0:00:03\n");
}

#[test]
fn unknown_size_lines_walk_the_wave_on_like_go() {
  let (mut state, buf, start) = new_state(0, &[Element::Bar]);
  state.frame(0, start);
  state.frame(512, start + ms(100));
  state.frame(512, start + ms(200));
  state.frame(512, start + ms(1200));
  let want = ["-##=-#", " #=#=-#", " ##=#=-#"].map(|line| format!("{line:<79}\n"));
  assert_eq!(buf.text(), want.concat());
}

/// A known-size line due check: name, elements, the last line (ms ago, step, complete)
/// and the bytes and size of this one; the last line is absent before the first one.
type PvCase =
  (&'static str, &'static [Element], Option<(u64, usize, bool)>, (u64, u64), bool);

const PERCENT: &[Element] = &[Element::Percent];

const PV_CASES: [PvCase; 10] = [
  ("the first call always prints", &ALL, None, (500, 1000), true),
  (
    "a bar advance forces a line within the second",
    &ALL,
    Some((0, 0, false)),
    (900, 1000),
    true,
  ),
  (
    "a stale entry older than a second prints",
    PERCENT,
    Some((2000, 50, false)),
    (500, 1000),
    true,
  ),
  (
    "the same step within a second is suppressed",
    PERCENT,
    Some((999, 50, false)),
    (500, 1000),
    false,
  ),
  (
    "a duplicate 100 percent after a printed 100 percent is suppressed",
    &ALL,
    Some((2000, 0, true)),
    (1000, 1000),
    false,
  ),
  (
    "without the bar the same integer percent is suppressed",
    PERCENT,
    Some((0, 50, false)),
    (505, 1000),
    false,
  ),
  (
    "without the bar a new integer percent prints",
    PERCENT,
    Some((0, 50, false)),
    (510, 1000),
    true,
  ),
  (
    "100 percent after a partial line prints",
    &ALL,
    Some((0, 0, false)),
    (1000, 1000),
    true,
  ),
  ("a first line at 100 percent is not printed", &ALL, None, (1000, 1000), false),
  (
    "an empty line is not printed",
    &[Element::Eta],
    Some((2000, 0, false)),
    (1000, 1000),
    false,
  ),
];

#[test]
fn known_size_lines_follow_the_bar_and_the_clock() {
  for (name, elements, last, (count, total), want) in PV_CASES {
    let (mut state, buf, start) = new_state(total, elements);
    let now = start + Duration::from_secs(5);
    if let Some((ago, step, complete)) = last {
      state.last_print = Some(now - ms(ago));
      state.last_step = Some(step);
      state.last_complete = complete;
    }
    state.print_pv_if_changed(count, now);
    assert_eq!(!buf.text().is_empty(), want, "{name}: {}", buf.text());
    if want {
      assert_eq!(state.last_print, Some(now), "{name}");
      assert_eq!(state.last_shown, (count, total), "{name}");
    }
  }
}

#[test]
fn lines_without_the_bar_follow_the_integer_percentage() {
  let (mut state, buf, start) = new_state(1000, &[Element::Percent]);
  state.print_pv_if_changed(500, start);
  state.print_pv_if_changed(505, start);
  state.print_pv_if_changed(510, start);
  state.print_pv_if_changed(996, start);
  assert_eq!(buf.text(), " 50%\n 51%\n 99%\n");
  let (mut state, buf, start) = new_state(1000, &[Element::Eta]);
  state.print_pv_if_changed(500, start);
  state.print_pv_if_changed(1000, start);
  assert_eq!(buf.text(), "ETA -:--:--\n", "an empty line is not printed");
  assert_eq!(state.last_shown, (500, 1000));
}

/// A go-lib-ci example: name, reverse, elements, line and step.
type PvExample = (&'static str, bool, &'static [Element], &'static str, usize);

const PV_EXAMPLES: [PvExample; 13] = [
  (
    "full reversed",
    true,
    &ALL,
    "109M/112M 0:00:01 [78.7M/s] [<===============================]  97% ETA 0:00:00",
    31,
  ),
  (
    "full forward",
    false,
    &ALL,
    "109M/112M 0:00:01 [78.7M/s] [===============================>]  97% ETA 0:00:00",
    31,
  ),
  (
    "without bar",
    true,
    &[Element::Eta, Element::Percent, Element::Speed, Element::Elapsed, Element::Bytes],
    "109M/112M 0:00:01 [78.7M/s]  97% ETA 0:00:00",
    97,
  ),
  (
    "without bytes and bar",
    true,
    &[Element::Elapsed, Element::Speed, Element::Percent, Element::Eta],
    "0:00:01 [78.7M/s]  97% ETA 0:00:00",
    97,
  ),
  (
    "elapsed speed and ETA",
    true,
    &[Element::Elapsed, Element::Speed, Element::Eta],
    "0:00:01 [78.7M/s] ETA 0:00:00",
    97,
  ),
  (
    "elapsed percent and ETA",
    true,
    &[Element::Elapsed, Element::Percent, Element::Eta],
    "0:00:01  97% ETA 0:00:00",
    97,
  ),
  ("bytes and ETA", true, &[Element::Eta, Element::Bytes], "109M/112M ETA 0:00:00", 97),
  ("only bytes", false, &[Element::Bytes], "109M/112M", 97),
  ("only elapsed", false, &[Element::Elapsed], "0:00:01", 97),
  ("only speed", false, &[Element::Speed], "[78.7M/s]", 97),
  (
    "only bar",
    false,
    &[Element::Bar],
    "[==========================================================================>--]",
    74,
  ),
  ("only percent", false, &[Element::Percent], " 97%", 97),
  ("only ETA", false, &[Element::Eta], "ETA 0:00:00", 97),
];

#[test]
fn pv_line_matches_the_go_lib_ci_examples() {
  for (name, reverse, elements, want, step) in PV_EXAMPLES {
    let (state, now) = example(reverse, elements);
    assert_eq!(state.pv_line(109 * MIB, now), (want.to_owned(), step), "{name}");
  }
}

/// An edge line: name, speed, bytes, size, elements and line.
type PvEdge = (&'static str, f64, u64, u64, &'static [Element], &'static str);

const PV_EDGES: [PvEdge; 9] = [
  (
    "unknown speed",
    0.0,
    512,
    1024,
    &[Element::Percent, Element::Eta],
    " 50% ETA -:--:--",
  ),
  ("a byte per second is still unknown", 1.0, 512, 1024, &[Element::Eta], "ETA -:--:--"),
  (
    "a known speed gives an estimate",
    1024.0,
    256,
    1024,
    &[Element::Percent, Element::Eta],
    " 25% ETA 0:00:00",
  ),
  (
    "a complete transfer hides ETA",
    0.0,
    1024,
    1024,
    &[Element::Percent, Element::Eta],
    "100%",
  ),
  (
    "more bytes than the size clamp to 100%",
    0.0,
    2048,
    1024,
    &[Element::Bytes, Element::Percent],
    "1.0K/1.0K 100%",
  ),
  ("99.6% is floored", 0.0, 996, 1000, &[Element::Percent], " 99%"),
  ("29 of 100 is 29%", 0.0, 29, 100, &[Element::Percent], " 29%"),
  (
    "a huge size keeps a long estimate",
    2.0,
    1,
    u64::MAX,
    &[Element::Eta],
    "ETA 2562047788015215:30:08",
  ),
  (
    "a huge unfinished size stays below 100%",
    0.0,
    u64::MAX - 1,
    u64::MAX,
    &[Element::Percent],
    " 99%",
  ),
];

#[test]
fn pv_line_handles_edges_of_speed_and_size() {
  for (name, speed, count, total, elements, want) in PV_EDGES {
    let (mut state, _, start) = new_state(total, elements);
    state.speed = speed;
    assert_eq!(state.pv_line(count, start).0, want, "{name}");
  }
  let (state, _, start) = new_state(1024, &ALL);
  let (line, filled) = state.pv_line(512, start);
  assert!(filled > 0 && line.contains("ETA"), "{line}");
}

#[test]
fn bar_draws_the_cursor_only_inside() {
  let cases = [
    (0, true, false, ">---"),
    (0, true, true, "---<"),
    (2, true, false, "==>-"),
    (2, true, true, "-<=="),
    (4, true, false, "===="),
    (4, true, true, "===="),
    (2, false, false, "==--"),
    (2, false, true, "--=="),
  ];
  for (filled, cursor, reverse, want) in cases {
    assert_eq!(bar(4, filled, cursor, reverse), want, "{filled}, {cursor}, {reverse}");
  }
}

#[test]
fn narrow_waves_keep_their_width() {
  for width in 0..=6 {
    let mut wave = Wave::new();
    for frame in 0..4 {
      assert_eq!(wave.render(width, true).len(), width, "width {width}, frame {frame}");
      assert!(wave.pos <= 1, "width {width}, frame {frame}: {}", wave.pos);
    }
  }
  // On a wide line the peak of the curve lands one column past the edge and is dropped.
  let line = Wave { tick: 50, ..Wave::new() }.render(1034, false);
  assert_eq!((line.len(), line.matches('#').count()), (1034, 3));
  // At width 6 the marker leaves one free column, so it turns at both edges at once.
  let mut wave = Wave::new();
  wave.render(6, true);
  assert_eq!((wave.pos, wave.step), (0, -1));
  wave.render(6, true);
  assert_eq!((wave.pos, wave.step), (0, 1));
}

/// A wave call: name, marker position and step before it, width, whether to advance, and
/// the expected line width, position, step and whether the tick moved.
type WaveCase =
  (&'static str, (isize, isize), (usize, bool), (usize, isize, isize, bool));

const WAVE_CASES: [WaveCase; 7] = [
  ("advance moves the tick and the marker", (0, 1), (79, true), (79, 1, 1, true)),
  ("no advance leaves the state intact", (0, 1), (79, false), (79, 0, 1, false)),
  ("the right edge does not panic", (73, 1), (79, false), (79, 73, 1, false)),
  ("a narrower line pulls the marker inside", (73, 1), (30, false), (30, 24, -1, false)),
  ("the marker turns at the right edge", (72, 1), (79, true), (79, 73, -1, true)),
  ("the marker turns at the left edge", (0, -1), (79, true), (79, 0, 1, true)),
  ("a line shorter than the marker has no marker", (0, 1), (4, false), (4, 0, 1, false)),
];

#[test]
fn wave_render_keeps_the_marker_inside() {
  for (name, (pos, step), (width, advance), (want_len, want_pos, want_step, moved)) in
    WAVE_CASES
  {
    let mut wave = Wave { pos, step, ..Wave::new() };
    assert_eq!(wave.render(width, advance).len(), want_len, "{name}");
    assert_eq!((wave.pos, wave.step), (want_pos, want_step), "{name}");
    assert_eq!(wave.tick != 150, moved, "{name}");
  }
  let mut wave = Wave::new();
  for frame in 0..LINE_WIDTH * 2 {
    wave.render(LINE_WIDTH, true);
    assert!((0..=73).contains(&wave.pos), "frame {frame}: {}", wave.pos);
  }
}

#[test]
fn wave_frames_match_go_lib_ci() {
  let frames: [(usize, &str); 10] = [
    (0, "-##=-#"),
    (1, " #=#=-#"),
    (2, " ##=#=-#"),
    (72, "                            #     #     #     #                         -=O=-"),
    (
      73,
      "                          #     #     #     #                            -=O=-",
    ),
    (74, "                        #    #     #     #                              -=O=-"),
    (75, "                      #    #     #     #                               -=O=-"),
    (76, "                   #     #     #     #                                -=O=-"),
    (77, "                 #     #    #     #                                  -=O=-"),
    (
      150,
      "   -=O=-                                                                 #  ###",
    ),
  ];
  let mut wave = Wave::new();
  let rendered: Vec<String> = (0..=150).map(|_| wave.render(LINE_WIDTH, true)).collect();
  for (frame, want) in frames {
    assert_eq!(rendered[frame], format!("{want:<79}"), "frame {frame}");
  }
  assert_eq!(wave_of(30), "-##=-                         ");
  assert_eq!(wave_of(5), "-#O=-");
}

#[test]
fn compose_line_shows_bytes_elapsed_speed_and_a_wave() {
  let cases: [(&str, &[Element], String); 7] = [
    ("only bytes", &[Element::Bytes], "109M".to_owned()),
    ("only elapsed", &[Element::Elapsed], "0:00:01".to_owned()),
    ("only speed", &[Element::Speed], "[78.7M/s]".to_owned()),
    ("only bar", &[Element::Bar], wave_of(LINE_WIDTH)),
    ("percent and ETA are hidden", &[Element::Percent, Element::Eta], String::new()),
    (
      "bytes and bar",
      &[Element::Bar, Element::Bytes],
      format!("109M {}", wave_of(LINE_WIDTH - 5)),
    ),
    ("full line", &ALL, format!("109M 0:00:01 [78.7M/s] {}", wave_of(LINE_WIDTH - 23))),
  ];
  for (name, elements, want) in cases {
    let (mut state, _, start) = new_state(0, elements);
    state.speed = SPEED;
    assert_eq!(
      state.compose_line(109 * MIB, start + Duration::from_secs(1)),
      want,
      "{name}"
    );
  }
}

#[test]
fn unknown_size_lines_come_once_per_second() {
  let cases: [(&str, &[Element], Option<u64>, bool); 4] = [
    ("the first line prints", &ALL, None, true),
    ("a line within a second is suppressed", &ALL, Some(999), false),
    ("a line a second later prints", &ALL, Some(1000), true),
    ("an empty line is not printed", &[Element::Percent, Element::Eta], None, false),
  ];
  for (name, elements, ago, printed) in cases {
    let (mut state, buf, start) = new_state(0, elements);
    let now = start + Duration::from_secs(5);
    let last = ago.map(|ago| now - ms(ago));
    state.last_compose = last;
    state.print_compose_if_due(512, now);
    assert_eq!(!buf.text().is_empty(), printed, "{name}");
    let want = if printed { (Some(now), 512) } else { (last, 0) };
    assert_eq!((state.last_compose, state.last_compose_bytes), want, "{name}");
  }
}

#[test]
fn human_bytes_keeps_at_most_four_digits() {
  let cases = [
    (0, true, "0B"),
    (1023, true, "1023B"),
    (1024, true, "1.0K"),
    (1536, true, "1.5K"),
    (100 * 1024, true, "100K"),
    (MIB, true, "1.0M"),
    (1 << 30, true, "1.0G"),
    (1 << 40, true, "1.0T"),
    (512 << 40, true, "512T"),
    (1 << 50, true, "1.0P"),
    (0, false, "0 B"),
    (1023, false, "1023 B"),
    (1024, false, "1.0 KiB"),
    (MIB, false, "1.0 MiB"),
    (1 << 30, false, "1.0 GiB"),
    (1_048_575, true, "1.0M"),
    (102_349, true, "100K"),
    (104_857_599, true, "100M"),
    (1_048_575, false, "1.0 MiB"),
    (u64::MAX, true, "16.0E"),
  ];
  for (n, short, want) in cases {
    assert_eq!(human_bytes(n, short), want, "{n}, short {short}");
  }
}

#[test]
fn duration_formats_hours_minutes_and_seconds() {
  let cases = [
    (0, "0:00:00"),
    (1, "0:00:01"),
    (66, "0:01:06"),
    (358, "0:05:58"),
    (3661, "1:01:01"),
    (1_000_000_000, "277777:46:40"),
  ];
  for (secs, want) in cases {
    assert_eq!(duration(secs), want, "{secs}");
  }
}

#[tokio::test(start_paused = true)]
async fn a_message_skips_bars_that_have_not_drawn_yet_and_empty_lines() {
  let (screen, out, _) = display(20);
  let token = CancellationToken::new();
  let fresh = attach(bytes("a"), &screen, &token);
  fresh.add_bytes(1);
  screen.message("hi\n", false);
  assert_eq!(out.text(), "hi\n");
  let silent = attach(Progress::new().elements(&[Element::Percent]), &screen, &token);
  silent.add_bytes(1);
  sleep(ms(155)).await;
  assert_eq!(out.text(), "hi\na 1B");
  drop(fresh);
  silent.finish(None);
  assert_eq!(out.text(), "hi\na 1B\r\x1b[2K");
}

#[tokio::test(start_paused = true)]
async fn attached_bars_pick_the_renderer_by_the_same_rules() {
  let (screen, out, _) = display(20);
  let token = CancellationToken::new();
  let ci = SharedBuf::default();
  let config = bytes("a").ci_mode(true).stderr(Output::writer(ci.clone()));
  attach(config, &screen, &token).add_bytes(1);
  assert!(matches!(
    attach(bytes("a").no_progress(true), &screen, &token).inner,
    Inner::Noop
  ));
  let null = attach(bytes("a").stderr(Output::Null), &screen, &token);
  assert!(matches!(null.inner, Inner::Noop));
  let canceled = CancellationToken::new();
  canceled.cancel();
  assert!(matches!(attach(bytes("a"), &screen, &canceled).inner, Inner::Noop));
  let plain = attach(bytes("a").stderr(Output::writer(ci)), &screen, &token);
  assert!(matches!(plain.inner, Inner::Ci(_)));
  SCREEN
    .scope(screen.clone(), async {
      let line = attach(bytes("b").ci_mode(true), &screen, &token);
      assert!(matches!(line.inner, Inner::Ci(_)));
    })
    .await;
  assert_eq!(out.text(), "");
}
