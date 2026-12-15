//! Tests of the progress bar; time is virtual, CI frames are driven by hand.

use std::io;
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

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
      |p| p.disabled(true),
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
    Progress::new().stderr(Output::writer(buf.clone())).disabled(true).elements(&ALL),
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
  // Whatever the real stderr is, it gets CI lines until the terminal renderer exists.
  let bar = Progress::new().start(&token);
  assert!(matches!(bar.inner, Inner::Ci(_)));
  bar.finish(None);
  let terminal = Progress::new().start_with(&token, || true);
  assert!(matches!(terminal.inner, Inner::Ci(_)));
  terminal.finish(None);
  tokio::task::yield_now().await;
}

#[tokio::test(start_paused = true)]
async fn terminal_mode_draws_ci_lines_into_a_writer() {
  let buf = SharedBuf::default();
  let token = CancellationToken::new();
  let bar = Progress::new()
    .ci_mode(false)
    .total(10)
    .elements(&[Element::Bytes])
    .stderr(Output::writer(buf.clone()))
    .start(&token);
  bar.add_bytes(5);
  shared(&bar).frame(Instant::now());
  bar.finish(None);
  tokio::task::yield_now().await;
  assert_eq!(buf.text(), "5B/10B\n");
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
