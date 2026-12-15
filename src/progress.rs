//! Progress bar for CI logs and terminals.
//!
//! [`Progress`] configures a bar, [`Progress::start`] draws it on stderr and
//! [`Bar::finish`] ends it. Bytes reach the bar through [`Bar::wrap_reader`],
//! [`Bar::wrap_writer`] or [`Bar::add_bytes`]:
//!
//! ```no_run
//! use ci::progress::Progress;
//! use tokio_util::sync::CancellationToken;
//!
//! # async fn upload<W>(token: CancellationToken, mut dst: W) -> std::io::Result<()>
//! # where
//! #   W: tokio::io::AsyncWrite + Unpin,
//! # {
//! let file = tokio::fs::File::open("package.deb").await?;
//! let size = file.metadata().await?.len();
//! let bar = Progress::new().name("package.deb").total(size).reverse(true).start(&token);
//! let mut body = bar.wrap_reader(file);
//! let result = tokio::io::copy(&mut body, &mut dst).await;
//! bar.finish(result.as_ref().err().map(|e| e as &dyn std::error::Error));
//! result.map(drop)
//! # }
//! ```
//!
//! In CI logs every frame is a separate line of up to 79 columns, like `pv` prints:
//!
//! ```text
//! 109M/112M 0:00:01 [78.7M/s] [===============================>]  97% ETA 0:00:00
//! ```
//!
//! Until the first bytes arrive, a wave runs across the line. While the size is unknown,
//! a line with the transferred bytes, elapsed time and speed followed by a wave comes
//! once per second.
//!
//! With a known size, a line comes when the bar grows by a cell, or without the bar when
//! the percentage changes, and at least once per second.
//!
//! In CI, [`Bar::finish`] adds a final line only after a line of the same size kind,
//! and only if the bytes or known size differ, even if the text looks the same. A short
//! transfer gets none.
//!
//! A 100% line is not repeated while the size is unchanged. Every [`Bar::set_total`]
//! call with a different size, even back to the earlier size, starts the lines over,
//! including the 100% line.
//!
//! On a terminal the bars on the process stderr redraw together at the shortest
//! active period, starting after one period. A name precedes even the waiting wave.
//!
//! Each finished bar leaves one final line above the others, even on a short transfer.
//! Before the first speed sample, a short transfer can finish with zero speed.
//!
//! Cancellation and dropping a bar remove it without a final line.
//!
//! Use [`println()`] for messages. Bypassing it, including with a child's inherited
//! stderr, can break the display.
//!
//! Each writer forced into terminal mode has its own block; separate writers targeting
//! the same screen cannot coordinate.
//!
//! The bar or wave fills the remaining columns and disappears when there is no room.
//! The rest wraps.
//!
//! Width comes from stderr on each redraw, falling back to the last valid width or 80
//! columns, always 80 for an explicit writer.
//!
//! Clean redraws require a block that fits vertically and a terminal that wraps old
//! lines again on resize. Complex emoji may wrap differently across terminals.
//!
//! Names show spaces for control characters.
//!
//! Frames are written from a Tokio task and the final line from [`Bar::finish`], both
//! best-effort: write errors are ignored, and the writer must not block. `finish` does
//! not wait for the task, but takes the lock the frames take and writes the final line
//! itself.

// cspell:ignore KMGTPE libm

use std::error::Error;
use std::io::{self, IsTerminal, Write};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::time::{self, Instant, MissedTickBehavior};
use tokio_util::sync::CancellationToken;

use crate::Output;

mod terminal;

use terminal::{Lines, Terminal};

/// Prints a message and a newline on the process stderr above any active bars.
/// On a terminal, line breaks are kept and other control characters become spaces.
/// Write errors are ignored, as for the bars themselves.
pub fn println(message: &str) {
  terminal::stderr_line(&format!("{message}\n"));
}

pub(crate) fn terminal_log_output(output: Output) -> Output {
  match output {
    Output::Inherit => Output::writer(Lines(terminal::stderr())),
    Output::Writer(writer) => Output::writer(Lines(Terminal::new(writer, || None))),
    Output::Null => Output::Null,
  }
}

pub(crate) fn log_line(output: &mut Output, line: &str) {
  match output {
    Output::Inherit => terminal::stderr_line(line),
    Output::Null => {}
    Output::Writer(writer) => {
      let _ = writer.write_all(line.as_bytes());
    }
  }
}

/// Redraw period of the terminal renderer when [`Progress::refresh_rate`] is not set.
pub const DEFAULT_REFRESH_RATE: Duration = Duration::from_millis(150);

const LINE_WIDTH: usize = 79;
const FRAME_PERIOD: Duration = Duration::from_millis(100);
const MARKER: &[u8] = b"-=O=-";
const MARKER_LEN: isize = 5;
const SINE_STEPS: usize = 200;
// The sine table of curl's fly() as go-lib-ci computes it, kept as numbers so the wave
// does not depend on the libm of the platform.
const SINE: [isize; SINE_STEPS] = [
  500_000, 515_705, 531_395, 547_054, 562_666, 578_217, 593_690, 609_071, 624_344,
  639_495, 654_508, 669_368, 684_062, 698_573, 712_889, 726_995, 740_876, 754_520,
  767_913, 781_041, 793_892, 806_453, 818_711, 830_655, 842_273, 853_553, 864_484,
  875_055, 885_256, 895_077, 904_508, 913_540, 922_163, 930_371, 938_153, 945_503,
  952_413, 958_877, 964_888, 970_440, 975_528, 980_146, 984_291, 987_958, 991_143,
  993_844, 996_057, 997_780, 999_013, 999_753, 1_000_000, 999_753, 999_013, 997_780,
  996_057, 993_844, 991_143, 987_958, 984_291, 980_146, 975_528, 970_440, 964_888,
  958_877, 952_413, 945_503, 938_153, 930_371, 922_163, 913_540, 904_508, 895_077,
  885_256, 875_055, 864_484, 853_553, 842_273, 830_655, 818_711, 806_453, 793_892,
  781_041, 767_913, 754_520, 740_876, 726_995, 712_889, 698_573, 684_062, 669_368,
  654_508, 639_495, 624_344, 609_071, 593_690, 578_217, 562_666, 547_054, 531_395,
  515_705, 500_000, 484_294, 468_604, 452_945, 437_333, 421_782, 406_309, 390_928,
  375_655, 360_504, 345_491, 330_631, 315_937, 301_426, 287_110, 273_004, 259_123,
  245_479, 232_086, 218_958, 206_107, 193_546, 181_288, 169_344, 157_726, 146_446,
  135_515, 124_944, 114_743, 104_922, 95_491, 86_459, 77_836, 69_628, 61_846, 54_496,
  47_586, 41_122, 35_111, 29_559, 24_471, 19_853, 15_708, 12_041, 8_856, 6_155, 3_942,
  2_219, 986, 246, 0, 246, 986, 2_219, 3_942, 6_155, 8_856, 12_041, 15_708, 19_853,
  24_471, 29_559, 35_111, 41_122, 47_586, 54_496, 61_846, 69_628, 77_836, 86_459, 95_491,
  104_922, 114_743, 124_944, 135_515, 146_446, 157_726, 169_344, 181_288, 193_546,
  206_107, 218_958, 232_086, 245_479, 259_123, 273_004, 287_110, 301_426, 315_937,
  330_631, 345_491, 360_504, 375_655, 390_928, 406_309, 421_782, 437_333, 452_945,
  468_604, 484_294,
];

/// One element of the progress line; selected elements always come in the order of the
/// variants.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Element {
  /// Bytes, `109M/112M`; only the transferred bytes, `109M`, while the size is unknown.
  Bytes,
  /// Elapsed time, `0:00:01`.
  Elapsed,
  /// Speed, `[78.7M/s]`.
  Speed,
  /// Bar, `[=====>---]`; a wave while the size is unknown.
  Bar,
  /// Completed percentage, ` 97%`; hidden while the size is unknown.
  Percent,
  /// Remaining time, `ETA 0:00:00`, or `ETA -:--:--` while the speed is unknown; hidden
  /// while the size is unknown and once the transfer is complete.
  Eta,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Elements(u8);

impl Elements {
  const ALL: Self = Self(0b11_1111);

  fn of(elements: &[Element]) -> Self {
    Self(elements.iter().fold(0, |set, &element| set | Self::bit(element)))
  }

  fn bit(element: Element) -> u8 {
    1 << element as u8
  }

  fn has(self, element: Element) -> bool {
    self.0 & Self::bit(element) != 0
  }
}

/// Builder of a progress bar; [`Progress::start`] starts drawing it.
pub struct Progress {
  name: String,
  total: u64,
  stderr: Output,
  ci_mode: Option<bool>,
  disabled: bool,
  reverse: bool,
  refresh_rate: Duration,
  elements: Elements,
}

impl Default for Progress {
  fn default() -> Self {
    Self {
      name: String::new(),
      total: 0,
      stderr: Output::Inherit,
      ci_mode: None,
      disabled: false,
      reverse: false,
      refresh_rate: DEFAULT_REFRESH_RATE,
      elements: Elements::ALL,
    }
  }
}

impl Progress {
  /// Returns a builder of the full line on the inherited stderr with an unknown size.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Sets the name the terminal renderer shows; CI lines do not show it.
  #[must_use]
  pub fn name(mut self, name: impl Into<String>) -> Self {
    self.name = name.into();
    self
  }

  /// Sets the full size in bytes; 0, the default, leaves the size unknown.
  #[must_use]
  pub fn total(mut self, total: u64) -> Self {
    self.total = total;
    self
  }

  /// Sets where the bar is drawn, [`Output::Inherit`] by default; [`Output::Null`]
  /// draws nothing.
  #[must_use]
  pub fn stderr(mut self, stderr: Output) -> Self {
    self.stderr = stderr;
    self
  }

  /// Forces CI lines (`true`) or the terminal renderer (`false`) for any stderr instead
  /// of the detection, which picks the terminal renderer only for an inherited stderr
  /// that is a terminal. An explicit writer defaults to CI lines.
  #[must_use]
  pub fn ci_mode(mut self, on: bool) -> Self {
    self.ci_mode = Some(on);
    self
  }

  /// Disables drawing: the bar and its wrappers then only pass the data through.
  #[must_use]
  pub fn no_progress(mut self, on: bool) -> Self {
    self.disabled = on;
    self
  }

  /// Fills the bar from the right, matching bytes that leave for the network; the wave
  /// is not affected.
  #[must_use]
  pub fn reverse(mut self, on: bool) -> Self {
    self.reverse = on;
    self
  }

  /// Sets the redraw period of the terminal renderer, [`DEFAULT_REFRESH_RATE`] by
  /// default or when zero; CI frames always come every 100 ms.
  #[must_use]
  pub fn refresh_rate(mut self, rate: Duration) -> Self {
    self.refresh_rate = if rate.is_zero() { DEFAULT_REFRESH_RATE } else { rate };
    self
  }

  /// Selects the elements of the line; their order and duplicates do not matter, and an
  /// empty set draws nothing. The full line is drawn by default.
  #[must_use]
  pub fn elements(mut self, elements: &[Element]) -> Self {
    self.elements = Elements::of(elements);
    self
  }

  /// Starts drawing the bar; this needs an active Tokio runtime.
  ///
  /// Frames come from a Tokio task, which stops on [`Bar::finish`], when the bar is
  /// dropped or when `token` is canceled; the methods of the bar stay safe after that.
  ///
  /// # Panics
  ///
  /// Outside a Tokio runtime, unless the bar draws nothing.
  #[must_use]
  pub fn start(self, token: &CancellationToken) -> Bar {
    self.start_with(token, || io::stderr().is_terminal())
  }

  fn start_with(
    self,
    token: &CancellationToken,
    stderr_is_terminal: impl FnOnce() -> bool,
  ) -> Bar {
    self.start_on(token, stderr_is_terminal, |output| match output {
      Output::Writer(writer) => Terminal::new(writer, || None),
      _ => terminal::stderr(),
    })
  }

  fn start_on(
    mut self,
    token: &CancellationToken,
    stderr_is_terminal: impl FnOnce() -> bool,
    terminal: impl FnOnce(Output) -> Terminal,
  ) -> Bar {
    if self.disabled || self.elements.0 == 0 || matches!(self.stderr, Output::Null) {
      return Bar { inner: Inner::Noop };
    }
    let mode = mode(&self.stderr, self.ci_mode, stderr_is_terminal);
    let inner = match mode {
      Mode::Ci => {
        let out: Box<dyn Write + Send> = match self.stderr {
          Output::Writer(writer) => writer,
          _ => Box::new(Lines(terminal::stderr())),
        };
        Inner::Ci(Shared::start(out, self.total, self.elements, self.reverse, token))
      }
      Mode::Terminal if token.is_cancelled() => Inner::Noop,
      Mode::Terminal => terminal(std::mem::take(&mut self.stderr)).start(&self, token),
    };
    Bar { inner }
  }
}

#[derive(Debug, PartialEq, Eq)]
enum Mode {
  Ci,
  Terminal,
}

/// The one place that picks the renderer for `stderr`.
fn mode(
  stderr: &Output,
  ci_mode: Option<bool>,
  stderr_is_terminal: impl FnOnce() -> bool,
) -> Mode {
  let ci = ci_mode
    .unwrap_or_else(|| !(matches!(stderr, Output::Inherit) && stderr_is_terminal()));
  if ci { Mode::Ci } else { Mode::Terminal }
}

/// Running progress bar; see [`Progress::start`].
///
/// Dropping the bar stops its frames without the final line, while its wrappers keep
/// passing the data through.
pub struct Bar {
  inner: Inner,
}

enum Inner {
  Noop,
  Ci(Arc<Shared>),
  Terminal(Arc<Shared>, Terminal),
  #[cfg(test)]
  Record(tests::Finishes),
}

impl Bar {
  /// Wraps `reader` so that every read adds the bytes read to the bar.
  #[must_use]
  pub fn wrap_reader<R>(&self, reader: R) -> Reader<R> {
    Reader { inner: reader, shared: self.shared() }
  }

  /// Wraps `writer` so that every write adds the bytes written to the bar.
  #[must_use]
  pub fn wrap_writer<W>(&self, writer: W) -> Writer<W> {
    Writer { inner: writer, shared: self.shared() }
  }

  /// Adds bytes transferred without the wrappers, such as the part of a resumed download.
  pub fn add_bytes(&self, n: u64) {
    if let Some(shared) = self.data() {
      shared.add(n);
    }
  }

  /// Sets the full size in bytes once it is known; 0 makes the size unknown again.
  pub fn set_total(&self, total: u64) {
    if let Some(shared) = self.data() {
      shared.lock().set_total(total);
    }
  }

  /// Ends the bar. On a terminal this prints the current result, with `[failed]` on
  /// error, unless canceled or the line is empty. Cancellation wins if observed before
  /// the bar is removed from the block; a later call cannot bring it back.
  ///
  /// In CI a final line comes only after a progress line of the same size kind, known
  /// or unknown, and only if bytes or known size differ, even if the text looks the
  /// same. CI lines do not show `error`.
  ///
  /// A 100% line is not repeated while the size is unchanged. Every [`Bar::set_total`]
  /// call with a different size, even back to the earlier size, starts the lines over,
  /// including the 100% line.
  ///
  /// Only the first call does anything. It does not wait for the frames task, but takes
  /// the lock the frames take and writes the final line itself.
  pub fn finish(&self, error: Option<&dyn Error>) {
    match &self.inner {
      Inner::Noop => {}
      Inner::Ci(shared) => shared.finish(Instant::now()),
      Inner::Terminal(shared, screen) => screen.end(shared, Some(error.is_some())),
      #[cfg(test)]
      Inner::Record(finishes) => {
        let mut finishes = finishes.lock().unwrap_or_else(PoisonError::into_inner);
        finishes.push(error.map(ToString::to_string));
      }
    }
  }

  fn data(&self) -> Option<&Arc<Shared>> {
    match &self.inner {
      Inner::Ci(shared) | Inner::Terminal(shared, _) => Some(shared),
      Inner::Noop => None,
      #[cfg(test)]
      Inner::Record(_) => None,
    }
  }

  fn shared(&self) -> Option<Arc<Shared>> {
    self.data().cloned()
  }

  pub(crate) fn log_output(&self, fallback: impl FnOnce() -> Output) -> Output {
    match &self.inner {
      Inner::Terminal(_, screen) => Output::writer(Lines(screen.clone())),
      _ => fallback(),
    }
  }
}

impl Drop for Bar {
  fn drop(&mut self) {
    if let Inner::Terminal(shared, screen) = &self.inner {
      screen.end(shared, None);
    } else if let Inner::Ci(shared) = &self.inner {
      shared.stop.cancel();
      // A tick picked before the cancel waits for the lock and then sees the flag.
      shared.lock().stopped = true;
    }
  }
}

/// Reader that adds every byte read to its bar; see [`Bar::wrap_reader`].
pub struct Reader<R> {
  inner: R,
  shared: Option<Arc<Shared>>,
}

impl<R> Reader<R> {
  /// Returns the wrapped reader.
  #[must_use]
  pub fn into_inner(self) -> R {
    self.inner
  }
}

impl<R: AsyncRead + Unpin> AsyncRead for Reader<R> {
  fn poll_read(
    self: Pin<&mut Self>,
    cx: &mut Context<'_>,
    buf: &mut ReadBuf<'_>,
  ) -> Poll<io::Result<()>> {
    let this = self.get_mut();
    let filled = buf.filled().len();
    let poll = Pin::new(&mut this.inner).poll_read(cx, buf);
    if let (Poll::Ready(Ok(())), Some(shared)) = (&poll, &this.shared) {
      shared.add_len(buf.filled().len() - filled);
    }
    poll
  }
}

/// Writer that adds every byte written to its bar; see [`Bar::wrap_writer`].
///
/// Flush and shutdown reach the wrapped writer; [`Writer::into_inner`] gives it back.
pub struct Writer<W> {
  inner: W,
  shared: Option<Arc<Shared>>,
}

impl<W> Writer<W> {
  /// Returns the wrapped writer.
  #[must_use]
  pub fn into_inner(self) -> W {
    self.inner
  }
}

impl<W: AsyncWrite + Unpin> AsyncWrite for Writer<W> {
  fn poll_write(
    self: Pin<&mut Self>,
    cx: &mut Context<'_>,
    buf: &[u8],
  ) -> Poll<io::Result<usize>> {
    let this = self.get_mut();
    let poll = Pin::new(&mut this.inner).poll_write(cx, buf);
    if let (Poll::Ready(Ok(n)), Some(shared)) = (&poll, &this.shared) {
      shared.add_len(*n);
    }
    poll
  }

  fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
    Pin::new(&mut self.get_mut().inner).poll_flush(cx)
  }

  fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
    Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
  }
}

struct Shared {
  counter: AtomicU64,
  stop: CancellationToken,
  state: Mutex<State>,
}

impl Shared {
  fn start(
    out: Box<dyn Write + Send>,
    total: u64,
    elements: Elements,
    reverse: bool,
    token: &CancellationToken,
  ) -> Arc<Self> {
    let started_at = Instant::now();
    let shared = Arc::new(Self {
      counter: AtomicU64::new(0),
      stop: token.child_token(),
      state: Mutex::new(State::new(out, total, elements, reverse, started_at)),
    });
    tokio::spawn(Arc::clone(&shared).run(started_at));
    shared
  }

  async fn run(self: Arc<Self>, started_at: Instant) {
    let mut ticker = time::interval_at(started_at + FRAME_PERIOD, FRAME_PERIOD);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
      tokio::select! {
        biased;
        () = self.stop.cancelled() => return,
        _ = ticker.tick() => self.frame(Instant::now()),
      }
    }
  }

  fn add(&self, n: u64) {
    // Saturating, so a huge count never wraps into a small one.
    let _ = self.counter.try_update(Ordering::Relaxed, Ordering::Relaxed, |count| {
      Some(count.saturating_add(n))
    });
  }

  fn add_len(&self, n: usize) {
    self.add(u64::try_from(n).unwrap_or(u64::MAX));
  }

  // The count is read under the lock, so a line never shows fewer bytes than the one
  // printed before it.
  fn frame(&self, now: Instant) {
    let mut state = self.lock();
    state.frame(self.counter.load(Ordering::Relaxed), now);
  }

  fn finish(&self, now: Instant) {
    self.stop.cancel();
    let mut state = self.lock();
    state.finish(self.counter.load(Ordering::Relaxed), now);
  }

  fn lock(&self) -> MutexGuard<'_, State> {
    self.state.lock().unwrap_or_else(PoisonError::into_inner)
  }
}

struct State {
  out: Box<dyn Write + Send>,
  total: u64,
  elements: Elements,
  reverse: bool,
  started_at: Instant,
  wave: Wave,
  stopped: bool,
  // The last line of a known size: when it was printed, its throttling step, whether it
  // showed a complete transfer and the bytes and size it showed.
  last_print: Option<Instant>,
  last_step: Option<usize>,
  last_complete: bool,
  last_shown: (u64, u64),
  // The last line of an unknown size and the bytes it showed.
  last_compose: Option<Instant>,
  last_compose_bytes: u64,
  // Speed in bytes per second and the sample it was last updated with.
  speed: f64,
  speed_at: Option<Instant>,
  speed_bytes: u64,
}

impl State {
  fn new(
    out: Box<dyn Write + Send>,
    total: u64,
    elements: Elements,
    reverse: bool,
    started_at: Instant,
  ) -> Self {
    Self {
      out,
      total,
      elements,
      reverse,
      started_at,
      wave: Wave::new(),
      stopped: false,
      last_print: None,
      last_step: None,
      last_complete: false,
      last_shown: (0, 0),
      last_compose: None,
      last_compose_bytes: 0,
      speed: 0.0,
      speed_at: None,
      speed_bytes: 0,
    }
  }

  fn frame(&mut self, count: u64, now: Instant) {
    if self.stopped {
      return;
    }
    if count == 0 {
      let line = self.wave.render(LINE_WIDTH, true);
      self.print(&line);
      return;
    }
    self.update_speed(count, now);
    if self.total == 0 {
      self.print_compose_if_due(count, now);
    } else {
      self.print_pv_if_changed(count, now);
    }
  }

  fn set_total(&mut self, total: u64) {
    if self.total != total {
      // Progress toward the previous size says nothing about the new one.
      self.total = total;
      self.last_step = None;
      self.last_complete = false;
    }
  }

  fn finish(&mut self, count: u64, now: Instant) {
    if self.stopped {
      return;
    }
    self.stopped = true;
    if count == 0 {
      return;
    }
    let line = if self.total == 0 {
      if self.last_compose.is_none() || count == self.last_compose_bytes {
        return;
      }
      self.compose_line(count, now)
    } else {
      if self.last_print.is_none()
        || self.last_complete
        || self.last_shown == (count, self.total)
      {
        return;
      }
      self.pv_line(count, now).0
    };
    if !line.is_empty() {
      self.print(&line);
    }
  }

  #[expect(clippy::cast_precision_loss, reason = "the speed is an estimate")]
  fn update_speed(&mut self, count: u64, now: Instant) {
    let Some(at) = self.speed_at else {
      self.speed_at = Some(now);
      self.speed_bytes = count;
      return;
    };
    let dt = now.saturating_duration_since(at).as_secs_f64();
    if dt <= 0.0 {
      return;
    }
    let rate = count.saturating_sub(self.speed_bytes) as f64 / dt;
    // An exponential average with a time constant of one second, like `pv -r`.
    let alpha = 1.0 - (-dt).exp();
    self.speed =
      if self.speed > 0.0 { alpha * rate + (1.0 - alpha) * self.speed } else { rate };
    self.speed_at = Some(now);
    self.speed_bytes = count;
  }

  fn print_compose_if_due(&mut self, count: u64, now: Instant) {
    if self
      .last_compose
      .is_some_and(|at| now.saturating_duration_since(at) < Duration::from_secs(1))
    {
      return;
    }
    let line = self.compose_line(count, now);
    if line.is_empty() {
      return;
    }
    self.print(&line);
    self.last_compose = Some(now);
    self.last_compose_bytes = count;
  }

  fn compose_line(&mut self, count: u64, now: Instant) -> String {
    let mut parts = self.head(human_bytes(count, true), now);
    if self.elements.has(Element::Bar) {
      let width =
        LINE_WIDTH.saturating_sub(parts.iter().map(|part| part.len() + 1).sum());
      parts.push(self.wave.render(width, true));
    }
    parts.join(" ")
  }

  #[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "the speed is never negative and the cast saturates"
  )]
  fn head(&self, bytes: String, now: Instant) -> Vec<String> {
    let mut parts = Vec::new();
    if self.elements.has(Element::Bytes) {
      parts.push(bytes);
    }
    if self.elements.has(Element::Elapsed) {
      parts.push(duration(now.saturating_duration_since(self.started_at).as_secs()));
    }
    if self.elements.has(Element::Speed) {
      parts.push(format!("[{}/s]", human_bytes(self.speed as u64, true)));
    }
    parts
  }

  fn print_pv_if_changed(&mut self, count: u64, now: Instant) {
    let (line, step) = self.pv_line(count, now);
    let complete = count >= self.total;
    let due = self.last_print.is_none_or(|at| {
      self.last_step != Some(step)
        || now.saturating_duration_since(at) >= Duration::from_secs(1)
    });
    if !due
      || (complete && (self.last_print.is_none() || self.last_complete))
      || line.is_empty()
    {
      return;
    }
    self.print(&line);
    self.last_print = Some(now);
    self.last_step = Some(step);
    self.last_complete = complete;
    self.last_shown = (count, self.total);
  }

  /// Renders the line of a known size and returns it with its throttling step: the
  /// filled bar cells, or the percentage without the bar.
  fn pv_line(&self, count: u64, now: Instant) -> (String, usize) {
    self.pv_at(count, now, None)
  }
  #[expect(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "the fraction lies in [0, 1] and only positions the bar"
  )]
  fn pv_at(&self, count: u64, now: Instant, columns: Option<usize>) -> (String, usize) {
    let total = self.total;
    let count = count.min(total);
    let complete = count == total;
    let fraction = count as f64 / total as f64;
    // Floored in integers, since 29 / 100 * 100 is 28.999… in floats, and below 100 until
    // the transfer completes, so 100% never shows next to an unfinished bar.
    let percent =
      if complete { 100 } else { (u128::from(count) * 100 / u128::from(total)) as usize };
    let bytes = format!("{}/{}", human_bytes(count, true), human_bytes(total, true));
    let mut parts = self.head(bytes, now);
    let mut tail = Vec::new();
    if self.elements.has(Element::Percent) {
      tail.push(format!("{percent:>3}%"));
    }
    if self.elements.has(Element::Eta) && !complete {
      tail.push(format!("ETA {}", self.eta(total - count)));
    }
    if !self.elements.has(Element::Bar) {
      parts.append(&mut tail);
      return (parts.join(" "), percent);
    }
    let others: usize = parts.iter().chain(&tail).map(|part| part.len() + 1).sum();
    let width = columns.unwrap_or(LINE_WIDTH).saturating_sub(others + 2);
    if columns.is_some() && width == 0 {
      parts.append(&mut tail);
      return (parts.join(" "), percent);
    }
    let filled = (width as f64 * fraction) as usize;
    parts.push(format!("[{}]", bar(width, filled, !complete, self.reverse)));
    parts.append(&mut tail);
    (parts.join(" "), filled)
  }

  #[expect(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "the estimate is positive and the cast saturates"
  )]
  fn eta(&self, left: u64) -> String {
    // Below a byte per second the speed is unknown or stalled, and no estimate is honest.
    if self.speed > 1.0 {
      duration((left as f64 / self.speed) as u64)
    } else {
      "-:--:--".to_owned()
    }
  }

  fn print(&mut self, line: &str) {
    // Progress is decoration: a broken stderr must not fail the transfer. A line goes out
    // in one write call, which a pipe keeps whole next to other writers of the same
    // stderr, and is flushed at once for the buffered writers.
    let _ = self.out.write_all(format!("{line}\n").as_bytes());
    let _ = self.out.flush();
  }
}

fn bar(width: usize, filled: usize, cursor: bool, reverse: bool) -> String {
  let mut cells = vec![b'-'; width];
  if reverse {
    cells[width - filled..].fill(b'=');
    if cursor && filled < width {
      cells[width - filled - 1] = b'<';
    }
  } else {
    cells[..filled].fill(b'=');
    if cursor && filled < width {
      cells[filled] = b'>';
    }
  }
  cells.into_iter().map(char::from).collect()
}

/// Wave of the `fly()` animation of `curl`: a `-=O=-` marker walks to the right and
/// back while four `#` ride a sine curve, shifted by 5 ticks each.
#[derive(Clone, Copy)]
struct Wave {
  tick: usize,
  pos: isize,
  step: isize,
}

impl Wave {
  fn new() -> Self {
    Self { tick: 150, pos: 0, step: 1 }
  }

  #[expect(
    clippy::cast_possible_wrap,
    clippy::cast_sign_loss,
    reason = "widths are terminal columns and positions are checked to be in range"
  )]
  fn render(&mut self, width: usize, advance: bool) -> String {
    let w = width as isize;
    let last = w - MARKER_LEN - 1;
    let mut cells = vec![b' '; width];
    // A narrower line than the previous frame pulls the marker back inside.
    if last >= 0 && self.pos > last {
      self.pos = last;
      self.step = -1;
    }
    if self.pos >= 0 && self.pos + MARKER_LEN <= w {
      let pos = self.pos as usize;
      cells[pos..pos + MARKER.len()].copy_from_slice(MARKER);
    }
    let check = w - 2;
    if check > 0 {
      for shift in [0, 5, 10, 15] {
        let pos = SINE[(self.tick + shift) % SINE_STEPS] / (1_000_000 / check).max(1) + 1;
        if pos < w {
          cells[pos as usize] = b'#';
        }
      }
    }
    if advance {
      self.tick = (self.tick + 2) % SINE_STEPS;
      self.pos += self.step;
      if self.pos >= last {
        self.step = -1;
        self.pos = last;
      } else if self.pos < 0 {
        self.step = 1;
        self.pos = 0;
      }
    }
    cells.into_iter().map(char::from).collect()
  }
}

/// Formats bytes like `pv`: `1023B`, `1.5K`, `109M`, or with `short` off `1.5 KiB`.
#[expect(clippy::cast_precision_loss, reason = "the text keeps at most four digits")]
fn human_bytes(n: u64, short: bool) -> String {
  const SUFFIXES: &[u8] = b"KMGTPE";
  if n < 1024 {
    return if short { format!("{n}B") } else { format!("{n} B") };
  }
  let mut value = n as f64 / 1024.0;
  let mut index = 0;
  while value >= 1024.0 && index < SUFFIXES.len() - 1 {
    value /= 1024.0;
    index += 1;
  }
  let mut text = number(value, short);
  // Rounding can reach the next unit: 1048575 bytes would print 1024K.
  if text.starts_with("1024") {
    value /= 1024.0;
    index += 1;
    text = number(value, short);
  }
  let suffix = char::from(SUFFIXES[index]);
  if short { format!("{text}{suffix}") } else { format!("{text} {suffix}iB") }
}

fn number(value: f64, short: bool) -> String {
  let text = format!("{value:.1}");
  // Short numbers keep a decimal only while they have at most two digits after rounding.
  if short && text.len() > 4 { format!("{value:.0}") } else { text }
}

/// Formats seconds as `h:mm:ss`, hours unbounded.
fn duration(secs: u64) -> String {
  format!("{}:{:02}:{:02}", secs / 3600, secs % 3600 / 60, secs % 60)
}

#[cfg(test)]
pub(crate) mod tests;
