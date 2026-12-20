//! A terminal owns the cursor. Bars on it share one deadline and one screen lock.

// cspell:ignore rustix termios tcgetwinsize reflow rposition

use std::io::{self, IsTerminal, Write};
use std::sync::atomic::Ordering;
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use tokio::sync::watch;
use tokio::time::{Instant, sleep_until};
use tokio_util::sync::CancellationToken;
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use super::{Element, Inner, Progress, Shared, State, Wave, human_bytes};

pub(super) fn stderr() -> Terminal {
  #[cfg(test)]
  if let Ok(screen) = super::tests::SCREEN.try_with(Clone::clone) {
    return screen;
  }
  STDERR.clone()
}

static STDERR: LazyLock<Terminal> = LazyLock::new(|| {
  Terminal::with_line_mode(
    Box::new(io::stderr()),
    || rustix::termios::tcgetwinsize(io::stderr()).ok().map(|size| size.ws_col),
    || {
      let flags =
        rustix::termios::tcgetattr(io::stderr()).ok().map(|termios| termios.output_modes);
      needs_carriage_return(flags)
    },
  )
});

pub(super) fn needs_carriage_return(flags: Option<rustix::termios::OutputModes>) -> bool {
  use rustix::termios::OutputModes;
  flags.is_some_and(|flags| !flags.contains(OutputModes::OPOST | OutputModes::ONLCR))
}

#[derive(Clone)]
pub(super) struct Terminal(Arc<Mutex<Screen>>);

struct Screen {
  out: Box<dyn Write + Send>,
  columns: Box<dyn Fn() -> Option<u16> + Send>,
  raw_newlines: Box<dyn Fn() -> bool + Send>,
  width: usize,
  previous: Vec<String>,
  cancel_escape: bool,
  bars: Vec<Row>,
  changed: watch::Sender<()>,
  anchor: Instant,
}

struct Row {
  shared: Arc<Shared>,
  name: String,
  period: Duration,
  // Repainting around a message must not advance the animation.
  phase: Option<Wave>,
}

impl Terminal {
  pub(super) fn new(
    out: Box<dyn Write + Send>,
    columns: impl Fn() -> Option<u16> + Send + 'static,
  ) -> Self {
    Self::with_line_mode(out, columns, || false)
  }

  fn with_line_mode(
    out: Box<dyn Write + Send>,
    columns: impl Fn() -> Option<u16> + Send + 'static,
    raw_newlines: impl Fn() -> bool + Send + 'static,
  ) -> Self {
    Self(Arc::new(Mutex::new(Screen {
      out,
      columns: Box::new(columns),
      raw_newlines: Box::new(raw_newlines),
      width: 80,
      previous: Vec::new(),
      cancel_escape: false,
      bars: Vec::new(),
      changed: watch::channel(()).0,
      anchor: Instant::now(),
    })))
  }

  #[cfg(test)]
  pub(super) fn with_raw_newlines(
    out: Box<dyn Write + Send>,
    columns: impl Fn() -> Option<u16> + Send + 'static,
    raw: bool,
  ) -> Self {
    Self::with_line_mode(out, columns, move || raw)
  }

  fn lock(&self) -> MutexGuard<'_, Screen> {
    self.0.lock().unwrap_or_else(PoisonError::into_inner)
  }

  pub(super) fn start(&self, config: &Progress, token: &CancellationToken) -> Inner {
    let now = Instant::now();
    let shared = Arc::new(Shared {
      counter: 0.into(),
      stop: token.child_token(),
      state: Mutex::new(State::new(
        Box::new(io::sink()),
        config.total,
        config.elements,
        config.reverse,
        now,
      )),
    });
    let mut screen = self.lock();
    if shared.stop.is_cancelled() {
      return Inner::Noop;
    }
    if screen.bars.is_empty() {
      screen.anchor = now;
    }
    screen.bars.push(Row {
      shared: Arc::clone(&shared),
      name: config.name.chars().map(clean).collect(),
      period: config.refresh_rate,
      phase: None,
    });
    screen.changed.send_replace(());
    let changes = screen.changed.subscribe();
    drop(screen);
    let task = Registration { terminal: self.clone(), shared: Arc::clone(&shared) };
    tokio::spawn(task.run(changes));
    Inner::Terminal(shared, self.clone())
  }

  pub(super) fn end(&self, shared: &Arc<Shared>, failed: Option<bool>) {
    let mut screen = self.lock();
    let Some(index) = screen.bars.iter().position(|row| row.is(shared)) else {
      return;
    };
    let mut row = screen.bars.remove(index);
    let finish = failed.filter(|_| !shared.stop.is_cancelled());
    shared.stop.cancel();
    screen.changed.send_replace(());
    if row.phase.is_some() || finish.is_some() {
      let width = screen.measure();
      let line = finish.map(|error| row.line(width, Instant::now(), false, Some(error)));
      let message = line.filter(|text| !text.is_empty()).map(|text| text + "\n");
      screen.paint(false, message.as_deref().unwrap_or_default());
    }
  }

  #[cfg(test)]
  pub(super) fn fire(&self, _owner: &Arc<Shared>) {
    self.lock().tick(Instant::now());
  }

  fn remove_canceled(&self) {
    let canceled: Vec<_> = self
      .lock()
      .bars
      .iter()
      .filter(|row| row.shared.stop.is_cancelled())
      .map(|row| Arc::clone(&row.shared))
      .collect();
    for shared in canceled {
      self.end(&shared, None);
    }
  }

  pub(super) fn message(&self, line: &str, terminal: bool) {
    let mut screen = self.lock();
    let text;
    let line: &str = if terminal || !screen.bars.is_empty() {
      text = line
        .replace("\r\n", "\n")
        .chars()
        .map(|c| if c == '\n' { c } else { clean(c) })
        .collect::<String>();
      &text
    } else {
      line
    };
    screen.measure();
    screen.paint(false, line);
  }
}

struct Registration {
  terminal: Terminal,
  shared: Arc<Shared>,
}

impl Registration {
  async fn run(self, mut changes: watch::Receiver<()>) {
    loop {
      let (deadline, mut cancellations) = {
        let screen = self.terminal.lock();
        let cancellations: FuturesUnordered<_> = screen
          .bars
          .iter()
          .map(|row| row.shared.stop.clone().cancelled_owned())
          .collect();
        (screen.deadline(), cancellations)
      };
      let timer = async {
        match deadline {
          Some(at) => sleep_until(at).await,
          None => std::future::pending().await,
        }
      };
      tokio::select! {
        biased;
        () = self.shared.stop.cancelled() => {
          self.terminal.remove_canceled();
          return;
        }
        _ = cancellations.next(), if !cancellations.is_empty() => {
          self.terminal.remove_canceled();
        }
        _ = changes.changed() => {}
        () = timer => self.terminal.lock().tick(Instant::now()),
      }
    }
  }
}

impl Screen {
  fn deadline(&self) -> Option<Instant> {
    let period = self.bars.iter().map(|bar| bar.period).min()?;
    self.anchor.checked_add(period)
  }

  fn tick(&mut self, now: Instant) {
    // Another runtime may already have drawn this deadline.
    if self.deadline().is_some_and(|at| at <= now) {
      self.anchor = now;
      self.measure();
      self.paint(true, "");
    }
  }

  fn measure(&mut self) -> usize {
    if let Some(cols) = (self.columns)().filter(|n| *n > 0) {
      self.width = usize::from(cols);
    }
    self.width
  }

  fn paint(&mut self, tick: bool, message: &str) {
    // A terminal with reflow has already wrapped the old text at the new width.
    let height: usize = self.previous.iter().map(|s| rows(s, self.width)).sum();
    let mut output = match height {
      0 => String::new(),
      1 => "\r\x1b[2K".to_owned(),
      n => format!("\r\x1b[{}A\x1b[J", n - 1),
    };
    let prefix_len = output.len();
    output.push_str(message);
    let mut next = Vec::new();
    let now = Instant::now();
    for row in &mut self.bars {
      if !row.shared.stop.is_cancelled() && (tick || row.phase.is_some()) {
        let line = row.line(self.width, now, tick, None);
        if !line.is_empty() {
          next.push(line);
        }
      }
    }
    output.push_str(&next.join("\n"));
    if (self.raw_newlines)() {
      output = output.replace('\n', "\n\r");
    }
    if self.cancel_escape {
      output.insert(0, '\u{18}');
    }
    if !output.is_empty() {
      let bytes = output.as_bytes();
      let cancel_len = usize::from(self.cancel_escape);
      let mut written = 0;
      while written < bytes.len() {
        match self.out.write(&bytes[written..]) {
          Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
          Ok(0) | Err(_) => break,
          Ok(count) => written += count,
        }
      }
      if written >= cancel_len {
        let prefix_written = written.saturating_sub(cancel_len).min(prefix_len);
        let prefix = &bytes[cancel_len..cancel_len + prefix_written];
        self.cancel_escape =
          prefix.iter().rposition(|byte| *byte == b'\x1b').is_some_and(|pos| {
            prefix[pos + 1..].iter().all(|byte| *byte == b'[' || byte.is_ascii_digit())
          });
      }
      if written == bytes.len() {
        self.previous = next;
      } else if written != 0 {
        self.previous.clear();
      }
      let _ = self.out.flush();
    }
  }
}

impl Row {
  fn is(&self, shared: &Arc<Shared>) -> bool {
    Arc::ptr_eq(&self.shared, shared)
  }

  fn line(
    &mut self,
    width: usize,
    now: Instant,
    tick: bool,
    finish: Option<bool>,
  ) -> String {
    let mut state = self.shared.lock();
    let count = self.shared.counter.load(Ordering::Relaxed);
    if tick {
      self.phase = Some(state.wave);
      if count != 0 {
        state.update_speed(count, now);
      }
    }
    let mark = if finish == Some(true) { "[failed]" } else { "" };
    let mut room = width;
    for part in [self.name.as_str(), mark] {
      if !part.is_empty() {
        room = room.saturating_sub(part.width() + 1);
      }
    }
    let waiting = count == 0 && finish.is_none();
    let body = if !waiting && state.total != 0 {
      state.pv_at(count, now, Some(room)).0
    } else {
      let mut parts =
        if waiting { Vec::new() } else { state.head(human_bytes(count, true), now) };
      if waiting || state.elements.has(Element::Bar) {
        let used = parts.iter().map(|s| s.len() + 1).sum();
        let cells = room.saturating_sub(used);
        let mut wave = self.phase.unwrap_or(state.wave);
        if wave.pos < 0 || cells <= super::MARKER.len() {
          wave.pos = 0;
          wave.step = 1;
        }
        let text = wave.render(cells, tick);
        if tick {
          state.wave = wave;
        }
        if !text.is_empty() {
          parts.push(text);
        }
      }
      parts.join(" ")
    };
    [self.name.as_str(), &body, mark]
      .into_iter()
      .filter(|s| !s.is_empty())
      .collect::<Vec<_>>()
      .join(" ")
  }
}

fn clean(c: char) -> char {
  if c.is_control() { ' ' } else { c }
}

pub(super) fn rows(line: &str, width: usize) -> usize {
  if line.width() <= width {
    return 1;
  }
  let mut boundaries = vec![0];
  let mut recent = std::collections::VecDeque::new();
  let mut has_base = false;
  for (index, ch) in line.char_indices() {
    let char_width = ch.width().unwrap_or(0);
    if char_width != 0 {
      if has_base {
        let context = (*boundaries.last().expect("there is an initial boundary"))
          .max(*recent.front().expect("a base precedes this character"));
        let left = &line[context..index];
        let combined = &line[context..index + ch.len_utf8()];
        if combined.width() >= left.width() + char_width {
          boundaries.push(index);
        }
      }
      has_base = true;
    }
    recent.push_back(index);
    if recent.len() > 8 {
      recent.pop_front();
    }
  }
  boundaries.push(line.len());
  let end = boundaries.len() - 1;
  let mut start = 0;
  let mut rows = 0;
  while start < end {
    rows += 1;
    let mut step = 1;
    while start + step < end
      && line[boundaries[start]..boundaries[start + step]].width() <= width
    {
      step = step.saturating_mul(2);
    }
    let mut low = start + step / 2;
    let mut high = start.saturating_add(step).min(end);
    if line[boundaries[start]..boundaries[high]].width() <= width {
      break;
    }
    while low + 1 < high {
      let middle = low + (high - low) / 2;
      if line[boundaries[start]..boundaries[middle]].width() <= width {
        low = middle;
      } else {
        high = middle;
      }
    }
    start = low.max(start + 1);
  }
  rows
}

// The CI formatter, watchdog, and retry logger write whole UTF-8 lines here.
pub(super) struct Lines(pub(super) Terminal);

impl Write for Lines {
  fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
    let text = str::from_utf8(bytes)
      .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    self.0.message(text, true);
    Ok(bytes.len())
  }

  fn flush(&mut self) -> io::Result<()> {
    Ok(())
  }
}

pub(super) fn stderr_line(line: &str) {
  stderr().message(line, io::stderr().is_terminal());
}
