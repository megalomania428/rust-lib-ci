//! Tests of the crate root and writers shared by the tests of all modules.

use std::io::{self, Write};
use std::sync::{Arc, Mutex};

use super::Output;

/// In-memory writer whose clones share one buffer.
#[derive(Clone, Default)]
pub(crate) struct SharedBuf(Arc<Mutex<Vec<u8>>>);

impl SharedBuf {
  /// Returns everything written so far as text.
  pub(crate) fn text(&self) -> String {
    let bytes = self.0.lock().expect("buffer lock is not poisoned").clone();
    String::from_utf8(bytes).expect("test output is UTF-8")
  }
}

impl Write for SharedBuf {
  fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
    self.0.lock().expect("buffer lock is not poisoned").extend_from_slice(buf);
    Ok(buf.len())
  }

  fn flush(&mut self) -> io::Result<()> {
    Ok(())
  }
}

/// Writer whose every write and flush fails.
pub(crate) struct FailingWriter;

impl Write for FailingWriter {
  fn write(&mut self, _: &[u8]) -> io::Result<usize> {
    Err(io::Error::other("write failed"))
  }

  fn flush(&mut self) -> io::Result<()> {
    Err(io::Error::other("flush failed"))
  }
}

#[test]
fn output_defaults_to_inherit() {
  assert!(matches!(Output::default(), Output::Inherit));
}

#[test]
fn output_writer_writes_into_the_writer() {
  let buf = SharedBuf::default();
  let Output::Writer(mut writer) = Output::writer(buf.clone()) else {
    panic!("Output::writer must give Output::Writer");
  };
  writer.write_all(b"hello").expect("shared buffer accepts writes");
  writer.flush().expect("shared buffer flushes");
  assert_eq!(buf.text(), "hello");
}

#[test]
fn output_writer_passes_failures_through() {
  let Output::Writer(mut writer) = Output::writer(FailingWriter) else {
    panic!("Output::writer must give Output::Writer");
  };
  assert!(writer.write_all(b"x").is_err());
  assert!(writer.flush().is_err());
}
