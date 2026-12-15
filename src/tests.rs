//! Tests of the crate root and writers shared by the tests of all modules.

// cspell:ignore rustix BADF

use std::io::{self, BufWriter, Write};
use std::sync::{Arc, Mutex};

use super::{Output, SharedOutput, write_unbuffered};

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

#[test]
fn shared_output_keeps_inherit_and_null() {
  for mut shared in [
    SharedOutput::stdout(Output::Inherit),
    SharedOutput::stderr(Output::Inherit),
    SharedOutput::stderr(Output::Null),
  ] {
    // An empty write reaches the process streams without printing into the test output.
    assert_eq!(shared.write(b"").expect("the write succeeds"), 0);
    shared.flush().expect("the flush succeeds");
  }
  assert!(matches!(SharedOutput::stdout(Output::Inherit).output(), Output::Inherit));
  assert!(matches!(SharedOutput::stderr(Output::Inherit).output(), Output::Inherit));
  assert!(matches!(SharedOutput::stdout(Output::Null).output(), Output::Null));
}

#[test]
fn unbuffered_write_flushes_the_buffer_first_and_returns_the_descriptor_result() {
  let sink = SharedBuf::default();
  let mut buffer = BufWriter::new(sink.clone());
  buffer.write_all(b"head ").expect("the head is buffered");
  assert_eq!(sink.text(), "", "the head waits in the buffer");
  let mut descriptor = sink.clone();
  let written = write_unbuffered(&mut buffer, |bytes| descriptor.write(bytes), b"tail");
  assert_eq!(written.expect("the write succeeds"), 4);
  assert_eq!(sink.text(), "head tail");
  let partial = write_unbuffered(&mut buffer, |bytes| Ok(bytes.len() - 1), b"xyz");
  assert_eq!(partial.expect("the descriptor took a part"), 2);
}

#[test]
fn unbuffered_write_accepts_nothing_when_the_buffer_flush_fails() {
  let mut buffer = BufWriter::new(FailingWriter);
  buffer.write_all(b"head ").expect("the head is buffered");
  let called = std::cell::Cell::new(false);
  let error = write_unbuffered(
    &mut buffer,
    |_| {
      called.set(true);
      Ok(1)
    },
    b"tail",
  )
  .expect_err("the flush fails");
  assert_eq!(error.to_string(), "write failed");
  assert!(!called.get(), "nothing is written behind a failed flush");
}

#[test]
fn unbuffered_write_fails_when_the_descriptor_write_fails() {
  let sink = SharedBuf::default();
  let mut buffer = BufWriter::new(sink.clone());
  buffer.write_all(b"head ").expect("the head is buffered");
  let error =
    write_unbuffered(&mut buffer, |_| Err(io::ErrorKind::WouldBlock.into()), b"tail")
      .expect_err("the descriptor refuses");
  assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
  assert_eq!(sink.text(), "head ", "the buffer was still flushed first");
}

#[test]
fn unbuffered_write_to_a_closed_descriptor_accepts_everything() {
  let sink = SharedBuf::default();
  let mut buffer = BufWriter::new(sink);
  let closed =
    || Err(io::Error::from_raw_os_error(rustix::io::Errno::BADF.raw_os_error()));
  let written = write_unbuffered(&mut buffer, |_| closed(), b"tail");
  assert_eq!(written.expect("a closed descriptor takes the bytes"), 4);
  let other =
    write_unbuffered(&mut buffer, |_| Err(io::ErrorKind::BrokenPipe.into()), b"x");
  assert_eq!(other.expect_err("other errors stay").kind(), io::ErrorKind::BrokenPipe);
}
