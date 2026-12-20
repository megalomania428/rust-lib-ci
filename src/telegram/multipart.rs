// cspell:ignore reqwest tokio NONBLOCK rustix
use std::fmt::Write as _;
use std::io;
use std::os::unix::fs::FileExt;
use std::path::Path;

use bytes::Bytes;
use futures_util::stream::{self, BoxStream, StreamExt};
use reqwest::header::{CONTENT_TYPE, HeaderMap, HeaderValue};
use serde_json::json;
use tokio::fs::{File, OpenOptions};
use tokio::io::AsyncReadExt;
use uuid::Uuid;

use super::{Error, Result, RichPost};
use crate::net::Body;

// Linux x86 and Arm, as in packages. A named pipe must not wait for a writer before
// the descriptor can be checked. The crate does not enable the rustix fs feature.
const O_NONBLOCK: i32 = 0o4000;
type Stream = BoxStream<'static, io::Result<Bytes>>;

fn document_error(name: &str, error: &io::Error) -> io::Error {
  io::Error::new(error.kind(), format!("{name}: {error}"))
}

pub(super) fn regular(info: io::Result<std::fs::Metadata>, name: &str) -> Result<u64> {
  let info = info.map_err(|e| Error::Io(document_error(name, &e)))?;
  if !info.is_file() {
    return Err(Error::Invalid(format!("{name}: expected a regular file")));
  }
  Ok(info.len())
}

pub(super) fn check_size(read: io::Result<usize>, length: u64, name: &str) -> Result<()> {
  if read.map_err(|e| Error::Io(document_error(name, &e)))? != usize::from(length != 0) {
    return Err(Error::Invalid(format!("{name}: unknown document size")));
  }
  Ok(())
}

struct Form {
  boundary: String,
  streams: Vec<Stream>,
  length: Option<u64>,
}

impl Form {
  fn push(&mut self, stream: Stream, size: u64) {
    self.length = self.length.and_then(|length| length.checked_add(size));
    self.streams.push(stream);
  }

  fn frame(&mut self, text: String) {
    let size = u64::try_from(text.len()).expect("Linux string lengths fit u64");
    self.push(stream::once(async move { Ok(Bytes::from(text)) }).boxed(), size);
  }

  fn field(&mut self, name: &str, value: &str) {
    self.frame(format!(
      "--{}\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\r\n{value}\r\n",
      self.boundary
    ));
  }

  async fn document(&mut self, path: &Path, part: &str, name: String) -> Result<()> {
    let file = OpenOptions::new()
      .read(true)
      .custom_flags(O_NONBLOCK)
      .open(path)
      .await
      .map_err(|e| Error::Io(document_error(&name, &e)))?;
    let length = regular(file.metadata().await, &name)?;
    // Virtual files can report zero or a whole page. Probe the last advertised
    // byte (the first for empty files) without moving the upload cursor.
    let file = file.into_std().await;
    let (file, read) = tokio::task::spawn_blocking(move || {
      let read = file.read_at(&mut [0], length.saturating_sub(1));
      (file, read)
    })
    .await
    .expect("a single positional read does not panic");
    check_size(read, length, &name)?;
    let file = File::from_std(file);
    let quoted = part.replace('\\', "\\\\").replace('"', "\\\"");
    self.frame(format!(
      "--{}\r\nContent-Disposition: form-data; name=\"{quoted}\"; \
        filename=\"{quoted}\"\r\nContent-Type: application/octet-stream\r\n\r\n",
      self.boundary
    ));
    self.push(file_stream(file, length, name), length);
    self.frame("\r\n".to_owned());
    Ok(())
  }
}

// The closing boundary must not be sent after an early EOF. Conversely, bytes appended
// after metadata was read must not shift the remaining parts past Content-Length.
pub(super) fn file_stream(file: File, length: u64, name: String) -> Stream {
  stream::try_unfold((file, length, name), |(mut file, left, name)| async move {
    if left == 0 {
      return Ok(None);
    }
    let size = left.min(64 * 1024);
    let mut buffer = vec![0; usize::try_from(size).expect("64 KiB fits usize")];
    file.read_exact(&mut buffer).await.map_err(|e| document_error(&name, &e))?;
    Ok(Some((Bytes::from(buffer), (file, left - size, name))))
  })
  .boxed()
}

pub(super) fn label(name: &str) -> String {
  let mut escaped = String::new();
  for c in name.chars() {
    if c.is_ascii_punctuation() {
      escaped.push('\\');
    }
    escaped.push(c);
  }
  escaped
}

// `base` is the length already counted before the form; tests raise it to overflow.
pub(super) async fn prepare(
  client: &super::Client,
  post: &RichPost,
  base: u64,
) -> Result<(HeaderMap, Body)> {
  let boundary = Uuid::now_v7().simple().to_string();
  let mut headers = HeaderMap::new();
  let content = format!("multipart/form-data; boundary={boundary}");
  headers.insert(CONTENT_TYPE, HeaderValue::from_str(&content).expect("ASCII UUID"));
  let mut form = Form { boundary, streams: vec![], length: Some(base) };
  form.field("chat_id", post.chat.trim());
  let mut markdown = post.markdown.clone();
  let mut media = Vec::new();
  for (i, path) in post.documents.iter().enumerate() {
    let safe = client.redact(&path.to_string_lossy().escape_debug().to_string());
    let name = path
      .file_name()
      .and_then(|name| name.to_str())
      .filter(|name| !name.chars().any(char::is_control))
      .ok_or_else(|| Error::Invalid(format!("{safe}: invalid document name")))?;
    let id = format!("doc{i}");
    let part = format!("{id}-{name}");
    form.document(path, &part, safe).await?;
    media.push(json!({
      "id": id, "media": {"type": "document", "media": format!("attach://{part}")}
    }));
    write!(markdown, "\n\n[{}](tg://document?id={id})", label(name))
      .expect("writing to a String cannot fail");
  }
  let mut rich = json!({"markdown": markdown});
  if !media.is_empty() {
    rich["media"] = media.into();
  }
  form.field("rich_message", &rich.to_string());
  if post.silent {
    form.field("disable_notification", "true");
  }
  form.frame(format!("--{}--\r\n", form.boundary));
  let length = form.length.ok_or_else(|| Error::Invalid("body overflow".into()))?;
  let stream = stream::iter(form.streams).flatten().boxed();
  Ok((headers, Body::Stream { stream, length: Some(length) }))
}
