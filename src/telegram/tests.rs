// cspell:ignore reqwest tokio ghted unsent asecret ecret unsync feff rustix RUSR WUSR
use std::error::Error as _;
use std::ffi::OsString;
use std::fs;
use std::io;
use std::os::unix::ffi::OsStringExt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_util::{FutureExt, StreamExt};
use http_body_util::BodyExt;
use reqwest::header::{self, HeaderMap};
use reqwest::{Method, Url};
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::fs::File;
use tokio_util::sync::CancellationToken;

use super::{
  Client, DESCRIPTION_LIMIT, Error, RESPONSE_LIMIT, RichPost, multipart, pause,
};
use crate::Output;
use crate::exec::tests::PATIENCE;
use crate::ghted::tests::{fast, no_retries, raw_server};
use crate::net::tests::{Server, refused_url, slow, text};
use crate::net::{self, Proxy, Timeouts};
use crate::retry::Failure;
use crate::tests::SharedBuf;

const GOOD: &str = r#"{"ok":true,"result":{}}"#;
const LIMIT: &str = r#"{"ok":false,"error_code":429,"parameters":{"retry_after":1}}"#;
const TOKEN: &str = "123:secret";

fn client(url: &Url) -> Client {
  Client::new(format!(" {TOKEN}\n"))
    .server_url(url.as_str())
    .proxy(Proxy::Direct)
    .backoff(fast().max_retries_time(Duration::from_millis(3)))
    .stderr(Output::Null)
}

fn post() -> RichPost {
  RichPost::new(" @channel ", " notes ")
}

async fn send(client: &Client) -> super::Result<()> {
  client.send(&CancellationToken::new(), &post()).await
}

#[test]
fn proxy_authority_starts_after_scheme() {
  for base in [
    "https:/u:p@proxy/https://api.telegram.org",
    "https:proxy/https://api.telegram.org",
    "https:///u@p/https://host",
  ] {
    assert!(
      matches!(Client::new(TOKEN).server_url(base).endpoint(), Err(Error::Invalid(_))),
      "{base}"
    );
  }
  assert!(
    Client::new(TOKEN).server_url("HTTPS://proxy/https://host/@x").endpoint().is_ok()
  );
}

#[tokio::test]
async fn nested_url_diagnostics() {
  let bot = Client::new(TOKEN);
  for encoded in [
    "123%253Asecret",
    "123%25253asecret",
    "123%5Cu003Asecret",
    r"123\u00253Asecret",
    "123%253A%73ecret",
    "123%25%33%41secret",
  ] {
    for key in ["detail", "description"] {
      let body = json!({(key):format!("proxy?url=/bot{encoded}")}).to_string();
      assert_nested_redaction(&bot, &body, encoded);
    }
  }
  let unrelated = r"x%GG %20 %FF \u0000 %25 / ü";
  assert_eq!(bot.redact(unrelated), unrelated);
  assert_redacted_log(r#"{"detail":"?url=/bot123%253Asecret"}"#).await;
}

#[tokio::test]
async fn nested_proxy_diagnostics() {
  let bot = Client::new(TOKEN);
  for n in [1, 2, 4, 8] {
    for suffix in ["u003A", "u003a"] {
      let detail = format!("/bot123{}{suffix}secret", "\\".repeat(n));
      let body = json!({"detail":detail, "ok":false}).to_string();
      assert_nested_redaction(&bot, &body, "secret");
    }
  }
  let text = r"other\file %20 / \u003A";
  assert_eq!(bot.redact(text), text);
  assert_redacted_log(r#"{"detail":"/bot123\\u003Asecret","ok":false}"#).await;
}

fn assert_nested_redaction(bot: &Client, body: &str, secret: &str) {
  let Err(Failure::Pause(error, _)) = bot.decode(429, body.as_bytes()) else { panic!() };
  assert_hidden(&error);
  assert!(!format!("{error} {error:?}").contains(secret));
  assert!(error.to_string().contains("[REDACTED]"));
}

async fn assert_redacted_log(body: &'static str) {
  let calls = AtomicUsize::new(0);
  let server = Server::start(move |_| {
    let first = calls.fetch_add(1, Ordering::SeqCst) == 0;
    async move { if first { text(429, body) } else { text(200, GOOD) } }.boxed()
  })
  .await;
  let log = SharedBuf::default();
  send(&client(&server.url("/")).stderr(Output::writer(log.clone()))).await.unwrap();
  assert!(log.text().contains("[REDACTED]"));
  assert!(!log.text().contains("secret"));
}

#[test]
fn damaged_api_fields_stop() {
  let bot = Client::new(TOKEN);
  for input in [
    r#""ok":true"#,
    "{&quot;ok&quot;:true}",
    "{'ok':true}",
    r"{\u0022ok\u0022:true}",
    "<pre>{&#34;ok&#34;:true}</pre>",
    "{&amp;quot;ok&amp;quot;:true}",
    "{&#x27;result&#x27;:{}}",
    r"{\x22error_code\x22:400}",
    r#"<script>var msg = '{\"ok\":true}';</script>"#,
    r#""{\"ok\":true}""#,
    r#"trace: {\\\"result\\\":{}}"#,
    r#"trace: {"result":"#,
    r#""result" : {}"#,
    r#""error_code":400"#,
    r#"trace: {"id":7,"\u006fk":true} trailing"#,
  ] {
    assert!(
      matches!(bot.decode(429, input.as_bytes()), Err(Failure::Stop(_))),
      "{input}"
    );
  }
}

#[test]
fn unrelated_proxy_fields_allow_retry() {
  let bot = Client::new(TOKEN);
  for input in [
    r#"Rate limited; trace: {"request_id":"abc"}"#,
    r#"<script>let data = {"a":1};</script>"#,
    r#"retry: {"note":"ok"}"#,
    "<script>var s = {'result':'pending'};</script>",
    "{&quot;note&quot;:&quot;ok&quot;}",
    r#"<script>var c = {"result":"pending"};</script>"#,
    r#"<script>const state = {"result":"rate limited"};</script>"#,
    r#"proxy: {"result":null,"ok":false}"#,
    r#""rate limited""#,
  ] {
    assert!(
      matches!(bot.decode(429, input.as_bytes()), Err(Failure::Pause(..))),
      "{input}"
    );
  }
}

#[test]
fn ambiguous_rate_limits_stop() {
  let bot = Client::new(TOKEN);
  for (status, input) in [
    (429, r#"{"result":{"message_id":17}}"#),
    (429, r#"{"ok":true,"ok":false}"#),
    (429, r#"{"ok":true} trailing"#),
    (429, "\u{feff}{\"ok\":true}"),
    (429, r#"[{"ok":true}]"#),
    (429, r#"gateway: {"error_code":400}"#),
    (429, r#"{"error_code":400,"error_code":429}"#),
    (429, r#"{"ok":true,"\u006fk":false}"#),
    (200, r#"{"ok":false,"error_code":400,"error_code":429}"#),
    (200, r#"{"ok":false,"error_code":429,"result":{}}"#),
  ] {
    assert!(
      matches!(bot.decode(status, input.as_bytes()), Err(Failure::Stop(_))),
      "{status}: {input}"
    );
  }
  for input in [
    "",
    "rate limited",
    "Too Many Requests [global]",
    "<style>body {display: none}</style>",
    "[global] Too Many Requests",
    r#"{"ok":false,"result":null}"#,
    r#"{"ok":false,"description":"\"ok\": true","data":[{"ok":true}]}"#,
  ] {
    assert!(matches!(bot.decode(429, input.as_bytes()), Err(Failure::Pause(..))));
  }
}

#[tokio::test]
async fn document_errors_identify_the_file() {
  let dir = tempdir().unwrap();
  let first = dir.path().join("empty");
  fs::write(&first, []).unwrap();
  let server = Server::start(|_| async { text(200, GOOD) }.boxed()).await;
  let bot = client(&server.url("/"));
  let folder = dir.path().join(format!("folder-{TOKEN}"));
  fs::create_dir(&folder).unwrap();
  for path in [folder.clone(), folder.join("missing"), folder.join("a\nb")] {
    let rich = post().documents([first.clone(), path]);
    let error = bot.send(&CancellationToken::new(), &rich).await.unwrap_err();
    assert_hidden(&error);
    assert!(error.to_string().contains("folder-[REDACTED]"), "{error}");
    assert!(!error.to_string().contains('\n'));
  }
  assert_eq!(server.accepted(), 0);
}

#[tokio::test]
async fn rejects_unknown_file_size() {
  let server = Server::start(|_| async { text(200, GOOD) }.boxed()).await;
  let bot = client(&server.url("/"));
  for path in ["/proc/meminfo", "/proc/cpuinfo", "/sys/class/net/lo/mtu"] {
    let error = bot.send(&CancellationToken::new(), &post().documents([path])).await;
    assert!(matches!(error, Err(Error::Invalid(_))), "{error:?}");
  }
  assert_eq!(server.accepted(), 0);
}

#[tokio::test]
async fn sends_empty_regular_document() {
  let dir = tempdir().unwrap();
  let file = dir.path().join("empty");
  fs::write(&file, []).unwrap();
  let server = Server::start(|_| async { text(200, GOOD) }.boxed()).await;
  let bot = client(&server.url("/"));
  bot.send(&CancellationToken::new(), &post().documents([file])).await.unwrap();
  assert_eq!(server.accepted(), 1);
}

#[tokio::test]
async fn fifo_without_writer() {
  use rustix::fs::{CWD, FileType, Mode, mknodat};
  let dir = tempdir().unwrap();
  let name = dir.path().join("pipe");
  mknodat(CWD, &name, FileType::Fifo, Mode::RUSR | Mode::WUSR, 0).unwrap();
  let server = Server::start(|_| async { text(200, GOOD) }.boxed()).await;
  let bot = client(&server.url("/"));
  // Building the HTTP client can outlast the file guard under load. Only the
  // attempt opens the pipe, and it must reject the descriptor before connecting.
  let http = net::api_client_with(&bot.timeouts, Proxy::Direct).unwrap();
  let url = bot.endpoint().unwrap();
  let rich = post().documents([&name]);
  let result = tokio::time::timeout(PATIENCE, bot.attempt(&http, &url, &rich)).await;
  if result.is_err() {
    // Release even a regressed blocking open before the runtime shuts down.
    let _writer = fs::OpenOptions::new().read(true).write(true).open(name).unwrap();
    panic!("FIFO blocked without a writer");
  }
  assert!(matches!(result, Ok(Err(Failure::Stop(Error::Invalid(_))))));
  assert_eq!(server.accepted(), 0);
}

#[tokio::test]
async fn validates_before_sending() {
  assert_eq!(Client::new(TOKEN).server, "https://api.telegram.org");
  let server = Server::start(|_| async { text(200, GOOD) }.boxed()).await;
  let url = server.url("/");
  for token in ["", " \t", "x?", "x/y", "x%", "x#", "x x", "é"] {
    let bad = Client::new(token).server_url(url.as_str()).proxy(Proxy::Direct);
    assert!(matches!(send(&bad).await, Err(Error::Invalid(_))));
  }
  for base in [
    "",
    "http://[", // DevSkim: ignore DS137138
    "http:///api",
    "ftp://x",
    "https://a@b",
    "https://x?y",
    "https://x#y",
    "https://x\ny",
    "https://x\\y",
  ] {
    assert!(matches!(client(&url).server_url(base).endpoint(), Err(Error::Invalid(_))));
  }
  let cancel = CancellationToken::new();
  for (chat, markdown) in [("", "m"), (" ", "m"), ("c", ""), ("c", "\t")] {
    let result = client(&url).send(&cancel, &RichPost::new(chat, markdown)).await;
    assert!(matches!(result, Err(Error::Invalid(_))));
  }
  let bad = client(&url).backoff(fast().step(Duration::ZERO));
  assert!(matches!(send(&bad).await, Err(Error::Invalid(_))));
  let bad =
    client(&url).timeouts(Timeouts { connect: Duration::ZERO, ..Timeouts::default() });
  assert!(matches!(send(&bad).await, Err(Error::Http(_))));
  cancel.cancel();
  let result = client(&url).send(&cancel, &post()).await;
  assert!(matches!(result, Err(Error::Canceled { last: None })));
  assert_eq!(server.accepted(), 0);
}

struct Recorded {
  method: Method,
  path: String,
  headers: HeaderMap,
  bytes: Vec<u8>,
}

impl Recorded {
  fn parts(&self) -> Vec<(&str, &str)> {
    assert_eq!(self.method, Method::POST);
    assert_eq!(self.path, "/prefix/bot123:secret/sendRichMessage");
    assert!(!self.headers.contains_key(header::AUTHORIZATION));
    assert_eq!(
      self.headers[header::CONTENT_LENGTH].to_str().unwrap(),
      self.bytes.len().to_string()
    );
    let boundary = self.headers[header::CONTENT_TYPE]
      .to_str()
      .unwrap()
      .strip_prefix("multipart/form-data; boundary=")
      .unwrap();
    assert_ne!(boundary, "");
    let body = std::str::from_utf8(&self.bytes).unwrap();
    let delimiter = format!("--{boundary}");
    let mut parts = body.split(&delimiter);
    assert_eq!(parts.next(), Some(""));
    let mut fields: Vec<_> = parts.collect();
    assert_eq!(fields.pop(), Some("--\r\n"));
    fields
      .into_iter()
      .map(|field| {
        field
          .strip_prefix("\r\nContent-Disposition: form-data; name=")
          .unwrap()
          .strip_suffix("\r\n")
          .unwrap()
          .split_once("\r\n\r\n")
          .unwrap()
      })
      .collect()
  }
}

#[tokio::test]
async fn sends_rich_post_and_reopens_duplicate_names() {
  let dir = tempdir().unwrap();
  let second = dir.path().join("other");
  fs::create_dir(&second).unwrap();
  let first = dir.path().join("a[1].txz");
  let other = second.join("a[1].txz");
  fs::write(&first, "0").unwrap();
  fs::write(&other, "1").unwrap();
  let requests = Arc::new(Mutex::new(Vec::new()));
  let recorded = requests.clone();
  let server = Server::start(move |request| {
    let recorded = recorded.clone();
    async move {
      let (head, body) = request.into_parts();
      let bytes = body.collect().await.unwrap().to_bytes().to_vec();
      let mut seen = recorded.lock().unwrap();
      seen.push(Recorded {
        method: head.method,
        path: head.uri.to_string(),
        headers: head.headers,
        bytes,
      });
      if seen.len() == 1 { text(429, r#"{"ok":false}"#) } else { text(200, GOOD) }
    }
    .boxed()
  })
  .await;
  let changed = first.clone();
  let mut bot = client(&server.url("/prefix///"));
  bot.retry = bot.retry.before_retry(move || {
    fs::remove_file(&changed).unwrap();
    fs::write(&changed, "new").unwrap();
  });
  assert_eq!(server.accepted(), 0);
  let rich = post().documents(["ignored"]).documents([first, other]).silent(true);
  bot.send(&CancellationToken::new(), &rich).await.unwrap();
  send(&bot).await.unwrap();
  let seen = requests.lock().unwrap();
  assert_eq!(seen.len(), 3);
  for (request, first) in seen.iter().zip(["0", "new"]) {
    let fields = request.parts();
    assert_eq!(fields.len(), 5);
    assert_eq!(fields[0], ("\"chat_id\"", "@channel"));
    for (i, data) in [first, "1"].into_iter().enumerate() {
      let part = format!("doc{i}-a[1].txz");
      let head = format!(
        "\"{part}\"; filename=\"{part}\"\r\nContent-Type: application/octet-stream"
      );
      assert_eq!(fields[i + 1], (head.as_str(), data));
    }
    assert_eq!(fields[3].0, "\"rich_message\"");
    let actual: Value = serde_json::from_str(fields[3].1).unwrap();
    let markdown = " notes \n\n[a\\[1\\]\\.txz](tg://document?id=doc0)\n\n\
                    [a\\[1\\]\\.txz](tg://document?id=doc1)";
    assert_eq!(
      actual,
      json!({"markdown": markdown, "media": [
        {"id":"doc0","media":{"type":"document","media":"attach://doc0-a[1].txz"}},
        {"id":"doc1","media":{"type":"document","media":"attach://doc1-a[1].txz"}}
      ]})
    );
    assert_eq!(fields[4], ("\"disable_notification\"", "true"));
  }
  assert_eq!(
    seen[2].parts(),
    [("\"chat_id\"", "@channel"), ("\"rich_message\"", r#"{"markdown":" notes "}"#)]
  );
}

#[tokio::test]
async fn document_errors_stop_before_network() {
  let dir = tempdir().unwrap();
  let path = dir.path().join("document");
  fs::write(&path, "abc").unwrap();
  let server = Server::start(|_| async { text(200, GOOD) }.boxed()).await;
  let bot = client(&server.url("/"));
  let cancel = CancellationToken::new();
  let missing = post().documents([path.clone(), dir.path().join(TOKEN)]);
  let error = bot.send(&cancel, &missing).await.unwrap_err();
  assert!(matches!(error, Error::Io(_)));
  assert_hidden(&error);
  for bad in [
    dir.path().to_owned(),
    PathBuf::from("/"),
    dir.path().join("a\r\nb"),
    dir.path().join(OsString::from_vec(vec![0xff])),
  ] {
    let result = bot.send(&cancel, &post().documents([bad])).await;
    assert!(matches!(result, Err(Error::Invalid(_))));
  }
  assert_eq!(server.accepted(), 0);
  assert_eq!(multipart::label(r"a\b[c]_d*é$.txt"), r"a\\b\[c\]\_d\*é\$\.txt");
  let overflow = multipart::prepare(&bot, &post(), u64::MAX).await;
  assert!(matches!(overflow, Err(Error::Invalid(ref s)) if s == "body overflow"));
  let bad = Err(io::Error::from(io::ErrorKind::PermissionDenied));
  assert!(matches!(multipart::regular(bad, "doc"), Err(Error::Io(_))));
  let bad_read = Err(io::Error::from(io::ErrorKind::PermissionDenied));
  assert!(matches!(multipart::check_size(bad_read, 0, "doc"), Err(Error::Io(_))));
  let mut short =
    multipart::file_stream(File::open(&path).await.unwrap(), 4, "small".into());
  let error = short.next().await.unwrap().unwrap_err();
  assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
  assert!(error.to_string().contains("small"));
  let mut growing =
    multipart::file_stream(File::open(&path).await.unwrap(), 2, "doc".into());
  assert_eq!(&growing.next().await.unwrap().unwrap()[..], b"ab");
  assert!(growing.next().await.is_none());
}

#[tokio::test]
async fn short_upload_preserves_safe_path() {
  let dir = tempdir().unwrap();
  let path = dir.path().join(format!("report-{TOKEN}"));
  fs::write(&path, "abc").unwrap();
  let server = Server::start(|request| {
    async move {
      let _ = request.into_body().collect().await;
      text(200, GOOD)
    }
    .boxed()
  })
  .await;
  let bot = client(&server.url("/"));
  let http = net::api_client_with(&bot.timeouts, Proxy::Direct).unwrap();
  let rich = post().documents([&path]);
  let (headers, body) = multipart::prepare(&bot, &rich, 0).await.unwrap();
  fs::write(&path, []).unwrap();
  let request =
    net::Request { method: Method::POST, url: bot.endpoint().unwrap(), headers, body };
  let error = net::send_once(&CancellationToken::new(), &http, request, &bot.timeouts)
    .await
    .unwrap_err();
  assert!(!net::request_unsent(&error));
  let safe = bot.transport(&error);
  assert_hidden(&safe);
  assert!(safe.to_string().contains("report-[REDACTED]"), "{safe}");
  let Error::Http(inner) = safe else { panic!() };
  assert_eq!(inner.kind(), io::ErrorKind::UnexpectedEof);
}

#[tokio::test]
async fn quoted_name_and_binary_document() {
  let dir = tempdir().unwrap();
  let path = dir.path().join("é\"\\.bin");
  let binary = vec![0xff; 70_000];
  fs::write(&path, &binary).unwrap();
  let (_, body) =
    multipart::prepare(&Client::new(TOKEN), &post().documents([path]), 0).await.unwrap();
  let net::Body::Stream { mut stream, length } = body else { panic!("expected stream") };
  let mut bytes = vec![];
  while let Some(chunk) = stream.next().await {
    bytes.extend_from_slice(&chunk.unwrap());
  }
  assert_eq!(length.unwrap(), bytes.len() as u64);
  let at = bytes.iter().position(|&b| b == 0xff).unwrap();
  assert_eq!(binary, bytes[at..at + binary.len()]);
  let head = std::str::from_utf8(&bytes[..at]).unwrap();
  assert!(head.contains(r#"name="doc0-é\"\\.bin"; filename="doc0-é\"\\.bin""#));
}

#[tokio::test]
async fn api_error_table() {
  for (status, body, code) in [
    (400, r#"{"error_code":400,"description":"bad Markdown"}"#, 400),
    (401, r#"{"error_code":401}"#, 401),
    (402, r#"{"error_code":402}"#, 402),
    (403, r#"{"error_code":403}"#, 403),
    (404, r#"{"error_code":404}"#, 404),
    (409, r#"{"error_code":409}"#, 409),
    (408, r#"{"error_code":408}"#, 408),
    (200, r#"{"ok":false,"error_code":400}"#, 400),
    (400, " invalid JSON ", 400),
    (500, "invalid JSON", 500),
    (503, r#"{"error_code":400}"#, 503),
    (200, "{}", 500),
    (429, LIMIT, 429),
    (403, LIMIT, 429),
    (503, LIMIT, 503),
    (429, r#"{"error_code":400}"#, 400),
    (429, GOOD, 429),
    (200, r#"{"error_code":429}"#, 429),
    (200, LIMIT, 429),
  ] {
    let calls = AtomicUsize::new(0);
    let server = Server::start(move |_| {
      let first = calls.fetch_add(1, Ordering::SeqCst) == 0;
      async move { if first { text(status, body) } else { text(200, GOOD) } }.boxed()
    })
    .await;
    let log = SharedBuf::default();
    let bot = client(&server.url("/"))
      .backoff(fast().max_retries_time(Duration::from_secs(2)))
      .stderr(Output::writer(log.clone()));
    let start = Instant::now();
    let result = send(&bot).await;
    if matches!(status, 200 | 429) && body == LIMIT {
      result.unwrap();
      // The line tells the wait that the client chose, `retry_after` and the backoff of
      // a millisecond; the elapsed time shows that it was waited.
      let text = log.text();
      assert!(text.contains(", sleep 1.001s,"), "{text}");
      assert!(start.elapsed() >= Duration::from_secs(1));
      assert_eq!(server.accepted(), 2);
    } else {
      let error = result.unwrap_err();
      assert_eq!(server.accepted(), 1);
      assert!(error.to_string().contains(&code.to_string()));
      let Error::Api { code: actual, description } = error else { panic!("{error}") };
      assert_eq!(actual, code);
      if status == 400 {
        assert_eq!(
          description,
          if body.starts_with('{') { "bad Markdown" } else { "invalid JSON" }
        );
      }
    }
  }
}

#[tokio::test]
async fn never_follows_a_redirect() {
  for status in [301, 302, 303, 307, 308] {
    let server = Server::start(move |_| {
      async move {
        let mut reply = match status {
          301 => text(status, &"x".repeat(RESPONSE_LIMIT + 1)),
          302 => slow(status, None, Duration::from_secs(30)),
          _ => text(status, GOOD),
        };
        reply.headers_mut().insert(header::LOCATION, "/next".parse().unwrap());
        reply
      }
      .boxed()
    })
    .await;
    let bot = client(&server.url("/")).timeouts(Timeouts {
      response_stall: Duration::from_millis(150),
      ..Timeouts::default()
    });
    let error = send(&bot).await.unwrap_err();
    assert!(matches!(error, Error::Api { code, .. } if code == u64::from(status)));
    assert_eq!(server.accepted(), 1);
  }
}

fn assert_hidden(error: &Error) {
  let mut cause: Option<&dyn std::error::Error> = Some(error);
  while let Some(err) = cause {
    assert!(!format!("{err} {err:?}").contains(TOKEN));
    cause = err.source();
  }
}

#[tokio::test]
async fn fallback_kind_for_connection_errors() {
  let (url, _held) = refused_url();
  let limits = Timeouts::default();
  let http = net::api_client_with(&limits, Proxy::Direct).unwrap();
  let request = net::Request {
    url,
    method: Method::POST,
    headers: HeaderMap::new(),
    body: net::Body::Empty,
  };
  let error =
    net::send_once(&CancellationToken::new(), &http, request, &limits).await.unwrap_err();
  assert_eq!(super::transport_kind(&error), io::ErrorKind::NotConnected);
  let bot = Client::new(TOKEN);
  let other = io::Error::other(TOKEN);
  let unknown = io::Error::from_raw_os_error(-1);
  for source in [None, Some(&other as &dyn std::error::Error), Some(&unknown)] {
    let safe = bot.sanitized(&error, source);
    assert_hidden(&safe);
    let Error::Http(inner) = safe else { panic!() };
    assert_eq!(inner.kind(), io::ErrorKind::NotConnected);
  }
  assert_eq!(super::transport_kind(&net::Error::Canceled), io::ErrorKind::Other);
}

#[tokio::test]
async fn response_body_category() {
  let reply = b"HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\nx";
  let (url, _) = raw_server(vec![reply]).await;
  let bot = client(&url);
  let http = net::api_client_with(&bot.timeouts, Proxy::Direct).unwrap();
  let request = net::Request {
    url: bot.endpoint().unwrap(),
    method: Method::POST,
    headers: HeaderMap::new(),
    body: net::Body::Empty,
  };
  let cancel = CancellationToken::new();
  let response = net::send_once(&cancel, &http, request, &bot.timeouts).await.unwrap();
  let error =
    net::StallBody::new(response, &bot.timeouts).bytes(&cancel).await.unwrap_err();
  assert_eq!(super::transport_kind(&error), io::ErrorKind::InvalidData);
  let safe = bot.transport(&error);
  assert_hidden(&safe);
  let Error::Http(source) = safe else { panic!() };
  assert_ne!(source.kind(), io::ErrorKind::Other);
}

#[tokio::test(start_paused = true)]
async fn request_timeout_category() {
  let held = Mutex::new(Some(net::tests::hold_clock()));
  let server = Server::start(move |_| {
    drop(held.lock().unwrap().take());
    std::future::pending().boxed()
  })
  .await;
  let bot = client(&server.url("/"));
  let http = net::http_client_with(Duration::from_secs(10), Proxy::Direct).unwrap();
  let error = http
    .post(bot.endpoint().unwrap())
    .timeout(Duration::from_secs(2))
    .send()
    .await
    .unwrap_err();
  assert!(error.is_timeout());
  let safe = bot.transport(&net::Error::Sent(error));
  assert_hidden(&safe);
  let Error::Http(source) = safe else { panic!() };
  assert_eq!(source.kind(), io::ErrorKind::TimedOut);
  let error = http
    .post(bot.endpoint().unwrap())
    .timeout(Duration::from_secs(2))
    .send()
    .await
    .unwrap_err();
  let safe = bot.transport(&net::Error::Redirected(error));
  assert_hidden(&safe);
  let Error::Http(source) = safe else { panic!() };
  assert_eq!(source.kind(), io::ErrorKind::TimedOut);
}

#[tokio::test]
async fn transport_errors() {
  for recover in [true, false] {
    let (url, socket) = refused_url();
    let mut held = Some(socket);
    let log = SharedBuf::default();
    let mut bot = client(&url).stderr(Output::writer(log.clone()));
    bot.retry = bot.retry.before_retry(move || {
      if recover {
        let server = held.take().unwrap().listen(1).unwrap();
        tokio::spawn(async move {
          let (stream, _) = server.accept().await.unwrap();
          let io = hyper_util::rt::TokioIo::new(stream);
          let service = hyper::service::service_fn(
            |request: hyper::Request<hyper::body::Incoming>| async {
              request.into_body().collect().await?;
              Ok::<_, hyper::Error>(text(200, GOOD))
            },
          );
          hyper::server::conn::http1::Builder::new()
            .serve_connection(io, service)
            .await
            .unwrap();
        });
      }
    });
    let result = send(&bot).await;
    if recover {
      result.unwrap();
    } else {
      let error = result.unwrap_err();
      let Error::Http(ref source) = error else { panic!("{error}") };
      assert_eq!(source.kind(), io::ErrorKind::ConnectionRefused);
      assert_hidden(&error);
    }
    let line = log.text();
    assert!(line.contains("[REDACTED]"), "{line}");
    assert!(!line.contains(TOKEN));
  }
  for reply in [
    &b""[..],
    b"HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\nx",
    b"HTTP/1.1 429 Too Many Requests\r\nContent-Length: 2\r\n\r\nx",
  ] {
    let (url, calls) = raw_server(vec![reply]).await;
    let error = send(&client(&url)).await.unwrap_err();
    assert!(matches!(error, Error::Http(_)));
    assert_hidden(&error);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
  }
  for body in [
    "bad JSON",
    r#"{"ok":true,"result":42}"#,
    r#"{"ok":true}"#,
    r#"{"ok":true,"result":null}"#,
  ] {
    let server = Server::start(move |_| async move { text(200, body) }.boxed()).await;
    assert!(matches!(send(&client(&server.url("/"))).await, Err(Error::Json(_))));
    assert_eq!(server.accepted(), 1);
  }
}

#[tokio::test]
async fn pause_does_not_leak() {
  let calls = AtomicUsize::new(0);
  let server = Server::start(move |_| {
    let at = calls.fetch_add(1, Ordering::SeqCst);
    async move {
      match at {
        0 => text(429, LIMIT),
        1 => text(429, "{}"),
        _ => text(200, GOOD),
      }
    }
    .boxed()
  })
  .await;
  let log = SharedBuf::default();
  let bot = client(&server.url("/"))
    .backoff(fast().max_retries_time(Duration::from_millis(1500)))
    .stderr(Output::writer(log.clone()));
  let start = Instant::now();
  send(&bot).await.unwrap();
  // Go: the pause of the first failure is waited once, and the second failure, which
  // gives none, waits only the backoff.
  let text = log.text();
  let pauses: Vec<&str> = text
    .lines()
    .map(|line| {
      let (_, rest) = line.split_once(", sleep ").expect("a retry line");
      rest.split_once(',').expect("the pause ends with a comma").0
    })
    .collect();
  assert_eq!(pauses, ["1.001s", "1ms"], "{text}");
  assert!(start.elapsed() >= Duration::from_secs(1));
  assert_eq!(server.accepted(), 3);
}

#[tokio::test]
async fn over_budget_and_canceled_wait() {
  let server = Server::start(|_| {
    async { text(429, r#"{"parameters":{"retry_after":3600}}"#) }.boxed()
  })
  .await;
  let bot = client(&server.url("/"));
  assert!(matches!(send(&bot).await, Err(Error::Api { code: 429, .. })));
  assert_eq!(server.accepted(), 1);
  let cancel = CancellationToken::new();
  let stop = cancel.clone();
  let mut bot = bot.backoff(fast().max_retries_time(Duration::from_secs(4000)));
  bot.retry = bot.retry.before_retry(move || {
    let stop = stop.clone();
    tokio::spawn(async move { stop.cancel() });
  });
  let error = bot.send(&cancel, &post()).await.unwrap_err();
  assert!(matches!(error, Error::Canceled { .. }));
  assert!(error.source().unwrap().to_string().contains("429"));
  assert_eq!(server.accepted(), 2);
}

#[test]
fn numbers_outside_float_range() {
  let bot = Client::new(TOKEN);
  let big = "9".repeat(400);
  for raw in [
    "1e400",
    "1E+400",
    "-1e400",
    "1e-400",
    &format!("-{big}"),
    &format!("{big}.5"),
    &format!("0.{big}e500"),
  ] {
    for status in [200, 429] {
      let input = LIMIT.replace(":1}", &format!(":{raw}}}"));
      let result = bot.decode(status, input.as_bytes());
      assert!(
        matches!(
          result,
          Err(Failure::Pause(Error::Api { code: 429, .. }, Duration::ZERO))
        ),
        "{status}: {input}"
      );
    }
    let conflict = LIMIT.replace(":1}", &format!(":{raw}}}")).replace("429", "400");
    assert!(matches!(bot.decode(429, conflict.as_bytes()), Err(Failure::Stop(_))));
  }
  for raw in ["1e+", "001.1", "-009", "1.1.1", "1e400e2"] {
    let input = LIMIT.replace(":1}", &format!(":{raw}}}"));
    assert!(matches!(
      bot.decode(200, input.as_bytes()),
      Err(Failure::Stop(Error::Json(_)))
    ));
  }
}

#[test]
fn pause_values() {
  for (value, expected) in [
    ("1", 1),
    ("9223372037", 9_223_372_037),
    ("0", 0),
    ("null", 0),
    ("-1", 0),
    ("1.5", 0),
    ("\"1\"", 0),
  ] {
    assert_eq!(
      pause(&serde_json::from_str(value).unwrap()),
      Duration::from_secs(expected)
    );
  }
  let bot = Client::new(TOKEN);
  for (raw, expected) in [
    ("18446744073709551616", Duration::MAX),
    ("20000000000000000000", Duration::MAX),
    ("10000000000000000000", Duration::from_secs(10_000_000_000_000_000_000)),
    ("18446744073709551615", Duration::MAX),
    ("9999999999999999999999999", Duration::MAX),
    ("18446744073709551616.5", Duration::ZERO),
    ("1e20", Duration::ZERO),
    ("-1", Duration::ZERO),
    (r#""a\"99999999999999999999999999""#, Duration::ZERO),
  ] {
    let input = format!(r#"{{"parameters":{{"retry_after":{raw}}}}}"#);
    let Err(Failure::Pause(_, delay)) = bot.decode(429, input.as_bytes()) else {
      panic!("{input}")
    };
    assert_eq!(delay, expected, "{raw}");
  }
}

#[tokio::test]
async fn diagnostic_limits_and_secrets() {
  let bot = Client::new(TOKEN);
  for (input, expected) in [
    ("POST /bot123:secret: 123:secret failed", "POST /bot[REDACTED]: [REDACTED] failed"),
    ("no token", "no token"),
  ] {
    assert_eq!(bot.redact(input), expected);
  }
  assert_eq!(Client::new("plain").redact("a plain b"), "a [REDACTED] b");
  for token in ["123%3Asecret", "123%3asecret", r"123\u003asecret", r"123\u003Asecret"] {
    let input = format!("POST /bot{token}/sendRichMessage");
    let Err(Failure::Pause(error, _)) = bot.decode(429, input.as_bytes()) else {
      panic!("not a rate limit")
    };
    assert!(!format!("{error} {error:?}").contains(token));
    assert!(error.to_string().contains("[REDACTED]"));
  }
  let message = format!("{TOKEN}{}", "é".repeat(DESCRIPTION_LIMIT));
  let bytes = json!({"description":message}).to_string();
  let Err(Failure::Stop(error)) = bot.decode(400, bytes.as_bytes()) else { panic!() };
  assert_hidden(&error);
  let Error::Api { description, .. } = error else { panic!() };
  assert!(description.starts_with("[REDACTED]"));
  assert!(description.len() <= DESCRIPTION_LIMIT);
  for extra in [0, 1] {
    let server = Server::start(move |_| {
      async move {
        let padding = " ".repeat(RESPONSE_LIMIT + extra - GOOD.len());
        text(200, &format!("{GOOD}{padding}"))
      }
      .boxed()
    })
    .await;
    let result = send(&client(&server.url("/"))).await;
    if extra == 0 {
      result.unwrap();
    } else {
      assert!(matches!(result, Err(Error::Json(_))));
    }
    assert_eq!(server.accepted(), 1);
  }
}

#[tokio::test(start_paused = true)]
async fn stalled_response_stops() {
  use futures_util::stream;
  use hyper::body::Frame;
  use std::convert::Infallible;
  let server = Server::start(|_| {
    async {
      let part = Frame::data(bytes::Bytes::from_static(br#"{"ok":"#));
      let frames =
        stream::once(async move { Ok::<_, Infallible>(part) }).chain(stream::pending());
      hyper::Response::new(BodyExt::boxed_unsync(http_body_util::StreamBody::new(frames)))
    }
    .boxed()
  })
  .await;
  let bot = client(&server.url("/")).timeouts(Timeouts {
    response_stall: Duration::from_millis(150),
    ..Timeouts::default()
  });
  *bot.first_chunk.lock().unwrap() = Some(net::tests::hold_clock());
  assert!(matches!(send(&bot).await, Err(Error::Stalled(_))));
  assert!(bot.first_chunk.lock().unwrap().is_none());
  assert_eq!(server.accepted(), 1);
  let limit = Duration::from_secs(1);
  let error = net::Error::Timeout { what: "response headers", limit };
  assert!(matches!(bot.transport(&error), Error::Timeout { .. }));
  *bot.first_chunk.lock().unwrap() = Some(net::tests::hold_clock());
  assert!(matches!(send(&bot.backoff(no_retries())).await, Err(Error::Stalled(_))));
}
