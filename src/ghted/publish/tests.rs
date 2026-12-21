//! Release publishing against local GitHub servers, in real time.
// cspell:ignore ghted reqwest tokio octet ratelimit mkfifo tempfile commitish
use super::{
  Bars, DeleteAsset, DeleteRelease, EnsureRelease, FindRelease, ListAssets, Upload,
  UploadAsset, file_stream, regular, sized, update,
};
use crate::Output;
use crate::exec::SharedOutput;
use crate::exec::tests::PATIENCE;
use crate::ghted::tests::{Sequence, Step, fast, now, raw_server, test_client};
use crate::ghted::{Client, Error, Release};
use crate::net;
use crate::net::tests::{Server, refused_url, text};
use crate::progress::Progress;
use crate::progress::tests::{Finishes, recording_bar};
use futures_util::{FutureExt, StreamExt};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use std::ffi::OsStr;
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::UNIX_EPOCH;
use tempfile::TempDir;
use tokio::sync::Barrier;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
const RELEASES: &str = "/repos/o/r/releases";
const CONFLICT: &str = concat!(
  r#"{"message":"Validation Failed","errors":["#,
  r#"{"resource":"ReleaseAsset","code":"already_exists","field":"name"}]}"#
);
const LIST: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n[]";
const UPDATED: &str = r#"{"id":4,"name":"new","body":"notes"}"#;
/// Name, set name, set body, PATCH body (empty for none), resulting name and body.
type UpdateCase = (
  &'static str,
  Option<&'static str>,
  Option<&'static str>,
  &'static str,
  &'static str,
  &'static str,
);
/// Name, replace, steps and the status and message of the failure, if any.
type ConflictCase<'a> = (&'static str, bool, Vec<Step>, Option<(u16, &'a str)>);
/// A step for a path below the releases of `o/r`.
fn step(method: &'static str, path: &str, status: u16, body: &str) -> Step {
  Step::new(method, &format!("{RELEASES}{path}"), status, body)
}
fn write(dir: &TempDir, name: &str, content: &[u8]) -> PathBuf {
  let path = dir.path().join(name);
  std::fs::write(&path, content).expect("the test file is written");
  path
}
fn chain(parts: [Vec<Step>; 2]) -> Vec<Step> {
  parts.into_iter().flatten().collect()
}
fn temp_dir() -> TempDir {
  TempDir::new().expect("a temporary directory is created")
}
/// Bars that record `finish`, one record per attempt in the order the attempts started.
fn recording() -> (Bars, Arc<Mutex<Vec<Finishes>>>) {
  let all = Arc::new(Mutex::new(Vec::new()));
  let shared = Arc::clone(&all);
  let bars: Bars = Arc::new(move |_: Progress, _: &CancellationToken| {
    let (bar, finishes) = recording_bar();
    shared.lock().expect("bars lock").push(finishes);
    bar
  });
  (bars, all)
}
fn finished(all: &Mutex<Vec<Finishes>>) -> Vec<Option<String>> {
  let all = all.lock().expect("bars lock");
  all
    .iter()
    .flat_map(|finishes| finishes.lock().expect("finishes lock").clone())
    .collect()
}
/// Status and message of an API error.
fn api<T>(result: &Result<T, Error>) -> Option<(u16, &str)> {
  match result {
    Err(Error::Api { status, message }) => Some((*status, message.as_str())),
    _ => None,
  }
}
fn truncate(path: &Path) {
  let file = std::fs::File::options().write(true).open(path).expect("the file opens");
  file.set_len(4).expect("the file is truncated");
}
#[tokio::test]
async fn find_release_returns_the_published_release_or_the_lowest_draft() {
  let link = r#"</repos/o/r/releases?page=2>; rel="next", <other>; rel="last""#;
  let first = concat!(
    r#"[{"id":9,"draft":true,"tag_name":"v999"},"#,
    r#"{"id":1,"draft":false,"tag_name":"v999"}]"#
  );
  let second = concat!(
    r#"[{"id":2,"draft":true,"tag_name":"other"},"#,
    r#"{"id":3,"draft":true,"tag_name":"v999"},{"id":7,"draft":true,"tag_name":"v999"}]"#
  );
  let seq = Sequence::start(vec![
    step("GET", "/tags/app-v1", 200, r#"{"id":5,"tag_name":"app-v1"}"#),
    step("GET", "/tags/missing", 404, "{}"),
    step("GET", "?per_page=100", 200, first).header("Link", link),
    step("GET", "?page=2", 200, second),
    step("GET", "?per_page=100", 200, "[]"),
  ])
  .await;
  let client = test_client(&seq.url("/"));
  let token = CancellationToken::new();
  let found = client.find_release(&token, FindRelease::new("app-v1")).await;
  assert_eq!(found.expect("published").map(|release| release.id), Some(5));
  let missing = client.find_release(&token, FindRelease::new("missing")).await;
  assert!(missing.expect("a 404 is none").is_none());
  let draft = client.find_release(&token, FindRelease::new("v999").draft(true)).await;
  assert_eq!(draft.expect("drafts are listed").map(|release| release.id), Some(3));
  let none = client.find_release(&token, FindRelease::new("none").draft(true)).await;
  assert!(none.expect("an empty list").is_none());
  seq.check();
}
#[tokio::test]
async fn find_release_fails_on_a_broken_body() {
  for (draft, path) in [(false, "/tags/x"), (true, "?per_page=100")] {
    let seq = Sequence::start(vec![step("GET", path, 200, "broken")]).await;
    let client = test_client(&seq.url("/"));
    let options = FindRelease::new("x").draft(draft);
    let result = client.find_release(&CancellationToken::new(), options).await;
    assert!(matches!(result, Err(Error::Json(_))), "draft {draft}: {result:?}");
    seq.check();
  }
}
#[tokio::test]
async fn find_release_checks_the_tag_before_any_request() {
  let seq = Sequence::start(vec![]).await;
  let client = test_client(&seq.url("/"));
  let token = CancellationToken::new();
  for draft in [false, true] {
    for tag in ["", ".", "..", "a\tb", "a\nb", "a\rb", "a\u{1}b", "a\u{7f}b"] {
      let result = client.find_release(&token, FindRelease::new(tag).draft(draft)).await;
      assert!(matches!(result, Err(Error::Invalid(_))), "{tag:?} {draft}: {result:?}");
    }
  }
  seq.check();
  assert_eq!(seq.calls(), 0);
}
#[tokio::test]
async fn ensure_release_updates_creates_and_handles_the_create_race() {
  let get = |status: u16, body: &str| step("GET", "/tags/x", status, body);
  let post = |status: u16, body: &str| step("POST", "", status, body);
  let patch = |status: u16| step("PATCH", "/4", status, UPDATED);
  let exists = r#"{"errors":[{"code":"already_exists"}]}"#;
  let cases: Vec<(&str, Vec<Step>, Option<u16>)> = vec![
    ("unchanged", vec![get(200, UPDATED)], None),
    ("update", vec![get(200, r#"{"id":4}"#), patch(200)], None),
    ("update failure", vec![get(200, r#"{"id":4}"#), patch(400)], Some(400)),
    ("find failure", vec![get(400, "{}")], Some(400)),
    ("create", vec![get(404, "{}"), post(201, r#"{"id":4,"tag_name":"x"}"#)], None),
    ("create failure", vec![get(404, "{}"), post(400, "{}")], Some(400)),
    (
      "create validation",
      vec![get(404, "{}"), post(422, r#"{"message":"validation"}"#)],
      Some(422),
    ),
    (
      "race",
      vec![get(404, "{}"), post(422, exists), get(200, r#"{"id":4}"#), patch(200)],
      None,
    ),
    (
      "race missing",
      vec![get(404, "{}"), post(422, "already_exists"), get(404, "{}")],
      Some(422),
    ),
    (
      "race find failure",
      vec![get(404, "{}"), post(422, "already_exists"), get(400, "{}")],
      Some(400),
    ),
  ];
  for (name, steps, failure) in cases {
    let seq = Sequence::start(steps).await;
    let client = test_client(&seq.url("/"));
    let options = EnsureRelease::new("x").name("new").body("notes").target("master");
    let result = client.ensure_release(&CancellationToken::new(), options).await;
    match failure {
      None => assert_eq!(result.expect(name).id, 4, "{name}"),
      Some(code) => {
        assert_eq!(
          api(&result).map(|(status, _)| status),
          Some(code),
          "{name}: {result:?}"
        );
      }
    }
    seq.check();
  }
}
#[tokio::test]
async fn update_sends_only_set_fields_that_differ() {
  let cases: [UpdateCase; 9] = [
    ("omitted", None, None, "", "old", "notes"),
    ("unchanged name", Some("old"), None, "", "old", "notes"),
    ("unchanged body", None, Some("notes"), "", "old", "notes"),
    ("name only", Some("new"), None, r#"{"name":"new"}"#, "new", "notes"),
    ("body only", None, Some("new notes"), r#"{"body":"new notes"}"#, "old", "new notes"),
    ("clear name", Some(""), None, r#"{"name":""}"#, "", "notes"),
    ("clear body", None, Some(""), r#"{"body":""}"#, "old", ""),
    ("clear both", Some(""), Some(""), r#"{"body":"","name":""}"#, "", ""),
    (
      "change both",
      Some("new"),
      Some("new notes"),
      r#"{"body":"new notes","name":"new"}"#,
      "new",
      "new notes",
    ),
  ];
  for (case, name, body, payload, want_name, want_body) in cases {
    let reply = json!({ "id": 4, "name": want_name, "body": want_body }).to_string();
    let steps =
      if payload.is_empty() { vec![] } else { vec![step("PATCH", "/4", 200, &reply)] };
    let seq = Sequence::start(steps).await;
    let client = test_client(&seq.url("/"));
    let session = client.session().expect("settings are valid");
    let original = Release {
      id: 4,
      name: "old".to_owned(),
      body: "notes".to_owned(),
      ..Release::default()
    };
    let token = CancellationToken::new();
    let got = update(&session, &token, original.clone(), (name, body)).await.expect(case);
    assert_eq!((got.id, got.name.as_str(), got.body.as_str()), (4, want_name, want_body));
    let requests = seq.requests();
    let sent: Vec<&[u8]> =
      requests.iter().map(|request| request.body.as_slice()).collect();
    if payload.is_empty() {
      assert_eq!(got, original, "{case}");
      assert!(sent.is_empty(), "{case}");
    } else {
      assert_eq!(sent, [payload.as_bytes()], "{case}");
    }
    seq.check();
  }
}
#[tokio::test]
async fn ensure_draft_converges_on_the_lowest_id() {
  let list = |status: u16, body: &str| step("GET", "?per_page=100", status, body);
  let post = || step("POST", "", 201, r#"{"id":9,"tag_name":"v999","draft":true}"#);
  let both = concat!(
    r#"[{"id":3,"tag_name":"v999","draft":true},"#,
    r#"{"id":9,"tag_name":"v999","draft":true}]"#
  );
  let lowest = r#"[{"id":4,"tag_name":"v999","draft":true,"name":"old"}]"#;
  let alone = r#"[{"id":9,"tag_name":"v999","draft":true}]"#;
  let other = r#"[{"id":3,"tag_name":"v999","draft":true}]"#;
  let cases: Vec<(&str, Vec<Step>, Option<u64>)> = vec![
    ("lowest existing", vec![list(200, lowest)], Some(4)),
    (
      "converge",
      vec![list(200, "[]"), post(), list(200, both), step("DELETE", "/9", 204, "")],
      Some(3),
    ),
    ("alone", vec![list(200, "[]"), post(), list(200, alone)], Some(9)),
    ("not yet visible", vec![list(200, "[]"), post(), list(200, "[]")], Some(9)),
    ("post-list fails", vec![list(200, "[]"), post(), list(400, "{}")], None),
    (
      "delete fails",
      vec![list(200, "[]"), post(), list(200, other), step("DELETE", "/9", 400, "")],
      None,
    ),
  ];
  for (name, steps, id) in cases {
    let seq = Sequence::start(steps).await;
    let client = test_client(&seq.url("/"));
    let options = EnsureRelease::new("v999").draft(true);
    let result = client.ensure_release(&CancellationToken::new(), options).await;
    assert_eq!(result.as_ref().ok().map(|release| release.id), id, "{name}: {result:?}");
    seq.check();
  }
}
/// State of the server of [`concurrent_draft_creators_converge`].
#[derive(Default)]
struct Drafts {
  lists: usize,
  created: Vec<u64>,
  posts: Vec<Value>,
  deleted: Vec<String>,
}
#[tokio::test]
async fn concurrent_draft_creators_converge() {
  let state = Arc::new(Mutex::new(Drafts::default()));
  let (lists, posts) = (Arc::new(Barrier::new(2)), Arc::new(Barrier::new(2)));
  let shared = Arc::clone(&state);
  // Both callers see no draft, then both create one before either lists again.
  let server = Server::start(move |request| {
    let (state, lists, posts) =
      (Arc::clone(&shared), Arc::clone(&lists), Arc::clone(&posts));
    async move {
      let method = request.method().to_string();
      let path = request.uri().path().to_owned();
      let body = request.into_body().collect().await.expect("the request body arrives");
      match method.as_str() {
        "GET" => {
          let initial = {
            let mut state = state.lock().expect("state lock");
            state.lists += 1;
            state.lists <= 2
          };
          if initial {
            let _ = lists.wait().await;
            return text(200, "[]");
          }
          let created = state.lock().expect("state lock").created.clone();
          let page: Vec<Value> = created
            .iter()
            .map(|id| json!({ "id": id, "tag_name": "v999", "draft": true }))
            .collect();
          text(200, &Value::from(page).to_string())
        }
        "POST" => {
          let id = {
            let mut state = state.lock().expect("state lock");
            let payload = serde_json::from_slice(&body.to_bytes()).expect("a JSON body");
            state.posts.push(payload);
            let id = state.created.last().copied().unwrap_or_default() + 1;
            state.created.push(id);
            id
          };
          let _ = posts.wait().await;
          text(201, &json!({ "id": id, "tag_name": "v999", "draft": true }).to_string())
        }
        _ => {
          state.lock().expect("state lock").deleted.push(format!("{method} {path}"));
          text(204, "")
        }
      }
    }
    .boxed()
  })
  .await;
  let client = test_client(&server.url("/"));
  let token = CancellationToken::new();
  let both = async {
    tokio::join!(
      client.ensure_release(&token, EnsureRelease::new("v999").draft(true)),
      client.ensure_release(&token, EnsureRelease::new("v999").draft(true)),
    )
  };
  let (first, second) = timeout(PATIENCE, both).await.expect("both callers finish");
  assert_eq!(first.expect("the first caller converges").id, 1);
  assert_eq!(second.expect("the second caller converges").id, 1);
  let state = state.lock().expect("state lock");
  assert_eq!(state.deleted, ["DELETE /repos/o/r/releases/2"]);
  let payload = json!({ "tag_name": "v999", "draft": true });
  assert_eq!(state.posts, [payload.clone(), payload]);
}
#[tokio::test]
async fn create_sends_only_the_set_fields() {
  let all = concat!(
    r#"{"body":"notes","draft":false,"name":"title","#,
    r#""tag_name":"app-v1","target_commitish":"master"}"#
  );
  let empty = r#"{"body":"","draft":false,"name":"","tag_name":"app-v1"}"#;
  let cases = [
    (
      "all",
      EnsureRelease::new("app-v1").name("title").body("notes").target("master"),
      all,
    ),
    ("omitted", EnsureRelease::new("app-v1"), r#"{"draft":false,"tag_name":"app-v1"}"#),
    ("empty", EnsureRelease::new("app-v1").name("").body(""), empty),
  ];
  for (name, options, payload) in cases {
    let seq = Sequence::start(vec![
      step("GET", "/tags/app-v1", 404, "{}"),
      step("POST", "", 201, r#"{"id":1}"#),
    ])
    .await;
    let client = test_client(&seq.url("/"));
    client.ensure_release(&CancellationToken::new(), options).await.expect(name);
    let requests = seq.requests();
    assert_eq!(String::from_utf8_lossy(&requests[1].body), payload, "{name}");
    assert_eq!(requests[1].headers["content-type"], "application/json", "{name}");
    seq.check();
  }
}
#[tokio::test]
async fn upload_asset_deletes_only_matching_names_across_pages() {
  let dir = temp_dir();
  let file = write(&dir, "payload", b"content");
  let link = r#"</repos/o/r/releases/5/assets?page=2>; rel="next""#;
  let first = r#"[{"id":1,"name":"asset.bin"},{"id":2,"name":"keep"}]"#;
  let seq = Sequence::start(vec![
    step("GET", "/5/assets?per_page=100", 200, first).header("Link", link),
    step("GET", "/5/assets?page=2", 200, r#"[{"id":3,"name":"asset.bin"}]"#),
    step("DELETE", "/assets/1", 204, ""),
    step("DELETE", "/assets/3", 404, ""),
    step("POST", "/5/assets?name=asset.bin", 201, r#"{"id":7,"name":"asset.bin"}"#),
    step("POST", "/5/assets?name=payload", 201, r#"{"id":8}"#),
  ])
  .await;
  let client = test_client(&seq.url("/"));
  let token = CancellationToken::new();
  let options = UploadAsset::new(5, &file).name("asset.bin").replace(true);
  assert_eq!(client.upload_asset(&token, options).await.expect("replaced").id, 7);
  let asset = client.upload_asset(&token, UploadAsset::new(5, &file)).await;
  assert_eq!(asset.expect("uploaded under the file name").id, 8);
  for post in seq.requests().iter().filter(|request| request.method == "POST") {
    assert_eq!(post.body, b"content");
    assert_eq!(post.headers["content-type"], "application/octet-stream");
    assert_eq!(post.headers["content-length"], "7");
  }
  seq.check();
}
#[tokio::test]
async fn invalid_values_and_files_fail_before_any_request() {
  let dir = temp_dir();
  let file = write(&dir, "payload", b"content");
  let pipe = dir.path().join("pipe");
  let made =
    std::process::Command::new("mkfifo").arg(&pipe).status().expect("mkfifo runs");
  assert!(made.success());
  let odd = dir.path().join(OsStr::from_bytes(b"\xff"));
  let seq = Sequence::start(vec![]).await;
  let client = test_client(&seq.url("/"));
  let token = CancellationToken::new();
  // Case, options and whether the error is Invalid rather than Io.
  let uploads = [
    ("release 0", UploadAsset::new(0, &file), true),
    ("empty name", UploadAsset::new(1, &file).name(""), true),
    ("control character", UploadAsset::new(1, &file).name("a\nb"), true),
    ("no file name", UploadAsset::new(1, ""), true),
    ("not UTF-8", UploadAsset::new(1, &odd), true),
    ("missing file", UploadAsset::new(1, dir.path().join("missing")), false),
    ("directory", UploadAsset::new(1, dir.path()), false),
    ("named pipe", UploadAsset::new(1, &pipe), false),
  ];
  for (name, options, invalid) in uploads {
    let result =
      timeout(PATIENCE, client.upload_asset(&token, options)).await.expect(name);
    let err = result.expect_err(name);
    if invalid {
      assert!(matches!(err, Error::Invalid(_)), "{name}: {err}");
    } else {
      assert!(matches!(err, Error::Io(_)), "{name}: {err}");
      assert!(
        err.to_string().contains(dir.path().to_str().expect("UTF-8")),
        "{name}: {err}"
      );
    }
  }
  let others = [
    client.list_assets(&token, ListAssets::new(0)).await.map(drop),
    client.delete_asset(&token, DeleteAsset::new(0)).await,
    client.delete_release(&token, DeleteRelease::new(0)).await,
  ];
  for result in others {
    assert!(matches!(result, Err(Error::Invalid(_))), "{result:?}");
  }
  seq.check();
  assert_eq!(seq.calls(), 0);
}
#[tokio::test]
async fn anonymous_mode_reads_but_does_not_write() {
  let dir = temp_dir();
  let file = write(&dir, "payload", b"content");
  let seq = Sequence::start(vec![
    step("GET", "/tags/v1", 404, "{}"),
    step("GET", "/1/assets?per_page=100", 200, "[]"),
  ])
  .await
  .auth(None);
  let client = test_client(&seq.url("/")).token("").anonymous(true);
  let token = CancellationToken::new();
  // jscpd:ignore-start
  let writes = [
    client.ensure_release(&token, EnsureRelease::new("v1")).await.map(drop),
    client.upload_asset(&token, UploadAsset::new(1, &file)).await.map(drop),
    client.delete_asset(&token, DeleteAsset::new(1)).await,
    client.delete_release(&token, DeleteRelease::new(1)).await,
  ];
  for result in writes {
    let refused =
      matches!(result, Err(Error::Invalid("changing releases needs a token")));
    assert!(refused, "{result:?}");
  }
  // jscpd:ignore-end
  let found = client.find_release(&token, FindRelease::new("v1")).await;
  assert!(found.expect("an anonymous lookup").is_none());
  let assets = client.list_assets(&token, ListAssets::new(1)).await;
  assert!(assets.expect("an anonymous list").is_empty(), "the release has no assets");
  seq.check();
}
/// Cases of [`upload_conflicts_repeat_only_with_replace`].
fn conflict_cases(last: &str) -> Vec<ConflictCase<'_>> {
  let page = |body: &str| step("GET", "/1/assets?per_page=100", 200, body);
  let post =
    |status: u16, body: &str| step("POST", "/1/assets?name=asset.bin", status, body);
  let remove = |status: u16, body: &str| step("DELETE", "/assets/2", status, body);
  let matching = r#"[{"id":2,"name":"asset.bin"},{"id":3,"name":"keep"}]"#;
  let success = r#"{"id":7,"name":"asset.bin"}"#;
  let other = r#"{"message":"Validation Failed"}"#;
  let conflict =
    || vec![page("[]"), post(422, CONFLICT), page(matching), remove(204, "")];
  let again =
    |reply: Step| vec![post(422, CONFLICT), page(matching), remove(204, ""), reply];
  vec![
    ("conflict resolved", true, chain([conflict(), vec![post(201, success)]]), None),
    (
      "concurrent deletion returns 404",
      true,
      vec![
        page("[]"),
        post(422, CONFLICT),
        page(matching),
        remove(404, ""),
        post(201, success),
      ],
      None,
    ),
    (
      "conflict already disappeared",
      true,
      vec![
        page("[]"),
        post(422, CONFLICT),
        page(r#"[{"id":3,"name":"keep"}]"#),
        post(201, success),
      ],
      None,
    ),
    (
      "third attempt succeeds",
      true,
      chain([conflict(), again(post(201, success))]),
      None,
    ),
    (
      "three conflicts return last error",
      true,
      chain([conflict(), again(post(422, last))]),
      Some((422, last)),
    ),
    ("replace disabled", false, vec![post(422, CONFLICT)], Some((422, CONFLICT))),
    (
      "other validation failure",
      true,
      vec![page("[]"), post(422, other)],
      Some((422, other)),
    ),
    (
      "other status with duplicate diagnostic",
      true,
      vec![page("[]"), post(409, CONFLICT)],
      Some((409, CONFLICT)),
    ),
    (
      "relist fails",
      true,
      vec![
        page("[]"),
        post(422, CONFLICT),
        step("GET", "/1/assets?per_page=100", 400, "list failed"),
      ],
      Some((400, "list failed")),
    ),
    (
      "replacement deletion fails",
      true,
      vec![page("[]"), post(422, CONFLICT), page(matching), remove(400, "delete failed")],
      Some((400, "delete failed")),
    ),
  ]
}
#[tokio::test]
async fn upload_conflicts_repeat_only_with_replace() {
  let dir = temp_dir();
  let file = write(&dir, "payload", b"content");
  let last = CONFLICT.replace("Validation Failed", "Last failure");
  for (name, replace, steps, failure) in conflict_cases(&last) {
    let seq = Sequence::start(steps).await;
    let client = test_client(&seq.url("/"));
    let options = UploadAsset::new(1, &file).name("asset.bin").replace(replace);
    let result = client.upload_asset(&CancellationToken::new(), options).await;
    match failure {
      None => {
        let asset = result.expect(name);
        assert_eq!((asset.id, asset.name.as_str()), (7, "asset.bin"), "{name}");
      }
      Some(want) => assert_eq!(api(&result), Some(want), "{name}: {result:?}"),
    }
    seq.check();
  }
}
#[tokio::test]
async fn an_ambiguous_upload_is_not_repeated() {
  let dir = temp_dir();
  let file = write(&dir, "asset.bin", b"complete payload");
  let truncated: &'static [u8] =
    b"HTTP/1.1 201 Created\r\nContent-Length: 100\r\n\r\n{\"id\":";
  let unreadable: &'static [u8] =
    b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 100\r\n\r\nupload failed";
  // The server repeats the last reply, so a repeated upload would get it again.
  for replace in [false, true] {
    let replies: [(&str, &'static [u8]); 3] =
      [("dropped", b""), ("truncated", truncated), ("unreadable", unreadable)];
    for (name, reply) in replies {
      let replies = if replace { vec![LIST, reply] } else { vec![reply] };
      let (url, connections) = raw_server(replies).await;
      let client = test_client(&url).backoff(fast());
      let options = UploadAsset::new(1, &file).replace(replace);
      let result = client.upload_asset(&CancellationToken::new(), options).await;
      let err = result.expect_err(name);
      assert!(!matches!(err, Error::Api { .. }), "{name} {replace}: {err}");
      let uploads = connections.load(Ordering::SeqCst) - usize::from(replace);
      assert_eq!(uploads, 1, "{name} {replace}");
    }
  }
}
#[tokio::test]
async fn uploads_repeat_rate_limits_and_stop_on_other_failures() {
  let dir = temp_dir();
  let file = write(&dir, "asset.bin", b"complete payload");
  let reset =
    now().duration_since(UNIX_EPOCH).expect("after the epoch").as_secs().to_string();
  let post =
    |status: u16, body: &str| step("POST", "/1/assets?name=asset.bin", status, body);
  // Case, status of the first upload and whether the upload is repeated.
  let cases: [(&str, u16, bool); 7] = [
    ("rate limited", 429, true),
    ("rate exhausted", 403, true),
    ("timeout", 408, false),
    ("server error", 500, false),
    ("bad gateway", 502, false),
    ("unavailable", 503, false),
    ("gateway timeout", 504, false),
  ];
  for (name, code, repeated) in cases {
    for replace in [false, true] {
      let mut first = post(code, "upload response failed");
      if code == 429 {
        first = first.header("Retry-After", "0");
      }
      if code == 403 {
        first =
          first.header("X-RateLimit-Remaining", "0").header("X-RateLimit-Reset", &reset);
      }
      let mut steps = Vec::new();
      if replace {
        steps.push(step("GET", "/1/assets?per_page=100", 200, "[]"));
      }
      steps.push(first);
      if repeated {
        steps.push(post(201, r#"{"id":1}"#));
      }
      let seq = Sequence::start(steps).await;
      let client = test_client(&seq.url("/")).backoff(fast());
      let options = UploadAsset::new(1, &file).replace(replace);
      let result = client.upload_asset(&CancellationToken::new(), options).await;
      if repeated {
        assert_eq!(result.expect(name).id, 1, "{name} {replace}");
      } else {
        let status = api(&result).map(|(status, _)| status);
        assert_eq!(status, Some(code), "{name} {replace}: {result:?}");
      }
      for upload in seq.requests().iter().filter(|request| request.method == "POST") {
        assert_eq!(upload.body, b"complete payload", "{name} {replace}");
        assert_eq!(upload.headers["content-length"], "16", "{name} {replace}");
      }
      seq.check();
    }
  }
}
#[tokio::test]
async fn upload_failures_stop_and_deletes_take_404_as_done() {
  let dir = temp_dir();
  let file = write(&dir, "file", b"x");
  let assets = "/1/assets?per_page=100";
  // Steps and whether the failure is a 400 rather than a broken body.
  let cases = [
    (vec![step("GET", assets, 200, "invalid")], false),
    (
      vec![
        step("GET", assets, 200, r#"[{"id":2,"name":"file"}]"#),
        step("DELETE", "/assets/2", 400, ""),
      ],
      true,
    ),
    (
      vec![step("GET", assets, 200, "[]"), step("POST", "/1/assets?name=file", 400, "")],
      true,
    ),
  ];
  for (steps, status) in cases {
    let seq = Sequence::start(steps).await;
    let client = test_client(&seq.url("/"));
    let options = UploadAsset::new(1, &file).replace(true);
    let result = client.upload_asset(&CancellationToken::new(), options).await;
    if status {
      assert_eq!(api(&result).map(|(status, _)| status), Some(400), "{result:?}");
    } else {
      assert!(matches!(result, Err(Error::Json(_))), "{result:?}");
    }
    seq.check();
  }
  let seq = Sequence::start(vec![
    step("DELETE", "/1", 404, ""),
    step("DELETE", "/2", 204, ""),
    step("DELETE", "/3", 400, ""),
    step("DELETE", "/assets/1", 404, ""),
    step("DELETE", "/assets/2", 204, ""),
    step("DELETE", "/assets/3", 400, ""),
  ])
  .await;
  let client = test_client(&seq.url("/"));
  let token = CancellationToken::new();
  for (id, done) in [(1, true), (2, true), (3, false)] {
    let result = client.delete_release(&token, DeleteRelease::new(id)).await;
    assert_eq!(result.is_ok(), done, "release {id}: {result:?}");
  }
  for (id, done) in [(1, true), (2, true), (3, false)] {
    let result = client.delete_asset(&token, DeleteAsset::new(id)).await;
    assert_eq!(result.is_ok(), done, "asset {id}: {result:?}");
  }
  seq.check();
}
#[tokio::test]
async fn a_file_that_changes_before_the_attempt_stops_the_upload() {
  for shrink in [false, true] {
    let dir = temp_dir();
    let file = write(&dir, "asset.bin", b"complete payload");
    let target = file.clone();
    let uploads = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&uploads);
    // The file changes while the assets are listed, after the check of the call.
    let server = Server::start(move |request| {
      if request.method().as_str() == "GET" {
        if shrink {
          truncate(&target);
        } else {
          std::fs::remove_file(&target).expect("the file is removed");
        }
        return async { text(200, "[]") }.boxed();
      }
      counter.fetch_add(1, Ordering::SeqCst);
      async { text(201, r#"{"id":1}"#) }.boxed()
    })
    .await;
    let client = test_client(&server.url("/"));
    let options = UploadAsset::new(1, &file).replace(true);
    let result = client.upload_asset(&CancellationToken::new(), options).await;
    let err = result.expect_err("the upload fails");
    let kind =
      if shrink { io::ErrorKind::UnexpectedEof } else { io::ErrorKind::NotFound };
    assert!(matches!(&err, Error::Io(source) if source.kind() == kind), "{err}");
    assert!(err.to_string().contains("asset.bin"), "{err}");
    assert_eq!(uploads.load(Ordering::SeqCst), 0);
  }
}
#[tokio::test]
async fn a_file_that_shrinks_while_sent_fails_the_upload() {
  let dir = temp_dir();
  let file = write(&dir, "asset.bin", b"complete payload");
  let target = file.clone();
  // The bar starts after the length check and before the body is read.
  let bars: Bars = Arc::new(move |progress: Progress, token: &CancellationToken| {
    truncate(&target);
    progress.start(token)
  });
  let server = Server::start(|request| {
    async move {
      let _ = request.into_body().collect().await;
      text(201, r#"{"id":1}"#)
    }
    .boxed()
  })
  .await;
  let client = test_client(&server.url("/"));
  let options = UploadAsset { bars, ..UploadAsset::new(1, &file) };
  let result = client.upload_asset(&CancellationToken::new(), options).await;
  let err = result.expect_err("a short body fails");
  let eof =
    matches!(&err, Error::Io(source) if source.kind() == io::ErrorKind::UnexpectedEof);
  assert!(eof, "{err}");
  assert!(err.to_string().contains("asset.bin"), "{err}");
}
/// An upload whose first attempt failed to read the file.
async fn failed_upload(dir: &TempDir) -> Upload {
  let file = write(dir, "asset.bin", b"complete payload");
  let (bars, _) = recording();
  let upload = Upload {
    path: file.clone(),
    size: 16,
    label: "asset.bin".to_owned(),
    no_progress: true,
    stderr: SharedOutput::stderr(Output::Null),
    bars,
    token: CancellationToken::new(),
    failed: Arc::default(),
  };
  let first = upload.attempt().await.expect("the first attempt starts");
  truncate(&file);
  let net::Body::Stream { mut stream, .. } = first.body else {
    panic!("an upload sends a stream");
  };
  let read = stream.next().await.expect("the stream yields");
  assert!(read.is_err(), "the truncated file fails the stream");
  drop(stream);
  (first.finish)(None);
  upload
}
#[tokio::test]
async fn a_new_attempt_forgets_the_file_failure_of_the_last() {
  let dir = temp_dir();
  let upload = failed_upload(&dir).await;
  write(&dir, "asset.bin", b"complete payload");
  let second = upload.attempt().await.expect("the second attempt starts");
  (second.finish)(None);
  let err = upload.error(Error::Http(net::Error::Redirects(1)));
  assert!(matches!(err, Error::Http(_)), "{err}");
}
#[tokio::test]
async fn a_cancellation_is_not_reported_as_the_file_failure() {
  let dir = temp_dir();
  let upload = failed_upload(&dir).await;
  let err = upload.error(Error::Canceled { last: None });
  assert!(matches!(err, Error::Canceled { .. }), "{err}");
}
#[tokio::test]
async fn the_bar_of_an_attempt_gets_its_result() {
  let dir = temp_dir();
  let file = write(&dir, "asset.bin", b"content");
  let (bars, all) = recording();
  // Without retries the refused connection is the final failure.
  let (url, _socket) = refused_url();
  let client = test_client(&url);
  let options = UploadAsset { bars: Arc::clone(&bars), ..UploadAsset::new(1, &file) };
  let result = client.upload_asset(&CancellationToken::new(), options).await;
  let err = result.expect_err("the connection is refused");
  let seq =
    Sequence::start(vec![step("POST", "/1/assets?name=asset.bin", 201, r#"{"id":1}"#)])
      .await;
  let client = test_client(&seq.url("/"));
  let options = UploadAsset { bars, ..UploadAsset::new(1, &file) };
  client.upload_asset(&CancellationToken::new(), options).await.expect("uploaded");
  seq.check();
  assert_eq!(finished(&all), [Some(err.to_string()), None]);
}
#[tokio::test]
async fn an_empty_file_is_sent_with_length_zero() {
  let dir = temp_dir();
  let file = write(&dir, "empty", b"");
  let seq =
    Sequence::start(vec![step("POST", "/1/assets?name=empty", 201, r#"{"id":1}"#)]).await;
  // The API base refuses connections, so only the upload base can take the asset.
  let (api, _socket) = refused_url();
  let client = test_client(&api).upload_url(seq.url("/").as_str());
  let asset =
    client.upload_asset(&CancellationToken::new(), UploadAsset::new(1, &file)).await;
  assert_eq!(asset.expect("uploaded").id, 1);
  let requests = seq.requests();
  assert_eq!(requests[0].headers["content-length"], "0");
  assert!(requests[0].body.is_empty(), "the body is empty");
  seq.check();
}
#[tokio::test]
async fn a_canceled_token_sends_nothing() {
  let dir = temp_dir();
  let file = write(&dir, "payload", b"content");
  let seq = Sequence::start(vec![]).await;
  let client = test_client(&seq.url("/"));
  let token = CancellationToken::new();
  token.cancel();
  // jscpd:ignore-start
  let results = [
    client.find_release(&token, FindRelease::new("v1")).await.map(drop),
    client.ensure_release(&token, EnsureRelease::new("v1")).await.map(drop),
    client.list_assets(&token, ListAssets::new(1)).await.map(drop),
    client.upload_asset(&token, UploadAsset::new(1, &file).replace(true)).await.map(drop),
    client.upload_asset(&token, UploadAsset::new(1, &file)).await.map(drop),
    client.delete_asset(&token, DeleteAsset::new(1)).await,
    client.delete_release(&token, DeleteRelease::new(1)).await,
  ];
  for result in results {
    assert!(matches!(result, Err(Error::Canceled { .. })), "{result:?}");
  }
  // jscpd:ignore-end
  seq.check();
  assert_eq!(seq.calls(), 0);
}
#[tokio::test]
async fn the_body_has_exactly_the_length_found_at_the_start() {
  let dir = temp_dir();
  let content = vec![7_u8; 64 * 1024 + 10];
  let file = write(&dir, "asset.bin", &content);
  let (bar, _) = recording_bar();
  let short = content.len() - 5;
  let length = u64::try_from(short).expect("the length fits u64");
  let opened = tokio::fs::File::open(&file).await.expect("the file opens");
  let stream = file_stream(bar.wrap_reader(opened), length, file.clone());
  let chunks: Vec<_> = stream.collect().await;
  let sent: Vec<u8> =
    chunks.into_iter().flat_map(|chunk| chunk.expect("a chunk").to_vec()).collect();
  assert_eq!(sent, &content[..short]);
  let opened = tokio::fs::File::open(&file).await.expect("the file opens");
  let stream = file_stream(bar.wrap_reader(opened), length + 10, file);
  let mut chunks: Vec<_> = stream.collect().await;
  let err = chunks.pop().expect("a chunk").expect_err("an early end");
  assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
  assert!(err.to_string().contains("asset.bin"), "{err}");
}
#[tokio::test]
async fn invalid_settings_fail_before_any_request() {
  let client = Client::new("o");
  let token = CancellationToken::new();
  let results = [
    client.find_release(&token, FindRelease::new("v1")).await.map(drop),
    client.list_assets(&token, ListAssets::new(1)).await.map(drop),
    client.delete_asset(&token, DeleteAsset::new(1)).await,
  ];
  for result in results {
    let refused = matches!(result, Err(Error::Invalid("repository must be owner/name")));
    assert!(refused, "{result:?}");
  }
}
#[tokio::test]
async fn a_file_with_data_and_length_zero_is_refused() {
  let seq = Sequence::start(vec![]).await;
  let client = test_client(&seq.url("/"));
  let options = UploadAsset::new(1, "/proc/self/cmdline").replace(true);
  let err =
    client.upload_asset(&CancellationToken::new(), options).await.expect_err("refused");
  assert!(
    matches!(&err, Error::Io(source) if source.kind() == io::ErrorKind::InvalidData)
  );
  assert!(err.to_string().contains("/proc/self/cmdline"), "{err}");
  seq.check();
  assert_eq!(seq.calls(), 0);
}
#[test]
fn failed_file_checks_name_the_file() {
  fn failure<T>() -> io::Result<T> {
    Err(io::Error::from_raw_os_error(5))
  }
  let path = Path::new("dir/asset.bin");
  let errors = [regular(failure(), path).map(drop), sized(failure(), 1, path)];
  for result in errors {
    let err = result.expect_err("the failure is returned");
    assert!(
      matches!(&err, Error::Io(source) if source.raw_os_error().is_none()),
      "{err}"
    );
    assert!(err.to_string().starts_with("dir/asset.bin: "), "{err}");
  }
}
#[test]
fn the_probe_of_the_last_byte_must_match_the_length() {
  let path = Path::new("dir/asset.bin");
  // Read result, length and whether they match.
  let cases = [(0, 0, true), (1, 5, true), (1, 0, false), (0, 4096, false)];
  for (read, length, matching) in cases {
    let result = sized(Ok(read), length, path);
    if matching {
      result.expect("the length matches");
    } else {
      let err = result.expect_err("the length does not match");
      let kind =
        matches!(&err, Error::Io(source) if source.kind() == io::ErrorKind::InvalidData);
      assert!(kind, "{err}");
      assert!(err.to_string().starts_with("dir/asset.bin: "), "{err}");
    }
  }
}
