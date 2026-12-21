//! Tests of applying patches with fake and real `patch`.

// cspell:ignore stderrstderrstderr

// jscpd:ignore-start

use std::fmt::Write as _;
use std::fs;
use std::io;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};

use tempfile::TempDir;
use tokio_util::sync::CancellationToken;

use super::{Error, Patches};
use crate::Output;
use crate::exec::{
  self,
  tests::{PATIENCE, Release, eventually, hold, script},
};
use crate::tests::{FailingWriter, SharedBuf};

/// Body of a fake `patch` that prints its arguments and writes `stderr` to its
/// standard error.
const ECHO: &str = "printf '%s\\n' \"$@\"\nprintf stderr >&2";

/// Creates the file `name` in `dir` with `text`.
fn write(dir: &Path, name: &str, text: &str) -> PathBuf {
  let path = dir.join(name);
  fs::write(&path, text).expect("file is written");
  path
}

#[tokio::test]
async fn applies_patches_in_order() {
  let root = TempDir::new().expect("temporary directory");
  let dir = root.path().join("patches");
  let last = root.path().join("last");
  fs::create_dir_all(dir.join("sub.diff")).expect("patch directories");
  fs::create_dir(&last).expect("last directory");
  let second = write(&dir, "02.diff", "");
  let first = write(&dir, "01.patch", "");
  write(&dir, "ignored.txt", "");
  write(&dir, ".patch", "");
  write(&dir, "upper.PATCH", "");
  symlink(&first, dir.join("link.patch")).expect("symbolic link");
  let third = write(&last, "03.diff", "");
  let program = script(root.path(), "patch", ECHO);
  let (stdout, stderr) = (SharedBuf::default(), SharedBuf::default());
  let applied = Patches::new("tree", [&dir, &last])
    .strip(2)
    .program(&program)
    .stdout(Output::writer(stdout.clone()))
    .stderr(Output::writer(stderr.clone()))
    .run(&CancellationToken::new())
    .await
    .expect("patches apply");
  assert_eq!(applied, [first.clone(), second.clone(), third.clone()]);
  let mut expected = String::new();
  for file in [first, second, third] {
    let file = file.display();
    write!(expected, "applying {file}\n-d\ntree\n-p2\n--batch\n--forward\n-i\n{file}\n")
      .expect("a String accepts text");
  }
  assert_eq!(stdout.text(), expected);
  assert_eq!(stderr.text(), "stderrstderrstderr");
}

#[tokio::test]
async fn empty_directory_applies_nothing() {
  let root = TempDir::new().expect("temporary directory");
  let empty = root.path().join("empty");
  fs::create_dir(&empty).expect("empty directory");
  let program = script(root.path(), "patch", "exit 1");
  let applied =
    Patches::new("tree", [&empty]).program(&program).run(&CancellationToken::new()).await;
  assert!(matches!(applied.as_deref(), Ok([])), "{applied:?}");
}

/// Directory with the patch `01.patch` and a fake `patch` running `body`.
fn one_patch(body: &str) -> (TempDir, PathBuf, PathBuf) {
  let root = TempDir::new().expect("temporary directory");
  let dir = root.path().join("patches");
  fs::create_dir(&dir).expect("patch directory");
  write(&dir, "01.patch", "");
  let program = script(root.path(), "patch", body);
  (root, dir, program)
}

#[tokio::test]
async fn failures_carry_applied_patches() {
  let (root, dir, program) = one_patch(ECHO);
  let token = CancellationToken::new();
  let first = dir.join("01.patch");
  let error = Patches::new("tree", [dir.clone(), root.path().join("missing")])
    .program(&program)
    .stdout(Output::Null)
    .stderr(Output::Null)
    .run(&token)
    .await
    .expect_err("the second directory is missing");
  assert!(
    matches!(&error, Error::ReadDir { applied, .. } if *applied == [first.clone()]),
    "{error:?}"
  );
  let error = Patches::new("tree", [&dir])
    .program("/missing/patch")
    .stdout(Output::Null)
    .run(&token)
    .await
    .expect_err("the program is missing");
  assert!(
    matches!(&error, Error::Apply { source: exec::Error::Spawn { .. }, applied, .. }
      if applied.is_empty()),
    "{error:?}"
  );
  let (_root, dir, program) = one_patch("exit 7");
  let error =
    Patches::new("tree", [&dir]).program(&program).run(&token).await.expect_err("exit 7");
  assert!(matches!(
    &error,
    Error::Apply { source: exec::Error::Exit { code: 7, .. }, .. }
  ));
  assert!(error.to_string().starts_with("apply "), "{error}");
  let error = Patches::new("tree", [&dir])
    .program(&program)
    .stdout(Output::writer(FailingWriter))
    .run(&token)
    .await
    .expect_err("the log line is not written");
  assert!(matches!(error, Error::Log { .. }), "{error:?}");
}

#[tokio::test]
async fn invalid_settings_and_unresolvable_paths() {
  let (_root, dir, program) = one_patch(ECHO);
  let token = CancellationToken::new();
  let no_dirs: [&Path; 0] = [];
  for patches in [
    Patches::new("", [&dir]),
    Patches::new("tree", no_dirs),
    Patches::new("tree", [dir.as_path(), Path::new("")]),
  ] {
    let error = patches.program(&program).run(&token).await.expect_err("invalid");
    assert!(matches!(error, Error::Invalid(_)), "{error:?}");
  }
  let mut patches = Patches::new("tree", [&dir]).program(&program).stdout(Output::Null);
  patches.absolute = |_| Err(io::Error::other("current directory is gone"));
  let error = patches.run(&token).await.expect_err("the path is not resolved");
  assert!(
    matches!(&error, Error::Resolve { applied, .. } if applied.is_empty()),
    "{error:?}"
  );
}

#[tokio::test]
async fn canceled_token_stops_before_and_between_patches() {
  let root = TempDir::new().expect("temporary directory");
  let dir = root.path().join("patches");
  fs::create_dir(&dir).expect("patch directory");
  let first = write(&dir, "01.patch", "");
  write(&dir, "02.patch", "");
  let started = root.path().join("started");
  let release = Release(root.path().join("release"));
  let body = format!(
    "if [[ \"$7\" == *02.patch ]]; then : > '{}'; {}; fi",
    started.display(),
    hold(&release.0)
  );
  let program = script(root.path(), "patch", &body);
  let token = CancellationToken::new();
  token.cancel();
  let error = Patches::new("tree", [&dir]).program(&program).run(&token).await;
  assert!(
    matches!(&error, Err(Error::Canceled { applied }) if applied.is_empty()),
    "{error:?}"
  );
  let token = CancellationToken::new();
  let run =
    Patches::new("tree", [&dir]).program(&program).stdout(Output::Null).run(&token);
  let cancel = async {
    assert!(eventually(|| started.exists()).await, "the second patch did not start");
    token.cancel();
  };
  // The start has its own patience inside, the end of the canceled run another one.
  let (result, ()) =
    tokio::time::timeout(PATIENCE * 2, async { tokio::join!(run, cancel) })
      .await
      .expect("the canceled run ends");
  assert!(
    matches!(&result, Err(Error::Canceled { applied }) if *applied == [first.clone()]),
    "{result:?}"
  );
}

#[tokio::test]
async fn canceled_token_stops_empty_and_missing_directories() {
  let root = TempDir::new().expect("temporary directory");
  let empty = root.path().join("empty");
  fs::create_dir(&empty).expect("empty directory");
  let started = root.path().join("started");
  let program = script(root.path(), "patch", &format!(": > '{}'", started.display()));
  let token = CancellationToken::new();
  token.cancel();
  for dir in [empty, root.path().join("missing")] {
    let result = Patches::new("tree", [&dir]).program(&program).run(&token).await;
    assert!(
      matches!(&result, Err(Error::Canceled { applied }) if applied.is_empty()),
      "{result:?}"
    );
  }
  assert!(!started.exists());
}

#[tokio::test]
async fn real_patch_applies_once() {
  let root = TempDir::new().expect("temporary directory");
  let target = root.path().join("tree");
  let dir = root.path().join("patches");
  fs::create_dir(&target).expect("target directory");
  fs::create_dir(&dir).expect("patch directory");
  let file = write(&target, "file", "old\n");
  write(&dir, "01.patch", "--- a/file\n+++ b/file\n@@ -1 +1 @@\n-old\n+new\n");
  let token = CancellationToken::new();
  Patches::new(&target, [&dir])
    .stdout(Output::Null)
    .stderr(Output::Null)
    .run(&token)
    .await
    .expect("the patch applies");
  assert_eq!(fs::read_to_string(&file).expect("patched file"), "new\n");
  let error = Patches::new(&target, [&dir])
    .stdout(Output::Null)
    .stderr(Output::Null)
    .run(&token)
    .await
    .expect_err("reapplication fails");
  assert!(matches!(error, Error::Apply { .. }), "{error:?}");
}

// jscpd:ignore-end
