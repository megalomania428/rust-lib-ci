//! Tests of the Git operations with fake and real `git`.

// cspell:ignore abbrev nosystem oneline opencode

// jscpd:ignore-start

use std::ffi::OsStr;
use std::fs;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};

use tempfile::TempDir;
use tokio_util::sync::CancellationToken;

use super::{ChangedFiles, Clone as CloneRepo, Diff, Error, Log, PreviousTag, Show};
use crate::Output;
use crate::exec::tests::script;
use crate::exec::{self, Command};
use crate::tests::SharedBuf;

/// Program that does not exist.
const MISSING: &str = "/missing/git";

/// Fake `git` in `dir` that saves its arguments into `dir/args`, then runs `body`.
fn fake_git(dir: &Path, body: &str) -> PathBuf {
  let args = dir.join("args");
  script(dir, "git", &format!("printf '%s\\n' \"$@\" > '{}'\n{body}", args.display()))
}

/// Arguments saved by [`fake_git`].
fn saved_args(dir: &Path) -> String {
  fs::read_to_string(dir.join("args")).expect("arguments are saved")
}

/// Whether `result` failed to start the program.
fn spawn_failed<T>(result: &Result<T, Error>) -> bool {
  matches!(result, Err(Error::Exec(exec::Error::Spawn { .. })))
}

#[tokio::test]
async fn clone_passes_all_options() {
  let dir = TempDir::new().expect("temporary directory");
  let git = fake_git(dir.path(), "printf cloned");
  let stdout = SharedBuf::default();
  CloneRepo::new("https://example.test/repo", "v1")
    .dir("tree")
    .depth(1)
    .bare(true)
    .filter("blob:none")
    .program(&git)
    .stdout(Output::writer(stdout.clone()))
    .stderr(Output::Null)
    .run(&CancellationToken::new())
    .await
    .expect("clone runs");
  assert_eq!(
    saved_args(dir.path()),
    "clone\n--branch\nv1\n--depth\n1\n--bare\n--filter=blob:none\n--\n\
    https://example.test/repo\ntree\n"
  );
  assert_eq!(stdout.text(), "cloned");
}

#[tokio::test]
async fn clone_without_options_and_failures() {
  let dir = TempDir::new().expect("temporary directory");
  let git = fake_git(dir.path(), "");
  let token = CancellationToken::new();
  CloneRepo::new("https://example.test/repo", "v1")
    .program(&git)
    .run(&token)
    .await
    .expect("clone runs");
  assert_eq!(
    saved_args(dir.path()),
    "clone\n--branch\nv1\n--\nhttps://example.test/repo\n.\n"
  );
  let result =
    CloneRepo::new("https://example.test/repo", "v1").program(MISSING).run(&token).await;
  assert!(spawn_failed(&result), "{result:?}");
  let canceled = CancellationToken::new();
  canceled.cancel();
  let result =
    CloneRepo::new("https://example.test/repo", "v1").program(&git).run(&canceled).await;
  assert!(matches!(result, Err(Error::Canceled)), "{result:?}");
}

#[tokio::test]
async fn empty_values_are_invalid() {
  let token = CancellationToken::new();
  let results = [
    CloneRepo::new("", "v1").run(&token).await.err(),
    CloneRepo::new("u", "").run(&token).await.err(),
    CloneRepo::new("u", "v1").dir("").run(&token).await.err(),
    CloneRepo::new("u", "v1").filter("").run(&token).await.err(),
    ChangedFiles::new("").output(&token).await.err(),
    ChangedFiles::new("v1").head("").output(&token).await.err(),
    ChangedFiles::new("v1").dir("").output(&token).await.err(),
    PreviousTag::new("", "v*").output(&token).await.err(),
    PreviousTag::new("v2", "").output(&token).await.err(),
    PreviousTag::new("v2", "v*").dir("").output(&token).await.err(),
    Diff::new("").output(&token).await.err(),
    Diff::new("v1").paths(["a", ""]).output(&token).await.err(),
    Log::new("").output(&token).await.err(),
    Log::new("v1").head("").output(&token).await.err(),
    Log::new("v1").paths([""]).output(&token).await.err(),
    Show::new("", "a").output(&token).await.err(),
    Show::new("v1", "").output(&token).await.err(),
  ];
  for (index, error) in results.into_iter().enumerate() {
    assert!(matches!(error, Some(Error::Invalid(_))), "case {index}: {error:?}");
  }
}

#[tokio::test]
async fn changed_files_split_nul_separated_paths() {
  for merge_base in [false, true] {
    let dir = TempDir::new().expect("temporary directory");
    let git = fake_git(dir.path(), "printf 'sources/a/x\\0with space\\0'");
    let files = ChangedFiles::new("origin/master")
      .head("new")
      .merge_base(merge_base)
      .dir(dir.path())
      .program(&git)
      .stderr(Output::Null)
      .output(&CancellationToken::new())
      .await
      .expect("diff runs");
    assert_eq!(files, [PathBuf::from("sources/a/x"), PathBuf::from("with space")]);
    let separator = if merge_base { "..." } else { ".." };
    assert_eq!(
      saved_args(dir.path()),
      format!(
        "diff\n--name-only\n--no-relative\n--no-renames\n-z\n--end-of-options\n\
        origin/master{separator}new\n--\n"
      )
    );
  }
}

#[tokio::test]
async fn changed_files_keep_raw_bytes_and_report_failures() {
  let dir = TempDir::new().expect("temporary directory");
  let git = fake_git(dir.path(), "printf 'a\\377b\\0'");
  let token = CancellationToken::new();
  let files = ChangedFiles::new("v1")
    .dir(dir.path())
    .program(&git)
    .output(&token)
    .await
    .expect("diff");
  assert_eq!(files, [PathBuf::from(OsStr::from_bytes(b"a\xffb"))]);
  let result = ChangedFiles::new("v1").program(MISSING).output(&token).await;
  assert!(spawn_failed(&result), "{result:?}");
}

/// Runs [`PreviousTag`] for `app-v2` and `app-v*` with a fake `git` running `body`.
async fn previous_tag(body: &str) -> Result<String, Error> {
  let dir = TempDir::new().expect("temporary directory");
  let git = fake_git(dir.path(), body);
  PreviousTag::new("app-v2", "app-v*")
    .dir(dir.path())
    .program(&git)
    .output(&CancellationToken::new())
    .await
}

#[tokio::test]
async fn previous_tag_tells_missing_tag_from_failure() {
  let cases: [(&str, &str, Option<&str>); 10] = [
    ("found", "printf 'app-v1\\n'", Some("app-v1")),
    ("exit error", "exit 1", None),
    (
      "no names",
      "echo 'fatal: No names found, cannot describe anything.' >&2\nexit 128",
      Some(""),
    ),
    ("no tags", "echo \"fatal: No tags can describe 'abc'.\" >&2\nexit 128", Some("")),
    ("cannot describe", "echo 'cannot describe anything' >&2\nexit 128", None),
    ("describe error", "echo broken >&2\nexit 128", None),
    ("describe exit", "exit 128", None),
    ("no names with exit 1", "echo 'fatal: No names found' >&2\nexit 1", None),
    (
      "no names inside another diagnostic",
      "echo 'fatal: Not a valid object name :/No names found' >&2\nexit 128",
      None,
    ),
    (
      "forced C locale",
      "if [[ \"${LC_ALL:-}\" == C ]]; then echo 'fatal: No names found' >&2\n\
      else echo 'localized message' >&2; fi\nexit 128",
      Some(""),
    ),
  ];
  for (name, body, expected) in cases {
    let result = previous_tag(body).await;
    if let Some(tag) = expected {
      assert_eq!(result.ok().as_deref(), Some(tag), "{name}");
    } else {
      assert!(matches!(result, Err(Error::Describe { .. })), "{name}: {result:?}");
    }
  }
  let error = previous_tag("echo broken >&2\nexit 128").await.expect_err("git fails");
  assert!(error.to_string().starts_with("describe app-v2: broken: "), "{error}");
}

#[tokio::test]
async fn previous_tag_reports_missing_program() {
  let result = PreviousTag::new("app-v2", "app-v*")
    .program(MISSING)
    .output(&CancellationToken::new())
    .await;
  assert!(
    matches!(&result, Err(Error::Describe { source: exec::Error::Spawn { .. }, .. })),
    "{result:?}"
  );
}

#[tokio::test]
async fn previous_tag_passes_escaped_exclude() {
  let dir = TempDir::new().expect("temporary directory");
  let git = fake_git(dir.path(), "printf 'app-v1\\n'");
  let token = CancellationToken::new();
  PreviousTag::new("refs/tags/app-v2", "app-v*")
    .dir(dir.path())
    .program(&git)
    .output(&token)
    .await
    .expect("describe runs");
  assert_eq!(
    saved_args(dir.path()),
    "describe\n--tags\n--abbrev=0\n--match\napp-v*\n--exclude\napp-v2\n--end-of-options\n\
    refs/tags/app-v2\n"
  );
  PreviousTag::new("a*b?c[d\\e", "app-v*")
    .dir(dir.path())
    .program(&git)
    .output(&token)
    .await
    .expect("describe runs");
  assert!(saved_args(dir.path()).contains("--exclude\na\\*b\\?c\\[d\\\\e\n"));
  let canceled = CancellationToken::new();
  canceled.cancel();
  let result = PreviousTag::new("v2", "v*").program(&git).output(&canceled).await;
  assert!(matches!(result, Err(Error::Canceled)), "{result:?}");
}

#[tokio::test]
async fn diff_log_and_show_pass_arguments() {
  let dir = TempDir::new().expect("temporary directory");
  let git = script(dir.path(), "git", "printf '%s\\n' \"$@\"");
  let token = CancellationToken::new();
  let diff = Diff::new("v1")
    .head("v2")
    .paths(["sources/a"])
    .dir(dir.path())
    .program(&git)
    .stderr(Output::Null)
    .output(&token)
    .await
    .expect("diff runs");
  assert_eq!(
    diff,
    "diff\n--no-color\n--no-ext-diff\n--end-of-options\nv1\nv2\n--\nsources/a\n"
  );
  let log = Log::new("v1")
    .head("v2")
    .max_count(3)
    .paths(["sources/a"])
    .dir(dir.path())
    .program(&git)
    .stderr(Output::Null)
    .output(&token)
    .await
    .expect("log runs");
  assert_eq!(
    log,
    "log\n--oneline\n--no-merges\n--no-color\n--no-decorate\n-n\n3\n--end-of-options\n\
    v1..v2\n--\nsources/a\n"
  );
  let log = Log::new("v1").program(&git).output(&token).await.expect("log runs");
  assert_eq!(
    log,
    "log\n--oneline\n--no-merges\n--no-color\n--no-decorate\n--end-of-options\n\
    v1..HEAD\n--\n"
  );
  let show = Show::new("v1", "sources/a/build.yaml")
    .dir(dir.path())
    .program(&git)
    .stderr(Output::Null)
    .output(&token)
    .await
    .expect("show runs");
  assert_eq!(
    show,
    "show\n--no-color\n--no-ext-diff\n--end-of-options\nv1:sources/a/build.yaml\n"
  );
}

#[tokio::test]
async fn diff_log_and_show_report_missing_program() {
  let token = CancellationToken::new();
  let result = Diff::new("v1").program(MISSING).output(&token).await;
  assert!(spawn_failed(&result), "{result:?}");
  let result = Log::new("v1").program(MISSING).output(&token).await;
  assert!(spawn_failed(&result), "{result:?}");
  let result = Show::new("v1", "a").program(MISSING).output(&token).await;
  assert!(spawn_failed(&result), "{result:?}");
}

/// Runs the real `git` with `args` in `dir` under a fixed identity and no user or
/// system configuration.
async fn git(dir: &Path, args: &[&str]) {
  Command::new("git")
    .args(args)
    .current_dir(dir)
    .envs([
      ("GIT_AUTHOR_NAME", "Test"),
      ("GIT_AUTHOR_EMAIL", "test@example.test"),
      ("GIT_COMMITTER_NAME", "Test"),
      ("GIT_COMMITTER_EMAIL", "test@example.test"),
      ("GIT_CONFIG_NOSYSTEM", "1"),
      ("GIT_CONFIG_GLOBAL", "/dev/null"),
    ])
    .stdout(Output::Null)
    .stderr(Output::Null)
    .run(&CancellationToken::new())
    .await
    .unwrap_or_else(|error| panic!("git {args:?}: {error}"));
}

#[tokio::test]
async fn changed_files_list_both_paths_of_a_rename() {
  let dir = TempDir::new().expect("temporary directory");
  let repo = dir.path();
  let (old, new) = ("sources/a/patches/x.patch", "sources/b/patches/x.patch");
  git(repo, &["init", "-q", "-b", "master"]).await;
  fs::create_dir_all(repo.join("sources/a/patches")).expect("old directory");
  fs::create_dir_all(repo.join("sources/b/patches")).expect("new directory");
  fs::write(repo.join(old), "patch\n").expect("patch file");
  git(repo, &["add", "."]).await;
  git(repo, &["commit", "-qm", "initial"]).await;
  git(repo, &["mv", old, new]).await;
  git(repo, &["commit", "-qm", "move patch"]).await;
  let token = CancellationToken::new();
  for merge_base in [false, true] {
    let files = ChangedFiles::new("HEAD^")
      .merge_base(merge_base)
      .dir(repo)
      .output(&token)
      .await
      .expect("git diff runs");
    assert_eq!(
      files,
      [PathBuf::from(old), PathBuf::from(new)],
      "merge base {merge_base}"
    );
  }
  let target = TempDir::new().expect("temporary directory");
  let owned = target.path().join("owned");
  let result = ChangedFiles::new(format!("--output={}", owned.display()))
    .dir(repo)
    .stderr(Output::Null)
    .output(&token)
    .await;
  assert!(matches!(result, Err(Error::Exec(_))), "{result:?}");
  assert!(!owned.exists());
}

#[tokio::test]
async fn previous_tag_in_real_repository() {
  let cases: [(&str, &str, &[&[&str]], &str); 5] = [
    (
      "same commit",
      "opencode-v1.15.13p1",
      &[
        &["commit", "--allow-empty", "-qm", "older release"],
        &["tag", "opencode-v1.15.12p0"],
        &["commit", "--allow-empty", "-qm", "current release"],
        &["tag", "opencode-v1.15.13p0"],
        &["tag", "opencode-v1.15.13p1"],
      ],
      "opencode-v1.15.13p0",
    ),
    (
      "only tag on root commit",
      "opencode-v1.15.13p1",
      &[
        &["commit", "--allow-empty", "-qm", "first release"],
        &["tag", "opencode-v1.15.13p1"],
      ],
      "",
    ),
    (
      "other application ignored",
      "opencode-v1.15.13p1",
      &[
        &["commit", "--allow-empty", "-qm", "other release"],
        &["tag", "pi-web-v1.202609.0p1"],
        &["commit", "--allow-empty", "-qm", "first application release"],
        &["tag", "opencode-v1.15.13p1"],
      ],
      "",
    ),
    (
      "ordinary chain",
      "opencode-v1.15.13p1",
      &[
        &["commit", "--allow-empty", "-qm", "previous release"],
        &["tag", "opencode-v1.15.13p0"],
        &["commit", "--allow-empty", "-qm", "current release"],
        &["tag", "opencode-v1.15.13p1"],
        &["tag", "pi-web-v1.202609.0p1"],
      ],
      "opencode-v1.15.13p0",
    ),
    (
      "full tag ref",
      "refs/tags/opencode-v1.15.13p1",
      &[
        &["commit", "--allow-empty", "-qm", "previous release"],
        &["tag", "opencode-v1.15.13p0"],
        &["commit", "--allow-empty", "-qm", "current release"],
        &["tag", "opencode-v1.15.13p1"],
      ],
      "opencode-v1.15.13p0",
    ),
  ];
  for (name, rev, commands, expected) in cases {
    let dir = TempDir::new().expect("temporary directory");
    git(dir.path(), &["init", "-q", "-b", "master"]).await;
    for args in commands {
      git(dir.path(), args).await;
    }
    let tag = PreviousTag::new(rev, "opencode-v*")
      .dir(dir.path())
      .output(&CancellationToken::new())
      .await
      .unwrap_or_else(|error| panic!("{name}: {error}"));
    assert_eq!(tag, expected, "{name}");
  }
}

// jscpd:ignore-end
