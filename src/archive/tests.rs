//! Tests of packing archives with fake and real programs.

// cspell:ignore lzma spd txz symlinked

// jscpd:ignore-start

use std::fs;
use std::io;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};

use tempfile::TempDir;
use tokio_util::sync::CancellationToken;

use super::{Error, SevenZip, TarXz};
use crate::Output;
use crate::exec::tests::{PATIENCE, Release, eventually, hold, script};
use crate::exec::{self, Command};
use crate::tests::SharedBuf;

/// Seam that fails for paths ending in `bad`, as a deleted current directory would.
fn failing(path: &Path) -> io::Result<PathBuf> {
  if path.ends_with("bad") {
    Err(io::Error::other("current directory is gone"))
  } else {
    std::path::absolute(path)
  }
}

/// Directory with the directory `-source` and the old archive `archive`.
fn fixture() -> (TempDir, PathBuf, PathBuf) {
  let dir = TempDir::new().expect("temporary directory");
  let source = dir.path().join("-source");
  fs::create_dir(&source).expect("source directory");
  let output = dir.path().join("archive");
  fs::write(&output, "old archive").expect("old archive");
  (dir, source, output)
}

/// Content of `path` as text.
fn read(path: &Path) -> String {
  fs::read_to_string(path).expect("file is readable")
}

#[tokio::test]
async fn tar_xz_passes_arguments_and_replaces_output() {
  let (dir, source, output) = fixture();
  let program = script(
    dir.path(),
    "tar",
    "printf '%s\\n' \"$@\"\nprintf warning >&2\nprintf new > \"$5\"",
  );
  let (stdout, stderr) = (SharedBuf::default(), SharedBuf::default());
  TarXz::new(&source, &output)
    .program(&program)
    .stdout(Output::writer(stdout.clone()))
    .stderr(Output::writer(stderr.clone()))
    .run(&CancellationToken::new())
    .await
    .expect("archive is written");
  let part = dir.path().join(".archive.part");
  let expected = format!(
    "-C\n{}\n--use-compress-program=xz -T0 -9e\n-cf\n{}\n--\n-source\n",
    dir.path().display(),
    part.display()
  );
  assert_eq!(stdout.text(), expected);
  assert_eq!(stderr.text(), "warning");
  assert_eq!(read(&output), "new");
  assert!(!part.exists());
  fs::remove_file(&output).expect("archive is removed");
  TarXz::new(&source, &output)
    .program(&program)
    .stdout(Output::Null)
    .run(&CancellationToken::new())
    .await
    .expect("archive is written without an old one");
  assert_eq!(read(&output), "new");
}

#[tokio::test]
async fn seven_zip_passes_arguments_and_replaces_output() {
  let (dir, source, output) = fixture();
  let program = script(
    dir.path(),
    "7z",
    "printf '%s\\n' \"$PWD\" \"$@\"\nprintf warning >&2\nprintf new > \"$6\"",
  );
  let (stdout, stderr) = (SharedBuf::default(), SharedBuf::default());
  SevenZip::new(&source, &output)
    .program(&program)
    .stdout(Output::writer(stdout.clone()))
    .stderr(Output::writer(stderr.clone()))
    .run(&CancellationToken::new())
    .await
    .expect("archive is written");
  let part = dir.path().join(".archive.part");
  let expected = format!(
    "{}\na\n-t7z\n-m0=lzma2\n-mx=9\n-spd\n{}\n--\n-source\n",
    dir.path().display(),
    part.display()
  );
  assert_eq!(stdout.text(), expected);
  assert_eq!(stderr.text(), "warning");
  assert_eq!(read(&output), "new");
  assert!(!part.exists());
}

#[tokio::test]
async fn failure_keeps_previous_archive() {
  let (dir, source, output) = fixture();
  let tar = script(dir.path(), "tar", "printf partial > \"$5\"\nexit 3");
  let error = TarXz::new(&source, &output)
    .program(&tar)
    .run(&CancellationToken::new())
    .await
    .expect_err("the program fails");
  assert!(matches!(error, Error::Exec(exec::Error::Exit { code: 3, .. })), "{error:?}");
  let seven = script(dir.path(), "7z", "printf partial > \"$6\"\nexit 3");
  let error = SevenZip::new(&source, &output)
    .program(&seven)
    .stdout(Output::Null)
    .run(&CancellationToken::new())
    .await
    .expect_err("the program fails");
  assert!(matches!(error, Error::Exec(exec::Error::Exit { code: 3, .. })), "{error:?}");
  assert_eq!(read(&output), "old archive");
  assert!(!dir.path().join(".archive.part").exists());
}

#[tokio::test]
async fn seven_zip_runs_program_given_by_relative_path() {
  let (dir, source, output) = fixture();
  let real = dir.path().join("real");
  fs::create_dir_all(real.join("sub")).expect("link target");
  symlink(real.join("sub"), dir.path().join("link")).expect("link");
  let marker = dir.path().join("started");
  script(&real, "7z", &format!(": > '{}'\nprintf new > \"$6\"", marker.display()));
  let current = std::env::current_dir().expect("current directory");
  let mut relative = PathBuf::new();
  for _ in 1..current.components().count() {
    relative.push("..");
  }
  relative.push(dir.path().strip_prefix("/").expect("absolute directory"));
  relative.extend(["link", "..", "7z"]);
  SevenZip::new(&source, &output)
    .program(&relative)
    .stdout(Output::Null)
    .run(&CancellationToken::new())
    .await
    .expect("archive is written");
  assert!(marker.exists());
  assert_eq!(read(&output), "new");
  assert!(!dir.path().join(".archive.part").exists());
}

#[tokio::test]
async fn cancel_while_running_removes_partial_file() {
  let (dir, source, output) = fixture();
  let marker = dir.path().join("started");
  let release = Release(dir.path().join("release"));
  let program = script(
    dir.path(),
    "tar",
    &format!(": > \"$5\"\n: > '{}'\n{}", marker.display(), hold(&release.0)),
  );
  let token = CancellationToken::new();
  let run = TarXz::new(&source, &output).program(&program).run(&token);
  let cancel = async {
    assert!(eventually(|| marker.exists()).await, "the program did not start");
    token.cancel();
  };
  // The start has its own patience inside, the end of the canceled run another one.
  let (result, ()) =
    tokio::time::timeout(PATIENCE * 2, async { tokio::join!(run, cancel) })
      .await
      .expect("the canceled run ends");
  assert!(matches!(result, Err(Error::Canceled)), "{result:?}");
  assert!(!dir.path().join(".archive.part").exists());
  assert_eq!(read(&output), "old archive");
}

#[tokio::test]
async fn canceled_token_runs_nothing() {
  let (dir, source, output) = fixture();
  let marker = dir.path().join("started");
  let program = script(dir.path(), "tar", &format!(": > '{}'", marker.display()));
  let token = CancellationToken::new();
  token.cancel();
  let error = TarXz::new(&source, &output)
    .program(&program)
    .run(&token)
    .await
    .expect_err("the token is canceled");
  assert!(matches!(error, Error::Canceled), "{error:?}");
  assert!(!marker.exists());
  assert_eq!(read(&output), "old archive");
}

#[tokio::test]
async fn missing_partial_file_is_an_error() {
  let (dir, source, output) = fixture();
  let program = script(dir.path(), "tar", "exit 0");
  let error = TarXz::new(&source, &output)
    .program(&program)
    .run(&CancellationToken::new())
    .await
    .expect_err("the program wrote nothing");
  assert!(matches!(error, Error::Io { action: "replace archive", .. }), "{error:?}");
  assert_eq!(read(&output), "old archive");
}

#[tokio::test]
async fn failed_replacement_removes_partial_file() {
  let (dir, source, output) = fixture();
  fs::remove_file(&output).expect("old archive is removed");
  let body = format!("printf new > \"$5\"\nmkdir '{}'", output.display());
  let program = script(dir.path(), "tar", &body);
  let error = TarXz::new(&source, &output)
    .program(&program)
    .run(&CancellationToken::new())
    .await
    .expect_err("a directory took the place of the output");
  assert!(matches!(error, Error::Io { action: "replace archive", .. }), "{error:?}");
  assert!(output.is_dir());
  assert!(!dir.path().join(".archive.part").exists());
}

#[tokio::test]
async fn seven_zip_rejects_list_file_source() {
  let (dir, _source, output) = fixture();
  let list = dir.path().join("@list");
  fs::write(&list, "list").expect("list file");
  let error = SevenZip::new(&list, &output)
    .run(&CancellationToken::new())
    .await
    .expect_err("7z would read a list file");
  assert!(matches!(error, Error::Invalid(_)), "{error:?}");
  assert_eq!(read(&output), "old archive");
}

#[tokio::test]
async fn stale_partial_file_is_removed_first() {
  let (dir, source, output) = fixture();
  let part = dir.path().join(".archive.part");
  fs::write(&part, "stale").expect("stale partial file");
  let program = script(dir.path(), "7z", "test ! -e \"$6\"\nprintf new > \"$6\"");
  SevenZip::new(&source, &output)
    .program(&program)
    .run(&CancellationToken::new())
    .await
    .expect("archive is written over a stale partial file");
  assert_eq!(read(&output), "new");
  fs::create_dir(&part).expect("partial directory");
  fs::write(part.join("child"), "child").expect("child");
  let error = SevenZip::new(&source, &output)
    .program(&program)
    .run(&CancellationToken::new())
    .await
    .expect_err("a directory in place of the partial file stays");
  assert!(
    matches!(error, Error::Io { action: "remove partial archive", .. }),
    "{error:?}"
  );
  assert_eq!(read(&output), "new");
}

#[tokio::test]
async fn unresolvable_paths_are_errors() {
  let (dir, source, output) = fixture();
  let token = CancellationToken::new();
  let mut tar = TarXz::new("bad", &output);
  tar.0.absolute = failing;
  let error = tar.run(&token).await.expect_err("source is not resolved");
  assert!(matches!(error, Error::Io { action: "resolve source", .. }), "{error:?}");
  let mut tar = TarXz::new(&source, "bad");
  tar.0.absolute = failing;
  let error = tar.run(&token).await.expect_err("output is not resolved");
  assert!(matches!(error, Error::Io { action: "resolve output", .. }), "{error:?}");
  let mut seven = SevenZip::new(&source, &output).program("relative/bad");
  seven.0.absolute = failing;
  let error = seven.run(&token).await.expect_err("program is not resolved");
  assert!(matches!(error, Error::Io { action: "resolve program", .. }), "{error:?}");
  assert_eq!(read(&output), "old archive");
  assert!(dir.path().join("-source").is_dir());
}

/// Layout of the checks: `pkg/`, `real/file`, `alias -> real`, `alias-pkg -> pkg`,
/// `link-file -> real/file` and old archives `pkg/pkg.txz`, `real/file` and `root.txz`.
fn layout() -> TempDir {
  let dir = TempDir::new().expect("temporary directory");
  let base = dir.path();
  fs::create_dir(base.join("pkg")).expect("pkg");
  fs::create_dir(base.join("real")).expect("real");
  fs::write(base.join("pkg/pkg.txz"), "old archive").expect("nested archive");
  fs::write(base.join("real/file"), "old archive").expect("real file");
  fs::write(base.join("root.txz"), "old archive").expect("root archive");
  fs::write(base.join("@list"), "list").expect("list file");
  fs::write(base.join(".out.part"), "source").expect("source named like a part");
  fs::create_dir(base.join("out-dir")).expect("output directory");
  symlink(base.join("real"), base.join("alias")).expect("alias");
  symlink(base.join("pkg"), base.join("alias-pkg")).expect("alias-pkg");
  symlink(base.join("real/file"), base.join("link-file")).expect("link-file");
  dir
}

#[test]
fn checks_reject_unusable_paths_without_changes() {
  let dir = layout();
  let base = dir.path();
  let cases: [(&str, &str, &str, bool, &str); 12] = [
    ("nested output", "pkg", "pkg/pkg.txz", false, "lies inside"),
    ("nested 7z output", "pkg", "pkg/pkg.7z", true, "lies inside"),
    ("root source", "/", "root.txz", false, "no base name"),
    ("equal through symlinked parent", "alias/file", "real/file", true, "lies inside"),
    ("output is symlinked source", "alias-pkg", "alias-pkg", false, "lies inside"),
    ("output links to source", "real/file", "link-file", true, "lies inside"),
    ("inside source through symlink", "alias-pkg", "pkg/pkg.txz", false, "lies inside"),
    ("7z list file", "@list", "list.7z", true, "list file"),
    ("output without name", "pkg", "/", false, "no file name"),
    ("output directory", "pkg", "out-dir", false, "is a directory"),
    ("partial file is source", ".out.part", "out", false, "lies inside"),
    ("missing source", "missing/src", "out.txz", false, "inspect source"),
  ];
  for (name, source, output, seven_zip, text) in cases {
    let error = TarXz::new(base.join(source), base.join(output))
      .0
      .check(seven_zip)
      .err()
      .unwrap_or_else(|| panic!("{name}: accepted"));
    assert!(error.to_string().contains(text), "{name}: {error}");
    assert!(matches!(error, Error::Invalid(_) | Error::Io { .. }), "{name}: {error:?}");
  }
  for file in ["pkg/pkg.txz", "real/file", "root.txz"] {
    assert_eq!(read(&base.join(file)), "old archive", "{file}");
  }
  for link in ["alias-pkg", "link-file"] {
    assert!(fs::symlink_metadata(base.join(link)).expect("link").is_symlink(), "{link}");
  }
  assert!(base.join("out-dir").is_dir());
}

#[test]
fn checks_accept_usable_paths() {
  let dir = layout();
  let base = dir.path();
  let plan = TarXz::new(base.join("pkg"), base.join("missing/out.txz"))
    .0
    .check(false)
    .unwrap_or_else(|error| panic!("missing output directory: {error}"));
  assert_eq!(plan.parent, base);
  assert_eq!(plan.name, "pkg");
  assert_eq!(plan.part, base.join("missing/.out.txz.part"));
  assert_eq!(plan.output, base.join("missing/out.txz"));
  let plan = TarXz::new(base.join("pkg"), base.join("pkg.txz"))
    .0
    .check(false)
    .unwrap_or_else(|error| panic!("sibling sharing a prefix: {error}"));
  assert_eq!(plan.part, base.join(".pkg.txz.part"));
  let plan = TarXz::new(base.join("pkg/sub/.."), base.join("out/../pkg.txz"))
    .0
    .check(false)
    .unwrap_or_else(|error| panic!("parent components: {error}"));
  assert_eq!(plan.parent, base);
  assert_eq!(plan.name, "pkg");
  assert_eq!(plan.output, base.join("pkg.txz"));
  TarXz::new(base.join("@list"), base.join("list.txz"))
    .0
    .check(false)
    .unwrap_or_else(|error| panic!("tar list name: {error}"));
}

#[tokio::test]
async fn tar_xz_real_archive_keeps_base_name() {
  let dir = TempDir::new().expect("temporary directory");
  let source = dir.path().join("-binary");
  fs::write(&source, "binary").expect("source");
  fs::set_permissions(&source, fs::Permissions::from_mode(0o755)).expect("mode");
  let output = dir.path().join("binary.txz");
  let token = CancellationToken::new();
  TarXz::new(&source, &output)
    .stdout(Output::Null)
    .run(&token)
    .await
    .expect("tar and xz write the archive");
  let listing = Command::new("tar")
    .args([Path::new("-tf"), output.as_path()])
    .output(&token)
    .await
    .expect("tar lists the archive");
  assert_eq!(listing, "-binary\n");
}

#[tokio::test]
async fn seven_zip_real_archive_keeps_payload() {
  let dir = TempDir::new().expect("temporary directory");
  let source = dir.path().join("-binary");
  fs::write(&source, "small archive payload").expect("source");
  let output = dir.path().join("binary.7z");
  let token = CancellationToken::new();
  SevenZip::new(&source, &output)
    .stdout(Output::Null)
    .run(&token)
    .await
    .expect("7z writes the archive");
  let payload = Command::new("7z")
    .args(["x", "-so", output.to_str().expect("UTF-8 path"), "--", "-binary"])
    .stderr(Output::Null)
    .output(&token)
    .await
    .expect("7z extracts the file");
  assert_eq!(payload, "small archive payload");
}

// jscpd:ignore-end
