//! Molecule setup against fake programs, a local GitHub and temporary directories.
//! Tests that send requests or run programs use real time.

// cspell:ignore appimage ghted gaiad idempotence moreutils roles2test dpkg tempfile

use std::collections::HashMap;
use std::error::Error as _;
use std::ffi::OsString;
use std::fs::{self, Permissions};
use std::io;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};

use reqwest::Url;
use serde_json::json;
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{
  APP_IMAGE_REPO, Adjust, CloneRoleRefs, Create, DEFAULT_APP_IMAGE_NAME, Env, Error,
  Prepare, RoleRef, RunGroup, action_args, check_args, check_name, first_non_empty,
  link_role, locations, molecule_args, new_id, tag_suffix,
};
use crate::exec::{self, tests::script};
use crate::ghted::Client;
use crate::ghted::download;
use crate::ghted::download::tests::{cancel_on_line, long_pause};
use crate::ghted::tests::{Sequence, Step, no_retries};
use crate::net::Proxy;
use crate::packages::{self, Ensure};
use crate::tests::SharedBuf;
use crate::{Output, fetch, ghted, git};

const LATEST: &str = "/repos/raven428/container-images/releases/latest";
const DATA: &str = "appimage contents";
/// The current directory of a setup.
type Cwd = fn() -> io::Result<PathBuf>;

const INSTALLED: &str = "Package: moreutils\nStatus: install ok installed\n";

/// Variables of a test instead of the environment of the process.
fn vars(pairs: &[(&str, &str)]) -> Env {
  let map: HashMap<String, OsString> =
    pairs.iter().map(|&(key, value)| (key.to_owned(), OsString::from(value))).collect();
  Box::new(move |key| map.get(key).cloned())
}

/// Points the default client at a local server, without retries and progress.
fn local(url: &Url) -> Adjust {
  let url = url.to_string();
  Box::new(move |client| {
    client
      .api_url(url.as_str())
      .backoff(no_retries())
      .no_progress(true)
      .proxy(Proxy::Direct)
  })
}

/// A release at `path` with one asset `name` on the same server.
fn release(path: &str, name: &str) -> Step {
  let body = json!({"assets": [{"name": name, "url": "{base}/asset"}]});
  Step::new("GET", path, 200, &body.to_string())
}

fn asset() -> Step {
  Step::new("GET", "/asset", 200, DATA).accept("application/octet-stream")
}

fn mode(path: &Path) -> u32 {
  fs::metadata(path).expect("metadata").permissions().mode() & 0o777
}

fn chmod(path: &Path, mode: u32) {
  fs::set_permissions(path, Permissions::from_mode(mode)).expect("mode is set");
}

/// Temporary source, home and base directories of one setup.
struct Host {
  dir: TempDir,
}

impl Host {
  fn new() -> Self {
    let dir = TempDir::new().expect("temp dir");
    fs::create_dir(dir.path().join("src")).expect("source dir");
    Self { dir }
  }

  fn path(&self, name: &str) -> PathBuf {
    self.dir.path().join(name)
  }

  /// An isolated setup of `role` against `seq` with the variables `env`.
  fn prepare(&self, seq: &Sequence, env: &[(&str, &str)]) -> Prepare {
    Prepare {
      env: vars(env),
      adjust: Some(local(&seq.url("/"))),
      ..Prepare::new("role")
        .source_dir(self.path("src"))
        .isolated("mega-base")
        .tmp_base(self.path("tmp"))
        .home_dir(self.path("home"))
        .stdout(Output::Null)
        .stderr(Output::Null)
    }
  }

  /// Entries of the base of the isolated directories.
  fn isolated(&self) -> usize {
    fs::read_dir(self.path("tmp")).map_or(0, Iterator::count)
  }
}

// Go: TestPrepare/full happy path links role and downloads appimage.
#[tokio::test]
async fn prepare_downloads_the_app_image_and_links_the_role_in_an_isolated_dir() {
  let host = Host::new();
  let seq = Sequence::start(vec![release(LATEST, DEFAULT_APP_IMAGE_NAME), asset()]).await;
  let out = SharedBuf::default();
  let prepare = host.prepare(&seq, &[("ANSIBLE_GITHUB_TOKEN", "token")]);
  let prepare = prepare.require_github_token(true);
  let token = CancellationToken::new();
  let result = prepare.stdout(Output::writer(out.clone())).run(&token).await.unwrap();
  seq.check();
  assert_eq!(result.app_image_bin, host.path("home/bin").join(DEFAULT_APP_IMAGE_NAME));
  assert_eq!(fs::read_to_string(&result.app_image_bin).unwrap(), DATA);
  let dir = result.isolated_dir.clone().expect("an isolated run has a directory");
  assert_eq!(dir.parent(), Some(host.path("tmp").as_path()));
  let name = dir.file_name().unwrap().to_str().unwrap();
  let id = name.strip_prefix("mega-base-tests-").expect("the prefix starts the name");
  assert_eq!(Uuid::parse_str(id).unwrap().get_version_num(), 7);
  assert_eq!(mode(&dir), 0o700);
  assert_eq!(result.roles_path, dir.join("roles2test"));
  assert_eq!(result.log_base, dir.join(format!("molecule-{id}")));
  let link = result.roles_path.join("role");
  assert_eq!(fs::read_link(&link).unwrap(), host.path("src"));
  let report =
    format!("==> role linked [{}] -> [{}]\n", link.display(), host.path("src").display());
  assert!(out.text().ends_with(&report), "{}", out.text());
  assert_eq!(result.clone(), result);
  assert!(format!("{result:?}").contains("roles2test"));
}

// Go: Test_fetchAppImage/token env vars are forwarded as bearer token.
#[tokio::test]
async fn prepare_takes_the_trimmed_token_of_the_environment_or_reads_anonymously() {
  for (env, auth) in [
    (
      &[("ANSIBLE_GITHUB_TOKEN", " token "), ("GITHUB_TOKEN", "other")][..],
      Some("Bearer token"),
    ),
    (
      &[("ANSIBLE_GITHUB_TOKEN", "  "), ("GITHUB_TOKEN", "token")][..],
      Some("Bearer token"),
    ),
    (&[("GITHUB_TOKEN", " ")][..], None),
  ] {
    let host = Host::new();
    let steps = vec![release(LATEST, DEFAULT_APP_IMAGE_NAME), asset()];
    let seq = Sequence::start(steps).await.auth(auth);
    host.prepare(&seq, env).run(&CancellationToken::new()).await.unwrap();
    seq.check();
  }
}

#[tokio::test]
async fn prepare_downloads_with_a_ready_client_as_it_is() {
  let host = Host::new();
  let seq = Sequence::start(vec![release(LATEST, DEFAULT_APP_IMAGE_NAME), asset()]).await;
  let client = Client::new(APP_IMAGE_REPO)
    .token("token")
    .api_url(seq.url("/").as_str())
    .backoff(no_retries())
    .no_progress(true)
    .stderr(Output::Null)
    .proxy(Proxy::Direct);
  let prepare = Prepare { adjust: None, ..host.prepare(&seq, &[]) }.client(client);
  prepare.run(&CancellationToken::new()).await.unwrap();
  seq.check();
}

#[tokio::test]
async fn canceling_a_pause_of_the_app_image_download_keeps_the_last_failure() {
  for api in [true, false] {
    let steps = if api {
      vec![Step::new("GET", LATEST, 500, "down")]
    } else {
      let asset = Step::new("GET", "/asset", 500, "down");
      let asset = asset.accept("application/octet-stream");
      vec![release(LATEST, DEFAULT_APP_IMAGE_NAME), asset]
    };
    let transfer = format!("{DEFAULT_APP_IMAGE_NAME}: download failed: ");
    let line = if api { "GitHub GET failed: " } else { transfer.as_str() };
    let host = Host::new();
    let seq = Sequence::start(steps).await;
    let log = SharedBuf::default();
    let client = Client::new(APP_IMAGE_REPO)
      .token("token")
      .api_url(seq.url("/").as_str())
      .backoff(long_pause())
      .no_progress(true)
      .stderr(Output::writer(log.clone()))
      .proxy(Proxy::Direct);
    let prepare = Prepare { adjust: None, ..host.prepare(&seq, &[]) }.client(client);
    let token = CancellationToken::new();
    let result = cancel_on_line(&token, &log, line, prepare.run(&token)).await;
    let error = result.expect_err("canceled");
    let Error::Canceled { last: Some(last) } = &error else {
      panic!("want the cancellation with the last failure, got {error}");
    };
    let Error::Download(failure) = &**last else { panic!("{last}") };
    if api {
      assert!(matches!(failure, download::Error::Release(ghted::Error::Api { .. })));
    } else {
      assert!(matches!(failure, download::Error::Fetch(fetch::Error::Status { .. })));
    }
    assert_eq!(error.source().expect("the source").to_string(), last.to_string());
    assert_eq!(host.isolated(), 0);
    seq.check();
  }
}

// Go: Test_fetchAppImage/downloads asset via FetchGitHubRelease and empty options use
// default name and home.
#[tokio::test]
async fn prepare_picks_the_asset_the_release_and_the_home() {
  let tag = "/repos/raven428/container-images/releases/tags/v1";
  for (name, release_name, path, asset_name) in [
    ("", "", LATEST, DEFAULT_APP_IMAGE_NAME),
    ("custom.AppImage", "latest", LATEST, "custom.AppImage"),
    ("custom.AppImage", "v1", tag, "custom.AppImage"),
  ] {
    let host = Host::new();
    let seq = Sequence::start(vec![release(path, asset_name), asset()]).await;
    let home = host.path("home").to_str().unwrap().to_owned();
    let prepare = Prepare {
      home_dir: None,
      ..host.prepare(&seq, &[("ANSIBLE_GITHUB_TOKEN", "token"), ("HOME", &home)])
    };
    let prepare = prepare.app_image_name(name).release(release_name);
    let result = prepare.run(&CancellationToken::new()).await.unwrap();
    seq.check();
    assert_eq!(result.app_image_bin, host.path("home/bin").join(asset_name));
  }
}

// Go: TestPrepare/missing RoleDir errors and missing github token errors when required.
// The Go case of Isolated without TmpPrefix cannot be written: the prefix is the
// argument of `isolated`.
#[tokio::test]
async fn prepare_rejects_bad_settings_before_any_action() {
  let env = [("ANSIBLE_GITHUB_TOKEN", "token")];
  for role in ["", ".", "..", "a/b", "a\0b"] {
    let host = Host::new();
    let seq = Sequence::start(vec![]).await;
    let prepare = Prepare { role_dir: role.to_owned(), ..host.prepare(&seq, &env) };
    let error = prepare.run(&CancellationToken::new()).await.unwrap_err();
    assert!(matches!(error, Error::Invalid(_)), "{role:?}: {error}");
    assert_eq!(host.isolated(), 0);
  }
  let host = Host::new();
  let seq = Sequence::start(vec![]).await;
  let cases = [
    host.prepare(&seq, &env).isolated("x/y"),
    Prepare { home_dir: None, ..host.prepare(&seq, &[("HOME", "")]) },
    Prepare { home_dir: None, ..host.prepare(&seq, &env) },
    host
      .prepare(&seq, &[("ANSIBLE_GITHUB_TOKEN", "token"), ("HOME", "/home/user")])
      .home_dir(""),
    host
      .prepare(&seq, &[("ANSIBLE_GITHUB_TOKEN", " "), ("GITHUB_TOKEN", "token")])
      .require_github_token(true),
  ];
  for prepare in cases {
    let error = prepare.run(&CancellationToken::new()).await.unwrap_err();
    assert!(matches!(error, Error::Invalid(_)), "{error}");
  }
  assert_eq!(host.isolated(), 0);
  assert_eq!(seq.calls(), 0);
}

// Go: TestPrepare/ensure moreutils failure propagates.
#[tokio::test]
async fn prepare_installs_packages_first() {
  let host = Host::new();
  fs::write(host.path("status"), INSTALLED).unwrap();
  let seq = Sequence::start(vec![release(LATEST, DEFAULT_APP_IMAGE_NAME), asset()]).await;
  let out = SharedBuf::default();
  let token = [("ANSIBLE_GITHUB_TOKEN", "token")];
  let prepare =
    Prepare { dpkg_status: Some(host.path("status")), ..host.prepare(&seq, &token) };
  let prepare = prepare.ensure_moreutils(true).stdout(Output::writer(out.clone()));
  prepare.run(&CancellationToken::new()).await.unwrap();
  seq.check();
  assert!(out.text().starts_with("==> package [moreutils]… exist\n"), "{}", out.text());
  let host = Host::new();
  let seq = Sequence::start(vec![]).await;
  let missing = Ensure::new(["moreutils"]).status_file(host.path("missing"));
  let prepare = host.prepare(&seq, &token).ensure_moreutils(true).packages(missing);
  let error = prepare.run(&CancellationToken::new()).await.unwrap_err();
  assert!(matches!(error, Error::Packages(packages::Error::Status { .. })), "{error}");
  assert_eq!(host.isolated(), 0);
  let host = Host::new();
  let seq = Sequence::start(vec![release(LATEST, DEFAULT_APP_IMAGE_NAME), asset()]).await;
  let prepare =
    Prepare { dpkg_status: Some(host.path("missing")), ..host.prepare(&seq, &token) };
  prepare
    .ensure_moreutils(true)
    .ensure_moreutils(false)
    .run(&CancellationToken::new())
    .await
    .unwrap();
  seq.check();
}

// Go: TestPrepare/fetch appimage failure propagates, Test_fetchAppImage/failure without
// fallback propagates and Test_cleanupIsolatedDir/removes an existing directory.
#[tokio::test]
async fn prepare_removes_the_isolated_dir_after_a_failed_download() {
  let tag = "/repos/raven428/container-images/releases/tags/v-missing";
  for (step, release_name) in [
    (release(LATEST, "other.AppImage"), ""),
    (Step::new("GET", tag, 404, r#"{"message":"Not Found"}"#), "v-missing"),
  ] {
    let host = Host::new();
    let seq = Sequence::start(vec![step]).await;
    let prepare =
      host.prepare(&seq, &[("ANSIBLE_GITHUB_TOKEN", "token")]).release(release_name);
    let error = prepare.run(&CancellationToken::new()).await.unwrap_err();
    seq.check();
    assert!(matches!(error, Error::Download(_)), "{error}");
    assert_eq!(host.isolated(), 0);
  }
}

// Go: Test_resolveMoleculePaths/non isolated reuses shared paths and
// Test_cleanupIsolatedDir/empty dir is a no-op.
#[tokio::test]
async fn prepare_uses_the_shared_paths_without_isolation() {
  let token = [("ANSIBLE_GITHUB_TOKEN", "token")];
  let host = Host::new();
  let seq = Sequence::start(vec![release(LATEST, DEFAULT_APP_IMAGE_NAME), asset()]).await;
  let shared = host.path("shared");
  let prepare = Prepare {
    isolated: None,
    shared_base: shared.clone(),
    id: || "fixed".to_owned(),
    ..host.prepare(&seq, &token)
  };
  let result = prepare.run(&CancellationToken::new()).await.unwrap();
  seq.check();
  assert_eq!(result.roles_path, shared.join("ansible/roles2test"));
  assert_eq!(result.log_base, shared.join("molecule-fixed"));
  assert_eq!(result.isolated_dir, None);
  assert_eq!(fs::read_link(result.roles_path.join("role")).unwrap(), host.path("src"));
  assert_eq!(host.isolated(), 0);
  let host = Host::new();
  let seq = Sequence::start(vec![release(LATEST, "other.AppImage")]).await;
  let shared = host.path("shared");
  let prepare =
    Prepare { isolated: None, shared_base: shared.clone(), ..host.prepare(&seq, &token) };
  let error = prepare.run(&CancellationToken::new()).await.unwrap_err();
  seq.check();
  assert!(matches!(error, Error::Download(_)), "{error}");
  assert!(!shared.exists());
}

// Go: TestPrepare/getwd failure propagates and empty SourceDir uses working directory.
#[tokio::test]
async fn prepare_links_the_working_directory_or_removes_the_isolated_dir() {
  let token = [("ANSIBLE_GITHUB_TOKEN", "token")];
  let host = Host::new();
  let seq = Sequence::start(vec![release(LATEST, DEFAULT_APP_IMAGE_NAME), asset()]).await;
  let prepare = Prepare {
    source_dir: None,
    cwd: || Err(io::Error::other("working directory is gone")),
    ..host.prepare(&seq, &token)
  };
  let error = prepare.run(&CancellationToken::new()).await.unwrap_err();
  seq.check();
  assert!(matches!(error, Error::Io { .. }), "{error}");
  assert_eq!(host.isolated(), 0);
  for (source, cwd, expected) in [
    ("", std::env::current_dir as Cwd, std::env::current_dir().unwrap()),
    ("rel/role", (|| Ok(PathBuf::from("/work"))) as Cwd, PathBuf::from("/work/rel/role")),
  ] {
    let host = Host::new();
    let seq =
      Sequence::start(vec![release(LATEST, DEFAULT_APP_IMAGE_NAME), asset()]).await;
    let prepare = Prepare { cwd, ..host.prepare(&seq, &token) }.source_dir(source);
    let result = prepare.run(&CancellationToken::new()).await.unwrap();
    assert_eq!(fs::read_link(result.roles_path.join("role")).unwrap(), expected);
  }
}

// Go: TestPrepare/link role failure propagates, Test_resolveMoleculePaths/mkdir all
// failure propagates: both make the base a file. An existing isolated directory is an
// error since the directory is created exclusively.
#[tokio::test]
async fn prepare_fails_when_the_isolated_dir_cannot_be_created() {
  let token = [("ANSIBLE_GITHUB_TOKEN", "token")];
  let host = Host::new();
  fs::write(host.path("tmp"), "not a directory").unwrap();
  let seq = Sequence::start(vec![]).await;
  let error =
    host.prepare(&seq, &token).run(&CancellationToken::new()).await.unwrap_err();
  assert!(matches!(error, Error::Io { .. }), "{error}");
  let host = Host::new();
  let occupied = host.path("tmp/mega-base-tests-fixed");
  fs::create_dir_all(&occupied).unwrap();
  fs::write(occupied.join("keep"), "").unwrap();
  let prepare = Prepare { id: || "fixed".to_owned(), ..host.prepare(&seq, &token) };
  let error = prepare.run(&CancellationToken::new()).await.unwrap_err();
  assert!(matches!(error, Error::Io { .. }), "{error}");
  assert!(occupied.join("keep").exists());
  assert_eq!(seq.calls(), 0);
}

// Go: Test_resolveMoleculePaths: non isolated reuses shared paths, isolated with explicit
// TmpBase, falls back to RUNNER_TEMP, falls back to the default base when unset.
#[test]
fn locations_pick_shared_or_isolated_paths() {
  let shared =
    (PathBuf::from("/tmp/ansible/roles2test"), PathBuf::from("/tmp/molecule-fixed"));
  let base = Prepare::new("role").shared_base;
  let shared_paths = locations(None, None, &vars(&[]), "fixed", &base);
  assert_eq!(shared_paths, (shared.0, shared.1, None));
  for (tmp_base, runner, base) in [
    (Some("/base"), "/runner", "/base"),
    (None, "/runner", "/runner"),
    (None, "", "/var/tmp"),
  ] {
    let env = vars(&[("RUNNER_TEMP", runner)]);
    let unused = Path::new("/unused");
    let (roles, log, dir) =
      locations(Some("p"), tmp_base.map(PathBuf::from), &env, "fixed", unused);
    let expected = Path::new(base).join("p-tests-fixed");
    assert_eq!(roles, expected.join("roles2test"));
    assert_eq!(log, expected.join("molecule-fixed"));
    assert_eq!(dir, Some(expected));
  }
}

// Go: Test_uuidV7. The Go case of a failing generator cannot be written: `now_v7` does
// not fail.
#[test]
fn new_id_is_a_version_7_uuid() {
  assert_eq!(Uuid::parse_str(&new_id()).unwrap().get_version_num(), 7);
}

// Go: Test_firstNonEmpty.
#[test]
fn first_non_empty_skips_empty_values() {
  for (values, expected) in [
    (&[][..], ""),
    (&["", ""][..], ""),
    (&["a", "b"][..], "a"),
    (&["", "", "b"][..], "b"),
  ] {
    assert_eq!(first_non_empty(values), expected);
  }
}

#[test]
fn check_name_accepts_one_plain_name() {
  assert!(check_name("role", "raven428.mega_var").is_ok());
  for name in ["", ".", "..", "a/b", "/a", "a\0b"] {
    assert!(matches!(check_name("role", name), Err(Error::Invalid(_))), "{name:?}");
  }
}

// Go: Test_linkRole/creates rolesPath and symlink.
#[tokio::test]
async fn link_role_creates_the_path_and_the_link() {
  let host = Host::new();
  let roles = host.path("a/b/roles");
  let out = SharedBuf::default();
  let source = Some(host.path("src"));
  link_role(&roles, "role", source, std::env::current_dir, &mut out.clone())
    .await
    .unwrap();
  let link = roles.join("role");
  assert_eq!(fs::read_link(&link).unwrap(), host.path("src"));
  let report =
    format!("==> role linked [{}] -> [{}]\n", link.display(), host.path("src").display());
  assert_eq!(out.text(), report);
}

// Go: Test_linkRole/replaces stale symlink; a directory in its place is replaced too.
#[tokio::test]
async fn link_role_replaces_a_link_or_a_directory() {
  let host = Host::new();
  let roles = host.path("roles");
  fs::create_dir_all(roles.join("old/inner")).unwrap();
  symlink(host.path("old"), roles.join("role")).unwrap();
  for role in ["role", "old"] {
    let source = Some(host.path("src"));
    let mut out = io::sink();
    link_role(&roles, role, source, std::env::current_dir, &mut out).await.unwrap();
    assert_eq!(fs::read_link(roles.join(role)).unwrap(), host.path("src"));
  }
}

// Go: Test_linkRole/mkdir failure, symlink failure and remove stale failure. The cases
// need a user other than root, as the containers of the checks are.
#[tokio::test]
async fn link_role_reports_file_system_failures() {
  let host = Host::new();
  fs::write(host.path("file"), "").unwrap();
  let locked = host.path("locked");
  fs::create_dir(&locked).unwrap();
  let stale = host.path("stale");
  fs::create_dir(&stale).unwrap();
  fs::write(stale.join("role"), "").unwrap();
  chmod(&locked, 0o555);
  chmod(&stale, 0o555);
  for roles in [host.path("file/roles"), locked.clone(), stale.clone()] {
    let source = Some(host.path("src"));
    let mut out = io::sink();
    let error = link_role(&roles, "role", source, std::env::current_dir, &mut out).await;
    assert!(matches!(error, Err(Error::Io { .. })), "{}", roles.display());
  }
  chmod(&locked, 0o755);
  chmod(&stale, 0o755);
  assert!(stale.join("role").exists());
}

/// A fake `molecule` that prints its arguments and both Ansible variables.
fn fake_molecule(dir: &Path, code: i32) -> PathBuf {
  let body = format!(
    "printf 'args: %s\\n' \"$*\"\nprintf 'log=%s\\n' \"$ANSIBLE_LOG_PATH\"\n\
    printf 'roles=%s\\n' \"${{ANSIBLE_ROLES_PATH-}}\"\nexit {code}"
  );
  script(dir, &format!("molecule-{code}"), &body)
}

/// A fake `molecule` that fails on its call number `fail`.
fn failing_molecule(dir: &Path, fail: u32) -> PathBuf {
  let count = dir.join(format!("count-{fail}"));
  let body = format!(
    "n=$(( $(cat '{count}' 2>/dev/null || echo 0) + 1 ))\necho \"$n\" > '{count}'\n\
    [ \"$n\" -ne {fail} ]",
    count = count.display()
  );
  script(dir, &format!("failing-{fail}"), &body)
}

// Go: TestMoleculeCreate: success, RolesPath is passed, nil writers, default stdout and
// stderr are used when nil, and Test_runMolecule: rolesPath prepends existing.
#[tokio::test]
async fn create_runs_molecule_create_with_the_log_and_the_roles_path() {
  let dir = TempDir::new().unwrap();
  let program = fake_molecule(dir.path(), 0);
  let head = "\n\n\nmolecule [create] action\nargs: molecule -v create -s default\n\
              log=/x/m-0create\n";
  for (roles, existing, expected) in [
    ("", "", None),
    ("/bar", "", Some("roles=/bar\n")),
    ("/bar", "/foo", Some("roles=/bar:/foo\n")),
  ] {
    let out = SharedBuf::default();
    let create = Create {
      env: vars(&[("ANSIBLE_ROLES_PATH", existing)]),
      ..Create::new(&program, "default", "/x/m").roles_path(roles)
    };
    let create = create.stdout(Output::writer(out.clone())).stderr(Output::Null);
    create.run(&CancellationToken::new()).await.unwrap();
    // Without a roles path the child keeps the variable of the test process.
    let inherited = std::env::var("ANSIBLE_ROLES_PATH").unwrap_or_default();
    let roles = expected.map_or_else(|| format!("roles={inherited}\n"), str::to_owned);
    assert_eq!(out.text(), format!("{head}{roles}"));
  }
  Create::new(&program, "default", "/x/m").run(&CancellationToken::new()).await.unwrap();
}

// Go: TestMoleculeCreate: missing binary errors and command failure propagates, and
// Test_runMolecule: non-zero exit propagates.
#[tokio::test]
async fn create_reports_bad_settings_and_failures() {
  let dir = TempDir::new().unwrap();
  let program = fake_molecule(dir.path(), 3);
  for (binary, scenario, log) in
    [("", "default", "/x/m"), ("m", "", "/x/m"), ("m", "default", "")]
  {
    let error = Create::new(binary, scenario, log).run(&CancellationToken::new()).await;
    assert!(matches!(error, Err(Error::Invalid(_))), "{binary:?} {scenario:?} {log:?}");
  }
  let create = Create::new(&program, "default", "/x/m").stdout(Output::Null);
  let error = create.run(&CancellationToken::new()).await.unwrap_err();
  assert!(matches!(error, Error::Exec(exec::Error::Exit { code: 3, .. })), "{error}");
}

// Go: TestRunGroup: empty tag, tag with dash suffix and RolesPath propagates to every
// step.
#[tokio::test]
async fn run_group_runs_five_steps_and_counts_them() {
  let dir = TempDir::new().unwrap();
  let program = fake_molecule(dir.path(), 0);
  for (tag, label, suffix, check, action) in [
    ("", "empty", "", " -- --check", ""),
    (
      "service-gaiad,service-start",
      "service-gaiad,service-start",
      "-start",
      " -- -t service-gaiad,service-start --check",
      " -- -t service-gaiad,service-start",
    ),
  ] {
    let out = SharedBuf::default();
    let mut counter = 1;
    let group = RunGroup::new(&program, "default", "/x/m", &mut counter);
    let group = RunGroup { env: vars(&[]), ..group }.tag(tag);
    let group =
      group.roles_path("/r").stdout(Output::writer(out.clone())).stderr(Output::Null);
    group.run(&CancellationToken::new()).await.unwrap();
    assert_eq!(counter, 6);
    let expected = [
      ("converge", "check", format!("[converge] {label} check")),
      ("converge", "action", format!("[converge] action {label}")),
      ("idempotence", "action", format!("[idempotence] action {label}")),
      ("converge", "check", format!("[converge] check {label}")),
      ("idempotence", "check", format!("[idempotence] check {label}")),
    ]
    .into_iter()
    .enumerate()
    .map(|(step, (stage, mode, title))| {
      let extra = if mode == "check" { check } else { action };
      format!(
        "\n\n\nmolecule {title}\nargs: molecule -v {stage} -s default{extra}\n\
        log=/x/m-{:02}{stage}{suffix}-{mode}\nroles=/r\n",
        step + 1
      )
    })
    .collect::<Vec<_>>()
    .concat();
    assert_eq!(out.text(), expected);
  }
}

// Go: TestRunGroup/failure at each step stops the sequence.
#[tokio::test]
async fn run_group_stops_at_the_failed_step() {
  let dir = TempDir::new().unwrap();
  for fail in 1..=5 {
    let program = failing_molecule(dir.path(), fail);
    let mut counter = 1;
    let group =
      RunGroup::new(&program, "default", "/x/m", &mut counter).stdout(Output::Null);
    let error = group.run(&CancellationToken::new()).await.unwrap_err();
    assert!(matches!(error, Error::Exec(_)), "{error}");
    assert_eq!(counter, fail);
  }
}

// Go: TestRunGroup: missing binary and missing counter errors; the counter is an
// argument of `new`, so only the binary case remains.
#[tokio::test]
async fn run_group_rejects_bad_settings_before_running() {
  let dir = TempDir::new().unwrap();
  let program = failing_molecule(dir.path(), 1);
  for (binary, scenario, log, tag) in [
    (PathBuf::new(), "default", "/x/m", ""),
    (program.clone(), "", "/x/m", ""),
    (program.clone(), "default", "", ""),
    (program.clone(), "default", "/x/m", "a/b"),
    (program.clone(), "default", "/x/m", "a\0b"),
  ] {
    let mut counter = 1;
    let group = RunGroup::new(binary, scenario, log, &mut counter).tag(tag);
    let error = group.run(&CancellationToken::new()).await;
    assert!(matches!(error, Err(Error::Invalid(_))), "{scenario:?} {log:?} {tag:?}");
    assert_eq!(counter, 1);
  }
  assert!(!dir.path().join("count-1").exists());
}

// Go: Test_tagPrefix.
#[test]
fn tag_suffix_takes_the_part_after_the_last_dash() {
  for (tag, expected) in [
    ("", ""),
    ("check", "-check"),
    ("service-gaiad,service-start", "-start"),
    ("service-", ""),
  ] {
    assert_eq!(tag_suffix(tag), expected, "{tag:?}");
  }
}

// Go: Test_checkModeArgs and Test_actionModeArgs.
#[test]
fn mode_args_add_the_tag() {
  let check: [(&str, &[&str]); 2] =
    [("", &["--check"]), ("service-gaiad", &["-t", "service-gaiad", "--check"])];
  for (tag, expected) in check {
    assert_eq!(check_args(tag), expected, "{tag:?}");
  }
  let action: [(&str, &[&str]); 2] =
    [("", &[]), ("service-gaiad", &["-t", "service-gaiad"])];
  for (tag, expected) in action {
    assert_eq!(action_args(tag), expected, "{tag:?}");
  }
}

// Go: Test_moleculeArgs.
#[test]
fn molecule_args_add_the_separator_only_before_extra_args() {
  let cases: [(&str, &[&str], &[&str]); 2] = [
    ("create", &[], &["molecule", "-v", "create", "-s", "default"]),
    (
      "converge",
      &["--check"],
      &["molecule", "-v", "converge", "-s", "default", "--", "--check"],
    ),
  ];
  for (stage, extra, expected) in cases {
    let extra = extra.iter().copied().map(str::to_owned).collect();
    assert_eq!(molecule_args("default", stage, extra), expected, "{stage}");
  }
}

/// A fake `git` that prints its arguments and creates its last one.
fn fake_git(dir: &Path, code: i32) -> PathBuf {
  let body = format!("printf 'git: %s\\n' \"$*\"\nmkdir -p \"${{@: -1}}\"\nexit {code}");
  script(dir, &format!("git-{code}"), &body)
}

// Go: TestCloneRoleRefs: env var unset skips clone, env var set clones into roles path,
// and removes stale role before cloning.
#[tokio::test]
async fn clone_role_refs_clones_set_refs_and_skips_missing_ones() {
  let dir = TempDir::new().unwrap();
  let roles = dir.path().join("roles");
  fs::create_dir_all(roles.join("role")).unwrap();
  fs::write(roles.join("role/stale"), "").unwrap();
  let out = SharedBuf::default();
  let url = "https://github.com/raven428/ansible-mega-var.git";
  let clone = CloneRoleRefs {
    env: vars(&[("SET_REF", "v1.2.3"), ("EMPTY_REF", "")]),
    ..CloneRoleRefs::new(&roles)
  };
  let clone = clone
    .role_ref(RoleRef::new("MISSING_REF", url, "missing"))
    .role_ref(RoleRef::new("EMPTY_REF", url, "empty"))
    .role_ref(RoleRef::new("SET_REF", url, "role"))
    .git(fake_git(dir.path(), 0))
    .stdout(Output::writer(out.clone()))
    .stderr(Output::Null);
  clone.run(&CancellationToken::new()).await.unwrap();
  let target = roles.join("role");
  let expected = format!(
    "MISSING_REF input missed\nEMPTY_REF input missed\nSET_REF=v1.2.3\n\
    git: clone --branch v1.2.3 -- {url} {}\n",
    target.display()
  );
  assert_eq!(out.text(), expected);
  assert!(target.is_dir());
  assert!(!target.join("stale").exists());
  assert!(!roles.join("missing").exists());
  let role = RoleRef::new("A", url, "a");
  assert_eq!(format!("{:?}", role.clone()), format!("{role:?}"));
}

// Go: TestCloneRoleRefs/default git binary is used when empty. The empty program replaces
// the fake one set before it; the local source is missing, so `git` fails without the
// network, or does not start without git.
#[tokio::test]
async fn clone_role_refs_runs_git_when_the_program_is_empty() {
  let dir = TempDir::new().unwrap();
  let source = dir.path().join("missing.git");
  let clone =
    CloneRoleRefs { env: vars(&[("REF", "v1")]), ..CloneRoleRefs::new(dir.path()) }
      .role_ref(RoleRef::new("REF", source.to_str().unwrap(), "role"))
      .git(fake_git(dir.path(), 0))
      .git("")
      .stdout(Output::Null)
      .stderr(Output::Null);
  let error = clone.run(&CancellationToken::new()).await.unwrap_err();
  assert!(error.to_string().starts_with("run git: "), "{error}");
}

#[tokio::test]
async fn clone_role_refs_reads_the_process_environment_by_default() {
  let out = SharedBuf::default();
  let role =
    RoleRef::new("RLC_MOLECULE_TEST_UNSET_REF", "https://example.com/r.git", "r");
  let clone = CloneRoleRefs::new("/nonexistent/roles").role_ref(role);
  clone.stdout(Output::writer(out.clone())).run(&CancellationToken::new()).await.unwrap();
  assert_eq!(out.text(), "RLC_MOLECULE_TEST_UNSET_REF input missed\n");
}

// Go: TestCloneRoleRefs: missing RolesPath errors, clone failure propagates and remove
// stale role failure propagates.
#[tokio::test]
async fn clone_role_refs_reports_bad_settings_and_failures() {
  let dir = TempDir::new().unwrap();
  let url = "https://github.com/raven428/ansible-mega-var.git";
  let set = || vars(&[("REF", "v1")]);
  let error = CloneRoleRefs::new("").run(&CancellationToken::new()).await;
  assert!(matches!(error, Err(Error::Invalid(_))));
  let out = SharedBuf::default();
  let clone = CloneRoleRefs { env: set(), ..CloneRoleRefs::new(dir.path()) }
    .role_ref(RoleRef::new("REF", url, "role"))
    .role_ref(RoleRef::new("REF", url, ".."))
    .stdout(Output::writer(out.clone()));
  let error = clone.run(&CancellationToken::new()).await;
  assert!(matches!(error, Err(Error::Invalid(_))));
  assert_eq!(out.text(), "");
  let role = dir.path().join("role");
  fs::create_dir_all(&role).unwrap();
  for bad in [RoleRef::new("", url, "role"), RoleRef::new("REF", "", "role")] {
    let clone = CloneRoleRefs { env: set(), ..CloneRoleRefs::new(dir.path()) }
      .role_ref(bad)
      .stdout(Output::Null);
    let error = clone.run(&CancellationToken::new()).await;
    assert!(matches!(error, Err(Error::Invalid(_))), "{error:?}");
    assert!(role.is_dir());
  }
  let canceled = CancellationToken::new();
  canceled.cancel();
  let clone = CloneRoleRefs { env: set(), ..CloneRoleRefs::new(dir.path()) }
    .role_ref(RoleRef::new("REF", url, "role"))
    .stdout(Output::Null);
  assert!(matches!(clone.run(&canceled).await, Err(Error::Canceled { last: None })));
  assert!(role.is_dir());
  let clone = CloneRoleRefs { env: set(), ..CloneRoleRefs::new(dir.path()) }
    .role_ref(RoleRef::new("REF", url, "role"))
    .git(fake_git(dir.path(), 1))
    .stdout(Output::Null)
    .stderr(Output::Null);
  let error = clone.run(&CancellationToken::new()).await.unwrap_err();
  assert!(matches!(error, Error::Git(git::Error::Exec(_))), "{error}");
  let locked = dir.path().join("locked");
  fs::create_dir_all(locked.join("role")).unwrap();
  fs::write(locked.join("role/file"), "").unwrap();
  chmod(&locked.join("role"), 0o555);
  let clone = CloneRoleRefs { env: set(), ..CloneRoleRefs::new(&locked) }
    .role_ref(RoleRef::new("REF", url, "role"))
    .git(fake_git(dir.path(), 0))
    .stdout(Output::Null);
  let error = clone.run(&CancellationToken::new()).await.unwrap_err();
  assert!(matches!(error, Error::Io { .. }), "{error}");
  chmod(&locked.join("role"), 0o755);
}

#[test]
fn errors_lift_cancellation_and_wrap_the_rest() {
  let lifted = [
    Error::from(packages::Error::Canceled),
    Error::from(download::Error::Canceled { last: None }),
    Error::from(exec::Error::Canceled),
    Error::from(git::Error::Canceled),
  ];
  for error in lifted {
    assert!(matches!(error, Error::Canceled { last: None }), "{error:?}");
    assert!(error.source().is_none());
  }
  let last = Some(Box::new(download::Error::InvalidDigest));
  let error = Error::from(download::Error::Canceled { last });
  let Error::Canceled { last: Some(last) } = &error else { panic!("{error}") };
  assert!(matches!(**last, Error::Download(download::Error::InvalidDigest)), "{last}");
  assert_eq!(error.source().expect("the source").to_string(), last.to_string());
  let program = PathBuf::from("molecule");
  assert!(matches!(
    Error::from(packages::Error::Invalid("x".to_owned())),
    Error::Packages(_)
  ));
  assert!(matches!(Error::from(download::Error::InvalidDigest), Error::Download(_)));
  let exit = exec::Error::Exit { program, code: 1 };
  assert!(matches!(Error::from(exit), Error::Exec(_)));
  let error = Error::from(git::Error::Invalid("x".to_owned()));
  assert!(matches!(error, Error::Git(_)));
  assert_ne!(error.to_string(), "");
}

#[test]
fn run_futures_are_send() {
  fn assert_send<T: Send>(_: &T) {}
  let token = CancellationToken::new();
  assert_send(&Prepare::new("role").run(&token));
  assert_send(&Create::new("molecule", "default", "/x/m").run(&token));
  let mut counter = 1;
  assert_send(&RunGroup::new("molecule", "default", "/x/m", &mut counter).run(&token));
  assert_send(&CloneRoleRefs::new("/r").run(&token));
}
