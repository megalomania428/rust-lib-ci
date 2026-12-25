# Rust library for CI/CD workflows

<!-- cspell:ignore dpkg ghted reqwest tokio LZMA AppImage uuid ansible doctests -->
<!-- markdownlint-disable MD013 -->

[![repo test](https://github.com/megalomania428/rust-lib-ci/actions/workflows/repo-test.yaml/badge.svg)](https://github.com/megalomania428/rust-lib-ci/actions/workflows/repo-test.yaml)

Rust port of go-lib-ci: async CI helpers for Linux – commands, retries, HTTP downloads, archives, Git, patches, apt packages, GitHub releases, Telegram, Vault and molecule. The examples below compile as doctests of the crate.

## Installation

The package is `rust-lib-ci`, the library is `ci`, so code refers to it as `ci::…`. Take a tag from Git; the examples also use `tokio` and `tokio-util` directly:

```toml
[dependencies]
rust-lib-ci = { git = "https://github.com/megalomania428/rust-lib-ci", tag = "v1.0.0" }
tokio = { version = "1", features = ["fs", "io-util"] }
tokio-util = "0.7"
```

## Environment helpers

`ci::env::string`, `int` and `duration` read an environment variable and fall back to a default when it is unset or empty. `duration` accepts the grammar of Go `time.ParseDuration`. A failure names the variable and the reason; a value that is not UTF-8 is `Error::NotUnicode`.

```rust,no_run
fn settings() -> ci::env::Result<()> {
  let workers = ci::env::int("CI_WORKERS", 4)?;
  let timeout = ci::env::duration("CI_TIMEOUT", std::time::Duration::from_secs(30))?;
  let name = ci::env::string("CI_NAME", "default")?;
  println!("{name}: {workers} workers, {timeout:?}");
  Ok(())
}
```

## Download a URL

`ci::fetch::Download` downloads one HTTP or HTTPS URL into a file with retries and backoff, a watchdog of slow transfers, resumption of `.<file name>.part` through `Range`, a SHA-256 check, the mode of the final file, an atomic replacement and a progress bar.

Chained methods set request headers, the connect timeout, the watchdog limits, the progress bar and the log stream. Every failure of an attempt is retried within the budget of the backoff, HTTP 4xx included. The exceptions are cancellation, invalid settings, checked before any request, and a checksum mismatch of a file downloaded from its start, which no retry fixes; `Download::run` documents the details.

```rust,no_run
use ci::fetch::Download;
use ci::retry::Backoff;
use tokio_util::sync::CancellationToken;

async fn download_tool(token: &CancellationToken) -> ci::fetch::Result<()> {
  Download::new("https://example.com/tool.tar.xz", "/opt/tool.tar.xz")
    .sha256("2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824")
    .mode(0o644)
    .backoff(Backoff::new())
    .run(token)
    .await
}
```

## Download a GitHub release asset

`ghted::Client::download` selects an asset by its exact name from the latest release or a tag and returns its absolute path. A regular local file that matches the digest of the asset is kept without a download.

```rust,no_run
use ci::ghted::Client;
use ci::ghted::download::Download;
use tokio_util::sync::CancellationToken;

async fn fetch_tool(token: &CancellationToken) -> Result<(), Box<dyn std::error::Error>> {
  let client = Client::new("owner/repo").token(std::env::var("GITHUB_TOKEN")?);
  let job = Download::new("tool.AppImage").tag("v1.2.3").dest_dir("bin");
  let path = client.download(token, job.fallback_to_existing(true)).await?;
  println!("{}", path.display());
  Ok(())
}
```

`fallback_to_existing(true)` returns an existing regular file when the final lookup or transfer fails, a downloaded checksum mismatch included. It never hides cancellation, invalid settings, a failed preparation of the directory or rejected metadata.

Failures are `ghted::download::Error`. `Canceled { last }` may carry the failure of an earlier attempt of the lookup or the transfer and always does after a cancellation during a pause between attempts. `Timeout { what, limit }` and `Stalled { limit, window }` have the same fields whichever step failed, and a lookup body that sent no byte for `d` is `Stalled { limit: 1, window: d }`. `Invalid` holds the whole message of the lower error, such as `invalid download settings: …` or `invalid GitHub client setting: …`, not its fields. `Release` and `Fetch` keep the other failures of the lookup and the transfer.

The first asset URL must have the origin of the configured API; a redirect to another origin drops the credentials. `skip_verify(true)` ignores the digest, so a matching local file is not reused without a download; `fallback_to_existing(true)` still returns an existing file after the final failure. Retries of the asset itself ignore `Retry-After`.

## Molecule test setup

`ci::molecule::Prepare` prepares a host for `molecule` tests of an Ansible role. It downloads the Ansible `AppImage` from `raven428/container-images` into `<home>/bin` with the token of `ANSIBLE_GITHUB_TOKEN` or `GITHUB_TOKEN`, or anonymously, picks `ANSIBLE_ROLES_PATH` and the log prefix and links the role into the roles path.

A regular file already in `<home>/bin` is kept when it matches the digest of the release and is used when the release lookup or the transfer fails. With `.isolated(prefix)` the paths live in a fresh `<base>/<prefix>-tests-<uuid>` directory with mode `0700`, which the caller removes.

A cancellation during a pause between attempts of the `AppImage` download gives `Error::Canceled { last }` with the failure of the last attempt as `Error::Download`; cancellations of commands, Git and packages have no `last`.

`Create` and `RunGroup` run `molecule create` and the converge and idempotence steps with `ANSIBLE_LOG_PATH`; `CloneRoleRefs` replaces roles with Git refs named by environment variables.

```rust,no_run
use ci::molecule::{Create, Prepare, RunGroup};
use tokio_util::sync::CancellationToken;

async fn test_role(token: &CancellationToken) -> ci::molecule::Result<()> {
  let ready = Prepare::new("my_role").isolated("my-role").run(token).await?;
  let create = Create::new(&ready.app_image_bin, "default", &ready.log_base)
    .roles_path(&ready.roles_path)
    .run(token)
    .await;
  let mut counter = 0;
  let result = match create {
    Ok(()) => {
      RunGroup::new(&ready.app_image_bin, "default", &ready.log_base, &mut counter)
        .roles_path(&ready.roles_path)
        .run(token)
        .await
    }
    Err(error) => Err(error),
  };
  if let Some(dir) = &ready.isolated_dir {
    let _ = tokio::fs::remove_dir_all(dir).await;
  }
  result
}
```

## Ensure apt packages

`ci::packages::Ensure` checks the dpkg status database for a list of Debian packages and installs the missing ones with `sudo apt-get`. Concurrent callers wait on a file lock, `CI_APT_LOCK_PATH` or `/var/lock/go-lib-ci-apt.lock` by default, and the status is read again under it.

```rust,no_run
use tokio_util::sync::CancellationToken;

async fn tools(token: &CancellationToken) -> ci::packages::Result<()> {
  ci::packages::Ensure::new(["curl", "jq"]).run(token).await
}
```

## Read a Vault KV v2 secret

`ci::vault::Client` reads one string value of a KV v2 secret with `Authorization: Bearer`; `SecretRef::parse` splits `<mount>/<path>/<key>`. Network failures, 408, 429 and 5xx are retried with the backoff of the client and `Retry-After`. Each attempt is limited by `.timeout`, 30 s by default.

```rust,no_run
use ci::vault::{Client, SecretRef};
use tokio_util::sync::CancellationToken;

async fn password(token: &CancellationToken) -> ci::vault::Result<String> {
  let secret = SecretRef::parse("secret/app/db/password")?;
  let client = Client::new("https://vault.example.com", "s3cr3t-token");
  client.read(token, &secret).await
}
```

## Upload progress

`ci::progress` draws a curl-like progress bar for uploads and downloads; `Progress::start` needs an active Tokio runtime and panics without one unless the bar draws nothing. In CI logs every frame is a separate line of up to 79 columns; `reverse(true)` fills the bar right to left, as bytes leave for the network.

```rust,no_run
use ci::progress::Progress;
use std::io;
use tokio::io::AsyncWrite;
use tokio_util::sync::CancellationToken;

async fn upload<W>(token: &CancellationToken, path: &str, mut dst: W) -> io::Result<()>
where
  W: AsyncWrite + Unpin,
{
  let file = tokio::fs::File::open(path).await?;
  let size = file.metadata().await?.len();
  let bar = Progress::new().name(path).total(size).reverse(true).start(token);
  let mut body = bar.wrap_reader(file);
  let result = tokio::io::copy(&mut body, &mut dst).await;
  bar.finish(result.as_ref().err().map(|e| e as &dyn std::error::Error));
  result.map(drop)
}
```

While the size is unknown, leave `total` unset, zero means unknown, and call `Bar::set_total` once the size is known. Until the first bytes arrive, a wave runs across the line.

On a terminal the bars of the process share one block on stderr and redraw in place. `ci::progress::println` prints above the block; other writes to stderr, a child process inheriting it included, can break the picture.

An `Output::Writer` renders in CI mode unless `ci_mode(false)` gives it its own terminal block; separate writers on one screen do not coordinate. A short transfer may finish before the first speed sample and show zero speed.

```rust,no_run
use ci::progress::{self, Progress};
use tokio_util::sync::CancellationToken;

async fn report(token: &CancellationToken) {
  let bar = Progress::new().name("package.deb").total(1_000).start(token);
  bar.add_bytes(250);
  progress::println("Downloaded a quarter");
  bar.finish(None);
}
```

### Progress line elements

`Progress::elements` selects any subset of `Element::Bytes`, `Elapsed`, `Speed`, `Bar`, `Percent` and `Eta`. Elements are drawn in the order of the variants whatever the order of the set, an empty set draws nothing, and without the call the full line is drawn.

Other options are `name`, `total`, `stderr`, `ci_mode`, `no_progress`, `reverse` and `refresh_rate`.

```text
109M/112M 0:00:01 [78.7M/s] [===============================>]  97% ETA 0:00:00
```

While the size is unknown, a line with the bytes, the elapsed time and the speed followed by a wave comes once per second. With a known size, a line comes when the bar grows by a cell, or when the percentage changes if there is no bar, and at least once per second.

In CI, `Bar::finish` prints a final line only after a line of the same kind and only if the bytes or the known size differ from it. A 100% line is not repeated while the size stays; every `Bar::set_total` with a different size starts the lines over.

### Canceled context

Canceling the `CancellationToken` stops the frames without a panic; every method of the bar stays safe to call, and `wrap_reader` and `wrap_writer` keep passing the data through. Dropping the bar stops the frames without the final line.

`finish` is synchronous and may be called again. It does not wait for the task of the frames but writes the final line itself, so the writer given to `stderr` must not block; write errors are ignored.

## Conventions

Every operation is a builder written by hand and named by a noun in its module: required parameters go to `new`, optional ones are chained, and calling a setter again overwrites the value, except for methods that add an item, such as `CloneRoleRefs::role_ref` and `exec::Command::env`. A forgotten required parameter does not compile; a wrong value is an error at run time.

The async method that starts the work takes a `CancellationToken` first: `run` performs an action, `output` also captures the output, `send` sends a message. Clients name their methods after the operation, for example `ghted::Client::ensure_release(&token, EnsureRelease::new(tag))`.

Each module has its own `Error` and `Result`, except `progress`, whose bars ignore write errors; `Canceled`, `Timeout` and `Stalled` mean the same everywhere. A module that retries failed attempts, itself or through a module it calls, has `Canceled { last }`: `last`, when present, is the failure of an earlier attempt, never `Canceled`, and a cancellation during a pause between attempts always has it. A module without such retries has no `last`. Variants hold typed values, so callers `match` them without `downcast`. A result of several values is a struct with public fields and `#[non_exhaustive]`.

Output streams are `ci::Output`: `Inherit` by default, `Null` or `Writer`. `Inherit` hands the descriptor of the process to a child; `ci::SharedOutput` gives one output to several runs in a row and keeps the order of their lines.

### Commands and Git

`ci::exec::Command` runs a program with `.args`, `.current_dir`, `.env`, `.envs`, `.stdin`, `.stdout` and `.stderr`. `run` waits for it and `output` returns its stdout as a string. Errors name the program and its exit code or signal, never the arguments. Canceling the token kills the program with `SIGKILL`; its children keep running.

`ci::git` runs Git through `exec::Command`, a builder per operation. `Clone` pins a tag or branch with optional depth, bare mode and a partial-clone filter; `ChangedFiles` lists changed paths with rename detection off, so a move lists both paths, and supports merge-base comparison.

`PreviousTag` finds the nearest matching tag reachable from a revision other than the revision itself and returns an empty string when there is none. `Diff`, `Log` and `Show` return text and accept path restrictions.

```rust,no_run
use ci::git::{ChangedFiles, PreviousTag};
use tokio_util::sync::CancellationToken;

async fn changes(token: &CancellationToken) -> ci::git::Result<()> {
  let files = ChangedFiles::new("origin/master").merge_base(true).output(token).await?;
  let tag = PreviousTag::new("refs/tags/v2.0.0", "v*").output(token).await?;
  println!("{} files changed since {tag}", files.len());
  Ok(())
}
```

### Patches and archives

`ci::patch::Patches` applies regular `.diff` and `.patch` files of the given directories with `patch --batch --forward`, in the order of the directories and the byte order of names, and returns the applied paths. A missing directory or a patch that does not apply is an error that carries the patches applied before it; an empty directory is allowed.

`archive::TarXz` runs `tar` with `xz -T0 -9e`, `archive::SevenZip` runs `7z` with LZMA2 at the highest level. Both store the source under its base name and replace the previous archive only on success; an output inside the source is rejected. The programs must already be installed.

```rust,no_run
use ci::archive::TarXz;
use ci::patch::Patches;
use tokio_util::sync::CancellationToken;

async fn package(token: &CancellationToken) -> Result<(), Box<dyn std::error::Error>> {
  let applied =
    Patches::new("src/tree", ["patches/common", "patches/local"]).strip(1).run(token).await?;
  println!("{} patches applied", applied.len());
  TarXz::new("build/pkg", "dist/pkg.tar.xz").run(token).await?;
  Ok(())
}
```

### GitHub releases

`ci::ghted::Client` is the GitHub client for releases: `Client::new("owner/name")` with `.token`, `.anonymous`, `.api_url`, `.upload_url`, `.backoff`, `.no_progress` and `.stderr`. Without `.anonymous(true)` a missing or blank token fails every operation with `Error::Invalid` before any request.

Requests repeat on network failures, 408 and 5xx; `POST` only when the request never left. 429 and 403 of a rate limit wait for `Retry-After` or `X-RateLimit-Reset` within the budget of the backoff. Lists follow `Link` pages of the same origin only. `check_repository` tells a missing or unreadable repository apart from a missing release.

`ghted::publish` adds `find_release`, `ensure_release`, `list_assets`, `upload_asset`, `delete_asset` and `delete_release`, each with its builder. Finding and listing work with `anonymous(true)`; writing needs a token in any mode.

`ensure_release` updates only explicitly set, differing `name` and `body`, keeps omitted fields and converges concurrent draft creators by deleting the newer duplicate, but only when the list after the creation already shows the other draft; a creator that does not see it yet keeps its own. `upload_asset` with `replace(true)` deletes assets of the same name before every upload; a 422 `already_exists` repeats this, at most three uploads.

Rate limits and connections that never opened reopen the file and send it again; other failures, 408 and 5xx stop, since GitHub may already have the asset. `delete_asset` and `delete_release` treat 404 as done. Cancellation does not undo what is done, and unrelated assets of a draft are never removed.

```rust,no_run
use ci::ghted::Client;
use ci::ghted::publish::{EnsureRelease, UploadAsset};
use tokio_util::sync::CancellationToken;

async fn publish(token: &CancellationToken, gh_token: &str) -> ci::ghted::Result<()> {
  let client = Client::new("owner/repo").token(gh_token);
  let release = client
    .ensure_release(token, EnsureRelease::new("v1.0.0").name("v1.0.0").draft(true))
    .await?;
  client
    .upload_asset(token, UploadAsset::new(release.id, "dist/app.tar.xz").replace(true))
    .await?;
  Ok(())
}
```

### Telegram Rich Messages

`ci::telegram::Client` sends one Rich Markdown post through Bot API `sendRichMessage`, without `getMe`. A `RichPost` holds the chat, the Markdown, optional documents and a silent flag; documents are linked at the end of the post through `tg://document?id=` and uploaded as `attach://` parts, reopened on every attempt.

A connection failure before the request was sent and an unambiguous 429 are retried, and `parameters.retry_after` adds a pause. Other network failures, 5xx, invalid replies and redirects stop: the post may already be delivered. API failures are `Error::Api { code, description }`, and the token is masked in diagnostics.

The caller enforces the limits of Telegram on text, media and files and decides whether to send a fallback text after a permanent rejection.

```rust,no_run
use ci::telegram::{Client, RichPost};
use tokio_util::sync::CancellationToken;

async fn send_post(token: &CancellationToken) -> ci::telegram::Result<()> {
  let client = Client::new("123456:token").server_url("https://api.telegram.org");
  let post = RichPost::new("@channel", "**Build finished**")
    .documents(["target/report.txt"])
    .silent(true);
  client.send(token, &post).await
}
```

### Retries and HTTP

`ci::retry::Retry` repeats any async operation with a backoff and one time budget. The operation returns `Failure::Retry`, `Failure::Stop` or `Failure::Pause` to choose what comes next; a pause asked by the server adds to the backoff and counts toward the budget.

`ci::net::http_client(connect_timeout)` builds a `reqwest::Client` that opens its own connection for every request, so a retry never reuses a stuck one.

```rust,no_run
use ci::exec::{Command, Error};
use ci::retry::{Backoff, Failure, Retry};
use tokio_util::sync::CancellationToken;

async fn pull(token: &CancellationToken) -> ci::retry::Result<(), Error> {
  let retry = Retry::new("git pull").backoff(Backoff::new());
  retry
    .run(token, || async move {
      let pull = Command::new("git").args(["pull", "--ff-only"]);
      pull.run(token).await.map_err(|error| match error {
        Error::Spawn { .. } => Failure::Stop(error),
        error => Failure::Retry(error),
      })
    })
    .await
}
```

## Make release

- clone me and run the next steps in the clone:

  ```bash
  git clone --recursive git@github.com:megalomania428/rust-lib-ci.git rust-lib-ci && cd rust-lib-ci
  ```

- raise the version in one commit: `version` in `Cargo.toml`, the package entry in `Cargo.lock` and the tag in "Installation"; merge it into `master` once the job `tests` passes:

  ```bash
  version=1.0.0 &&
    git switch -c "release-v${version}" &&
    sed -i "/^\[package\]/,/^\[/ s/^version = \".*\"/version = \"${version}\"/" Cargo.toml &&
    sed -i "s/tag = \"v[^\"]*\"/tag = \"v${version}\"/" README.md &&
    scripts/rust.sh cargo update --workspace &&
    git commit -am "release v${version}"
  ```

- tag the merged commit and push the tag; nothing is tagged on a dirty tree, after a failed `checkout` or `pull`, or with an empty version, and a published tag is never moved:

  ```bash
  git checkout master && git pull --ff-only && [ -z "$(git status --porcelain)" ] &&
    tag=v$(awk -F'"' '/^\[/{p = $0 == "[package]"} p && /^version = /{print $2; exit}' \
    Cargo.toml) && git tag -fm "${tag}" "${tag}" && git push origin "refs/tags/${tag}"
  ```
