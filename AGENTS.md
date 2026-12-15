# AGENTS.md

<!-- cspell:ignore rustup rustfmt rustdoc RUSTDOCFLAGS thiserror userns tokio ghted rustix -->

Rust port of go-lib-ci: package `rust-lib-ci`, library `ci`, Linux only.

## Running Rust

Rust runs only inside the image `ghcr.io/megalomania428/rust-builder` through
`scripts/rust.sh <command…>`, for example `scripts/rust.sh cargo test --locked`.
Environment variables:

- `RLC_CACHE_DIR` – shared caches, default `~/.cache/rust-lib-ci`: `cargo/`, `rustup/`
  and `cargo-llvm-cov-<version>/`;
- `CARGO_TARGET_DIR` – build directory, default `target/` in the repository;
- `TMPDIR` – temporary directory, default `target/tmp` in the repository;
- `RLC_IMAGE` – image, default `ghcr.io/megalomania428/rust-builder:latest`.

The script pulls the image, so a rebuilt one is picked up at once, mounts the repository
and these directories at the same paths and runs
`podman run --rm --init --network=host --userns=keep-id`. What the image lacks –
toolchain components from `rust-toolchain.toml` and `cargo-llvm-cov` of the version
pinned in the script – goes into the caches under `flock`; failed downloads are retried
three times. Once the image has everything, the script downloads nothing but crates.
Extra variables for the command go through `env`:
`scripts/rust.sh env RUSTDOCFLAGS='-D warnings' cargo doc --no-deps --locked`.

## Checks

`scripts/check.sh` runs every check of the CI job `tests` in order, prints `rc=<code>`
after each step and stops at the first failure:

1. `cargo metadata --locked` (fails on a stale lock), then `cargo fmt --all --check`;
2. `cargo clippy --locked --all-targets -- -D warnings`;
3. `cargo test --locked`;
4. `cargo doc --no-deps --locked` with `RUSTDOCFLAGS='-D warnings'`;
5. `cargo llvm-cov` with the coverage gate below.

Run it before finishing any task. `Cargo.lock` is committed, every command uses
`--locked`.

## Test coverage

CI fails unless regions, lines and functions are covered at exactly 100%
(`--fail-under-regions 100 --fail-under-lines 100 --fail-under-functions 100`); branches
are not counted. Every new branch, early return and error path needs a test case. To
list uncovered lines:

```bash
scripts/rust.sh cargo llvm-cov --locked --show-missing-lines
```

- `#[coverage(off)]` and any other way to silence coverage are forbidden. An unreachable
  error path is removed with a test seam or `.expect` stating the invariant.
- A test seam replaces a dependency in tests, like
  `var releaseProgressBar = NewProgressBar` in Go; prefer a `pub(crate)` parameter.
  Mutable global `static`s are not used for this.
- Timers, backoff, watchdogs and tickers are tested with virtual time
  (`tokio::time::pause`), unless the test checks real I/O.
- Tests do not use the internet: HTTP goes to a local test server built on `hyper`,
  external programs are fake scripts in the test's temporary directory.
- Tests of module `x` live in `src/x/tests.rs`; `cargo llvm-cov` excludes `tests.rs`
  files from the report. `src/x.rs` declares them as `#[cfg(test)] mod tests;`.
  - A module whose helpers other modules need declares
    `#[cfg(test)] pub(crate) mod tests;` and makes those helpers `pub(crate)`; only the
    owner changes them.
  - `src/tests.rs` holds `SharedBuf` and `FailingWriter` for tests of `Output::Writer`.

## Code style

- Indent with two spaces (`tab_spaces = 2`), lines up to 90 characters
  (`max_width = 90`); fill lines up to the limit without extra breaks inside one
  statement.
- Blank lines only where `rustfmt` and the linters require them. Every file ends with a
  newline.
- Comments and documentation are in US English. A comment explains why, not what the
  code does.
- The main Git branch is `master`.
- No changes outside the task, even if formatting there looks wrong.
- Words unknown to cspell in new file names go to `words` in
  `.megalinter/configs/.cspell.json`; words in file content go to a `cspell:ignore`
  comment in that file.

## API conventions

Examples live in the crate documentation (`src/lib.rs`).

- Async on `tokio`. Cancellation is `tokio_util::sync::CancellationToken`; waits end
  through `select!`.
- Builders are written by hand, without builder macros or closure options. A builder is
  a noun type in its module: `exec::Command::new(program)`,
  `archive::TarXz::new(src, dst)`, `fetch::Download::new(url, dest)`, clients
  `ghted::Client`, `telegram::Client`, `vault::Client`. Required parameters go to the
  constructor, optional ones are chained methods; calling a method again overwrites the
  value. A missing required parameter does not compile; a wrong value is a runtime
  error.
- The method that starts the work is `async` and takes `&CancellationToken` as its
  first argument: `cmd.run(&token).await`, `cmd.output(&token).await`,
  `client.send(&token, …).await`. `run` performs an action, `output` also captures the
  output, `send` sends a message.
- Results are structs with public fields and `#[non_exhaustive]`, without getters.
- Errors: every module has `pub enum Error` with `#[non_exhaustive]`, derived with
  `thiserror`, and `pub type Result<T> = std::result::Result<T, Error>`. Variants
  `Canceled` (the token was canceled), `Timeout` (a timeout expired), `Stalled` (the
  watchdog saw no bytes) and wrappers such as `Io` and `Http` with `source()`. There is
  no crate-wide error type.
- Output streams are `ci::Output`: `Inherit` (default), `Null` or
  `Writer(Box<dyn Write + Send>)`, built with `Output::writer(w)`. Builders take them
  with `.stdout(Output)` and `.stderr(Output)` only. `Inherit` hands the descriptor of
  the current process to a child directly, without a pipe; only an `Inherit` stderr is
  checked for a terminal to choose the progress renderer, `Writer` always renders in CI
  mode.
- Linux only: `std::os::unix` and `rustix` are used without `cfg` guards.
- Lints: `clippy::all` and `clippy::pedantic` at `warn`, `missing_docs` at `warn`; CI
  turns warnings into errors.
- New dependencies or crate features, and changes to `Cargo.toml`, `Cargo.lock`,
  `src/lib.rs`, `rust-toolchain.toml`, `scripts/`, linter configs, `.github/` and this
  file are outside module tasks.
