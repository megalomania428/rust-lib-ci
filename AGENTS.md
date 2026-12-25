# AGENTS.md

<!-- cspell:ignore rustup rustfmt rustdoc RUSTDOCFLAGS thiserror userns tokio ghted rustix eventually doctests -->

Rust port of go-lib-ci: package `rust-lib-ci`, library `ci`, edition 2024, Linux only.

## Running Rust

Rust runs only inside the image `ghcr.io/megalomania428/rust-builder` through `scripts/rust.sh <command…>`, for example `scripts/rust.sh cargo test --locked`. Environment variables:

- `RLC_CACHE_DIR` – shared caches, default `~/.cache/rust-lib-ci`: `cargo/`, `rustup/` and `cargo-llvm-cov-<version>/`;
- `CARGO_TARGET_DIR` – build directory, default `target/` in the repository;
- `TMPDIR` – temporary directory, default `target/tmp` in the repository;
- `RLC_IMAGE` – image, default `ghcr.io/megalomania428/rust-builder:latest`.

The script pulls the image, so a rebuilt one is picked up at once, mounts the repository and these directories at the same paths and runs `podman run --rm --init --network=host --userns=keep-id`.

What the image lacks – toolchain components from `rust-toolchain.toml` and `cargo-llvm-cov` of the version pinned in the script – goes into the caches under `flock`; failed downloads are retried three times. Once the image has everything, the script downloads nothing but crates.

Extra variables for the command go through `env`: `scripts/rust.sh env RUSTDOCFLAGS='-D warnings' cargo doc --no-deps --locked`.

The toolchain is the one of the image: a new Rust version in the image changes `rust-toolchain.toml` and `rust-version` in `Cargo.toml` together.

## Checks

`scripts/check.sh` runs every check of the CI job `tests` in order, prints `rc=<code>` after each step and stops at the first failure:

1. `cargo metadata --locked` (fails on a stale lock), then `cargo fmt --all --check`;
2. `cargo clippy --locked --all-targets -- -D warnings`;
3. `cargo test --locked`, doctests of `src/lib.rs` and `README.md` included;
4. `cargo doc --no-deps --locked` with `RUSTDOCFLAGS='-D warnings'`;
5. `cargo llvm-cov` with the coverage gate below.

Run it before finishing any task. `Cargo.lock` is committed, every command uses `--locked`.

- A failed check is not repeated until it passes: every failure of a test is reported with the name of the test and its log, because a test that passes on a retry is a flaky test.
- A change that adds or changes tests with real sockets, child processes or real time runs the library test binary five times in a row through `scripts/rust.sh` on an idle host.
  - A failure of such a test is a defect: its cause is found by the rules of "Tests with real I/O", not by larger limits. Several copies under load only help to reproduce a flaky test faster.

## Test coverage

CI fails unless regions, lines and functions are covered at exactly 100% (`--fail-under-regions 100 --fail-under-lines 100 --fail-under-functions 100`); branches are not counted. Every new branch, early return and error path needs a test case. To list uncovered lines:

```bash
scripts/rust.sh cargo llvm-cov --locked --show-missing-lines
```

- `#[coverage(off)]` and any other way to silence coverage are forbidden. An unreachable error path is removed with a test seam or `.expect` stating the invariant.
- There is no placeholder test for the gate: real tests cover every function.
- A test seam replaces a dependency in tests, like `var releaseProgressBar = NewProgressBar` in Go; prefer a `pub(crate)` parameter. Mutable global `static`s are not used for this.
- Private and `pub(crate)` code without a caller outside tests is removed, and a helper that only tests use is `#[cfg(test)]`: `#[allow(dead_code)]` and `#[expect(dead_code)]` would hide code that went stale.
  - A `pub` item of the crate is public API and is not removed for lacking a caller inside the crate.
- Timers, backoff, watchdogs and tickers are tested with virtual time (`tokio::time::pause`), unless the test checks real I/O; "Tests with real I/O" says when it does.
- JSON is parsed by hand from `serde_json::Value`, without `#[derive(Deserialize)]`: tests do not call the generated visitor functions, which breaks the function gate.
- A generic function is covered by its best instance only, so branches that depend on the type parameter move into non-generic code.
- Tests do not use the internet: HTTP goes to a local test server built on `hyper`, external programs are fake scripts in the test's temporary directory.
- Tests of module `x` live in `src/x/tests.rs`; `cargo llvm-cov` excludes `tests.rs` files from the report. `src/x.rs` declares them as `#[cfg(test)] mod tests;`.
  - A module whose helpers other modules need declares `#[cfg(test)] pub(crate) mod tests;` and makes those helpers `pub(crate)`; only the owner changes them.
  - `src/tests.rs` holds `SharedBuf` and `FailingWriter` for tests of `Output::Writer` and of `SharedOutput` that run no commands; the ones that run commands, such as `shared_stdout_*`, stay in `src/exec/tests.rs`.
  - Ready helpers are reused, not copied: `exec::tests::{script, FailingReader, PATIENCE, eventually, eventually_blocking, hold, Release}`, `net::tests::{Server, Handler, Reply, text, slow, hold_clock, refused_url}`.
  - Also `progress::tests::recording_bar()` and `ghted::tests::{test_client, Sequence, Step, Recorded, raw_server, fast, no_retries, now}`.

### Tests with real I/O

Tests are written as in Go: the outcome is checked by the error, request counters and events, not by clocks, so a slow host does not change the result.

- When the outcome is I/O – a response, a connection error, a close, data, a file – the test runs in real time without `start_paused`; a timeout that must not fire is seconds long.
- When the outcome is a timer with a silent peer, the test uses `start_paused` and holds the clock with `net::tests::hold_clock()` until the event, such as a request received; virtual time stands while it is held.
- The only upper bound of real time is the hang guard `exec::tests::PATIENCE` (30 s) or a multiple of it; `elapsed() <` and windows of real time are not used.
- Lower bounds of real time stay, with pauses of 100–500 ms under them. `Retry-After` pauses and budgets are about a second.
- A limit that needs data to arrive inside a call is at least 2 s; a limit without data is 50–300 ms.
- What the product decided to wait is told by its log line (`==> … failed: …, sleep …`) or by the order of server events and the log, not by clocks.
- An event is awaited with `exec::tests::eventually` or `eventually_blocking` and a channel with `recv_timeout(PATIENCE)`, not with a sleep of fixed length.
- A wait that depends on neighbor runs closing their copies of a descriptor, such as `flock` or a file, takes `PATIENCE * 2`.
- Cancellation "in phase X" is triggered by an event possible only after the client entered phase X: a log line, a server event or back pressure of a socket.
- Test servers close a connection with an explicit `shutdown`, not with `drop`: a `fork` of a neighbor test keeps a copy of the descriptor until `exec`.
- A refused connection uses only `refused_url`: a released port is soon taken by neighbor tests.
- A fake program that must live until an event of the test waits for a file through `exec::tests::hold`, and the test creates it through `Release`.
  - Such a program reports its events, such as a PID or a mark, only with bash builtins, and the reader accepts the file once it ends with `\n`.
- A regression that a test catches is proven by breaking the product in a separate copy with its own `CARGO_TARGET_DIR`.

## Code style

- Indent with two spaces (`tab_spaces = 2`), lines up to 90 characters (`max_width = 90`); fill lines up to the limit without extra breaks inside one statement.
- Blank lines only where `rustfmt` and the linters require them. Every file ends with a newline.
- Comments and documentation are in US English. A comment explains why, not what the code does.
- The main Git branch is `master`.
- No changes outside the task, even if formatting there looks wrong.
- Words unknown to cspell in new file names go to `words` in `.megalinter/.cspell.json`; words in file content go to a `cspell:ignore` comment in that file.

## API conventions

Examples live in the crate documentation (`src/lib.rs`) and in `README.md`; a Rust block of `README.md` is a complete `rust,no_run` item, because it compiles as a doctest without hidden lines.

- Async on `tokio`. Cancellation is `tokio_util::sync::CancellationToken`; waits end through `select!`.
- Builders are written by hand: structs, `new` and the method that starts the work. Builder crates such as `bon` and closure options are not used.
  - A local `macro_rules` may generate identical setters of several builders of one module.
- A builder is a noun type in its module: `exec::Command::new(program)`, `archive::TarXz::new(src, dst)`, `fetch::Download::new(url, dest)`, clients `ghted::Client`, `telegram::Client`, `vault::Client`.
  - Required parameters go to the constructor, optional ones are chained methods; calling a method again overwrites the value. A missing required parameter does not compile; a wrong value is a runtime error.
- The method that starts the work is `async` and takes `&CancellationToken` as its first argument: `cmd.run(&token).await`, `cmd.output(&token).await`, `client.send(&token, …).await`.
  - `run` performs an action, `output` also captures the output, `send` sends a message; a client names other methods after the operation, such as `ghted::Client::ensure_release`.
- The switch of a progress bar is `.no_progress(bool)` everywhere.
- Results of several values are structs with public fields and `#[non_exhaustive]`, without getters.
- Errors: every module except `progress` has `pub enum Error` with `#[non_exhaustive]`, derived with `thiserror`, and `pub type Result<T> = std::result::Result<T, Error>`; `retry::Error<E>` is the only generic one.
  - Variants `Canceled` (the token was canceled), `Timeout` (a timeout expired), `Stalled` (the watchdog saw no bytes) and wrappers such as `Io` and `Http` with `source()`.
  - A module that retries failed attempts, itself or through a module it calls, has `Canceled { last: Option<Box<Error>> }`: `last`, when present, is the failure of an earlier attempt translated into the module's own `Error`, never `Canceled`, and a cancellation during a pause between attempts always has it. A module without such retries has no `last`; waiting for a lock is not a retry.
  - Variants hold typed values, never `Box<dyn Error>`: a composite operation translates lower errors into its own variants, so callers `match` them without `downcast`.
  - There is no crate-wide error type.
- Output streams are `ci::Output`: `Inherit` (default), `Null` or `Writer(Box<dyn Write + Send>)`, built with `Output::writer(w)`. Builders take them with `.stdout(Output)` and `.stderr(Output)` only.
  - `Inherit` hands the descriptor of the current process to a child directly, without a pipe. Only an `Inherit` stderr is checked for a terminal; a `Writer` renders a progress bar in CI mode unless `ci_mode(false)` is set.
  - `ci::SharedOutput` gives one `Output` to several runs in a row and to lines written around them; modules do not build their own shared writers.
- Linux only: `std::os::unix` and `rustix` are used without `cfg` guards. Locks are `std::fs::File::lock`, a terminal is detected with `std::io::IsTerminal`, and Go durations are parsed by `env::duration`.
- Lints: `clippy::all` and `clippy::pedantic` at `warn`, `missing_docs` at `warn`; CI turns warnings into errors.
- New dependencies or crate features, and changes to `Cargo.toml`, `Cargo.lock`, `src/lib.rs`, `src/tests.rs`, `rust-toolchain.toml`, `scripts/`, linter configs, `.github/` and this file are outside module tasks.

### Shared building blocks

- Retries go only through `retry::Retry`: the operation returns `Result<T, retry::Failure<E>>` – `Retry`, `Stop` or `Pause` – and `?` retries.
  - A pause asked by the server adds to the backoff and counts toward the budget; with an already canceled token the operation is not called.
- HTTP goes only through `net`: `net::http_client` for callers, inside the crate `net::api_client_with` with `net::send`, `net::Request` and `net::Body`.
  - There is no connection pool; modules build no clients of their own and follow no redirects themselves.
  - `net::send` follows redirects and drops `Authorization`, `Proxy-Authorization` and `Cookie` when the origin changes; a `POST` is retried only when `net::request_unsent` says it never left.
  - The response header timeout, the body watchdog `net::StallBody` and `tcp_user_timeout` live in `net`. A streamed request body is `net::Body::Stream` with its length when known.
  - `net::retry_after` parses `Retry-After`, `net::seconds` parses seconds of headers, and `net::error_message` reads the start of an error body.
- Programs run only through `exec::Command`: `.args(iter)` replaces the list, `run` and `output` consume the builder. Cancellation kills only the program with `SIGKILL` and does not wait for the end of its pipes.
- A progress bar is `progress::Progress::new()…start(&token)`, which gives a `progress::Bar`; its size is `u64`, and `0` means unknown.
- GitHub operations go through `ghted::Client::session()` and `Session`: `send(Call)` is the non-generic request with retries.
  - `Session` also has `fetch::<T>`, `pages::<T>`, `release(Tag)`, `repo_url`, `upload_repo_url` and `headers(accept)`.
  - The body of every attempt is `Payload::Stream` with a factory that returns `Attempt` with a `FinishFn` callback.
  - `FinishFn` is called exactly once: `None` on success, the failure of the attempt, or `Canceled` when the attempt is dropped.
  - `ghted::Error` lifts `Timeout` and `Stalled` from `net::Error`; `Io` is a failure of a file being uploaded.
