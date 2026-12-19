#!/usr/bin/env bash
# Runs every check of the CI job "tests" through scripts/rust.sh in order and
# stops at the first failure.
# cspell:ignore RUSTDOCFLAGS
set -uo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 1

step() {
  local name=$1 rc=0
  shift
  printf '== %s\n' "${name}"
  scripts/rust.sh "$@" || rc=$?
  printf 'rc=%d\n' "${rc}"
  if [[ ${rc} -ne 0 ]]; then
    exit "${rc}"
  fi
}

step fmt bash -c 'cargo metadata --locked --format-version 1 >/dev/null &&
  cargo fmt --all --check'
step clippy cargo clippy --locked --all-targets -- -D warnings
step test cargo test --locked
step doc env RUSTDOCFLAGS='-D warnings' cargo doc --no-deps --locked
step llvm-cov cargo llvm-cov --locked --fail-under-regions 100 \
  --fail-under-lines 100 --fail-under-functions 100 --show-missing-lines
