#!/usr/bin/env bash
# Runs a command in the rust-builder image with the shared Rust caches mounted.
# Usage: scripts/rust.sh <command…>; AGENTS.md describes the variables.
# cspell:ignore rustup userns mktemp taiki
set -ueo pipefail

llvm_cov_version=0.9.4
llvm_cov_url=https://github.com/taiki-e/cargo-llvm-cov/releases/download
llvm_cov_url+=/v${llvm_cov_version}/cargo-llvm-cov-x86_64-unknown-linux-gnu.tar.gz
llvm_cov_sha256=d01fe75620737e7319bedcee93cd3a44d312ed0c0702cff6d4ea3e1a1f98b482

# Runs the command up to four times: other roles share the caches and the network.
retry() {
  local attempt
  for attempt in 1 2 3 4; do
    if "$@"; then
      return 0
    fi
    echo "rust.sh: attempt ${attempt} of 4 failed: $*" >&2
    if [[ ${attempt} -lt 4 ]]; then
      sleep 5
    fi
  done
  return 1
}

# rustup appends the Linux triple (rustfmt-x86_64-unknown-linux-gnu) to target-specific
# names. The triple is cut and the name must match whole, so rust never matches rust-std.
# llvm-tools-preview matches llvm-tools too.
image_complete() {
  local channel components installed component list
  channel=$(sed -n 's/^channel = "\(.*\)"$/\1/p' rust-toolchain.toml)
  components=$(sed -n 's/^components = \[\(.*\)\]$/\1/p' rust-toolchain.toml)
  installed=$(cd / && rustup component list --installed --toolchain "${channel}" |
    sed -E 's/-[^-]+-unknown-linux-[^-]+$//') || return 1
  IFS=', ' read -ra list <<<"${components//\"/}"
  for component in "${list[@]}"; do
    grep -Fxq -e "${component}" -e "${component%-preview}" <<<"${installed}" ||
      return 1
  done
}

# Copies image toolchains missing in the cache. A copy gets its final name only
# by mv, so an interrupted copy never looks complete.
seed_toolchains() {
  local src name dst part
  rm -rf "${RLC_CACHE_DIR}"/seed.*
  for src in /usr/local/rustup/toolchains/*/; do
    name=$(basename "${src}")
    dst=${RUSTUP_HOME}/toolchains/${name}
    if [[ -e ${dst} ]]; then
      continue
    fi
    part=$(mktemp -d "${RLC_CACHE_DIR}/seed.XXXXXX")
    cp -a "${src}." "${part}/"
    mv -T "${part}" "${dst}"
  done
}

# Succeeds when the image has cargo-llvm-cov of exactly the pinned version.
image_llvm_cov() {
  local version
  version=$(cargo-llvm-cov llvm-cov --version 2>/dev/null) || return 1
  [[ ${version} == "cargo-llvm-cov ${llvm_cov_version}" ]]
}

# Installs the pinned cargo-llvm-cov release into its own versioned cache directory,
# so a version bump never reuses an older binary.
fetch_llvm_cov() {
  local dir rc=0
  dir=$(mktemp -d "${TMPDIR}/llvm-cov.XXXXXX")
  curl -fsSL --connect-timeout 30 --max-time 300 -o "${dir}/llvm-cov.tar.gz" \
    "${llvm_cov_url}" &&
    sha256sum -c --quiet <<<"${llvm_cov_sha256}  ${dir}/llvm-cov.tar.gz" &&
    tar -xzf "${dir}/llvm-cov.tar.gz" -C "${dir}" &&
    mkdir -p "${llvm_cov_dir}" &&
    install -m 755 "${dir}/cargo-llvm-cov" "${llvm_cov_dir}/.cargo-llvm-cov" &&
    mv -f "${llvm_cov_dir}/.cargo-llvm-cov" "${llvm_cov_dir}/cargo-llvm-cov" ||
    rc=$?
  rm -rf "${dir}"
  return "${rc}"
}

# Runs inside the container: brings what the image lacks, then the command.
inside() {
  if ! image_complete; then
    export RUSTUP_HOME=${RLC_CACHE_DIR}/rustup
    (
      flock 9
      seed_toolchains
      retry rustup toolchain install
    ) 9>"${RLC_CACHE_DIR}/rustup.lock"
  fi
  if ! image_llvm_cov; then
    llvm_cov_dir=${RLC_CACHE_DIR}/cargo-llvm-cov-${llvm_cov_version}
    export PATH=${llvm_cov_dir}:${PATH}
    (
      flock 9
      if [[ ! -x ${llvm_cov_dir}/cargo-llvm-cov ]]; then
        retry fetch_llvm_cov
      fi
    ) 9>"${RLC_CACHE_DIR}/llvm-cov.lock"
  fi
  # cargo looks for subcommands in $CARGO_HOME/bin before PATH unless PATH already
  # lists it. Last in PATH, the shared cache never shadows the pinned cargo-llvm-cov.
  export PATH=${PATH}:${CARGO_HOME}/bin
  # Without Cargo.lock, cargo fetch also creates it, so the index download is retried too.
  if [[ -f Cargo.lock ]]; then
    fetch=(cargo fetch --locked)
  else
    fetch=(cargo fetch)
  fi
  if ! retry "${fetch[@]}"; then
    echo 'rust.sh: cargo fetch failed, running the command anyway' >&2
  fi
  exec "$@"
}

if [[ -n ${RLC_INSIDE:-} ]]; then
  inside "$@"
fi
if [[ $# -eq 0 ]]; then
  echo 'usage: scripts/rust.sh <command…>' >&2
  exit 2
fi
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
image=${RLC_IMAGE:-ghcr.io/megalomania428/rust-builder:latest}
cache=${RLC_CACHE_DIR:-${HOME}/.cache/rust-lib-ci}
target=${CARGO_TARGET_DIR:-${root}/target}
tmp=${TMPDIR:-${root}/target/tmp}
mkdir -p "${cache}/cargo" "${cache}/rustup/toolchains" "${target}" "${tmp}"
# The container mounts these directories at the same absolute paths.
cache=$(cd "${cache}" && pwd)
target=$(cd "${target}" && pwd)
tmp=$(cd "${tmp}" && pwd)
# Pulling on every run picks up a rebuilt image; an unchanged one costs a manifest check.
if ! retry podman pull --quiet "${image}" >/dev/null; then
  podman image exists "${image}" || exit 1
  echo 'rust.sh: pull failed, using the local image' >&2
fi
exec podman run --rm --init --network=host --userns=keep-id \
  -v "${root}:${root}" -v "${cache}:${cache}" \
  -v "${target}:${target}" -v "${tmp}:${tmp}" -w "${root}" \
  -e RLC_INSIDE=1 -e RLC_CACHE_DIR="${cache}" -e CARGO_HOME="${cache}/cargo" \
  -e CARGO_TARGET_DIR="${target}" -e TMPDIR="${tmp}" -e HOME="${tmp}" \
  "${image}" bash "${root}/scripts/rust.sh" "$@"
