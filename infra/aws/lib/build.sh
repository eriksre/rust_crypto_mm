# shellcheck shell=bash
# Linux release builds of `mm` for deploy bundles. Sourced after lib/common.sh.
# Callers set REPO_ROOT, BUILD_TOOL (auto|zigbuild|cross|docker|cargo) and DOCKER_IMAGE.
# Every path builds with --locked, so a stale Cargo.lock fails the build instead of drifting.

host_arch() {
  case "$(uname -m)" in
    x86_64|amd64) echo x86_64 ;;
    arm64|aarch64) echo arm64 ;;
    *) uname -m ;;
  esac
}

rust_target() {
  case "$1" in
    x86_64) echo x86_64-unknown-linux-gnu ;;
    arm64) echo aarch64-unknown-linux-gnu ;;
  esac
}

select_build_tool() {
  local arch="$1"
  if [[ "$BUILD_TOOL" != "auto" ]]; then
    echo "$BUILD_TOOL"
  elif [[ "$(uname -s)" == "Linux" && "$(host_arch)" == "$arch" ]]; then
    echo cargo
  elif command -v cargo-zigbuild >/dev/null 2>&1; then
    echo zigbuild
  elif command -v cross >/dev/null 2>&1; then
    echo cross
  elif command -v docker >/dev/null 2>&1; then
    echo docker
  else
    die "no Linux ${arch} build tool on $(uname -s)/$(host_arch): install cargo-zigbuild, cross or Docker"
  fi
}

docker_build() {
  local arch="$1" target="$2" platform out_dir
  require_cmds docker
  docker info >/dev/null 2>&1 || die "Docker daemon is not reachable (start Docker Desktop or 'colima start')"
  case "$arch" in
    x86_64) platform="linux/amd64" ;;
    arm64) platform="linux/arm64" ;;
  esac
  if [[ "$(host_arch)" != "$arch" ]]; then
    warn "building ${arch} in an emulated ${platform} container; without Rosetta this is slow (colima start --vm-type vz --vz-rosetta, or Docker Desktop > Use Rosetta)"
  fi

  out_dir="${REPO_ROOT}/target/${target}/release"
  mkdir -p "$out_dir"
  # Repo mounted read-only; cargo registry and target dir live in named volumes so repeated builds
  # are incremental and macOS target/ is never mixed with Linux artifacts.
  # shellcheck disable=SC2016 # $1/$2 expand inside the container.
  docker run --rm --platform "$platform" \
    -v "${REPO_ROOT}:/work:ro" \
    -v "${out_dir}:/out" \
    -v mm-cargo-registry:/usr/local/cargo/registry \
    -v mm-cargo-git:/usr/local/cargo/git \
    -v "mm-cargo-target-${arch}:/cargo-target" \
    -e CARGO_TARGET_DIR=/cargo-target \
    -w /work \
    "$DOCKER_IMAGE" \
    bash -euo pipefail -c '
      cargo build --locked --release --target "$1" -p mm-cli --bin mm
      install -m 0755 "/cargo-target/$1/release/mm" /out/mm
      chown "$2" /out/mm
    ' mm-docker-build "$target" "$(id -u):$(id -g)"
}

build_binary() {
  local arch="$1" target tool
  target="$(rust_target "$arch")"
  tool="$(select_build_tool "$arch")"
  log "Building mm for ${target} with ${tool}"
  case "$tool" in
    zigbuild) (cd "$REPO_ROOT" && cargo zigbuild --locked --release --target "${target}.2.39" -p mm-cli --bin mm) ;;
    cross) (cd "$REPO_ROOT" && cross build --locked --release --target "$target" -p mm-cli --bin mm) ;;
    cargo) (cd "$REPO_ROOT" && cargo build --locked --release --target "$target" -p mm-cli --bin mm) ;;
    docker) docker_build "$arch" "$target" ;;
  esac
}

# check_elf_arch <binary> <arch>: refuse to ship a binary for the wrong CPU before any host sees it.
check_elf_arch() {
  local desc
  desc="$(file -b "$1")"
  case "$2" in
    x86_64) [[ "$desc" == ELF*x86-64* ]] ;;
    arm64) [[ "$desc" == ELF*aarch64* || "$desc" == ELF*"ARM aarch64"* ]] ;;
  esac || die "$1 is not a Linux ${2} ELF binary (file: ${desc})"
}
