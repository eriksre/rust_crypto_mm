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
  local arch="$1" target="$2" native platform builder out_dir
  require_cmds docker
  native="$(docker version --format '{{.Server.Arch}}' 2>/dev/null)" \
    || die "Docker daemon is not reachable (start Docker Desktop or 'colima start')"
  case "$native" in
    amd64|arm64) ;;
    *) die "unsupported Docker daemon architecture '${native}'" ;;
  esac
  # Always build on the daemon's own architecture and cross-compile to the target. Emulated
  # builds (--platform linux/amd64 on Apple Silicon without Rosetta) segfault gcc in QEMU while
  # compiling ring, and are many times slower even when they work.
  platform="linux/${native}"
  builder="mm-linux-builder:${native}"

  log "Preparing ${builder} (from ${DOCKER_IMAGE} + gcc cross toolchains; cached after the first run)"
  docker build --quiet --platform "$platform" --build-arg "BASE=${DOCKER_IMAGE}" -t "$builder" - >/dev/null <<'DOCKERFILE' \
    || die "docker build of ${builder} failed"
ARG BASE
FROM ${BASE}
RUN set -eux; \
    case "$(dpkg --print-architecture)" in \
      arm64) cross="gcc-x86-64-linux-gnu libc6-dev-amd64-cross" ;; \
      amd64) cross="gcc-aarch64-linux-gnu libc6-dev-arm64-cross" ;; \
      *) echo "unsupported builder architecture" >&2; exit 1 ;; \
    esac; \
    apt-get update; \
    apt-get install -y --no-install-recommends $cross; \
    rm -rf /var/lib/apt/lists/*; \
    rustup target add x86_64-unknown-linux-gnu aarch64-unknown-linux-gnu
DOCKERFILE

  out_dir="${REPO_ROOT}/target/${target}/release"
  mkdir -p "$out_dir"
  # Repo mounted read-only; cargo registry and target dir live in named volumes so repeated builds
  # are incremental and macOS target/ is never mixed with Linux artifacts. bookworm's glibc 2.36
  # is older than Ubuntu 24.04's 2.39, so the binary runs on the hosts.
  # shellcheck disable=SC2016 # $1/$2 expand inside the container.
  docker run --rm --platform "$platform" \
    -v "${REPO_ROOT}:/work:ro" \
    -v "${out_dir}:/out" \
    -v mm-cargo-registry:/usr/local/cargo/registry \
    -v mm-cargo-git:/usr/local/cargo/git \
    -v mm-cargo-target:/cargo-target \
    -e CARGO_TARGET_DIR=/cargo-target \
    -e CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER=x86_64-linux-gnu-gcc \
    -e CC_x86_64_unknown_linux_gnu=x86_64-linux-gnu-gcc \
    -e AR_x86_64_unknown_linux_gnu=x86_64-linux-gnu-ar \
    -e CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER=aarch64-linux-gnu-gcc \
    -e CC_aarch64_unknown_linux_gnu=aarch64-linux-gnu-gcc \
    -e AR_aarch64_unknown_linux_gnu=aarch64-linux-gnu-ar \
    -w /work \
    "$builder" \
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
