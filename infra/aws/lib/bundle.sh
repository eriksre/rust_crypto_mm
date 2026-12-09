# shellcheck shell=bash
# Deploy bundle format: the contract between deploy_binary.sh (laptop) and the EC2 host.
# Sourced after lib/common.sh.
#
# A bundle is a .tar.gz carrying any of:
#   install.sh                     remote/install_bundle.sh, always present
#   bin/mm                         Linux release binary
#   lib/signer-<arch>.so           Lighter native signer
#   scripts/tune_linux.sh, scripts/ship_r2.sh, scripts/host_accounts.sh
#   systemd/mm-*.service
# The host fetches it with remote/fetch_bundle.sh, checks its SHA-256 and runs install.sh.

# Host scripts installed under /opt/mm/scripts (same set user_data.sh.tftpl writes at first boot).
MM_HOST_SCRIPTS=(tune_linux.sh ship_r2.sh host_accounts.sh)

sha256_file() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{print $1}'
  else
    shasum -a 256 "$1" | awk '{print $1}'
  fi
}

# make_bundle <out-dir> <bundle-file-name> <mm-binary-or-empty> <signer-so-or-empty> <with-scripts:true|false>
# Prints the path of the created tarball.
make_bundle() {
  local out_dir="$1" name="$2" bin="$3" signer="$4" with_scripts="$5"
  local stage="${out_dir}/${name%.tar.gz}" script unit

  mkdir -p "$stage"
  install -m 0755 "${MM_AWS_DIR}/remote/install_bundle.sh" "${stage}/install.sh"

  if [[ -n "$bin" ]]; then
    mkdir -p "${stage}/bin"
    install -m 0755 "$bin" "${stage}/bin/mm"
  fi
  if [[ -n "$signer" ]]; then
    mkdir -p "${stage}/lib"
    install -m 0755 "$signer" "${stage}/lib/$(basename "$signer")"
  fi
  if [[ "$with_scripts" == "true" ]]; then
    mkdir -p "${stage}/scripts" "${stage}/systemd"
    for script in "${MM_HOST_SCRIPTS[@]}"; do
      install -m 0755 "${MM_AWS_DIR}/${script}" "${stage}/scripts/${script}"
    done
    for unit in "${MM_AWS_DIR}"/systemd/*.service; do
      install -m 0644 "$unit" "${stage}/systemd/$(basename "$unit")"
    done
  fi

  # COPYFILE_DISABLE and --no-xattrs keep macOS metadata (._* files, com.apple.provenance pax
  # headers) out of the bundle; GNU tar on the host would otherwise warn on every extract.
  COPYFILE_DISABLE=1 tar --no-xattrs -C "$stage" -czf "${out_dir}/${name}" .
  printf '%s\n' "${out_dir}/${name}"
}

# render_fetch_script <transport> <bucket> <key> <sha256> <s3-region> <restart-csv> <retune:true|false>
# Prints the SSM body (pass it to ssm_run / ssm_script_text) that fetches, verifies and installs
# a bundle. Values must already be validated at the CLI boundary; quotes are rejected here too.
render_fetch_script() {
  local names=(MM_TRANSPORT MM_BUCKET MM_KEY MM_SHA256 MM_S3_REGION MM_RESTART MM_RETUNE)
  local values=("$@") i
  [[ $# -eq ${#names[@]} ]] || die "render_fetch_script: expected ${#names[@]} arguments, got $#"
  for ((i = 0; i < ${#names[@]}; i++)); do
    [[ "${values[i]}" != *"'"* && "${values[i]}" != *$'\n'* ]] || die "render_fetch_script: unsafe value for ${names[i]}"
    printf "%s='%s'\n" "${names[i]}" "${values[i]}"
  done
  cat "${MM_AWS_DIR}/remote/fetch_bundle.sh"
}
