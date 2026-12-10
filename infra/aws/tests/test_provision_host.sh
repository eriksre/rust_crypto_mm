#!/usr/bin/env bash
# Behavioural tests for provision_host.sh guards and deploy_binary.sh region parsing and --patch.
#
# Runs copies of the scripts with fake `terraform` and `aws` on PATH (no AWS account, no Docker).
# The fake SSM executes the real pre-destroy check script against a local directory standing in
# for /var/lib/mm/recordings/finalized and, like SSM, keeps only the first 24,000 characters of
# stdout.
#
# Usage: infra/aws/tests/test_provision_host.sh

set -euo pipefail

TESTS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
AWS_DIR="$(cd "${TESTS_DIR}/.." && pwd)"
# A failed mktemp must stop the script here: resolving "" would point W (and the EXIT
# trap's rm -rf) at the current directory.
W="$(mktemp -d "${TMPDIR:-/tmp}/mm-provision-test.XXXXXX")"
W="$(cd "$W" && pwd)"
trap 'chmod -R u+rwx "$W" 2>/dev/null; rm -rf "$W"' EXIT

mkdir -p "$W/aws" "$W/bin" "$W/state" "$W/host-finalized" "$W/cwd"
cp -R "$AWS_DIR/provision_host.sh" "$AWS_DIR/deploy_binary.sh" "$AWS_DIR/lib" "$AWS_DIR/profiles" "$AWS_DIR/remote" "$W/aws/"
export FAKE_LOG="$W/calls.log" FAKE_STATE="$W/state" FAKE_HOST_DIR="$W/host-finalized"
: > "$FAKE_LOG"

cat > "$W/bin/terraform" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
echo "TF: $* (workspace=${TF_WORKSPACE:-})" >> "$FAKE_LOG"
args=("$@")
[[ "${args[0]}" == -chdir=* ]] && args=("${args[@]:1}")
case "${args[0]}" in
  init|apply) ;;
  workspace)
    case "${args[1]}" in
      list) printf '* default\n  tokyo-1a-c7a\n' ;;
      show) echo "${TF_WORKSPACE:-default}" ;;
    esac
    ;;
  output) echo '{"aws_account_id":{"value":"123456789012"},"instance_id":{"value":"i-0123456789abcdef0"}}' ;;
  show) echo '{"values":{"root_module":{"resources":[{"mode":"managed"}]}}}' ;;
  plan)
    detailed=0
    for a in "${args[@]}"; do
      case "$a" in
        -out=*) : > "${a#-out=}" ;;
        -detailed-exitcode) detailed=1 ;;
      esac
    done
    (( detailed == 0 )) || exit 2   # "changes present"
    ;;
  *) echo "fake terraform: unsupported: $*" >&2; exit 2 ;;
esac
EOF

cat > "$W/bin/aws" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
echo "AWS: $*" >> "$FAKE_LOG"
rest=()
while (( $# > 0 )); do
  case "$1" in
    --profile|--cli-connect-timeout|--cli-read-timeout) shift 2 ;;
    *) rest+=("$1"); shift ;;
  esac
done
set -- "${rest[@]}"
service="$1" op="$2"; shift 2
opt() { local n="$1"; shift; while (( $# > 0 )); do [[ "$1" == "$n" ]] && { printf '%s' "$2"; return 0; }; shift; done; return 1; }
case "$service $op" in
  "sts get-caller-identity") echo 123456789012 ;;
  # deploy_binary.sh target lookup: one running x86_64 host (output already shaped by --query).
  "ec2 describe-instances")
    echo '[["i-0123456789abcdef0","running","x86_64","ap-northeast-1a","apne1-az4","mm-tokyo-host","tokyo-1a-c7a"]]'
    ;;
  "ssm describe-instance-information") echo '["i-0123456789abcdef0"]' ;;
  "s3 cp"|"s3api get-bucket-location")
    echo "fake aws: nothing may be uploaded in this test: $service $op" >&2; exit 2 ;;
  "ssm send-command")
    opt --parameters "$@" > "$FAKE_STATE/params.json"
    jq -r '.commands[0]' "$FAKE_STATE/params.json" > "$FAKE_STATE/cmd.sh"
    echo 00000000-0000-4000-8000-000000000001
    ;;
  "ssm get-command-invocation")
    if grep -q 'MM_PATCH_HOST' "$FAKE_STATE/cmd.sh"; then
      # Never run the patch script on this machine; answer as a patched host would.
      jq -n --arg out "${FAKE_PATCH_OUTPUT:-}" \
        '{Status: "Success", ResponseCode: 0, StandardOutputContent: $out, StandardErrorContent: ""}'
      exit 0
    fi
    # The fake host: the real script, with the recordings directory mapped to a local one.
    sed "s|/var/lib/mm/recordings/finalized|$FAKE_HOST_DIR|g" "$FAKE_STATE/cmd.sh" > "$FAKE_STATE/run.sh"
    rc=0
    bash "$FAKE_STATE/run.sh" > "$FAKE_STATE/out" 2> "$FAKE_STATE/err" || rc=$?
    status=Success; (( rc == 0 )) || status=Failed
    jq -n --arg out "$(head -c 24000 "$FAKE_STATE/out")" --arg err "$(head -c 8000 "$FAKE_STATE/err")" \
      --arg s "$status" --argjson rc "$rc" \
      '{Status: $s, ResponseCode: $rc, StandardOutputContent: $out, StandardErrorContent: $err}'
    ;;
  *) echo "fake aws: unsupported: $service $op" >&2; exit 2 ;;
esac
EOF
chmod +x "$W/bin/terraform" "$W/bin/aws"
export PATH="$W/bin:$PATH"

passed=0
failed=0
check() { # check <description> <command...>
  local desc="$1"; shift
  if "$@"; then passed=$((passed + 1)); printf 'ok     %s\n' "$desc"; else failed=$((failed + 1)); printf 'NOT OK %s\n' "$desc"; fi
}
provision() { "$W/aws/provision_host.sh" "$@" > "$W/out" 2> "$W/err"; }
calls() { grep -c "^$1" "$FAKE_LOG" || true; }

# --- Auto-loaded tfvars ---------------------------------------------------------------------------
touch "$W/aws/terraform.tfvars"
provision --host tokyo-1a-c7a --profile personal && rc=0 || rc=$?
check "a leftover terraform.tfvars stops plan before any Terraform or AWS call" \
  bash -c "[[ $rc -eq 1 && \$(wc -l < '$FAKE_LOG' | tr -d ' ') -eq 0 ]] && grep -q 'auto-load terraform.tfvars' '$W/err' && grep -q 'Migrating the pre-profile Tokyo host' '$W/err'"
rm "$W/aws/terraform.tfvars"
touch "$W/aws/old.auto.tfvars"
provision --host tokyo-1a-c7a --profile personal --action destroy --yes && rc=0 || rc=$?
check "an *.auto.tfvars file stops destroy too" \
  bash -c "[[ $rc -eq 1 && \$(wc -l < '$FAKE_LOG' | tr -d ' ') -eq 0 ]] && grep -q 'old.auto.tfvars' '$W/err'"
rm "$W/aws/old.auto.tfvars"
provision --host tokyo-1a-c7a --profile personal && rc=0 || rc=$?
check "without auto-loaded files, plan runs against the profile's var file" \
  bash -c "[[ $rc -eq 0 ]] && grep -q 'TF: .*plan .*-var-file=profiles/tokyo-1a-c7a.tfvars (workspace=tokyo-1a-c7a)' '$FAKE_LOG'"

# --- Pre-destroy recording check ------------------------------------------------------------------
: > "$FAKE_LOG"
for i in $(seq -w 1 700); do : > "$FAKE_HOST_DIR/seg_20261209T101500Z_000${i}.mmtick.zst"; done
provision --host tokyo-1a-c7a --profile personal --action destroy --yes && rc=0 || rc=$?
check "700 unshipped segments (more names than SSM can return) refuse destroy with the exact count" \
  bash -c "[[ $rc -eq 1 ]] && grep -q '700 unshipped segment(s)' '$W/err' && grep -q 'listed the first 50 of 700' '$W/err'"
check "the refusal lists at most 50 segment names" test "$(grep -c '^SEGMENT ' "$W/err")" -eq 50
check "nothing is planned or applied while segments remain" \
  test "$(calls 'TF: .* plan')$(calls 'TF: .* apply')" = "00"

rm -f "$FAKE_HOST_DIR"/*.mmtick.zst
chmod 000 "$FAKE_HOST_DIR"
: > "$FAKE_LOG"
provision --host tokyo-1a-c7a --profile personal --action destroy --yes && rc=0 || rc=$?
chmod 755 "$FAKE_HOST_DIR"
check "a host whose recordings cannot be listed fails closed" \
  bash -c "[[ $rc -eq 1 ]] && grep -q 'could not verify' '$W/err' && [[ \$(grep -c 'TF: .* apply' '$FAKE_LOG') -eq 0 ]]"

: > "$FAKE_LOG"
provision --host tokyo-1a-c7a --profile personal --action destroy --yes && rc=0 || rc=$?
check "an empty recordings directory proceeds to destroy" \
  bash -c "[[ $rc -eq 0 ]] && grep -q 'No unshipped segments' '$W/err' && grep -q 'TF: .*plan .*-destroy' '$FAKE_LOG' && grep -q 'TF: .*apply' '$FAKE_LOG'"

# --- deploy_binary.sh region parsing ----------------------------------------------------------------
touch "$W/cwd/aaa-not-a-region" "$W/cwd/zzz"
(cd "$W/cwd" && "$W/aws/deploy_binary.sh" --all-tagged --profile personal --region '*' --dry-run) > "$W/out" 2> "$W/err" && rc=0 || rc=$?
check "a '*' region is rejected as written, never expanded into file names" \
  bash -c "[[ $rc -eq 2 ]] && grep -q \"invalid region '\\*'\" '$W/err' && ! grep -q 'aaa-not-a-region' '$W/err'"

# --- deploy_binary.sh --patch -------------------------------------------------------------------------
deploy() { (cd "$W/cwd" && "$W/aws/deploy_binary.sh" "$@") > "$W/out" 2> "$W/err"; }
: > "$FAKE_LOG"
deploy --host-profile tokyo-1a-c7a --profile personal --patch --sync-scripts && rc=0 || rc=$?
check "--patch combined with a shipping option is a usage error, before any AWS call" \
  bash -c "[[ $rc -eq 2 ]] && grep -q 'cannot be combined' '$W/err' && [[ \$(wc -l < '$FAKE_LOG' | tr -d ' ') -eq 0 ]]"

: > "$FAKE_LOG"
FAKE_PATCH_OUTPUT=$'[mm-patch] MM_NEEDRESTART NEEDRESTART-SVC: mm-engine.service\nMM_REBOOT_REQUIRED=1\nMM_PATCH_DONE' \
  deploy --host-profile tokyo-1a-c7a --profile personal --patch && rc=0 || rc=$?
check "--patch sends the host patch script over SSM with the long patch timeout" \
  bash -c "[[ $rc -eq 0 ]] && grep -q 'MM_PATCH_HOST' '$FAKE_STATE/cmd.sh' && grep -q 'unattended-upgrade' '$FAKE_STATE/cmd.sh' && [[ \$(jq -r '.executionTimeout[0]' '$FAKE_STATE/params.json') == 1800 ]]"
check "--patch builds and uploads nothing" \
  bash -c "! grep -qE 'AWS: .*(s3 |s3api )' '$FAKE_LOG' && ! grep -qE 'Building|Uploading' '$W/err'"
check "--patch reports the host that needs a reboot" \
  grep -q 'reboot required to finish the security updates (kernel/libc) on: i-0123456789abcdef0 (ap-northeast-1)' "$W/err"

FAKE_PATCH_OUTPUT='[mm-patch] refreshing package lists' \
  deploy --host-profile tokyo-1a-c7a --profile personal --patch && rc=0 || rc=$?
check "a host that never reports MM_PATCH_DONE fails the rollout" \
  bash -c "[[ $rc -eq 1 ]] && grep -q 'did not report MM_PATCH_DONE' '$W/err' && grep -q 'patch failed on i-0123456789abcdef0' '$W/err'"

printf '\n%d passed, %d failed\n' "$passed" "$failed"
(( failed == 0 ))
