# shellcheck shell=bash
# Host half of deploy_binary.sh: runs as root on the EC2 host via SSM AWS-RunShellScript.
# lib/bundle.sh render_fetch_script prepends these validated assignments:
#   MM_TRANSPORT  r2 | s3
#   MM_BUCKET     bucket holding the bundle
#   MM_KEY        object key of the bundle (.tar.gz)
#   MM_SHA256     expected SHA-256 of the bundle
#   MM_S3_REGION  bucket region (s3 transport only)
#   MM_RESTART    comma-separated systemd services to restart, or "none"
#   MM_RETUNE     true | false — re-run /opt/mm/scripts/tune_linux.sh after installing
# R2 credentials are read from /etc/mm/r2-shipper.env on the host and never travel in SSM
# parameters (which CloudTrail records). The s3 transport uses the instance role.

set -euo pipefail

: "${MM_TRANSPORT:?}" "${MM_BUCKET:?}" "${MM_KEY:?}" "${MM_SHA256:?}" "${MM_RESTART:?}" "${MM_RETUNE:?}"

install -d -m 0755 /opt/mm/releases
WORKDIR="$(mktemp -d /opt/mm/releases/deploy.XXXXXX)"
trap 'rm -rf "${WORKDIR}"' EXIT
BUNDLE="${WORKDIR}/bundle.tar.gz"

case "$MM_TRANSPORT" in
  r2)
    if [[ ! -r /etc/mm/r2-shipper.env ]]; then
      echo "ERROR: /etc/mm/r2-shipper.env not found; configure R2 credentials on this host or deploy with --transport s3" >&2
      exit 1
    fi
    set -a
    # shellcheck disable=SC1091
    . /etc/mm/r2-shipper.env
    set +a
    AWS_ACCESS_KEY_ID="${R2_ACCESS_KEY_ID:?R2_ACCESS_KEY_ID missing from /etc/mm/r2-shipper.env}" \
    AWS_SECRET_ACCESS_KEY="${R2_SECRET_ACCESS_KEY:?R2_SECRET_ACCESS_KEY missing from /etc/mm/r2-shipper.env}" \
      aws s3 cp "s3://${MM_BUCKET}/${MM_KEY}" "$BUNDLE" \
        --endpoint-url "${R2_ENDPOINT_URL:?R2_ENDPOINT_URL missing from /etc/mm/r2-shipper.env}" \
        --region auto \
        --only-show-errors \
        --cli-connect-timeout 10 \
        --cli-read-timeout 60
    ;;
  s3)
    aws s3 cp "s3://${MM_BUCKET}/${MM_KEY}" "$BUNDLE" \
      --region "${MM_S3_REGION:?MM_S3_REGION required for s3 transport}" \
      --only-show-errors \
      --cli-connect-timeout 10 \
      --cli-read-timeout 60
    ;;
  *)
    echo "ERROR: unknown MM_TRANSPORT '${MM_TRANSPORT}'" >&2
    exit 1
    ;;
esac

ACTUAL_SHA256="$(sha256sum "$BUNDLE" | awk '{print $1}')"
if [[ "$ACTUAL_SHA256" != "$MM_SHA256" ]]; then
  echo "ERROR: bundle SHA-256 mismatch (expected=${MM_SHA256}, actual=${ACTUAL_SHA256}); nothing installed" >&2
  exit 1
fi

mkdir "${WORKDIR}/bundle"
tar -xzf "$BUNDLE" -C "${WORKDIR}/bundle" --no-same-owner

INSTALL_ARGS=(--restart "$MM_RESTART")
if [[ "$MM_RETUNE" == "true" ]]; then
  INSTALL_ARGS+=(--retune)
fi
bash "${WORKDIR}/bundle/install.sh" "${INSTALL_ARGS[@]}"
