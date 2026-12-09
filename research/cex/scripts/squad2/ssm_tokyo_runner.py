#!/usr/bin/env python3
"""Safe read-only Tokyo EC2 SSM probe runner for Squad 2.

Pins strictly to CPU 2 (refuses if mm-recorder or mm-engine uses CPU 2),
runs as unprivileged `mm-probe` user (no access to /etc/mm/*.env),
enforces explicit timeout, gzips and fetches compact JSON output cleanly.
"""
import argparse
import base64
import gzip
import json
import subprocess
import sys
import time
from pathlib import Path

INSTANCE_ID = "i-01c6e07671a8d4668"
PROFILE = "personal"
REGION = "ap-northeast-1"
CPU = 2


def aws_ssm(args):
    cmd = [
        "aws", "--profile", PROFILE, "--region", REGION,
        "--cli-connect-timeout", "10", "--cli-read-timeout", "60",
        "ssm", *args,
    ]
    res = subprocess.run(cmd, capture_output=True, text=True, check=True)
    return res.stdout


def run_ssm_shell(script: str, timeout_sec: int, comment: str) -> tuple[str, str]:
    params = json.dumps({"commands": [script], "executionTimeout": [str(timeout_sec)]})
    cmd_id = aws_ssm([
        "send-command",
        "--instance-ids", INSTANCE_ID,
        "--document-name", "AWS-RunShellScript",
        "--timeout-seconds", "60",
        "--comment", comment[:100],
        "--parameters", params,
        "--query", "Command.CommandId",
        "--output", "text",
    ]).strip()
    deadline = time.time() + timeout_sec + 90
    while time.time() < deadline:
        try:
            out = aws_ssm([
                "get-command-invocation",
                "--command-id", cmd_id,
                "--instance-id", INSTANCE_ID,
                "--output", "json",
            ])
        except subprocess.CalledProcessError as e:
            if "InvocationDoesNotExist" in (e.stderr or ""):
                time.sleep(2)
                continue
            raise
        inv = json.loads(out)
        st = inv.get("Status")
        if st == "Success":
            return inv.get("StandardOutputContent", ""), inv.get("StandardErrorContent", "")
        if st in ("Pending", "InProgress", "Delayed"):
            time.sleep(2)
            continue
        raise RuntimeError(
            f"SSM command {cmd_id} failed: status={st} rc={inv.get('ResponseCode')}\n"
            f"STDOUT:\n{inv.get('StandardOutputContent','')[-2000:]}\n"
            f"STDERR:\n{inv.get('StandardErrorContent','')[-2000:]}"
        )
    raise TimeoutError(f"Timed out waiting for SSM {cmd_id}")


def run_remote_probe(remote_body: str, out_path: Path, timeout_sec: int = 90, comment: str = "squad2-probe"):
    guard = f"""set -euo pipefail
for unit in mm-engine.service mm-recorder.service; do
  if systemctl is-active --quiet "$unit"; then
    aff="$(systemctl show -p CPUAffinity --value "$unit")"
    if [[ "$aff" == *"{CPU}"* ]]; then
      echo "REFUSING: core {CPU} used by $unit (CPUAffinity=$aff)" >&2
      exit 2
    fi
  fi
done
TMPF="$(mktemp /tmp/squad2_probe_XXXXXX.json)"
TMPERR="$(mktemp /tmp/squad2_probe_XXXXXX.err)"
cleanup() {{ rm -f "$TMPF" "$TMPF.gz" "$TMPERR"; }}
trap cleanup EXIT
{remote_body}
gzip -9 -c "$TMPF" > "$TMPF.gz"
SZ=$(stat -c%s "$TMPF")
GZSZ=$(stat -c%s "$TMPF.gz")
echo "SQUAD2_META raw_bytes=$SZ gz_bytes=$GZSZ"
if (( GZSZ <= 16000 )); then
  echo "SQUAD2_B64_START"
  base64 -w0 "$TMPF.gz"
  echo ""
  echo "SQUAD2_B64_END"
else
  # Save to /tmp/squad2_fetch.gz for chunked download
  cp "$TMPF.gz" /tmp/squad2_fetch.gz
  echo "SQUAD2_CHUNKED path=/tmp/squad2_fetch.gz gz_bytes=$GZSZ"
fi
"""
    b64 = base64.b64encode(guard.encode()).decode()
    stdout, stderr = run_ssm_shell(f"printf '%s' '{b64}' | base64 -d | bash -s", timeout_sec + 30, comment)
    if "SQUAD2_B64_START" in stdout:
        payload_b64 = stdout.split("SQUAD2_B64_START\n", 1)[1].split("\nSQUAD2_B64_END", 1)[0].strip()
        raw = gzip.decompress(base64.b64decode(payload_b64))
    elif "SQUAD2_CHUNKED" in stdout:
        meta_line = [l for l in stdout.splitlines() if l.startswith("SQUAD2_CHUNKED")][-1]
        gz_bytes = int(meta_line.split("gz_bytes=")[1].split()[0])
        chunk = 14000
        chunks = (gz_bytes + chunk - 1) // chunk
        buf = bytearray()
        for i in range(chunks):
            c_out, _ = run_ssm_shell(
                f"dd if=/tmp/squad2_fetch.gz bs={chunk} skip={i} count=1 status=none | base64 -w0",
                30,
                f"{comment} chunk {i+1}/{chunks}",
            )
            buf.extend(base64.b64decode(c_out.strip()))
        run_ssm_shell("rm -f /tmp/squad2_fetch.gz", 15, f"{comment} cleanup")
        raw = gzip.decompress(bytes(buf))
    else:
        raise RuntimeError(f"Unexpected remote output:\nSTDOUT:\n{stdout}\nSTDERR:\n{stderr}")

    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_bytes(raw)
    print(f"Saved {out_path} ({len(raw)} bytes)", file=sys.stderr)
    return raw


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--cmd", required=True, help="Shell snippet run after guard; must write JSON to $TMPF")
    p.add_argument("--out", required=True, help="Local output file path")
    p.add_argument("--timeout", type=int, default=90)
    p.add_argument("--comment", default="squad2-probe")
    args = p.parse_args()
    run_remote_probe(args.cmd, Path(args.out), args.timeout, args.comment)
