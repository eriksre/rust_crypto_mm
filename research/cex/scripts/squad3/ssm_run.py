#!/usr/bin/env python3
"""Helper to run bounded, read-only, core-3-pinned SSM commands on Tokyo EC2."""

import argparse
import base64
import gzip
import json
import subprocess
import sys
import time

INSTANCE_ID = "i-01c6e07671a8d4668"
PROFILE = "personal"
REGION = "ap-northeast-1"


def run_ssm(commands: list[str], timeout_s: int = 90) -> tuple[str, str, str]:
    params = json.dumps({"commands": commands})
    send = subprocess.run(
        [
            "aws",
            "ssm",
            "send-command",
            "--profile",
            PROFILE,
            "--region",
            REGION,
            "--instance-ids",
            INSTANCE_ID,
            "--document-name",
            "AWS-RunShellScript",
            "--timeout-seconds",
            str(max(30, timeout_s)),
            "--parameters",
            params,
            "--query",
            "Command.CommandId",
            "--output",
            "text",
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    cmd_id = send.stdout.strip()
    deadline = time.time() + timeout_s + 20
    while time.time() < deadline:
        time.sleep(2.0)
        res = subprocess.run(
            [
                "aws",
                "ssm",
                "get-command-invocation",
                "--profile",
                PROFILE,
                "--region",
                REGION,
                "--command-id",
                cmd_id,
                "--instance-id",
                INSTANCE_ID,
                "--output",
                "json",
            ],
            capture_output=True,
            text=True,
        )
        if res.returncode != 0:
            continue
        data = json.loads(res.stdout)
        status = data.get("Status", "Unknown")
        if status in ("Success", "Failed", "TimedOut", "Cancelled", "DeliveryTimedOut"):
            return status, data.get("StandardOutputContent", ""), data.get("StandardErrorContent", "")
    raise TimeoutError(f"SSM command {cmd_id} did not finish in time")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--timeout", type=int, default=90)
    ap.add_argument("--out", type=str, default=None, help="Optional local path to save stdout")
    ap.add_argument("--gzip-b64", action="store_true", help="Compress stdout on EC2 with gzip+base64 to bypass 24KB SSM cap")
    ap.add_argument("cmd", nargs="+", help="Shell command(s) to execute")
    args = ap.parse_args()

    cmds = args.cmd
    if args.gzip_b64:
        joined = "\n".join(cmds)
        cmds = [f"({joined}) | gzip -9 | base64 -w0"]

    status, stdout, stderr = run_ssm(cmds, timeout_s=args.timeout)
    if args.gzip_b64 and stdout.strip():
        try:
            raw = gzip.decompress(base64.b64decode(stdout.strip())).decode("utf-8", errors="replace")
            stdout = raw
        except Exception as e:
            sys.stderr.write(f"[gzip-b64 decode failed: {e}]\n")
    if args.out:
        with open(args.out, "w", encoding="utf-8") as f:
            f.write(stdout)
    else:
        sys.stdout.write(stdout)
    if stderr:
        sys.stderr.write(f"[stderr]\n{stderr}\n")
    if status != "Success":
        sys.stderr.write(f"[status={status}]\n")
        sys.exit(1)


if __name__ == "__main__":
    main()
