#!/usr/bin/env python3
"""Pull compact Stage 4 artifacts from Tokyo EC2 via AWS SSM and clean up /tmp/stage4_*."""

import base64
import gzip
import json
import subprocess
import sys
import time
from pathlib import Path

INSTANCE_ID = "i-01c6e07671a8d4668"
AWS_PROFILE = "personal"
AWS_REGION = "ap-northeast-1"


def ssm_run(cmd: str, timeout_s: int = 120) -> tuple[str, str]:
    params = json.dumps({"commands": [cmd]})
    res = subprocess.check_output([
        "aws", "ssm", "send-command",
        "--profile", AWS_PROFILE,
        "--region", AWS_REGION,
        "--instance-ids", INSTANCE_ID,
        "--document-name", "AWS-RunShellScript",
        "--parameters", params,
        "--timeout-seconds", str(timeout_s),
        "--output", "json",
    ])
    cid = json.loads(res)["Command"]["CommandId"]
    for _ in range(max(30, timeout_s // 2)):
        time.sleep(2)
        inv = json.loads(subprocess.check_output([
            "aws", "ssm", "get-command-invocation",
            "--profile", AWS_PROFILE,
            "--region", AWS_REGION,
            "--command-id", cid,
            "--instance-id", INSTANCE_ID,
            "--output", "json",
        ]))
        status = inv["Status"]
        if status in ("Success", "Failed", "TimedOut", "Cancelled"):
            if status != "Success":
                raise RuntimeError(f"SSM {status}: {inv.get('StandardErrorContent')}")
            return inv.get("StandardOutputContent", ""), inv.get("StandardErrorContent", "")
    raise TimeoutError(f"SSM command {cid} timed out")


def main() -> None:
    script_path = Path("research/cex/scripts/stage4/extract_all_stage4.py")
    b64_script = base64.b64encode(script_path.read_bytes()).decode("ascii")
    ssm_run(f"echo {b64_script} | base64 -d > /tmp/extract_all_stage4.py")

    raw_dir = Path("research/cex/raw/stage4")
    raw_dir.mkdir(parents=True, exist_ok=True)

    for part, fname in [
        ("replays", "replay_matrix_summary.json"),
        ("signal_mines", "signal_mine_summary.json"),
        ("shadow_calibration", "shadow_calibration_summary.json"),
    ]:
        out, err = ssm_run(
            f"python3 /tmp/extract_all_stage4.py /tmp/stage4_out /tmp/stage4_shadow_cal {part} "
            f"| tr -d '\\n' > /tmp/part_{part}.b64 && wc -c < /tmp/part_{part}.b64"
        )
        total_chars = int(out.strip())
        print(f"{err.strip()} | b64_chars={total_chars}")
        chunks = []
        offset = 1
        while offset <= total_chars:
            end = min(offset + 17999, total_chars)
            ch, _ = ssm_run(f"cut -c{offset}-{end} /tmp/part_{part}.b64")
            chunks.append(ch.strip())
            offset = end + 1
        b64_payload = "".join(chunks)
        raw = gzip.decompress(base64.b64decode(b64_payload))
        obj = json.loads(raw.decode("utf-8"))
        p = raw_dir / fname
        p.write_text(json.dumps(obj, indent=2) + "\n")
        sz = p.stat().st_size
        print(f"  -> Wrote {p} ({sz:,} bytes)")
        if sz >= 500_000:
            print(f"  WARNING: {p} >= 500KB ({sz} bytes)")

    if "--cleanup" in sys.argv:
        out, _ = ssm_run(
            "rm -rf /tmp/stage4_slice /tmp/stage4_shadow_cal /tmp/stage4_out "
            "/tmp/stage4_*.sh /tmp/extract_all_stage4.py /tmp/part_*.b64 /tmp/stage4_bundle.b64 "
            "&& ls -la /tmp/ | grep stage4 || echo 'CLEAN: zero stage4 temp files left on Tokyo EC2'"
        )
        print("Cleanup:", out.strip())


if __name__ == "__main__":
    main()
