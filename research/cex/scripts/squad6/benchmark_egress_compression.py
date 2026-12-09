#!/usr/bin/env python3
"""Measure zstd compression levels on a real `.mmtick.zst` segment and compute AWS egress math.

Inputs:
- Local real recording: recordings/live_proof/ticks_01796749010401999000_000000.mmtick.zst
- Measured Tokyo 6-symbol baseline: 19.16 MiB / 90s (kraken-futures = 38.5% of events)

Outputs:
- research/cex/raw/squad6/egress_compression_measured.json
"""

from __future__ import annotations

import datetime as dt
import json
import subprocess
import time
from pathlib import Path

RECORDING = Path("recordings/live_proof/ticks_01796749010401999000_000000.mmtick.zst")
OUT_PATH = Path("research/cex/raw/squad6/egress_compression_measured.json")
MM_BIN = Path("target/release/mm")

SECONDS_PER_DAY = 86_400
SECONDS_PER_MONTH = 86_400 * 30
MIB = 1024 * 1024
GB_DECIMAL = 1_000_000_000  # AWS bills egress in decimal GB (10^9 bytes)
GIB = 1024 * 1024 * 1024
AWS_FREE_EGRESS_GB = 100.0
AWS_TOKYO_EGRESS_USD_PER_GB = 0.114  # ap-northeast-1 first 10 TB/mo after 100 GB free


def main() -> None:
    now_utc = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    raw_file = RECORDING.read_bytes()
    assert raw_file[:8] == b"MMTICK01", "expected MMTICK01 magic"
    zst_payload = raw_file[8:]

    # Decompress once into memory
    uncompressed = subprocess.check_output(["zstd", "-dc"], input=zst_payload)
    uncomp_len = len(uncompressed)

    # Inspect metadata via mm inspect
    inspect_out = json.loads(
        subprocess.check_output([str(MM_BIN), "inspect", "--input", str(RECORDING.parent), "--json"], text=True)
    )
    dur_s = (inspect_out["max_wire_wall_ns"] - inspect_out["min_wire_wall_ns"]) / 1e9

    levels = {}
    base_l3_bytes = None
    for lvl in [1, 3, 6, 9, 12, 15, 19]:
        t0 = time.perf_counter()
        comp = subprocess.check_output(["zstd", f"-{lvl}", "-c", "--check"], input=uncompressed)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        total_seg_bytes = 8 + len(comp)
        if lvl == 3:
            base_l3_bytes = total_seg_bytes
        levels[str(lvl)] = {
            "compressed_bytes": total_seg_bytes,
            "ratio": round(uncomp_len / total_seg_bytes, 4),
            "encode_ms": round(elapsed_ms, 2),
            "encode_mb_per_sec": round((uncomp_len / MIB) / (elapsed_ms / 1000.0), 2),
        }

    for lvl, row in levels.items():
        row["savings_vs_l3_pct"] = round((1.0 - row["compressed_bytes"] / base_l3_bytes) * 100.0, 2)

    # Egress scenarios anchored to Tokyo 6-symbol measured baseline: 19.16 MiB / 90s
    tokyo_bytes_per_sec = (19.16 * MIB) / 90.0
    tokyo_gb_per_month = (tokyo_bytes_per_sec * SECONDS_PER_MONTH) / GB_DECIMAL
    tokyo_gib_per_month = (tokyo_bytes_per_sec * SECONDS_PER_MONTH) / GIB

    l3_to_l9_factor = levels["9"]["compressed_bytes"] / levels["3"]["compressed_bytes"]
    l3_to_l12_factor = levels["12"]["compressed_bytes"] / levels["3"]["compressed_bytes"]
    l3_to_l15_factor = levels["15"]["compressed_bytes"] / levels["3"]["compressed_bytes"]

    def scenario(name: str, gb_month: float, notes: str) -> dict:
        billable_gb = max(0.0, gb_month - AWS_FREE_EGRESS_GB)
        return {
            "name": name,
            "gb_per_month": round(gb_month, 2),
            "gb_per_day": round(gb_month / 30.0, 2),
            "within_100gb_free_tier": gb_month <= AWS_FREE_EGRESS_GB,
            "billable_gb_after_100gb_free": round(billable_gb, 2),
            "aws_tokyo_egress_usd_mo": round(billable_gb * AWS_TOKYO_EGRESS_USD_PER_GB, 2),
            "notes": notes,
        }

    # Note: kraken-futures is 38.5% of events in Tokyo baseline (book_deltas are larger/less compressible
    # or comparable; we conservatively model byte reduction = 0.85x to 1.0x event share -> use 0.35x byte drop)
    no_kraken_gb = tokyo_gb_per_month * (1.0 - 0.385)
    # Dropping deep L2 book_deltas on non-target feeds (keep BBO + Trade + MarkFunding only on signal feeds):
    # In live_proof, book_delta is 92,248 / 164,438 = 56.1% of all events (kraken 52.7k + lighter 30.9k + dydx 9.4k).
    bbo_trade_only_factor = 1.0 - (92248 / 164438)  # ~0.439

    scenarios = [
        scenario(
            "baseline_all17_6sym_zstd3_24x7",
            tokyo_gb_per_month,
            "Current Tokyo 19.16 MiB/90s baseline (17 venues, 6 symbols, zstd-3, 24/7)",
        ),
        scenario(
            "drop_kraken_zstd3_24x7",
            no_kraken_gb,
            "Prune kraken-futures (38.5% event share, London 316ms origin) at zstd-3",
        ),
        scenario(
            "drop_kraken_recompress_zstd9_on_core0",
            no_kraken_gb * l3_to_l9_factor,
            f"Prune kraken-futures + ship-time zstd-9 recompression on core 0 ({levels['9']['savings_vs_l3_pct']}% vs L3)",
        ),
        scenario(
            "drop_kraken_recompress_zstd15_on_core0",
            no_kraken_gb * l3_to_l15_factor,
            f"Prune kraken-futures + ship-time zstd-15 recompression on core 0 ({levels['15']['savings_vs_l3_pct']}% vs L3)",
        ),
        scenario(
            "drop_kraken_bbo_only_signal_feeds_zstd9_24x7",
            tokyo_gb_per_month * bbo_trade_only_factor * l3_to_l9_factor,
            "Keep BBO+Trade+MarkFunding on signal feeds (drop 56.1% L2 book_delta bloat from Kraken/Lighter/dYdX) + zstd-9",
        ),
        scenario(
            "duty_cycle_6h_day_drop_kraken_zstd9",
            no_kraken_gb * l3_to_l9_factor * (6.0 / 24.0),
            "Prune kraken + zstd-9 + 6h/day active capture windows (e.g., US/Asia opens + funding boundaries)",
        ),
        scenario(
            "drop_kraken_bbo_only_plus_12h_duty_cycle_zstd9",
            tokyo_gb_per_month * bbo_trade_only_factor * l3_to_l9_factor * 0.5,
            "BBO+Trade only on non-target feeds + zstd-9 + 12h/day capture (or 24/7 on 3 target venues + 3 leaders)",
        ),
        scenario(
            "columnar_delta_bbo_only_6_core_venues_zstd9_24x7",
            tokyo_gb_per_month * 0.14 * l3_to_l9_factor,
            "24/7 capture of 3 leaders (Binance F/S, Bybit) + 3 target venues (HL, Lighter, Gate/Pacifica), BBO+Trades, zstd-9 (~85% reduction)",
        ),
    ]

    result = {
        "measured_utc": now_utc,
        "local_sample": {
            "file": str(RECORDING),
            "duration_s": round(dur_s, 3),
            "total_events": inspect_out["total_events"],
            "original_compressed_bytes": len(raw_file),
            "uncompressed_bytes": uncomp_len,
            "events_by_venue": inspect_out["events_by_venue"],
            "events_by_kind": inspect_out["events_by_kind"],
            "kraken_event_share_pct": round(
                inspect_out["events_by_venue"]["kraken-futures"] / inspect_out["total_events"] * 100.0, 2
            ),
            "book_delta_event_share_pct": round(
                inspect_out["events_by_kind"]["book_delta"] / inspect_out["total_events"] * 100.0, 2
            ),
        },
        "zstd_level_curve": levels,
        "tokyo_baseline_math": {
            "measured_mib_per_90s": 19.16,
            "kib_per_sec": round(tokyo_bytes_per_sec / 1024.0, 2),
            "gb_per_day_decimal": round(tokyo_gb_per_month / 30.0, 2),
            "gb_per_month_decimal_30d": round(tokyo_gb_per_month, 2),
            "gib_per_month_30d": round(tokyo_gib_per_month, 2),
            "aws_free_egress_gb_mo": AWS_FREE_EGRESS_GB,
            "aws_tokyo_egress_usd_per_gb": AWS_TOKYO_EGRESS_USD_PER_GB,
        },
        "egress_scenarios": scenarios,
    }

    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    OUT_PATH.write_text(json.dumps(result, indent=2) + "\n")
    print(f"Wrote {OUT_PATH} ({OUT_PATH.stat().st_size} bytes)")
    for k, v in levels.items():
        print(f"  zstd-{k:>2}: {v['compressed_bytes']:>9} B  ratio={v['ratio']:.2f}x  vs_L3={v['savings_vs_l3_pct']:+5.2f}%  {v['encode_mb_per_sec']:.1f} MiB/s")
    for s in scenarios:
        print(f"  {s['name']:<48} {s['gb_per_month']:>6.1f} GB/mo  free={s['within_100gb_free_tier']}  egress=${s['aws_tokyo_egress_usd_mo']:.2f}/mo")


if __name__ == "__main__":
    main()
