#!/usr/bin/env python3
"""Read-only audit of tick archive compression & daily egress budget.

Measures row-wise bincode+zstd (current .mmtick.zst) vs unsorted columnar delta+varint
vs Parquet-style (venue, symbol, ts)-sorted columnar delta+varint+zstd, plus exact
BBO price-vs-qty redundancy and per-venue/kind event shares.
"""

import argparse
import csv
import json
import os
import struct
import subprocess
import tempfile
from collections import Counter


def delta_pack_i64(arr: list[int]) -> bytes:
    out = bytearray()
    prev = 0
    for x in arr:
        d = x - prev
        prev = x
        zz = (d << 1) if d >= 0 else ((-d) << 1) - 1
        while zz >= 0x80:
            out.append((zz & 0x7F) | 0x80)
            zz >>= 7
        out.append(zz)
    return bytes(out)


def pack_columnar(rows: list[tuple], out_bin: str, zstd_level: int) -> int:
    cols = list(zip(*rows)) if rows else [[] for _ in range(14)]
    with open(out_bin, "wb") as f:
        # 10 i64 columns: exch_ts, wire_mono, wire_wall, parse_d, dedup_d, seq, f1, f2, f3, f4
        for idx in range(10):
            b = delta_pack_i64(list(cols[idx]))
            f.write(struct.pack("<I", len(b)) + b)
        # 4 u8 columns: conn, venue, sym, etype
        for idx in range(10, 14):
            b = bytes(cols[idx])
            f.write(struct.pack("<I", len(b)) + b)
    out_zst = f"{out_bin}.zst"
    subprocess.run(["zstd", f"-{zstd_level}", "-q", "-f", out_bin, "-o", out_zst], check=True)
    return os.path.getsize(out_zst)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True, help="Path to .mmtick.zst file or dir")
    ap.add_argument("--mm-bin", default="target/release/mm")
    ap.add_argument("--json-out", default=None)
    args = ap.parse_args()

    orig_sz = (
        os.path.getsize(args.input)
        if os.path.isfile(args.input)
        else sum(
            os.path.getsize(os.path.join(args.input, fn))
            for fn in os.listdir(args.input)
            if fn.endswith(".mmtick.zst")
        )
    )

    with tempfile.TemporaryDirectory() as td:
        csv_path = os.path.join(td, "ticks.csv")
        subprocess.run(
            [args.mm_bin, "export", "--input", args.input, "--format", "csv", "--out", csv_path],
            check=True,
            stdout=subprocess.DEVNULL,
        )
        csv_sz = os.path.getsize(csv_path)

        vmap: dict[str, int] = {}
        smap: dict[str, int] = {}
        emap: dict[str, int] = {}
        rows: list[tuple] = []
        vk = Counter()
        last_bbo = {}
        bbo_total = bbo_exact_dup = bbo_px_same = 0

        with open(csv_path) as f:
            for row in csv.DictReader(f):
                v, s, et = row["venue"], row["symbol"], row["event_type"]
                vk[(v, et)] += 1
                if et == "bbo":
                    bbo_total += 1
                    tup = (row["bid_px"], row["bid_qty"], row["ask_px"], row["ask_qty"])
                    prev = last_bbo.get((v, s))
                    if prev == tup:
                        bbo_exact_dup += 1
                    elif prev and prev[0] == tup[0] and prev[2] == tup[2]:
                        bbo_px_same += 1
                    last_bbo[(v, s)] = tup

                ex = int(row["exchange_ts_ns"])
                wm = int(row["wire_recv_mono_ns"])
                ww = int(row["wire_recv_wall_ns"])
                pm = int(row["parsed_mono_ns"])
                dm = int(row["deduped_mono_ns"])
                vid = vmap.setdefault(v, len(vmap))
                sid = smap.setdefault(s, len(smap))
                eid = emap.setdefault(et, len(emap))
                seq = int(row["seq"])
                conn = int(row["winner_conn_id"])
                if et == "bbo":
                    f1, f2, f3, f4 = (
                        int(row["bid_px"]),
                        int(row["bid_qty"]),
                        int(row["ask_px"]),
                        int(row["ask_qty"]),
                    )
                elif et in ("book_delta", "trade"):
                    f1 = int(row["price"])
                    f2 = int(row["qty"])
                    f3 = 1 if row["side"] == "bid" else 0
                    f4 = int(row["trade_id"]) if row["trade_id"] else 0
                else:
                    f1 = f2 = f3 = f4 = 0
                rows.append((ex, wm, ww, max(0, pm - wm), max(0, dm - pm), seq, f1, f2, f3, f4, conn, vid, sid, eid))

        n = len(rows)
        unsorted_z3 = pack_columnar(rows, os.path.join(td, "unsorted3.bin"), 3)
        unsorted_z6 = pack_columnar(rows, os.path.join(td, "unsorted6.bin"), 6)

        # Sort by (venue, symbol, event_type, wire_wall) — standard Parquet row-group clustering
        rows_sorted = sorted(rows, key=lambda r: (r[11], r[12], r[13], r[2]))
        sorted_z3 = pack_columnar(rows_sorted, os.path.join(td, "sorted3.bin"), 3)
        sorted_z6 = pack_columnar(rows_sorted, os.path.join(td, "sorted6.bin"), 6)
        sorted_z9 = pack_columnar(rows_sorted, os.path.join(td, "sorted9.bin"), 9)

        # Also measure dropping kraken-futures book_delta + dYdX/Lighter full-book bloat
        kraken_id = vmap.get("kraken-futures", -1)
        delta_id = emap.get("book_delta", -1)
        rows_no_kraken_book = [r for r in rows_sorted if not (r[11] == kraken_id and r[13] == delta_id)]
        no_kraken_z6 = pack_columnar(rows_no_kraken_book, os.path.join(td, "no_kraken6.bin"), 6)

        res = {
            "input": args.input,
            "events": n,
            "csv_bytes": csv_sz,
            "orig_row_bincode_zstd3_bytes": orig_sz,
            "orig_bpe": round(orig_sz / max(1, n), 3),
            "unsorted_col_zstd3_bytes": unsorted_z3,
            "unsorted_col_zstd6_bytes": unsorted_z6,
            "sorted_parquet_style_zstd3_bytes": sorted_z3,
            "sorted_parquet_style_zstd6_bytes": sorted_z6,
            "sorted_parquet_style_zstd9_bytes": sorted_z9,
            "sorted_z6_bpe": round(sorted_z6 / max(1, n), 3),
            "sorted_z6_reduction_vs_orig_pct": round(100.0 * (sorted_z6 - orig_sz) / orig_sz, 2),
            "sorted_z6_factor_vs_orig": round(orig_sz / max(1, sorted_z6), 2),
            "no_kraken_book_events": len(rows_no_kraken_book),
            "no_kraken_book_sorted_zstd6_bytes": no_kraken_z6,
            "no_kraken_book_reduction_vs_orig_pct": round(100.0 * (no_kraken_z6 - orig_sz) / orig_sz, 2),
            "bbo_total": bbo_total,
            "bbo_exact_dup": bbo_exact_dup,
            "bbo_same_px_qty_only": bbo_px_same,
            "bbo_same_px_qty_only_pct": round(100.0 * bbo_px_same / max(1, bbo_total), 2),
        }
        print(json.dumps(res, indent=2))
        if args.json_out:
            with open(args.json_out, "w") as jf:
                json.dump(res, jf, indent=2)


if __name__ == "__main__":
    main()
