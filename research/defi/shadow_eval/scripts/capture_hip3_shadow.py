#!/usr/bin/env python3
"""
Track 1: Live Synchronized Hyperliquid HIP-3 Cross-DEX Shadow Collector.
Read-only public API polling (zero capital, zero private keys).
Polls metaAndAssetCtxs + l2Book across xyz, io, para every ~13s for ~22.5 min (N >= 90).
"""
import concurrent.futures
import json
import os
import sys
import time
import urllib.request
from datetime import datetime, timezone

HL_INFO_URL = "https://api.hyperliquid.xyz/info"
DEXES = ["xyz", "io", "para"]
SYMBOL_ALIASES = {"ANTH": "ANT"}
ORACLE_TRACK_MAX_BPS = 50.0  # Capture up to 50 bps; analysis applies strict <= 15 bps filter per snap

OUT_DIR = "research/defi/shadow_eval/raw"
META_PATH = os.path.join(OUT_DIR, "hip3_shadow_meta.json")
SNAPS_PATH = os.path.join(OUT_DIR, "hip3_shadow_snaps.jsonl")


def hl_post(payload: dict, timeout: float = 12.0):
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        HL_INFO_URL,
        data=data,
        headers={
            "Content-Type": "application/json",
            "User-Agent": "rust-crypto-mm-shadow-eval/1.0",
        },
    )
    t0 = time.monotonic()
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        body = json.loads(resp.read().decode("utf-8"))
    return body, round((time.monotonic() - t0) * 1000.0, 2)


def canonical_sym(coin_name: str) -> str:
    raw = coin_name.split(":", 1)[1] if ":" in coin_name else coin_name
    return SYMBOL_ALIASES.get(raw, raw)


def parse_float_strict(val):
    if val is None or val == "":
        return None
    try:
        f = float(val)
        return f if f == f else None
    except (ValueError, TypeError):
        return None


def fetch_dex_meta_and_ctxs(dex: str):
    res, lat_ms = hl_post({"type": "metaAndAssetCtxs", "dex": dex}, timeout=12.0)
    return dex, res[0], res[1], lat_ms


def fetch_l2_book(coin: str):
    res, lat_ms = hl_post({"type": "l2Book", "coin": coin}, timeout=10.0)
    levels = res.get("levels", [[], []])
    bids = []
    for lv in levels[0][:5]:
        px = parse_float_strict(lv.get("px"))
        sz = parse_float_strict(lv.get("sz"))
        if px is not None and sz is not None:
            bids.append([px, sz, lv.get("n")])
    asks = []
    for lv in levels[1][:5]:
        px = parse_float_strict(lv.get("px"))
        sz = parse_float_strict(lv.get("sz"))
        if px is not None and sz is not None:
            asks.append([px, sz, lv.get("n")])
    return coin, {
        "time_ms": res.get("time"),
        "bids": bids,
        "asks": asks,
        "lat_ms": lat_ms,
    }


def fetch_funding_24h(coin: str, start_ms: int):
    res, _ = hl_post(
        {"type": "fundingHistory", "coin": coin, "startTime": start_ms},
        timeout=12.0,
    )
    return coin, [
        {
            "time": x.get("time"),
            "fundingRate": parse_float_strict(x.get("fundingRate")),
            "premium": parse_float_strict(x.get("premium")),
        }
        for x in res
    ]


def discover_overlaps():
    dex_assets = {}
    dex_raw_meta = {}
    for dex in DEXES:
        _, meta, ctxs, _ = fetch_dex_meta_and_ctxs(dex)
        dex_raw_meta[dex] = {
            "collateralToken": meta.get("collateralToken"),
            "universe_count": len(meta.get("universe", [])),
        }
        dex_assets[dex] = {}
        for u, c in zip(meta["universe"], ctxs):
            canon = canonical_sym(u["name"])
            dex_assets[dex].setdefault(canon, []).append((u["name"], u, c))

    all_syms = set()
    for d in dex_assets.values():
        all_syms |= set(d.keys())

    all_overlaps = []
    tracked_pairs = []
    for sym in sorted(all_syms):
        present = [(dn, dex_assets[dn][sym]) for dn in DEXES if sym in dex_assets[dn]]
        if len(present) < 2:
            continue
        for i in range(len(present)):
            for j in range(i + 1, len(present)):
                for n1, u1, c1 in present[i][1]:
                    for n2, u2, c2 in present[j][1]:
                        o1 = parse_float_strict(c1.get("oraclePx"))
                        o2 = parse_float_strict(c2.get("oraclePx"))
                        if o1 and o2 and min(o1, o2) > 0:
                            diff_bps = abs(o1 - o2) / min(o1, o2) * 1e4
                        else:
                            diff_bps = None
                        rec = {
                            "canonical": sym,
                            "leg_a": n1,
                            "leg_b": n2,
                            "oracle_a": o1,
                            "oracle_b": o2,
                            "oracle_diff_bps": round(diff_bps, 3) if diff_bps is not None else None,
                            "growth_a": u1.get("growthMode"),
                            "growth_b": u2.get("growthMode"),
                            "only_isolated_a": u1.get("onlyIsolated"),
                            "only_isolated_b": u2.get("onlyIsolated"),
                            "margin_mode_a": u1.get("marginMode"),
                            "margin_mode_b": u2.get("marginMode"),
                            "max_lev_a": u1.get("maxLeverage"),
                            "max_lev_b": u2.get("maxLeverage"),
                            "sz_dec_a": u1.get("szDecimals"),
                            "sz_dec_b": u2.get("szDecimals"),
                            "delisted_a": u1.get("isDelisted"),
                            "delisted_b": u2.get("isDelisted"),
                        }
                        all_overlaps.append(rec)
                        if diff_bps is not None and diff_bps <= ORACLE_TRACK_MAX_BPS:
                            tracked_pairs.append(rec)
    return dex_raw_meta, all_overlaps, tracked_pairs


def main():
    duration_s = float(sys.argv[1]) if len(sys.argv) > 1 else 1350.0
    interval_s = float(sys.argv[2]) if len(sys.argv) > 2 else 13.0
    os.makedirs(OUT_DIR, exist_ok=True)

    start_utc = datetime.now(timezone.utc).isoformat()
    start_epoch = time.time()
    start_mono = time.monotonic()

    print(f"[hip3] Starting synchronized shadow capture: duration={duration_s}s, interval={interval_s}s, utc={start_utc}", flush=True)

    perp_dexs_raw, _ = hl_post({"type": "perpDexs"})
    perp_dexs_active = {
        d["name"]: {
            "name": d.get("name"),
            "fullName": d.get("fullName"),
            "deployer": d.get("deployer"),
            "feeRecipient": d.get("feeRecipient"),
            "deployerFeeScale": d.get("deployerFeeScale"),
        }
        for d in perp_dexs_raw
        if isinstance(d, dict) and d.get("name") in DEXES
    }
    user_fees, _ = hl_post(
        {"type": "userFees", "user": "0x0000000000000000000000000000000000000001"}
    )
    dex_raw_meta, all_overlaps, tracked_pairs = discover_overlaps()
    tracked_coins = sorted({c for p in tracked_pairs for c in (p["leg_a"], p["leg_b"])})
    print(
        f"[hip3] Discovered {len(all_overlaps)} total overlaps; tracking {len(tracked_pairs)} pairs ({len(tracked_coins)} unique coins) with oracle_diff <= {ORACLE_TRACK_MAX_BPS} bps",
        flush=True,
    )

    # Initial 24h funding history for all tracked coins
    funding_start_ms = int((time.time() - 25 * 3600) * 1000)
    funding_history_start = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
        futs = [ex.submit(fetch_funding_24h, c, funding_start_ms) for c in tracked_coins]
        for f in concurrent.futures.as_completed(futs):
            try:
                coin, rows = f.result()
                funding_history_start[coin] = rows
            except Exception as e:
                print(f"[hip3] fundingHistory start error: {e}", flush=True)

    meta_doc = {
        "start_utc": start_utc,
        "start_epoch": start_epoch,
        "duration_target_s": duration_s,
        "interval_target_s": interval_s,
        "dexes": DEXES,
        "perp_dexs_active": perp_dexs_active,
        "dex_raw_meta": dex_raw_meta,
        "zero_user_fees": user_fees,
        "all_overlaps": all_overlaps,
        "tracked_pairs": tracked_pairs,
        "tracked_coins": tracked_coins,
        "funding_history_start": funding_history_start,
    }
    with open(META_PATH, "w", encoding="utf-8") as f:
        json.dump(meta_doc, f, indent=2)

    # Clear snaps file
    if os.path.exists(SNAPS_PATH):
        os.remove(SNAPS_PATH)

    snap_idx = 0
    total_book_errors = 0
    total_meta_errors = 0
    tracked_coin_set = set(tracked_coins)

    with open(SNAPS_PATH, "a", encoding="utf-8") as sf:
        while True:
            elapsed = time.monotonic() - start_mono
            if elapsed >= duration_s and snap_idx >= 85:
                break
            loop_t0 = time.monotonic()
            snap_utc = datetime.now(timezone.utc).isoformat()
            snap_epoch = time.time()
            snap_mono_ns = time.monotonic_ns()

            ctx_by_coin = {}
            books_by_coin = {}
            meta_errors = {}
            book_errors = {}

            with concurrent.futures.ThreadPoolExecutor(max_workers=14) as ex:
                meta_futs = {ex.submit(fetch_dex_meta_and_ctxs, d): d for d in DEXES}
                book_futs = {ex.submit(fetch_l2_book, c): c for c in tracked_coins}

                for f in concurrent.futures.as_completed(meta_futs):
                    dex = meta_futs[f]
                    try:
                        _, meta, ctxs, lat_ms = f.result()
                        for u, c in zip(meta["universe"], ctxs):
                            cname = u["name"]
                            if cname in tracked_coin_set:
                                ctx_by_coin[cname] = {
                                    "oraclePx": parse_float_strict(c.get("oraclePx")),
                                    "markPx": parse_float_strict(c.get("markPx")),
                                    "midPx": parse_float_strict(c.get("midPx")),
                                    "funding": parse_float_strict(c.get("funding")),
                                    "openInterest": parse_float_strict(c.get("openInterest")),
                                    "dayNtlVlm": parse_float_strict(c.get("dayNtlVlm")),
                                    "growthMode": u.get("growthMode"),
                                    "onlyIsolated": u.get("onlyIsolated"),
                                    "marginMode": u.get("marginMode"),
                                    "isDelisted": u.get("isDelisted"),
                                    "deployerFeeScale": u.get("deployerFeeScale"),
                                }
                    except Exception as e:
                        meta_errors[dex] = str(e)[:120]
                        total_meta_errors += 1

                for f in concurrent.futures.as_completed(book_futs):
                    coin = book_futs[f]
                    try:
                        _, bk = f.result()
                        books_by_coin[coin] = bk
                    except Exception as e:
                        book_errors[coin] = str(e)[:120]
                        total_book_errors += 1

            snap_dur_ms = round((time.monotonic() - loop_t0) * 1000.0, 1)
            row = {
                "snap_idx": snap_idx,
                "utc": snap_utc,
                "epoch_s": round(snap_epoch, 3),
                "mono_ns": snap_mono_ns,
                "fetch_ms": snap_dur_ms,
                "ctx": ctx_by_coin,
                "books": books_by_coin,
                "meta_errors": meta_errors,
                "book_errors": book_errors,
            }
            sf.write(json.dumps(row, separators=(",", ":")) + "\n")
            sf.flush()

            if snap_idx % 10 == 0 or snap_idx < 3:
                print(
                    f"[hip3] snap={snap_idx:03d} elapsed={elapsed:6.1f}s fetch={snap_dur_ms:5.1f}ms books={len(books_by_coin)}/{len(tracked_coins)} ctx={len(ctx_by_coin)}/{len(tracked_coins)} errs={len(book_errors)+len(meta_errors)}",
                    flush=True,
                )
            snap_idx += 1

            # Check if next iteration would exceed duration after minimum count
            if (time.monotonic() - start_mono) >= duration_s and snap_idx >= 85:
                break
            sleep_s = max(0.5, interval_s - (time.monotonic() - loop_t0))
            time.sleep(sleep_s)

    # Final 24h funding history pull
    funding_end_ms = int((time.time() - 25 * 3600) * 1000)
    funding_history_end = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
        futs = [ex.submit(fetch_funding_24h, c, funding_end_ms) for c in tracked_coins]
        for f in concurrent.futures.as_completed(futs):
            try:
                coin, rows = f.result()
                funding_history_end[coin] = rows
            except Exception as e:
                print(f"[hip3] fundingHistory end error: {e}", flush=True)

    meta_doc["end_utc"] = datetime.now(timezone.utc).isoformat()
    meta_doc["end_epoch"] = time.time()
    meta_doc["actual_duration_s"] = round(time.monotonic() - start_mono, 2)
    meta_doc["snaps_captured"] = snap_idx
    meta_doc["total_book_errors"] = total_book_errors
    meta_doc["total_meta_errors"] = total_meta_errors
    meta_doc["funding_history_end"] = funding_history_end
    with open(META_PATH, "w", encoding="utf-8") as f:
        json.dump(meta_doc, f, indent=2)

    print(
        f"[hip3] DONE: {snap_idx} snapshots in {meta_doc['actual_duration_s']}s (book_errs={total_book_errors}, meta_errs={total_meta_errors})",
        flush=True,
    )


if __name__ == "__main__":
    main()
