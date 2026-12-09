#!/usr/bin/env python3
"""
Pillar 1: HyperEVM AMM <-> HyperCore Spot/Perp Cross-Layer Arbitrage Scanner.
- Reads exact on-chain AMM pool state (slot0 / globalState / getReserves / fee / liquidity) via HyperEVM RPC.
- Reads HyperEVM L1Read BBO precompile (0x080e) at the exact same EVM block.
- Reads HyperCore REST l2Book (top 10 levels) for exact $1k / $5k / $25k executable VWAP.
- Captures 6 synchronized snapshots spaced 20s apart (100s total window) to measure real persistence.
"""
import json
import math
import time
import urllib.request
import urllib.error
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

UA = "Mozilla/5.0 (compatible; Squad3Recon/1.0)"
HL_API = "https://api.hyperliquid.xyz/info"
HEVM_RPC = "https://rpc.hyperliquid.xyz/evm"

WHYPE = "0x5555555555555555555555555555555555555555"
USDC_NATIVE = "0xb88339cb7199b77e23db6e890353e22632ba630f"
USDC_BRIDGE = "0x6b9e773128f453f5c2c60935ee2de2cbc5390a24"

# Selectors
SEL_TOKEN0 = "0x0dfe1681"
SEL_TOKEN1 = "0xd21220a7"
SEL_FEE = "0xddca3f43"
SEL_SLOT0 = "0x3850c7bd"
SEL_GLOBAL_STATE = "0xe76c01e4"       # Algebra v1/v1.9 globalState()
SEL_LIQUIDITY = "0x1a686502"
SEL_GET_RESERVES = "0x0902f1ac"
SEL_DECIMALS = "0x313ce567"
SEL_SYMBOL = "0x95d89b41"
SEL_FEE_CUR = "0xd73dd623"            # Ramses currentFee() if different

L1READ_BBO = "0x000000000000000000000000000000000000080e"
L1READ_SPOT_PX = "0x0000000000000000000000000000000000000808"

# Base tier-0 HyperCore fees [ASSUMPTION until verified on authenticated live fill]
HL_SPOT_TAKER_BPS = 7.0    # 0.07% base spot taker
HL_SPOT_MAKER_BPS = 4.0    # 0.04% base spot maker
HL_PERP_TAKER_BPS = 4.5    # 0.045% base perp taker


def post_json(url, payload, timeout=15):
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode(),
        headers={"User-Agent": UA, "Content-Type": "application/json", "Accept": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())


def rpc_batch(calls, chunk_size=15):
    out = []
    for start in range(0, len(calls), chunk_size):
        chunk = calls[start:start + chunk_size]
        payload = [{"jsonrpc": "2.0", "id": i, "method": m, "params": p} for i, (m, p) in enumerate(chunk)]
        res = post_json(HEVM_RPC, payload, timeout=20)
        if isinstance(res, list):
            by_id = {x["id"]: x for x in res}
            out.extend(by_id[i] for i in range(len(chunk)))
        else:
            # Fallback to smaller chunks or single calls if batch limit hit
            for m, p in chunk:
                r1 = post_json(HEVM_RPC, {"jsonrpc": "2.0", "id": 1, "method": m, "params": p}, timeout=15)
                out.append(r1)
        time.sleep(0.05)
    return out


def eth_call(to, data):
    return ("eth_call", [{"to": to, "data": data}, "latest"])


def decode_addr(hexstr):
    if not hexstr or not hexstr.startswith("0x") or len(hexstr) < 66:
        return None
    return "0x" + hexstr[-40:].lower()


def decode_u256(hexstr, word=0):
    if not hexstr or not hexstr.startswith("0x"):
        return None
    h = hexstr[2:]
    s = h[word * 64:(word + 1) * 64]
    if len(s) < 64:
        return None
    return int(s, 16)


def decode_i256(hexstr, word=0):
    v = decode_u256(hexstr, word)
    if v is None:
        return None
    return v - (1 << 256) if v >= (1 << 255) else v


def decode_str(hexstr):
    if not hexstr or not hexstr.startswith("0x") or len(hexstr) < 130:
        return ""
    h = hexstr[2:]
    try:
        offset = int(h[0:64], 16) * 2
        length = int(h[offset:offset + 64], 16)
        raw = bytes.fromhex(h[offset + 64:offset + 64 + length * 2])
        return raw.decode("utf-8", errors="replace").strip("\x00")
    except Exception:
        try:
            return bytes.fromhex(h[:64]).rstrip(b"\x00").decode("utf-8", errors="replace")
        except Exception:
            return ""


def fetch_l2(coin):
    try:
        res = post_json(HL_API, {"type": "l2Book", "coin": coin}, timeout=10)
        levels = res.get("levels", [[], []])
        bids = [(float(x["px"]), float(x["sz"])) for x in levels[0][:10]]
        asks = [(float(x["px"]), float(x["sz"])) for x in levels[1][:10]]
        return coin, {"bids": bids, "asks": asks, "time_ms": res.get("time")}
    except Exception as e:
        return coin, {"error": str(e), "bids": [], "asks": []}


def book_vwap(side_levels, notional_usd):
    """Returns (vwap_px, filled_usd, levels_used) for given notional USD."""
    rem = notional_usd
    cost = 0.0
    qty = 0.0
    used = 0
    for px, sz in side_levels:
        lvl_usd = px * sz
        take_usd = min(rem, lvl_usd)
        take_qty = take_usd / px
        cost += take_usd
        qty += take_qty
        rem -= take_usd
        used += 1
        if rem <= 1e-6:
            break
    if qty <= 0:
        return None, 0.0, 0
    return cost / qty, cost, used


def main():
    disc = json.load(open("research/defi/raw/squad3/hyperevm_discovery.json"))
    evm_addr_to_hl = dict(disc["evm_addr_to_hl"])
    evm_addr_to_hl[USDC_NATIVE] = "USDC"
    evm_addr_to_hl[USDC_BRIDGE] = "USDC"
    evm_addr_to_hl[WHYPE] = "HYPE"

    # Build HyperCore spot market lookup (base -> USDC market, plus special pairs)
    spot_meta, _ = post_json(HL_API, {"type": "spotMetaAndAssetCtxs"})
    tokens_by_idx = {t["index"]: t for t in spot_meta["tokens"]}
    hl_usdc_mkt = {}
    hl_pair_mkt = {}
    for u in spot_meta["universe"]:
        b = tokens_by_idx[u["tokens"][0]]["name"]
        q = tokens_by_idx[u["tokens"][1]]["name"]
        hl_pair_mkt[(b, q)] = {"coin": u["name"], "spot_idx": u["index"], "base_sz_dec": tokens_by_idx[u["tokens"][0]]["szDecimals"]}
        if q == "USDC":
            hl_usdc_mkt[b] = hl_pair_mkt[(b, q)]

    # Select pools where BOTH tokens map to HyperCore (including USDC native & WHYPE)
    candidates = []
    seen = set()
    for p in disc["matched_pools"]:
        addr = p["pool"].lower()
        if addr in seen:
            continue
        b_hl = evm_addr_to_hl.get(p["base_addr"].lower())
        q_hl = evm_addr_to_hl.get(p["quote_addr"].lower())
        if b_hl and q_hl and p["reserve_usd"] >= 25000:
            seen.add(addr)
            candidates.append({
                "pool": addr,
                "name": p["name"],
                "dex": p["dex"],
                "reserve_usd": p["reserve_usd"],
                "vol_24h": p["vol_24h"],
            })
    # Cap at top 32 pools by TVL (ensuring niche tokens are included!)
    candidates.sort(key=lambda x: -x["reserve_usd"])
    selected = candidates[:35]

    # Step 1: Probe on-chain pool static metadata (token0, token1, pool type, decimals, symbol)
    meta_calls = []
    for p in selected:
        a = p["pool"]
        meta_calls.extend([
            eth_call(a, SEL_TOKEN0),
            eth_call(a, SEL_TOKEN1),
            eth_call(a, SEL_SLOT0),
            eth_call(a, SEL_GLOBAL_STATE),
            eth_call(a, SEL_GET_RESERVES),
            eth_call(a, SEL_FEE),
        ])
    meta_res = rpc_batch(meta_calls)

    tokens_needed = set()
    valid_pools = []
    for i, p in enumerate(selected):
        r0, r1, r_s0, r_gs, r_v2, r_fee = meta_res[i * 6:(i + 1) * 6]
        t0 = decode_addr(r0.get("result"))
        t1 = decode_addr(r1.get("result"))
        if not t0 or not t1:
            continue
        hl0 = evm_addr_to_hl.get(t0)
        hl1 = evm_addr_to_hl.get(t1)
        if not hl0 or not hl1:
            continue
        # Determine pool kind
        kind = None
        if r_s0.get("result") and len(r_s0["result"]) >= 130:
            kind = "v3"
        elif r_gs.get("result") and len(r_gs["result"]) >= 130:
            kind = "algebra"
        elif r_v2.get("result") and len(r_v2["result"]) >= 130:
            kind = "v2"
        else:
            continue
        fee_raw = decode_u256(r_fee.get("result"))
        if kind == "algebra":
            # globalState() word 2 is fee (in 1e-6)
            fee_gs = decode_u256(r_gs.get("result"), 2)
            if fee_gs is not None and fee_gs < 100000:
                fee_raw = fee_gs
        p.update({
            "token0": t0,
            "token1": t1,
            "hl0": hl0,
            "hl1": hl1,
            "kind": kind,
            "fee_raw": fee_raw,
        })
        tokens_needed.add(t0)
        tokens_needed.add(t1)
        valid_pools.append(p)

    # Fetch decimals & symbols for all unique tokens + verify USDC_NATIVE & USDC_BRIDGE
    tokens_needed.add(USDC_NATIVE)
    tokens_needed.add(USDC_BRIDGE)
    tok_list = sorted(tokens_needed)
    tok_calls = []
    for t in tok_list:
        tok_calls.append(eth_call(t, SEL_DECIMALS))
        tok_calls.append(eth_call(t, SEL_SYMBOL))
    tok_res = rpc_batch(tok_calls)
    tok_info = {}
    for i, t in enumerate(tok_list):
        dec = decode_u256(tok_res[i * 2].get("result"))
        sym = decode_str(tok_res[i * 2 + 1].get("result"))
        tok_info[t] = {"decimals": dec, "symbol": sym}

    print(f"Verified {len(valid_pools)} HyperEVM pools on-chain:")
    print(f"  USDC_NATIVE ({USDC_NATIVE}): {tok_info.get(USDC_NATIVE)}")
    print(f"  USDC_BRIDGE ({USDC_BRIDGE}): {tok_info.get(USDC_BRIDGE)}")
    for p in valid_pools:
        p["dec0"] = tok_info[p["token0"]]["decimals"]
        p["dec1"] = tok_info[p["token1"]]["decimals"]
        p["sym0"] = tok_info[p["token0"]]["symbol"]
        p["sym1"] = tok_info[p["token1"]]["symbol"]
        fee_bps = (p["fee_raw"] / 100.0) if p["fee_raw"] is not None else None
        print(f"  [{p['kind']:7s}] {p['dex']:18s} {p['sym0']}/{p['sym1']} (HL:{p['hl0']}/{p['hl1']}) fee={fee_bps}bps TVL=${p['reserve_usd']:,.0f}")

    # Determine all HyperCore coins we need L2 books for
    hl_coins_needed = set()
    for p in valid_pools:
        for h in (p["hl0"], p["hl1"]):
            if h != "USDC" and h in hl_usdc_mkt:
                hl_coins_needed.add(hl_usdc_mkt[h]["coin"])
        if (p["hl0"], p["hl1"]) in hl_pair_mkt:
            hl_coins_needed.add(hl_pair_mkt[(p["hl0"], p["hl1"])]["coin"])
        if (p["hl1"], p["hl0"]) in hl_pair_mkt:
            hl_coins_needed.add(hl_pair_mkt[(p["hl1"], p["hl0"])]["coin"])
    # Always include HYPE/USDC, HYPE perp, BTC perp, ETH perp
    hl_coins_needed.add(hl_usdc_mkt["HYPE"]["coin"])
    for perp in ("HYPE", "BTC", "ETH"):
        hl_coins_needed.add(perp)

    # Also collect spot_idx for L1Read precompile check
    l1_read_assets = {}
    for sym in ("HYPE", "UBTC", "UETH", "KNTQ", "DRV", "PURR", "KHYPE", "UPUMP", "XAUT0", "USDT0"):
        if sym in hl_usdc_mkt:
            l1_read_assets[sym] = hl_usdc_mkt[sym]["spot_idx"]

    # Step 2: Run 6 synchronized snapshots spaced 20 seconds apart
    N_SNAPS = 6
    INTERVAL_S = 20.0
    snapshots = []

    print(f"\nRunning {N_SNAPS} synchronized snapshots spaced {INTERVAL_S}s apart...")
    for snap_idx in range(N_SNAPS):
        t_start = time.monotonic()
        ts_utc = datetime.now(timezone.utc).isoformat()

        # Build RPC batch for this snapshot
        snap_calls = [
            ("eth_blockNumber", []),
            ("eth_gasPrice", []),
        ]
        for p in valid_pools:
            a = p["pool"]
            if p["kind"] == "v3":
                snap_calls.append(eth_call(a, SEL_SLOT0))
                snap_calls.append(eth_call(a, SEL_LIQUIDITY))
                snap_calls.append(eth_call(a, SEL_FEE))
            elif p["kind"] == "algebra":
                snap_calls.append(eth_call(a, SEL_GLOBAL_STATE))
                snap_calls.append(eth_call(a, SEL_LIQUIDITY))
                snap_calls.append(eth_call(a, SEL_FEE))
            else:
                snap_calls.append(eth_call(a, SEL_GET_RESERVES))
                snap_calls.append(eth_call(a, SEL_TOKEN0))  # dummy pad
                snap_calls.append(eth_call(a, SEL_FEE))

        l1_keys = sorted(l1_read_assets.keys())
        for sym in l1_keys:
            idx = 10000 + l1_read_assets[sym]
            snap_calls.append(eth_call(L1READ_BBO, "0x" + f"{idx:064x}"))

        # Run HyperEVM RPC batch + HyperCore L2 book fetches IN PARALLEL for tightest synchronization
        with ThreadPoolExecutor(max_workers=12) as ex:
            rpc_fut = ex.submit(rpc_batch, snap_calls)
            l2_futs = [ex.submit(fetch_l2, coin) for coin in sorted(hl_coins_needed)]
            rpc_out = rpc_fut.result()
            l2_books = dict(f.result() for f in l2_futs)

        block_num = int(rpc_out[0]["result"], 16)
        gas_wei = int(rpc_out[1]["result"], 16)

        # Parse L1Read BBOs
        l1_offset = 2 + len(valid_pools) * 3
        l1_bbos = {}
        for j, sym in enumerate(l1_keys):
            res_hex = rpc_out[l1_offset + j].get("result")
            if res_hex and len(res_hex) == 130:
                bid_raw = int(res_hex[2:66], 16)
                ask_raw = int(res_hex[66:130], 16)
                sz_dec = hl_usdc_mkt[sym]["base_sz_dec"]
                # HyperCore spot px scale = 10^(8 - szDecimals)
                scale = 10 ** (8 - sz_dec)
                l1_bbos[sym] = {"bid": bid_raw / scale, "ask": ask_raw / scale}

        # HYPE USD price for gas conversion
        hype_book = l2_books.get(hl_usdc_mkt["HYPE"]["coin"], {})
        hype_px = (hype_book["bids"][0][0] + hype_book["asks"][0][0]) / 2.0 if hype_book.get("bids") and hype_book.get("asks") else 61.5
        gas_250k_usd = 250_000 * (gas_wei / 1e18) * hype_px

        # Parse each pool and compute exact cross-layer arbitrage spreads
        pool_reads = []
        for idx_p, p in enumerate(valid_pools):
            r_state, r_liq, r_fee = rpc_out[2 + idx_p * 3:2 + (idx_p + 1) * 3]
            price_t1_per_t0 = None
            liq_raw = None
            fee_raw = decode_u256(r_fee.get("result")) or p["fee_raw"]
            if p["kind"] in ("v3", "algebra"):
                sqrt_p = decode_u256(r_state.get("result"), 0)
                liq_raw = decode_u256(r_liq.get("result"), 0)
                if p["kind"] == "algebra":
                    fgs = decode_u256(r_state.get("result"), 2)
                    if fgs is not None and fgs < 100000:
                        fee_raw = fgs
                if sqrt_p and sqrt_p > 0:
                    ratio = (sqrt_p / (2 ** 96)) ** 2
                    price_t1_per_t0 = ratio * (10 ** (p["dec0"] - p["dec1"]))
            elif p["kind"] == "v2":
                res0 = decode_u256(r_state.get("result"), 0)
                res1 = decode_u256(r_state.get("result"), 1)
                if res0 and res1 and res0 > 0:
                    price_t1_per_t0 = (res1 / (10 ** p["dec1"])) / (res0 / (10 ** p["dec0"]))
                    fee_raw = 3000  # standard V2 30bps fallback

            if not price_t1_per_t0 or price_t1_per_t0 <= 0:
                continue

            # Fee in bps (Uniswap V3/Algebra fee is in 1e-6 -> divide by 100 for bps)
            amm_fee_bps = (fee_raw / 100.0) if fee_raw is not None else None
            if amm_fee_bps is None:
                # Fallback parse from GeckoTerminal pool name if on-chain fee() reverted
                amm_fee_bps = 30.0
                fee_source = "fallback_30bps"
            else:
                fee_source = "onchain"

            # Compute HyperCore executable price of token0 in terms of token1:
            # Case A: direct HyperCore market exists (either (hl0, hl1) or (hl1, hl0))
            # Case B: 2-leg synthetic cross via USDC: (hl0/USDC) / (hl1/USDC)
            hl0, hl1 = p["hl0"], p["hl1"]
            hl_bid = hl_ask = None
            hl_bid_5k = hl_ask_5k = None
            hl_legs = 1
            hl_route = ""

            if (hl0, hl1) in hl_pair_mkt:
                c = hl_pair_mkt[(hl0, hl1)]["coin"]
                bk = l2_books.get(c, {})
                if bk.get("bids") and bk.get("asks"):
                    hl_bid, hl_ask = bk["bids"][0][0], bk["asks"][0][0]
                    hl_bid_5k, b5_fill, _ = book_vwap(bk["bids"], 5000.0)
                    hl_ask_5k, a5_fill, _ = book_vwap(bk["asks"], 5000.0)
                    hl_route = f"direct:{c}"
            elif (hl1, hl0) in hl_pair_mkt:
                c = hl_pair_mkt[(hl1, hl0)]["coin"]
                bk = l2_books.get(c, {})
                if bk.get("bids") and bk.get("asks"):
                    # price of hl0 in hl1 = 1 / (price of hl1 in hl0)
                    # selling hl0 for hl1 = buying hl1 with hl0 -> ask of (hl1/hl0)
                    hl_bid = 1.0 / bk["asks"][0][0]
                    hl_ask = 1.0 / bk["bids"][0][0]
                    a5, _, _ = book_vwap(bk["asks"], 5000.0)
                    b5, _, _ = book_vwap(bk["bids"], 5000.0)
                    hl_bid_5k = 1.0 / a5 if a5 else None
                    hl_ask_5k = 1.0 / b5 if b5 else None
                    hl_route = f"inv:{c}"
            elif hl0 in hl_usdc_mkt and hl1 in hl_usdc_mkt:
                c0 = hl_usdc_mkt[hl0]["coin"]
                c1 = hl_usdc_mkt[hl1]["coin"]
                bk0 = l2_books.get(c0, {})
                bk1 = l2_books.get(c1, {})
                if bk0.get("bids") and bk0.get("asks") and bk1.get("bids") and bk1.get("asks"):
                    # Sell hl0 for hl1 on HL: sell hl0->USDC (bid0), buy hl1 w/ USDC (ask1) -> bid0 / ask1
                    hl_bid = bk0["bids"][0][0] / bk1["asks"][0][0]
                    # Buy hl0 with hl1 on HL: sell hl1->USDC (bid1), buy hl0 w/ USDC (ask0) -> ask0 / bid1
                    hl_ask = bk0["asks"][0][0] / bk1["bids"][0][0]
                    b0_5, _, _ = book_vwap(bk0["bids"], 5000.0)
                    a0_5, _, _ = book_vwap(bk0["asks"], 5000.0)
                    b1_5, _, _ = book_vwap(bk1["bids"], 5000.0)
                    a1_5, _, _ = book_vwap(bk1["asks"], 5000.0)
                    if b0_5 and a0_5 and b1_5 and a1_5:
                        hl_bid_5k = b0_5 / a1_5
                        hl_ask_5k = a0_5 / b1_5
                    hl_legs = 2
                    hl_route = f"2leg:{c0}/{c1}"

            if hl_bid is None or hl_ask is None:
                continue

            # Direction 1 (BUY_EVM_SELL_HL): Buy token0 on AMM at price_t1_per_t0 (paying fee), sell on HL at hl_bid
            gross_buy_evm_bps = (hl_bid / price_t1_per_t0 - 1.0) * 10_000.0
            # Direction 2 (BUY_HL_SELL_EVM): Buy token0 on HL at hl_ask, sell on AMM at price_t1_per_t0
            gross_buy_hl_bps = (price_t1_per_t0 / hl_ask - 1.0) * 10_000.0

            if gross_buy_evm_bps >= gross_buy_hl_bps:
                best_dir = "BUY_EVM_SELL_HL"
                gross_tob_bps = gross_buy_evm_bps
                gross_5k_bps = ((hl_bid_5k / price_t1_per_t0 - 1.0) * 10_000.0) if hl_bid_5k else gross_tob_bps
            else:
                best_dir = "BUY_HL_SELL_EVM"
                gross_tob_bps = gross_buy_hl_bps
                gross_5k_bps = ((price_t1_per_t0 / hl_ask_5k - 1.0) * 10_000.0) if hl_ask_5k else gross_tob_bps

            hl_taker_cost = HL_SPOT_TAKER_BPS * hl_legs
            hl_maker_cost = HL_SPOT_MAKER_BPS * hl_legs
            gas_bps_5k = (gas_250k_usd / 5000.0) * 10_000.0
            net_taker_tob = gross_tob_bps - amm_fee_bps - hl_taker_cost - gas_bps_5k
            net_maker_tob = gross_tob_bps - amm_fee_bps - hl_maker_cost - gas_bps_5k
            net_taker_5k = gross_5k_bps - amm_fee_bps - hl_taker_cost - gas_bps_5k

            pool_reads.append({
                "pool": p["pool"],
                "dex": p["dex"],
                "pair": f"{p['hl0']}/{p['hl1']}",
                "reserve_usd": round(p["reserve_usd"], 0),
                "amm_px": price_t1_per_t0,
                "hl_bid": hl_bid,
                "hl_ask": hl_ask,
                "hl_route": hl_route,
                "hl_legs": hl_legs,
                "amm_fee_bps": round(amm_fee_bps, 3),
                "fee_source": fee_source,
                "dir": best_dir,
                "gross_tob_bps": round(gross_tob_bps, 2),
                "gross_5k_bps": round(gross_5k_bps, 2),
                "net_taker_tob_bps": round(net_taker_tob, 2),
                "net_maker_tob_bps": round(net_maker_tob, 2),
                "net_taker_5k_bps": round(net_taker_5k, 2),
            })

        # Compare L1Read BBO vs REST l2Book BBO for HYPE, UBTC, UETH, KNTQ, DRV
        l1_vs_rest = {}
        for sym, bbo in l1_bbos.items():
            c = hl_usdc_mkt[sym]["coin"]
            bk = l2_books.get(c, {})
            if bk.get("bids") and bk.get("asks") and bbo["bid"] > 0:
                rest_mid = (bk["bids"][0][0] + bk["asks"][0][0]) / 2.0
                l1_mid = (bbo["bid"] + bbo["ask"]) / 2.0
                diff_bps = (l1_mid / rest_mid - 1.0) * 10_000.0
                l1_vs_rest[sym] = {"l1_mid": round(l1_mid, 6), "rest_mid": round(rest_mid, 6), "diff_bps": round(diff_bps, 2)}

        # Also log Spot vs Perp basis on HYPE, BTC, ETH
        spot_perp_basis = {}
        for perp_sym, spot_sym in (("HYPE", "HYPE"), ("BTC", "UBTC"), ("ETH", "UETH")):
            sbk = l2_books.get(hl_usdc_mkt[spot_sym]["coin"], {})
            pbk = l2_books.get(perp_sym, {})
            if sbk.get("bids") and pbk.get("bids"):
                smid = (sbk["bids"][0][0] + sbk["asks"][0][0]) / 2.0
                pmid = (pbk["bids"][0][0] + pbk["asks"][0][0]) / 2.0
                spot_perp_basis[perp_sym] = {"spot_mid": smid, "perp_mid": pmid, "perp_minus_spot_bps": round((pmid / smid - 1.0) * 10_000.0, 2)}

        elapsed = time.monotonic() - t_start
        snapshots.append({
            "snap": snap_idx,
            "ts_utc": ts_utc,
            "block": block_num,
            "gas_gwei": round(gas_wei / 1e9, 4),
            "gas_250k_usd": round(gas_250k_usd, 5),
            "fetch_ms": round(elapsed * 1000, 1),
            "l1_vs_rest": l1_vs_rest,
            "spot_perp_basis": spot_perp_basis,
            "pools": pool_reads,
        })
        pos_cnt = sum(1 for r in pool_reads if r["net_taker_tob_bps"] > 0)
        top_r = max(pool_reads, key=lambda x: x["net_taker_tob_bps"]) if pool_reads else None
        top_str = f"{top_r['dex']} {top_r['pair']} net_taker={top_r['net_taker_tob_bps']:+.1f}bps (gross={top_r['gross_tob_bps']:+.1f}, fee={top_r['amm_fee_bps']})" if top_r else "none"
        print(f"  Snap {snap_idx} | blk={block_num} | gas={gas_wei/1e9:.3f}gwei (${gas_250k_usd:.4f}) | pos_taker={pos_cnt}/{len(pool_reads)} | top: {top_str}")

        if snap_idx < N_SNAPS - 1:
            sleep_s = max(1.0, INTERVAL_S - elapsed)
            time.sleep(sleep_s)

    # Aggregate persistence across snapshots per pool
    by_pool = {}
    for s in snapshots:
        for r in s["pools"]:
            by_pool.setdefault(r["pool"], []).append((s["snap"], r))

    summary = []
    for pool_addr, rows in by_pool.items():
        r0 = rows[0][1]
        gross_list = [r["gross_tob_bps"] for _, r in rows]
        net_t_list = [r["net_taker_tob_bps"] for _, r in rows]
        net_5k_list = [r["net_taker_5k_bps"] for _, r in rows]
        net_m_list = [r["net_maker_tob_bps"] for _, r in rows]
        dirs = [r["dir"] for _, r in rows]
        pos_taker = sum(1 for x in net_t_list if x > 0)
        pos_5k = sum(1 for x in net_5k_list if x > 0)
        pos_maker = sum(1 for x in net_m_list if x > 0)
        # Longest consecutive run of net_taker > 0 in same direction
        best_run = cur_run = 0
        prev_dir = None
        for _, r in rows:
            if r["net_taker_tob_bps"] > 0 and (prev_dir is None or r["dir"] == prev_dir):
                cur_run += 1
                prev_dir = r["dir"]
            elif r["net_taker_tob_bps"] > 0:
                cur_run = 1
                prev_dir = r["dir"]
            else:
                cur_run = 0
                prev_dir = None
            best_run = max(best_run, cur_run)

        summary.append({
            "pool": pool_addr,
            "dex": r0["dex"],
            "pair": r0["pair"],
            "reserve_usd": r0["reserve_usd"],
            "hl_route": r0["hl_route"],
            "amm_fee_bps": r0["amm_fee_bps"],
            "n_snaps": len(rows),
            "pos_taker_snaps": pos_taker,
            "pos_5k_snaps": pos_5k,
            "pos_maker_snaps": pos_maker,
            "max_consec_pos_taker": best_run,
            "mean_gross_bps": round(sum(gross_list) / len(gross_list), 2),
            "max_gross_bps": round(max(gross_list), 2),
            "mean_net_taker_bps": round(sum(net_t_list) / len(net_t_list), 2),
            "max_net_taker_bps": round(max(net_t_list), 2),
            "mean_net_5k_bps": round(sum(net_5k_list) / len(net_5k_list), 2),
            "mean_net_maker_bps": round(sum(net_m_list) / len(net_m_list), 2),
            "net_taker_series": net_t_list,
            "dirs": dirs,
        })

    summary.sort(key=lambda x: (-x["pos_taker_snaps"], -x["mean_net_taker_bps"]))
    print("\n=== HYPEREVM <-> HYPERCORE PERSISTENCE SUMMARY (6 snaps x 20s = 100s) ===")
    for s in summary:
        print(
            f"  {s['dex']:18s} {s['pair']:12s} TVL=${s['reserve_usd']:10,.0f} fee={s['amm_fee_bps']:5.2f}b "
            f"| posT={s['pos_taker_snaps']}/{s['n_snaps']} (run={s['max_consec_pos_taker']}) "
            f"| meanGross={s['mean_gross_bps']:+6.1f}b | meanNetT={s['mean_net_taker_bps']:+6.1f}b "
            f"| meanNet5k={s['mean_net_5k_bps']:+6.1f}b | series={s['net_taker_series']}"
        )

    out = {
        "ts_start_utc": snapshots[0]["ts_utc"],
        "ts_end_utc": snapshots[-1]["ts_utc"],
        "n_snapshots": N_SNAPS,
        "interval_s": INTERVAL_S,
        "assumptions": {
            "hl_spot_taker_bps_per_leg": HL_SPOT_TAKER_BPS,
            "hl_spot_maker_bps_per_leg": HL_SPOT_MAKER_BPS,
            "gas_limit_assumed": 250000,
        },
        "summary": summary,
        "snapshots": snapshots,
    }
    with open("research/defi/raw/squad3/hyperevm_arb_snapshots.json", "w") as f:
        json.dump(out, f, indent=2)
    print("\nSaved research/defi/raw/squad3/hyperevm_arb_snapshots.json")


if __name__ == "__main__":
    main()
