#!/usr/bin/env python3
"""
Squad 4 Track 3: Long-Tail CEX (Gate.io / Binance / MEXC) <-> On-Chain AMM DEX Dislocations
Chains: Base, Arbitrum, Solana, Sonic, HyperEVM ($5M-$500M mcap tokens).
Combines DexScreener batch API + DIRECT ON-CHAIN EVM RPC (slot0/getReserves/fee/eth_gasPrice)
+ Gate.io live L2 orderbooks + Binance & MEXC bookTickers across 10 consecutive snapshots (~110s).
"""
import concurrent.futures
import datetime
import json
import math
import os
import statistics
import time
import urllib.error
import urllib.parse
import urllib.request

RAW_DIR = "research/defi/raw/squad4"
os.makedirs(RAW_DIR, exist_ok=True)
UA = "rust-crypto-mm-research/0.1"

EVM_RPCS = {
    "base": "https://mainnet.base.org",
    "arbitrum": "https://arb1.arbitrum.io/rpc",
    "sonic": "https://rpc.soniclabs.com",
    "hyperevm": "https://rpc.hyperliquid.xyz/evm",
}

NATIVE_GAS_TOKEN = {
    "base": "ETH",
    "arbitrum": "ETH",
    "sonic": "S",
    "hyperevm": "HYPE",
    "solana": "SOL",
}

# Candidate mid/small-cap ecosystem tokens across Base, Arbitrum, Solana, Sonic, HyperEVM
CANDIDATE_TOKENS = [
    # Base
    ("AERO", "base"), ("VIRTUAL", "base"), ("BRETT", "base"), ("MORPHO", "base"),
    ("WELL", "base"), ("DEGEN", "base"), ("TOSHI", "base"), ("ZORA", "base"),
    ("KAITO", "base"), ("VVV", "base"), ("CLANKER", "base"), ("B3", "base"),
    ("AVNT", "base"), ("MIGGLES", "base"), ("BNKR", "base"), ("AWE", "base"),
    ("PROMPT", "base"), ("FLOCK", "base"), ("EDGE", "base"), ("COOKIE", "base"),
    # Arbitrum
    ("GMX", "arbitrum"), ("PENDLE", "arbitrum"), ("ARB", "arbitrum"), ("MAGIC", "arbitrum"),
    ("RDNT", "arbitrum"), ("GRAIL", "arbitrum"), ("GNS", "arbitrum"), ("LPT", "arbitrum"),
    ("SYN", "arbitrum"), ("DOLO", "arbitrum"), ("VRTX", "arbitrum"), ("BOOP", "arbitrum"),
    ("XAI", "arbitrum"), ("ZRO", "arbitrum"), ("ANIME", "arbitrum"), ("WELL", "arbitrum"),
    # Solana
    ("JUP", "solana"), ("RAY", "solana"), ("KMNO", "solana"), ("JTO", "solana"),
    ("PYTH", "solana"), ("ORCA", "solana"), ("DRIFT", "solana"), ("WIF", "solana"),
    ("PENGU", "solana"), ("FARTCOIN", "solana"), ("POPCAT", "solana"), ("MEW", "solana"),
    ("TNSR", "solana"), ("CLOUD", "solana"), ("W", "solana"), ("MET", "solana"),
    ("PNUT", "solana"), ("GOAT", "solana"), ("ACT", "solana"), ("GRASS", "solana"),
    ("MOODENG", "solana"), ("BOME", "solana"), ("AI16Z", "solana"), ("PIPPIN", "solana"),
    ("USELESS", "solana"), ("SAROS", "solana"), ("SPX", "solana"),
    # Sonic
    ("S", "sonic"), ("SHADOW", "sonic"), ("BEETS", "sonic"), ("ANON", "sonic"),
    ("SWPX", "sonic"), ("EQUAL", "sonic"), ("METRO", "sonic"), ("EGGS", "sonic"),
    ("WAGMI", "sonic"), ("GOGLZ", "sonic"),
    # HyperEVM
    ("PURR", "hyperevm"), ("HFUN", "hyperevm"), ("JEFF", "hyperevm"), ("BUDDY", "hyperevm"),
    ("KITTEN", "hyperevm"), ("PIP", "hyperevm"), ("USOL", "hyperevm"), ("FEUSD", "hyperevm"),
    ("HSTR", "hyperevm"), ("LIQD", "hyperevm"), ("RUB", "hyperevm"), ("HYP", "hyperevm"),
]

VALID_QUOTES = {"USDC", "USDT", "USDBC", "USDC.E", "WETH", "ETH", "SOL", "WSOL", "WS", "WHYPE"}
STABLE_QUOTES = {"USDC", "USDT", "USDBC", "USDC.E"}


def http_json(url, payload=None, timeout=10, retries=2):
    headers = {"User-Agent": UA, "Accept": "application/json"}
    data = None
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    last_err = None
    for attempt in range(retries + 1):
        req = urllib.request.Request(url, data=data, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            last_err = f"HTTP {e.code}: {e.read()[:120].decode('utf-8', 'replace')}"
            if e.code in (429, 500, 502, 503, 504) and attempt < retries:
                time.sleep(0.6 * (attempt + 1))
                continue
            raise RuntimeError(last_err)
        except Exception as e:
            last_err = f"{type(e).__name__}: {e}"
            if attempt < retries:
                time.sleep(0.4 * (attempt + 1))
                continue
            raise RuntimeError(last_err)
    raise RuntimeError(last_err)


def sf(v):
    if v is None:
        return None
    try:
        x = float(v)
        return x if math.isfinite(x) else None
    except Exception:
        return None


def evm_call(rpc_url, to_addr, data_hex, timeout=6):
    res = http_json(
        rpc_url,
        payload={
            "jsonrpc": "2.0",
            "id": 1,
            "method": "eth_call",
            "params": [{"to": to_addr, "data": data_hex}, "latest"],
        },
        timeout=timeout,
        retries=1,
    )
    if "error" in res or not res.get("result") or res["result"] == "0x":
        return None
    return res["result"]


def evm_gas_price_gwei(rpc_url):
    try:
        res = http_json(rpc_url, payload={"jsonrpc": "2.0", "id": 1, "method": "eth_gasPrice", "params": []}, timeout=6, retries=1)
        wei = int(res["result"], 16)
        return wei / 1e9
    except Exception:
        return None


def probe_evm_pool_onchain(chain, pool_addr, base_addr, quote_addr):
    """Detect whether EVM pool supports UniV3/AeroCL slot0() or UniV2 getReserves(), and read fee & decimals."""
    rpc = EVM_RPCS.get(chain)
    if not rpc or not pool_addr.startswith("0x") or len(pool_addr) != 42:
        return None
    try:
        t0_raw = evm_call(rpc, pool_addr, "0x0dfe1681")  # token0()
        t1_raw = evm_call(rpc, pool_addr, "0xd21220a7")  # token1()
        if not t0_raw or not t1_raw or len(t0_raw) < 66 or len(t1_raw) < 66:
            return None
        t0 = "0x" + t0_raw[-40:].lower()
        t1 = "0x" + t1_raw[-40:].lower()
        d0_raw = evm_call(rpc, t0, "0x313ce567")  # decimals()
        d1_raw = evm_call(rpc, t1, "0x313ce567")
        if not d0_raw or not d1_raw:
            return None
        d0 = int(d0_raw, 16)
        d1 = int(d1_raw, 16)
        base_is_t0 = (t0 == base_addr.lower())
        if not base_is_t0 and t1 != base_addr.lower():
            return None

        # Try fee() (UniV3 / Aero CL / Shadow CL / HyperSwap V3)
        fee_bps = None
        fee_raw = evm_call(rpc, pool_addr, "0xddca3f43")  # fee()
        if fee_raw and len(fee_raw) >= 66:
            fee_pips = int(fee_raw, 16)
            if 0 < fee_pips <= 100_000:
                fee_bps = round(fee_pips / 100.0, 2)

        # Try slot0() (UniV3 / Slipstream)
        s0 = evm_call(rpc, pool_addr, "0x3850c7bd")  # slot0()
        if s0 and len(s0) >= 66:
            sqrt_p = int(s0[2:66], 16)
            if sqrt_p > 0:
                return {
                    "kind": "v3_slot0",
                    "t0": t0, "t1": t1, "d0": d0, "d1": d1,
                    "base_is_t0": base_is_t0,
                    "fee_bps_onchain": fee_bps,
                }

        # Try Algebra globalState() (Camelot v3 / Algebra)
        gs = evm_call(rpc, pool_addr, "0xe76c01e4")  # globalState()
        if gs and len(gs) >= 194:
            sqrt_p = int(gs[2:66], 16)
            alg_fee = int(gs[130:194], 16)
            if sqrt_p > 0:
                return {
                    "kind": "algebra_globalState",
                    "t0": t0, "t1": t1, "d0": d0, "d1": d1,
                    "base_is_t0": base_is_t0,
                    "fee_bps_onchain": round(alg_fee / 100.0, 2) if 0 < alg_fee <= 100_000 else fee_bps,
                }

        # Try V2 getReserves()
        gr = evm_call(rpc, pool_addr, "0x0902f1ac")
        if gr and len(gr) >= 130:
            r0 = int(gr[2:66], 16)
            r1 = int(gr[66:130], 16)
            if r0 > 0 and r1 > 0:
                return {
                    "kind": "v2_reserves",
                    "t0": t0, "t1": t1, "d0": d0, "d1": d1,
                    "base_is_t0": base_is_t0,
                    "fee_bps_onchain": fee_bps or 30.0,
                }
        return None
    except Exception:
        return None


def read_evm_pool_price(chain, pool_addr, meta, quote_usd_px):
    """Read live on-chain mid price (USD) directly from EVM RPC."""
    rpc = EVM_RPCS.get(chain)
    if not rpc or not meta or not quote_usd_px:
        return None
    try:
        kind = meta["kind"]
        if kind == "v3_slot0":
            raw = evm_call(rpc, pool_addr, "0x3850c7bd", timeout=5)
            if not raw or len(raw) < 66:
                return None
            sqrt_p = int(raw[2:66], 16)
            if sqrt_p <= 0:
                return None
            p1_per_0 = (sqrt_p / (2 ** 96)) ** 2 * (10 ** (meta["d0"] - meta["d1"]))
            px_in_quote = p1_per_0 if meta["base_is_t0"] else (1.0 / p1_per_0)
            return px_in_quote * quote_usd_px
        elif kind == "algebra_globalState":
            raw = evm_call(rpc, pool_addr, "0xe76c01e4", timeout=5)
            if not raw or len(raw) < 66:
                return None
            sqrt_p = int(raw[2:66], 16)
            if sqrt_p <= 0:
                return None
            p1_per_0 = (sqrt_p / (2 ** 96)) ** 2 * (10 ** (meta["d0"] - meta["d1"]))
            px_in_quote = p1_per_0 if meta["base_is_t0"] else (1.0 / p1_per_0)
            return px_in_quote * quote_usd_px
        elif kind == "v2_reserves":
            raw = evm_call(rpc, pool_addr, "0x0902f1ac", timeout=5)
            if not raw or len(raw) < 130:
                return None
            r0 = int(raw[2:66], 16) / (10 ** meta["d0"])
            r1 = int(raw[66:130], 16) / (10 ** meta["d1"])
            if r0 <= 0 or r1 <= 0:
                return None
            p1_per_0 = r1 / r0
            px_in_quote = p1_per_0 if meta["base_is_t0"] else (1.0 / p1_per_0)
            return px_in_quote * quote_usd_px
    except Exception:
        return None
    return None


def fetch_all_cex_tickers():
    out = {"gate": {}, "binance": {}, "mexc": {}, "errors": []}

    def _gate():
        d = http_json("https://api.gateio.ws/api/v4/spot/tickers", timeout=12)
        m = {}
        for r in d:
            p = r.get("currency_pair", "")
            if p.endswith("_USDT"):
                b, a = sf(r.get("highest_bid")), sf(r.get("lowest_ask"))
                vol = sf(r.get("quote_volume")) or 0.0
                if b and a and b > 0 and a > 0:
                    m[p[:-5]] = {"bid": b, "ask": a, "mid": 0.5 * (b + a), "vol24": vol}
        return m

    def _binance():
        bt = http_json("https://api.binance.com/api/v3/ticker/bookTicker", timeout=10)
        t24 = http_json("https://api.binance.com/api/v3/ticker/24hr", timeout=12)
        vmap = {r["symbol"]: sf(r.get("quoteVolume")) or 0.0 for r in t24 if r.get("symbol", "").endswith("USDT")}
        m = {}
        for r in bt:
            s = r.get("symbol", "")
            if s.endswith("USDT"):
                b, a = sf(r.get("bidPrice")), sf(r.get("askPrice"))
                if b and a and b > 0 and a > 0:
                    m[s[:-4]] = {"bid": b, "ask": a, "mid": 0.5 * (b + a), "vol24": vmap.get(s, 0.0)}
        return m

    def _mexc():
        bt = http_json("https://api.mexc.com/api/v3/ticker/bookTicker", timeout=10)
        m = {}
        for r in bt:
            s = r.get("symbol", "")
            if s.endswith("USDT"):
                b, a = sf(r.get("bidPrice")), sf(r.get("askPrice"))
                if b and a and b > 0 and a > 0:
                    m[s[:-4]] = {"bid": b, "ask": a, "mid": 0.5 * (b + a)}
        return m

    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as ex:
        futs = {"gate": ex.submit(_gate), "binance": ex.submit(_binance), "mexc": ex.submit(_mexc)}
        for k, f in futs.items():
            try:
                out[k] = f.result()
            except Exception as e:
                out["errors"].append(f"{k}:{e}")
    return out


def fetch_gate_ob_impact(sym):
    """Fetch Gate.io spot L2 orderbook (limit=25) and compute walk-the-book impact for $1k, $5k, $10k."""
    try:
        ob = http_json(f"https://api.gateio.ws/api/v4/spot/order_book?currency_pair={sym}_USDT&limit=25", timeout=7)
        bids = [(float(p), float(s)) for p, s in ob.get("bids", [])]
        asks = [(float(p), float(s)) for p, s in ob.get("asks", [])]
        if not bids or not asks:
            return None
        b0, a0 = bids[0][0], asks[0][0]
        mid = 0.5 * (b0 + a0)
        spr_bps = (a0 - b0) / mid * 1e4

        def walk(levels, side, usd_target):
            rem = usd_target
            tot_base = 0.0
            tot_usd = 0.0
            for px, sz in levels:
                lvl_usd = px * sz
                take = min(rem, lvl_usd)
                tot_usd += take
                tot_base += take / px
                rem -= take
                if rem <= 1e-6:
                    break
            if rem > usd_target * 0.05 or tot_base <= 0:
                return None  # insufficient book depth in top 25
            vwap = tot_usd / tot_base
            if side == "buy":
                return round((vwap - mid) / mid * 1e4, 2)
            else:
                return round((mid - vwap) / mid * 1e4, 2)

        return {
            "bid": b0, "ask": a0, "mid": mid, "spread_bps": round(spr_bps, 2),
            "buy_1k_bps": walk(asks, "buy", 1000.0),
            "sell_1k_bps": walk(bids, "sell", 1000.0),
            "buy_5k_bps": walk(asks, "buy", 5000.0),
            "sell_5k_bps": walk(bids, "sell", 5000.0),
            "buy_10k_bps": walk(asks, "buy", 10000.0),
            "sell_10k_bps": walk(bids, "sell", 10000.0),
        }
    except Exception:
        return None


def infer_dex_fee_bps(dex_id, labels, onchain_fee_bps):
    if onchain_fee_bps is not None:
        return onchain_fee_bps, "onchain_fee()"
    lbls = " ".join(labels or []).lower()
    if "0.01" in lbls or "1bp" in lbls:
        return 1.0, "label"
    if "0.05" in lbls or "5bp" in lbls:
        return 5.0, "label"
    if "0.25" in lbls or "25bp" in lbls:
        return 25.0, "label"
    if "0.3" in lbls or "30bp" in lbls:
        return 30.0, "label"
    if "1%" in lbls or "100bp" in lbls:
        return 100.0, "label"
    # Protocol typical default [ASSUMPTION]
    d = (dex_id or "").lower()
    if d in ("raydium", "orca", "meteora"):
        return 25.0, "assumption_solana_clmm_25bps"
    if "aerodrome" in d or "shadow" in d:
        return 30.0, "assumption_ve33_30bps"
    return 30.0, "assumption_default_30bps"


def main():
    t_start_utc = datetime.datetime.now(datetime.timezone.utc).isoformat()
    print(f"[{t_start_utc}] Starting Track 3: Long-Tail CEX <-> On-Chain AMM DEX Dislocations...")

    # 1. Fetch CEX universe
    cex_init = fetch_all_cex_tickers()
    print(f"CEX universe: Gate={len(cex_init['gate'])}, Binance={len(cex_init['binance'])}, MEXC={len(cex_init['mexc'])}, errs={cex_init['errors']}")

    # 2. Match candidate tokens on DexScreener across Base, Arbitrum, Solana, Sonic, HyperEVM
    matched = []
    seen_pairs = set()

    def search_one(item):
        sym, chain = item
        g = cex_init["gate"].get(sym)
        b = cex_init["binance"].get(sym)
        m = cex_init["mexc"].get(sym)
        if not g:  # require Gate.io spot so we have live Gate L2 depth
            return None
        cex_mid = b["mid"] if b else g["mid"]
        cex_vol = max(g.get("vol24", 0), (b or {}).get("vol24", 0))
        if cex_vol < 50_000:
            return None
        try:
            q = urllib.parse.quote(f"{sym} {chain}")
            res = http_json(f"https://api.dexscreener.com/latest/dex/search?q={q}", timeout=10)
            best = None
            for p in res.get("pairs") or []:
                if p.get("chainId") != chain:
                    continue
                bt = p.get("baseToken") or {}
                qt = p.get("quoteToken") or {}
                if (bt.get("symbol") or "").upper() != sym:
                    continue
                qsym = (qt.get("symbol") or "").upper()
                if qsym not in VALID_QUOTES:
                    continue
                px = sf(p.get("priceUsd"))
                liq = sf((p.get("liquidity") or {}).get("usd")) or 0.0
                vol24 = sf((p.get("volume") or {}).get("h24")) or 0.0
                mcap = sf(p.get("marketCap")) or sf(p.get("fdv"))
                if not px or px <= 0:
                    continue
                if abs(px - cex_mid) / cex_mid > 0.12:
                    continue  # filter ticker collisions / stale dead pools
                if liq < 80_000 or vol24 < 30_000:
                    continue
                # Enforce $5M - $500M mcap filter (allow slight edge up to $650M if needed? Strict $5M-$500M!)
                if mcap is not None and not (5_000_000 <= mcap <= 500_000_000):
                    continue
                score = vol24 * 0.6 + liq * 0.4
                if best is None or score > best[0]:
                    best = (score, p)
            if not best:
                return None
            p = best[1]
            return {
                "symbol": sym,
                "chain": chain,
                "dex_id": p.get("dexId"),
                "labels": p.get("labels") or [],
                "pair_address": p.get("pairAddress"),
                "base_address": p["baseToken"]["address"],
                "quote_symbol": p["quoteToken"]["symbol"].upper(),
                "quote_address": p["quoteToken"]["address"],
                "mcap_usd": round(sf(p.get("marketCap")) or sf(p.get("fdv")) or 0, 0),
                "mcap_src": "marketCap" if sf(p.get("marketCap")) else "fdv",
                "dex_liq_usd": round(sf((p.get("liquidity") or {}).get("usd")) or 0, 0),
                "dex_vol24_usd": round(sf((p.get("volume") or {}).get("h24")) or 0, 0),
                "gate_vol24_usd": round(g.get("vol24", 0), 0),
                "binance_listed": bool(b),
                "binance_vol24_usd": round((b or {}).get("vol24", 0), 0),
                "mexc_listed": bool(m),
                "init_dex_px": sf(p.get("priceUsd")),
                "init_cex_mid": cex_mid,
            }
        except Exception:
            return None

    # Polite concurrency for DexScreener search (limit 4 workers)
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
        for res in ex.map(search_one, CANDIDATE_TOKENS):
            if res and (res["symbol"], res["chain"]) not in seen_pairs:
                seen_pairs.add((res["symbol"], res["chain"]))
                matched.append(res)

    # Deduplicate by symbol (keep best chain or allow up to 24 balanced across chains)
    by_chain = {}
    for m in sorted(matched, key=lambda x: x["dex_vol24_usd"], reverse=True):
        by_chain.setdefault(m["chain"], []).append(m)

    selected = []
    used_syms = set()
    # Take up to 7 per chain, prioritize multi-chain coverage
    for cap_round in range(8):
        for ch in ["base", "arbitrum", "solana", "sonic", "hyperevm"]:
            lst = by_chain.get(ch, [])
            if cap_round < len(lst):
                cand = lst[cap_round]
                if cand["symbol"] not in used_syms and len(selected) < 24:
                    used_syms.add(cand["symbol"])
                    selected.append(cand)

    print(f"\nMatched {len(matched)} pools ($5M-$500M mcap); selected {len(selected)} pairs across chains:")
    for ch in ["base", "arbitrum", "solana", "sonic", "hyperevm"]:
        cnt = sum(1 for x in selected if x["chain"] == ch)
        print(f"  {ch:10s}: {cnt} pairs -> {[x['symbol'] for x in selected if x['chain'] == ch]}")

    # 3. Probe direct on-chain EVM RPC capability for all selected EVM pools
    print("\nProbing direct on-chain EVM RPC slot0/getReserves/fee()...")
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
        futs = {
            ex.submit(probe_evm_pool_onchain, m["chain"], m["pair_address"], m["base_address"], m["quote_address"]): m
            for m in selected if m["chain"] in EVM_RPCS
        }
        for fut, m in futs.items():
            oc = fut.result()
            m["onchain_meta"] = oc
            fee_bps, fee_src = infer_dex_fee_bps(m["dex_id"], m["labels"], oc["fee_bps_onchain"] if oc else None)
            m["dex_fee_bps"] = fee_bps
            m["dex_fee_src"] = fee_src
    for m in selected:
        if m["chain"] not in EVM_RPCS:
            m["onchain_meta"] = None
            fee_bps, fee_src = infer_dex_fee_bps(m["dex_id"], m["labels"], None)
            m["dex_fee_bps"] = fee_bps
            m["dex_fee_src"] = fee_src

    oc_ok = sum(1 for m in selected if m.get("onchain_meta"))
    print(f"Direct EVM RPC verified on {oc_ok}/{sum(1 for m in selected if m['chain'] in EVM_RPCS)} EVM pools!")
    for m in selected:
        kind = m["onchain_meta"]["kind"] if m.get("onchain_meta") else "dexscreener_only"
        print(f"  {m['symbol']:10s} {m['chain']:9s} {m['dex_id']:14s} mcap=${m['mcap_usd']/1e6:5.1f}M liq=${m['dex_liq_usd']/1e3:6.0f}k vol=${m['dex_vol24_usd']/1e3:6.0f}k fee={m['dex_fee_bps']:4.1f}bp({m['dex_fee_src']}) rpc={kind}")

    # Measure live EVM gas prices
    gas_gwei = {ch: evm_gas_price_gwei(rpc) for ch, rpc in EVM_RPCS.items()}
    print("Live EVM gas prices (gwei):", gas_gwei)

    # Save pair catalog
    with open(os.path.join(RAW_DIR, "cex_dex_pairs.json"), "w") as f:
        json.dump({
            "timestamp_utc": t_start_utc,
            "gas_gwei": gas_gwei,
            "n_selected": len(selected),
            "pairs": selected,
        }, f, indent=2)

    # 4. Run 10 consecutive live snapshots spaced ~12s apart (~110-120s total)
    N_SNAPS = 10
    INTERVAL_S = 12.0
    snap_path = os.path.join(RAW_DIR, "cex_dex_snapshots.jsonl")
    snapshots = []

    # Group pairs by chain for batch DexScreener /latest/dex/pairs/{chain}/{addrs}
    pairs_by_chain = {}
    for m in selected:
        pairs_by_chain.setdefault(m["chain"], []).append(m)

    def fetch_ds_chain(chain, ms):
        addrs = ",".join(m["pair_address"] for m in ms)
        try:
            d = http_json(f"https://api.dexscreener.com/latest/dex/pairs/{chain}/{addrs}", timeout=10)
            out = {}
            for p in d.get("pairs") or []:
                pa = (p.get("pairAddress") or "").lower()
                out[pa] = {
                    "priceUsd": sf(p.get("priceUsd")),
                    "liq_usd": sf((p.get("liquidity") or {}).get("usd")),
                    "vol_h24": sf((p.get("volume") or {}).get("h24")),
                }
            return chain, out, None
        except Exception as e:
            return chain, {}, str(e)

    def get_quote_usd(qsym, cex_refs):
        if qsym in STABLE_QUOTES:
            return 1.0
        lookup = {"WETH": "ETH", "ETH": "ETH", "WSOL": "SOL", "SOL": "SOL", "WS": "S", "WHYPE": "HYPE"}.get(qsym, qsym)
        if lookup in cex_refs["binance"]:
            return cex_refs["binance"][lookup]["mid"]
        if lookup in cex_refs["gate"]:
            return cex_refs["gate"][lookup]["mid"]
        return None

    with open(snap_path, "w") as out_f:
        for s_idx in range(N_SNAPS):
            t0 = time.monotonic()
            ts_utc = datetime.datetime.now(datetime.timezone.utc).isoformat()
            ds_map = {}
            gate_obs = {}
            onchain_pxs = {}
            errs = []

            with concurrent.futures.ThreadPoolExecutor(max_workers=12) as ex:
                cex_fut = ex.submit(fetch_all_cex_tickers)
                ds_futs = [ex.submit(fetch_ds_chain, ch, ms) for ch, ms in pairs_by_chain.items()]
                ob_futs = {ex.submit(fetch_gate_ob_impact, m["symbol"]): m["symbol"] for m in selected}

                cex_refs = cex_fut.result()
                for df in ds_futs:
                    ch, dmap, err = df.result()
                    if err:
                        errs.append(f"ds:{ch}:{err}")
                    else:
                        ds_map[ch] = dmap
                for of, sym in ob_futs.items():
                    gate_obs[sym] = of.result()

                # Direct EVM RPC reads right alongside CEX!
                rpc_futs = {}
                for m in selected:
                    if m.get("onchain_meta"):
                        q_usd = get_quote_usd(m["quote_symbol"], cex_refs)
                        rpc_futs[ex.submit(read_evm_pool_price, m["chain"], m["pair_address"], m["onchain_meta"], q_usd)] = (m["symbol"], m["chain"])
                for rf, key in rpc_futs.items():
                    onchain_pxs[key] = rf.result()

            rows = {}
            for m in selected:
                sym, ch = m["symbol"], m["chain"]
                key_str = f"{sym}@{ch}"
                g_ob = gate_obs.get(sym)
                b_tk = cex_refs["binance"].get(sym)
                m_tk = cex_refs["mexc"].get(sym)
                g_tk = cex_refs["gate"].get(sym)
                # Primary CEX reference: Binance if listed else Gate L2 mid
                cex_mid = b_tk["mid"] if b_tk else (g_ob["mid"] if g_ob else (g_tk["mid"] if g_tk else None))
                cex_src = "binance" if b_tk else ("gate_ob" if g_ob else "gate")
                ds_info = ds_map.get(ch, {}).get(m["pair_address"].lower(), {})
                ds_px = ds_info.get("priceUsd")
                oc_px = onchain_pxs.get((sym, ch))
                # Use direct on-chain RPC price as primary ground truth when available, else DexScreener
                dex_px = oc_px if oc_px else ds_px
                dex_src = "onchain_rpc" if oc_px else "dexscreener"

                basis_oc = round((oc_px - cex_mid) / cex_mid * 1e4, 2) if (oc_px and cex_mid and cex_mid > 0) else None
                basis_ds = round((ds_px - cex_mid) / cex_mid * 1e4, 2) if (ds_px and cex_mid and cex_mid > 0) else None
                basis_best = basis_oc if basis_oc is not None else basis_ds

                rows[key_str] = {
                    "cex_src": cex_src,
                    "cex_mid": cex_mid,
                    "gate_ob": g_ob,
                    "binance_mid": b_tk["mid"] if b_tk else None,
                    "mexc_mid": m_tk["mid"] if m_tk else None,
                    "ds_px": ds_px,
                    "oc_px": oc_px,
                    "dex_src": dex_src,
                    "dex_px": dex_px,
                    "basis_oc_bps": basis_oc,
                    "basis_ds_bps": basis_ds,
                    "basis_best_bps": basis_best,
                }

            rec = {
                "snap_idx": s_idx,
                "timestamp_utc": ts_utc,
                "mono_s": round(time.monotonic(), 3),
                "rows": rows,
                "errors": errs,
                "cex_errors": cex_refs["errors"],
            }
            out_f.write(json.dumps(rec) + "\n")
            out_f.flush()
            snapshots.append(rec)
            elapsed = time.monotonic() - t0
            oc_cnt = sum(1 for r in rows.values() if r["oc_px"] is not None)
            ds_cnt = sum(1 for r in rows.values() if r["ds_px"] is not None)
            print(f"  Snap {s_idx+1}/{N_SNAPS} at {ts_utc} ds={ds_cnt}/{len(selected)} oc_rpc={oc_cnt}/{oc_ok} elapsed={elapsed:.2f}s")
            if s_idx < N_SNAPS - 1:
                time.sleep(max(0.5, INTERVAL_S - elapsed))

    # 5. Compute comprehensive empirical stats: basis dist, lag/persistence, net edge at $1k/$5k/$10k
    # Gas cost estimates (USD per swap, assuming ~180k gas on EVM, ~0.0002 SOL priority on Solana)
    eth_px = (cex_init["binance"].get("ETH") or cex_init["gate"].get("ETH") or {}).get("mid", 1450.0)
    sol_px = (cex_init["binance"].get("SOL") or cex_init["gate"].get("SOL") or {}).get("mid", 60.5)
    s_px = (cex_init["binance"].get("S") or cex_init["gate"].get("S") or {}).get("mid", 0.15)
    hype_px = (cex_init["gate"].get("HYPE") or {}).get("mid", 61.5)
    gas_usd_map = {
        "base": round((gas_gwei.get("base") or 0.01) * 1e-9 * 180_000 * eth_px, 4),
        "arbitrum": round((gas_gwei.get("arbitrum") or 0.02) * 1e-9 * 250_000 * eth_px, 4),
        "sonic": round((gas_gwei.get("sonic") or 50.0) * 1e-9 * 200_000 * s_px, 4),
        "hyperevm": round((gas_gwei.get("hyperevm") or 0.2) * 1e-9 * 200_000 * hype_px, 4),
        "solana": round(0.0002 * sol_px, 4),  # ~0.0002 SOL base+moderate priority [ASSUMPTION]
    }

    # CEX fee [ASSUMPTION]: Gate/Binance VIP0-1 taker ~10 bps, maker ~2 bps (we model BOTH taker=10bps and maker=2bps!)
    CEX_TAKER_BPS = 10.0
    CEX_MAKER_BPS = 2.0

    def pct(vals, q):
        if not vals:
            return None
        sv = sorted(vals)
        idx = min(len(sv) - 1, max(0, int(round(q * (len(sv) - 1)))))
        return round(sv[idx], 2)

    pair_stats = []
    impulse_events = []  # CEX moves >20 bps (and >10 bps)

    for m in selected:
        key_str = f"{m['symbol']}@{m['chain']}"
        b_best, b_oc, b_ds = [], [], []
        cex_series, dex_series, ds_series, t_series = [], [], [], []
        cex_imp_1k, cex_imp_5k, cex_imp_10k, gate_sprs = [], [], [], []

        for s in snapshots:
            r = s["rows"].get(key_str, {})
            if r.get("basis_best_bps") is not None:
                b_best.append(r["basis_best_bps"])
            if r.get("basis_oc_bps") is not None:
                b_oc.append(r["basis_oc_bps"])
            if r.get("basis_ds_bps") is not None:
                b_ds.append(r["basis_ds_bps"])
            cex_series.append(r.get("cex_mid"))
            dex_series.append(r.get("dex_px"))
            ds_series.append(r.get("ds_px"))
            t_series.append(s["mono_s"])
            gob = r.get("gate_ob")
            if gob:
                gate_sprs.append(gob["spread_bps"])
                for arr, k1, k2 in [
                    (cex_imp_1k, "buy_1k_bps", "sell_1k_bps"),
                    (cex_imp_5k, "buy_5k_bps", "sell_5k_bps"),
                    (cex_imp_10k, "buy_10k_bps", "sell_10k_bps"),
                ]:
                    v1, v2 = gob.get(k1), gob.get(k2)
                    if v1 is not None and v2 is not None:
                        arr.append(0.5 * (v1 + v2))

        abs_best = [abs(x) for x in b_best]
        abs_oc = [abs(x) for x in b_oc]
        abs_ds = [abs(x) for x in b_ds]

        # DEX price impact approximation: constant-product conservative upper bound = clip / (pool_liq_usd) * 1e4
        # (For a 50/50 pool of TVL L, single-side reserve = L/2, so dx/(L/2) = 2*clip/L; for concentrated v3 active range it is often tighter, so we report 2*clip/L as conservative v2-equivalent impact and note CLMM caveat!)
        liq = max(1.0, m["dex_liq_usd"])
        dex_imp_1k = round(2.0 * 1000.0 / liq * 1e4, 2)
        dex_imp_5k = round(2.0 * 5000.0 / liq * 1e4, 2)
        dex_imp_10k = round(2.0 * 10000.0 / liq * 1e4, 2)

        g_usd = gas_usd_map.get(m["chain"], 0.05)
        gas_1k_bps = round(g_usd / 1000.0 * 1e4, 2)
        gas_5k_bps = round(g_usd / 5000.0 * 1e4, 2)
        gas_10k_bps = round(g_usd / 10000.0 * 1e4, 2)

        c1k = round(statistics.median(cex_imp_1k), 2) if cex_imp_1k else None
        c5k = round(statistics.median(cex_imp_5k), 2) if cex_imp_5k else None
        c10k = round(statistics.median(cex_imp_10k), 2) if cex_imp_10k else None

        p90_abs = pct(abs_best, 0.90)
        p50_abs = pct(abs_best, 0.50)

        # Total round-trip friction (DEX fee + DEX impact + CEX impact + CEX fee + gas)
        # Model both Taker CEX (10bp) and Maker CEX (2bp)
        def net_edge(basis_val, dex_imp, cex_imp, gas_bp, cex_fee):
            if basis_val is None or cex_imp is None:
                return None
            return round(basis_val - m["dex_fee_bps"] - dex_imp - cex_imp - cex_fee - gas_bp, 2)

        # Persistence of basis > (dex_fee + CEX_MAKER_BPS)
        hurdle = m["dex_fee_bps"] + CEX_MAKER_BPS
        above_idx = [i for i, b in enumerate(b_best) if abs(b) > hurdle]
        persist_12s = None
        if above_idx:
            valid = [i for i in above_idx if i + 1 < len(b_best)]
            if valid:
                same_dir = sum(1 for i in valid if abs(b_best[i+1]) > hurdle and (b_best[i] * b_best[i+1] > 0))
                persist_12s = round(same_dir / len(valid) * 100, 1)

        # Lag analysis: detect CEX moves > 20 bps (and > 10 bps) between consecutive snapshots
        for i in range(1, len(cex_series)):
            if cex_series[i] and cex_series[i-1] and dex_series[i-1]:
                cex_ret = (cex_series[i] - cex_series[i-1]) / cex_series[i-1] * 1e4
                if abs(cex_ret) >= 10.0:
                    # measure how many snapshots until dex_px moves >= 50% of cex_ret in same direction
                    catchup_s = None
                    dex_ret_0 = (dex_series[i] - dex_series[i-1]) / dex_series[i-1] * 1e4 if dex_series[i] else None
                    if dex_ret_0 is not None and (dex_ret_0 * cex_ret > 0) and abs(dex_ret_0) >= 0.5 * abs(cex_ret):
                        catchup_s = 0.0
                    else:
                        for j in range(i + 1, len(dex_series)):
                            if dex_series[j]:
                                dr = (dex_series[j] - dex_series[i-1]) / dex_series[i-1] * 1e4
                                if (dr * cex_ret > 0) and abs(dr) >= 0.5 * abs(cex_ret):
                                    catchup_s = round(t_series[j] - t_series[i], 1)
                                    break
                    impulse_events.append({
                        "pair": key_str,
                        "dex_src": "onchain_rpc" if m.get("onchain_meta") else "dexscreener",
                        "dex_fee_bps": m["dex_fee_bps"],
                        "snap_idx": i,
                        "cex_move_bps": round(cex_ret, 2),
                        "dex_same_snap_move_bps": round(dex_ret_0, 2) if dex_ret_0 is not None else None,
                        "catchup_s": catchup_s,  # None means did not catch up before end of window!
                        "window_rem_s": round(t_series[-1] - t_series[i], 1),
                    })

        # Count DEX price updates vs CEX price updates across 9 intervals
        dex_chgs = sum(1 for i in range(1, len(dex_series)) if dex_series[i] and dex_series[i-1] and abs(dex_series[i] - dex_series[i-1]) / dex_series[i-1] > 1e-6)
        cex_chgs = sum(1 for i in range(1, len(cex_series)) if cex_series[i] and cex_series[i-1] and abs(cex_series[i] - cex_series[i-1]) / cex_series[i-1] > 1e-6)

        pair_stats.append({
            "pair": key_str,
            "symbol": m["symbol"],
            "chain": m["chain"],
            "dex_id": m["dex_id"],
            "pair_address": m["pair_address"],
            "mcap_usd": m["mcap_usd"],
            "dex_liq_usd": m["dex_liq_usd"],
            "dex_vol24_usd": m["dex_vol24_usd"],
            "gate_vol24_usd": m["gate_vol24_usd"],
            "binance_listed": m["binance_listed"],
            "dex_src": "onchain_rpc" if m.get("onchain_meta") else "dexscreener",
            "dex_fee_bps": m["dex_fee_bps"],
            "dex_fee_src": m["dex_fee_src"],
            "n_snaps": len(b_best),
            "basis_p50_abs_bps": p50_abs,
            "basis_p90_abs_bps": p90_abs,
            "basis_p99_abs_bps": pct(abs_best, 0.99),
            "basis_signed_p50_bps": pct(b_best, 0.50),
            "basis_oc_p50_abs_bps": pct(abs_oc, 0.50) if abs_oc else None,
            "basis_ds_p50_abs_bps": pct(abs_ds, 0.50) if abs_ds else None,
            "dex_chg_cnt": dex_chgs,
            "cex_chg_cnt": cex_chgs,
            "n_above_hurdle": len(above_idx),
            "persist_12s_pct": persist_12s,
            "gate_spread_p50_bps": round(statistics.median(gate_sprs), 2) if gate_sprs else None,
            "cex_imp_1k_bps": c1k,
            "cex_imp_5k_bps": c5k,
            "cex_imp_10k_bps": c10k,
            "dex_imp_1k_v2equiv_bps": dex_imp_1k,
            "dex_imp_5k_v2equiv_bps": dex_imp_5k,
            "dex_imp_10k_v2equiv_bps": dex_imp_10k,
            "gas_usd": g_usd,
            "net_p90_1k_maker_bps": net_edge(p90_abs, dex_imp_1k, c1k, gas_1k_bps, CEX_MAKER_BPS),
            "net_p90_1k_taker_bps": net_edge(p90_abs, dex_imp_1k, c1k, gas_1k_bps, CEX_TAKER_BPS),
            "net_p90_5k_maker_bps": net_edge(p90_abs, dex_imp_5k, c5k, gas_5k_bps, CEX_MAKER_BPS),
            "net_p90_10k_maker_bps": net_edge(p90_abs, dex_imp_10k, c10k, gas_10k_bps, CEX_MAKER_BPS),
        })

    pair_stats.sort(key=lambda x: x["net_p90_1k_maker_bps"] if x["net_p90_1k_maker_bps"] is not None else -9999, reverse=True)

    imp_gt20 = [e for e in impulse_events if abs(e["cex_move_bps"]) >= 20.0]
    imp_gt10 = [e for e in impulse_events if abs(e["cex_move_bps"]) >= 10.0]

    analysis = {
        "start_utc": t_start_utc,
        "end_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "n_snapshots": N_SNAPS,
        "interval_s": INTERVAL_S,
        "gas_gwei": gas_gwei,
        "gas_usd_est": gas_usd_map,
        "fee_assumptions_bps": {"cex_maker": CEX_MAKER_BPS, "cex_taker": CEX_TAKER_BPS},
        "impulse_summary": {
            "n_moves_gt20bps": len(imp_gt20),
            "n_moves_gt10bps": len(imp_gt10),
            "moves_gt20bps": imp_gt20,
            "moves_gt10bps_sample": imp_gt10[:30],
        },
        "pair_stats": pair_stats,
    }
    with open(os.path.join(RAW_DIR, "cex_dex_analysis.json"), "w") as f:
        json.dump(analysis, f, indent=2)

    print("\n=== CEX <-> DEX SUMMARY (sorted by Net p90 $1k Maker Edge) ===")
    print(f"{'PAIR':18s} {'SRC':6s} {'FEE':>5s} {'P50|B|':>7s} {'P90|B|':>7s} {'MAX|B|':>7s} {'OCvsDS':>11s} {'PERS12':>7s} {'NET1kM':>7s} {'NET1kT':>7s} {'NET5kM':>7s}")
    for r in pair_stats:
        src = "RPC" if r["dex_src"] == "onchain_rpc" else "DS"
        ocds = f"{r['basis_oc_p50_abs_bps']}/{r['basis_ds_p50_abs_bps']}" if r["basis_oc_p50_abs_bps"] is not None else "n/a"
        print(
            f"{r['pair']:18s} {src:6s} {r['dex_fee_bps']:5.1f} {str(r['basis_p50_abs_bps']):>7s} "
            f"{str(r['basis_p90_abs_bps']):>7s} {str(r['basis_p99_abs_bps']):>7s} {ocds:>11s} "
            f"{str(r['persist_12s_pct']):>7s} {str(r['net_p90_1k_maker_bps']):>7s} {str(r['net_p90_1k_taker_bps']):>7s} {str(r['net_p90_5k_maker_bps']):>7s}"
        )
    print(f"\nCEX impulses >=20bps: {len(imp_gt20)} | >=10bps: {len(imp_gt10)}")
    for e in imp_gt20[:15]:
        print("  IMP>=20:", e)
    print("\nDone Track 3!")


if __name__ == "__main__":
    main()
