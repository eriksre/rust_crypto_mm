#!/usr/bin/env python3
"""Discover HyperCore spot tokens with HyperEVM contracts and their active HyperEVM DEX pools."""
import json
import time
import urllib.request
import urllib.error
from datetime import datetime, timezone

UA = "Mozilla/5.0 (compatible; Squad3Recon/1.0)"
HL_API = "https://api.hyperliquid.xyz/info"
HEVM_RPC = "https://rpc.hyperliquid.xyz/evm"


def post_json(url, payload, timeout=15):
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode(),
        headers={"User-Agent": UA, "Content-Type": "application/json", "Accept": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())


def get_json(url, timeout=15):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())


def rpc_batch(calls):
    payload = [
        {"jsonrpc": "2.0", "id": i, "method": m, "params": p}
        for i, (m, p) in enumerate(calls)
    ]
    res = post_json(HEVM_RPC, payload, timeout=20)
    by_id = {x["id"]: x for x in res}
    return [by_id[i] for i in range(len(calls))]


def main():
    ts = datetime.now(timezone.utc).isoformat()
    spot_meta, spot_ctxs = post_json(HL_API, {"type": "spotMetaAndAssetCtxs"})
    perp_meta, perp_ctxs = post_json(HL_API, {"type": "metaAndAssetCtxs"})

    tokens_by_idx = {t["index"]: t for t in spot_meta["tokens"]}
    # Map spot markets: universe entry has name (e.g. "@107" or "PURR/USDC"), tokens: [baseIdx, quoteIdx], index
    spot_markets = []
    ctx_by_coin = {c["coin"]: c for c in spot_ctxs}
    for u in spot_meta["universe"]:
        base = tokens_by_idx.get(u["tokens"][0])
        quote = tokens_by_idx.get(u["tokens"][1])
        ctx = ctx_by_coin.get(u["name"], {})
        day_vol = float(ctx.get("dayNtlVlm") or 0)
        mid = float(ctx.get("midPx") or 0) if ctx.get("midPx") else None
        mark = float(ctx.get("markPx") or 0) if ctx.get("markPx") else None
        spot_markets.append({
            "coin": u["name"],
            "spot_idx": u["index"],
            "base_name": base["name"] if base else None,
            "base_idx": u["tokens"][0],
            "base_evm": base.get("evmContract") if base else None,
            "base_sz_dec": base.get("szDecimals") if base else None,
            "base_wei_dec": base.get("weiDecimals") if base else None,
            "quote_name": quote["name"] if quote else None,
            "quote_idx": u["tokens"][1],
            "quote_evm": quote.get("evmContract") if quote else None,
            "mid": mid,
            "mark": mark,
            "day_vol_usd": day_vol,
        })

    # Filter to spot markets with EVM contract on base (or HYPE which is native/WHYPE) and vol > $5k
    evm_linked = [
        m for m in spot_markets
        if (m["base_evm"] is not None or m["base_name"] == "HYPE") and m["day_vol_usd"] > 5000
    ]
    evm_linked.sort(key=lambda x: -x["day_vol_usd"])
    print(f"Total spot markets: {len(spot_markets)}, EVM-linked with >$5k/24h vol: {len(evm_linked)}")
    for m in evm_linked[:35]:
        addr = m["base_evm"]["address"] if m["base_evm"] else "NATIVE_HYPE"
        print(f"  {m['coin']:10s} {m['base_name']:10s}/{m['quote_name']:6s} idx={m['spot_idx']:4d} mid={str(m['mid']):12s} vol=${m['day_vol_usd']:12,.0f} evm={addr}")

    # Test HyperEVM precompiles (L1Read: 0x0807 spotPx, 0x0808 bbo) & CoreWriter (0x3333...3333) & gasPrice
    # HYPE/USDC spot index
    hype_mkt = next((m for m in spot_markets if m["base_name"] == "HYPE" and m["quote_name"] == "USDC"), None)
    hype_spot_idx = hype_mkt["spot_idx"] if hype_mkt else 107
    # L1Read: spotPx takes uint32 spotAsset (spot_idx + 10000? Let's test both spot_idx and 10000+spot_idx)
    # bbo(uint32 asset) at 0x000000000000000000000000000000000000080e, spotPx at 0x0808, markPx at 0x0806
    def enc_u32(val):
        return "0x" + f"{val:064x}"

    precompile_tests = [
        ("eth_blockNumber", []),
        ("eth_gasPrice", []),
        ("eth_getCode", ["0x3333333333333333333333333333333333333333", "latest"]),
        ("eth_call", [{"to": "0x0000000000000000000000000000000000000808", "data": enc_u32(hype_spot_idx)}, "latest"]),
        ("eth_call", [{"to": "0x0000000000000000000000000000000000000808", "data": enc_u32(10000 + hype_spot_idx)}, "latest"]),
        ("eth_call", [{"to": "0x000000000000000000000000000000000000080e", "data": enc_u32(10000 + hype_spot_idx)}, "latest"]),
        ("eth_call", [{"to": "0x0000000000000000000000000000000000000806", "data": enc_u32(0)}, "latest"]),  # BTC perp markPx?
    ]
    pr = rpc_batch(precompile_tests)
    print("\nHyperEVM RPC / Precompile checks:")
    labels = ["blockNumber", "gasPrice", "CoreWriter_code_len", "0x0808(spot_idx)", "0x0808(10000+spot_idx)", "0x080e_bbo(10000+spot_idx)", "0x0806_markPx(0)"]
    for lbl, r in zip(labels, pr):
        val = r.get("result") or r.get("error")
        if lbl == "CoreWriter_code_len" and isinstance(val, str):
            val = f"len={len(val)} prefix={val[:24]}"
        elif isinstance(val, str) and val.startswith("0x") and len(val) <= 130:
            if len(val) == 66:
                val = f"{val} (int={int(val, 16)})"
            elif len(val) == 130:
                a = int(val[2:66], 16)
                b = int(val[66:130], 16)
                val = f"bid={a}, ask={b}"
        print(f"  {lbl}: {val}")

    # Fetch top HyperEVM pools from GeckoTerminal (pages 1..5)
    gt_pools = []
    for page in range(1, 6):
        try:
            d = get_json(f"https://api.geckoterminal.com/api/v2/networks/hyperevm/pools?page={page}&include=base_token,quote_token")
            tok_map = {}
            for inc in d.get("included", []):
                if inc.get("type") == "token":
                    tok_map[inc["id"]] = inc["attributes"]
            for p in d.get("data", []):
                attr = p["attributes"]
                rel = p["relationships"]
                bt = tok_map.get(rel["base_token"]["data"]["id"], {})
                qt = tok_map.get(rel["quote_token"]["data"]["id"], {})
                gt_pools.append({
                    "pool": attr["address"].lower(),
                    "name": attr["name"],
                    "dex": rel["dex"]["data"]["id"],
                    "reserve_usd": float(attr.get("reserve_in_usd") or 0),
                    "vol_24h": float((attr.get("volume_usd") or {}).get("h24") or 0),
                    "base_sym": bt.get("symbol"),
                    "base_addr": (bt.get("address") or "").lower(),
                    "base_dec": bt.get("decimals"),
                    "quote_sym": qt.get("symbol"),
                    "quote_addr": (qt.get("address") or "").lower(),
                    "quote_dec": qt.get("decimals"),
                    "base_price_usd": float(attr.get("base_token_price_usd") or 0),
                    "quote_price_usd": float(attr.get("quote_token_price_usd") or 0),
                })
            time.sleep(0.35)
        except Exception as e:
            print(f"GeckoTerminal page {page} err: {e}")

    # Also query DexScreener for top EVM-linked HyperCore tokens so we don't miss niche HIP-1 pools!
    WHYPE = "0x5555555555555555555555555555555555555555"
    evm_addr_to_hl = {WHYPE: "HYPE"}
    for m in spot_markets:
        if m["base_evm"] and m["base_evm"].get("address"):
            evm_addr_to_hl[m["base_evm"]["address"].lower()] = m["base_name"]
        if m["quote_evm"] and m["quote_evm"].get("address"):
            evm_addr_to_hl[m["quote_evm"]["address"].lower()] = m["quote_name"]

    seen_pools = {p["pool"] for p in gt_pools}
    # Query DexScreener for top 25 EVM-linked tokens by vol
    top_addrs = [WHYPE]
    for m in evm_linked[:25]:
        if m["base_evm"] and m["base_evm"].get("address"):
            a = m["base_evm"]["address"].lower()
            if a not in top_addrs:
                top_addrs.append(a)
    # DexScreener supports up to 30 comma-separated token addresses on /tokens/v1/hyperevm/
    try:
        ds_url = "https://api.dexscreener.com/tokens/v1/hyperevm/" + ",".join(top_addrs[:30])
        ds_pairs = get_json(ds_url)
        if isinstance(ds_pairs, list):
            for p in ds_pairs:
                addr = (p.get("pairAddress") or "").lower()
                if not addr or addr in seen_pools:
                    continue
                liq = float((p.get("liquidity") or {}).get("usd") or 0)
                if liq < 5000:
                    continue
                seen_pools.add(addr)
                gt_pools.append({
                    "pool": addr,
                    "name": f"{p['baseToken']['symbol']} / {p['quoteToken']['symbol']} (ds)",
                    "dex": p.get("dexId", "unknown"),
                    "reserve_usd": liq,
                    "vol_24h": float((p.get("volume") or {}).get("h24") or 0),
                    "base_sym": p["baseToken"].get("symbol"),
                    "base_addr": (p["baseToken"].get("address") or "").lower(),
                    "base_dec": None,
                    "quote_sym": p["quoteToken"].get("symbol"),
                    "quote_addr": (p["quoteToken"].get("address") or "").lower(),
                    "quote_dec": None,
                    "base_price_usd": float(p.get("priceUsd") or 0),
                    "quote_price_usd": 0.0,
                })
    except Exception as e:
        print(f"DexScreener batch err: {e}")

    # Match pools where BOTH tokens are known HyperCore/stable/WHYPE tokens OR at least base is HyperCore-linked
    matched = []
    for p in gt_pools:
        b_hl = evm_addr_to_hl.get(p["base_addr"])
        q_hl = evm_addr_to_hl.get(p["quote_addr"])
        if (b_hl or q_hl) and p["reserve_usd"] >= 10000:
            p["base_hl"] = b_hl
            p["quote_hl"] = q_hl
            matched.append(p)

    matched.sort(key=lambda x: -x["reserve_usd"])
    print(f"\nMatched HyperEVM pools (>= $10k TVL): {len(matched)}")
    for p in matched[:45]:
        print(f"  {p['dex']:20s} {p['name']:30s} TVL=${p['reserve_usd']:11,.0f} vol=${p['vol_24h']:11,.0f} HL=({p['base_hl']},{p['quote_hl']}) {p['pool']}")

    out = {
        "ts_utc": ts,
        "evm_linked_spot_markets": evm_linked[:60],
        "evm_addr_to_hl": evm_addr_to_hl,
        "matched_pools": matched,
    }
    with open("research/defi/raw/squad3/hyperevm_discovery.json", "w") as f:
        json.dump(out, f, indent=2)
    print("\nSaved research/defi/raw/squad3/hyperevm_discovery.json")


if __name__ == "__main__":
    main()
