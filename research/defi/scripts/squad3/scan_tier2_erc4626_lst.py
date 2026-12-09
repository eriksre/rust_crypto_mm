#!/usr/bin/env python3
"""
Pillar 3b: Comprehensive Tier-2 ERC-4626 / Yield-Bearing Stablecoin / LST Primary Rate vs Secondary DEX Spot Scanner.
- Pulls ALL active Pendle Ethereum, Base, Arbitrum, and HyperEVM underlying ERC-4626/LST assets + major/mid-tier ETH LSTs.
- Reads exact primary on-chain exchange rate (convertToAssets / SY.exchangeRate / LST oracle) via public RPCs.
- Queries secondary DEX-only executable quotes (KyberSwap excluding erc4626/primary wrappers + HyperEVM on-chain pools).
- Runs 4 snapshots spaced 20s apart on all tokens showing >= 8 bps gross discount or premium to measure persistence!
"""
import json
import time
import urllib.request
import urllib.error
from datetime import datetime, timezone

UA = "Mozilla/5.0 (compatible; Squad3Recon/1.0)"
ETH_RPC = "https://ethereum-rpc.publicnode.com"
BASE_RPC = "https://base-rpc.publicnode.com"
HEVM_RPC = "https://rpc.hyperliquid.xyz/evm"

WETH_ETH = "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2"
WETH_BASE = "0x4200000000000000000000000000000000000006"
USDC_ETH = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"
WHYPE = "0x5555555555555555555555555555555555555555"

SEL_SYMBOL = "0x95d89b41"
SEL_DECIMALS = "0x313ce567"
SEL_ASSET = "0x38d52e0f"
SEL_CONVERT_TO_ASSETS = "0x07a2d13a"
SEL_EXCHANGE_RATE = "0x3ba0b9a9"       # Pendle SY / cbETH
SEL_COOLDOWN = "0x6f9a66b3"            # cooldownDuration()
SEL_STETH_PER_TOKEN = "0x035faf82"
SEL_GET_RATE = "0x679aefce"
SEL_RETH_RATE = "0xe6aa216c"


def get_json(url, timeout=15):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())


def post_json(url, body, timeout=15):
    req = urllib.request.Request(
        url,
        data=json.dumps(body).encode(),
        headers={"User-Agent": UA, "Content-Type": "application/json", "Accept": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())


def eth_call(rpc, to, data):
    try:
        r = post_json(rpc, {"jsonrpc": "2.0", "id": 1, "method": "eth_call", "params": [{"to": to, "data": data}, "latest"]}, timeout=12)
        return r.get("result")
    except Exception:
        return None


def decode_u256(h):
    if not h or not h.startswith("0x") or len(h) < 66:
        return None
    return int(h[2:66], 16)


def decode_addr(h):
    if not h or not h.startswith("0x") or len(h) < 66:
        return None
    return "0x" + h[-40:].lower()


def decode_str(h):
    if not h or not h.startswith("0x") or len(h) < 66:
        return ""
    s = h[2:]
    try:
        if len(s) >= 128:
            off = int(s[:64], 16) * 2
            ln = int(s[off:off + 64], 16)
            return bytes.fromhex(s[off + 64:off + 64 + ln * 2]).decode("utf-8", errors="replace").strip("\x00")
    except Exception:
        pass
    try:
        return bytes.fromhex(s[:64]).rstrip(b"\x00").decode("utf-8", errors="replace")
    except Exception:
        return ""


def kyber_dex_quote(chain, token_in, token_out, amount_in_raw):
    # Exclude direct ERC-4626 / primary mint-redeem wrappers to measure TRUE secondary DEX pool pricing!
    excl = "erc4626,maple-syrup,sky-psm,maker-psm,lido,ethena,etherfi,rocketpool,frax,origin"
    url = (
        f"https://aggregator-api.kyberswap.com/{chain}/api/v1/routes"
        f"?tokenIn={token_in}&tokenOut={token_out}&amountIn={amount_in_raw}&excludedSources={excl}"
    )
    try:
        r = get_json(url, timeout=12)
        rs = (r.get("data") or {}).get("routeSummary") or {}
        if rs.get("amountOut"):
            exs = list(dict.fromkeys(h["exchange"] for p in rs.get("route", []) for h in p))
            return {
                "ok": True,
                "amountOut": int(rs["amountOut"]),
                "gasUsd": round(float(rs.get("gasUsd") or 0), 3),
                "exchanges": exs,
            }
        return {"ok": False, "err": str(r)[:100]}
    except Exception as e:
        return {"ok": False, "err": str(e)[:100]}


def main():
    ts_start = datetime.now(timezone.utc).isoformat()

    # Build candidate list:
    # A) Top Ethereum Pendle ERC-4626 / yield-bearing tokens (deduped by underlying address)
    items = []
    seen_tok = set()

    # Add curated ETH LSTs + LRTs + Base wsuperOETHb first
    curated = [
        ("ethereum", "wstETH", "0x7f39c581f595b53c5cb19bd0b3f8da6c935e2ca0", WETH_ETH, "stEthPerToken", None, 1450.0),
        ("ethereum", "weETH", "0xcd5fe23c85820f7b72d0926fc9b05b43e359b7ee", WETH_ETH, "getRate", None, 1450.0),
        ("ethereum", "rETH", "0xae78736cd615f374d3085123a210448e74fc6393", WETH_ETH, "getExchangeRate", None, 1450.0),
        ("ethereum", "pufETH", "0xd9a442856c234a39a81a089c06451ebaa4306a72", WETH_ETH, "erc4626", None, 1450.0),
        ("ethereum", "osETH", "0xf1c9acdc66974dfb6decb12aa385b9cd01190e38", WETH_ETH, "sy_or_custom", "0x2a261e60fb14586b474c208b1b7ac6d0f5000306", 1450.0),
        ("ethereum", "rsETH", "0xa1290d69c65a6fe4df752f95823fae25cb99e5a7", WETH_ETH, "kelp_oracle", "0x349a73444b1a310baec6ce9650794303e0696f7b", 1450.0),
        ("ethereum", "ezETH", "0xbf5495efe5db9ce00f80364c8b423567e58d2110", WETH_ETH, "renzo_oracle", "0x387d311e47e80b498169e6fb51d3193167d89f7d", 1450.0),
        ("ethereum", "mETH", "0xd5f7838f5c462feff7fe49ea5eb41e3ec00ad47", WETH_ETH, "meth_staking", "0xe3cbd06d7dadb3f4e6557bab7edd924cd1489e8f", 1450.0),
        ("base", "wsuperOETHb", "0x7fcd174e80f264448ebee8c88a7c4476aaf58ea6", WETH_BASE, "erc4626", None, 1450.0),
    ]
    for c in curated:
        seen_tok.add((c[0], c[2].lower()))
        items.append(c)

    # Pull top 20 unique ERC-4626 / yield-bearing tokens from Pendle Ethereum (liq >= $200k)
    ep = get_json("https://api-v2.pendle.finance/core/v1/1/markets?limit=100&is_active=true").get("results", [])
    ep.sort(key=lambda m: -((m.get("liquidity") or {}).get("usd") or 0))
    for m in ep:
        liq = (m.get("liquidity") or {}).get("usd") or 0
        if liq < 200_000:
            continue
        u = m.get("underlyingAsset") or {}
        sy = m.get("sy") or {}
        acc = m.get("accountingAsset") or {}
        u_addr = (u.get("address") or "").lower()
        sy_addr = (sy.get("address") or "").lower()
        if not u_addr or ( "ethereum", u_addr) in seen_tok:
            continue
        seen_tok.add(("ethereum", u_addr))
        acc_px = (acc.get("price") or {}).get("usd") or 1.0
        items.append(("ethereum", u.get("symbol") or "?", u_addr, None, "erc4626_or_sy", sy_addr, acc_px))
        if len(items) >= 28:
            break

    # Step 1: Verify primary on-chain exchange rates & underlying assets for all candidates
    verified = []
    print(f"Verifying primary on-chain rates for {len(items)} ERC-4626/LST assets...")
    for chain, label, tok, base_und, method, extra, approx_usd in items:
        rpc = ETH_RPC if chain == "ethereum" else BASE_RPC
        dec = decode_u256(eth_call(rpc, tok, SEL_DECIMALS))
        if dec is None:
            continue
        sym = decode_str(eth_call(rpc, tok, SEL_SYMBOL)) or label
        one_hex = f"{10**dec:064x}"
        rate = None
        quote_und = base_und
        quote_und_dec = 18
        quote_und_sym = "WETH" if base_und in (WETH_ETH, WETH_BASE) else ""
        rate_src = method

        if method == "stEthPerToken":
            r = decode_u256(eth_call(rpc, tok, SEL_STETH_PER_TOKEN))
            rate = r / 1e18 if r else None
        elif method == "getRate":
            r = decode_u256(eth_call(rpc, tok, SEL_GET_RATE))
            rate = r / 1e18 if r else None
        elif method == "getExchangeRate":
            r = decode_u256(eth_call(rpc, tok, SEL_RETH_RATE))
            rate = r / 1e18 if r else None
        elif method == "kelp_oracle":
            # Kelp LRTOracle.rsETHPrice() = 0x1b2ef1ca
            r = decode_u256(eth_call(rpc, extra, "0x1b2ef1ca"))
            rate = r / 1e18 if r else None
        elif method == "meth_staking":
            # Mantle Staking.mETHToETH(1e18) = 0x454e161d
            r = decode_u256(eth_call(rpc, extra, "0x454e161d" + one_hex))
            rate = r / 1e18 if r else None
        elif method == "renzo_oracle":
            # Renzo RateProvider.getRate() = 0x679aefce
            r = decode_u256(eth_call(rpc, extra, SEL_GET_RATE))
            rate = r / 1e18 if r else None
        elif method == "sy_or_custom":
            # osETH vault.convertToAssets(1e18)
            r = decode_u256(eth_call(rpc, extra, SEL_CONVERT_TO_ASSETS + one_hex))
            rate = r / 1e18 if r else None
        elif method in ("erc4626", "erc4626_or_sy"):
            on_asset = decode_addr(eth_call(rpc, tok, SEL_ASSET))
            r_4626 = decode_u256(eth_call(rpc, tok, SEL_CONVERT_TO_ASSETS + one_hex))
            if on_asset and r_4626 and r_4626 > 0:
                a_dec = decode_u256(eth_call(rpc, on_asset, SEL_DECIMALS)) or 18
                a_sym = decode_str(eth_call(rpc, on_asset, SEL_SYMBOL))
                rate = r_4626 / (10 ** a_dec)
                rate_src = "erc4626.convertToAssets"
                if base_und is None:
                    quote_und = on_asset
                    quote_und_dec = a_dec
                    quote_und_sym = a_sym
                else:
                    quote_und = base_und
                    quote_und_dec = 18
                    quote_und_sym = "WETH"
            elif extra:
                # Fallback to Pendle SY.exchangeRate() against USDC if accounting asset is ~$1
                r_sy = decode_u256(eth_call(rpc, extra, SEL_EXCHANGE_RATE))
                if r_sy and r_sy > 0:
                    rate = r_sy / 1e18
                    rate_src = "pendle_sy.exchangeRate"
                    quote_und = USDC_ETH if approx_usd < 5.0 else WETH_ETH
                    quote_und_dec = 6 if quote_und == USDC_ETH else 18
                    quote_und_sym = "USDC" if quote_und == USDC_ETH else "WETH"

        if not rate or rate <= 0 or not quote_und:
            continue

        cd_raw = decode_u256(eth_call(rpc, tok, SEL_COOLDOWN))
        cd_days = round(cd_raw / 86400.0, 2) if (cd_raw is not None and 0 <= cd_raw < 365 * 86400) else None

        # Initial DEX-only quote at $25k BOTH directions
        amt_und_25k = int((25_000.0 / approx_usd) * (10 ** quote_und_dec))
        amt_tok_25k = int(((25_000.0 / approx_usd) / rate) * (10 ** dec))
        q_buy = kyber_dex_quote(chain, quote_und, tok, amt_und_25k)
        q_sell = kyber_dex_quote(chain, tok, quote_und, amt_tok_25k)

        buy_disc = sell_prem = None
        if q_buy["ok"]:
            tok_got = q_buy["amountOut"] / (10 ** dec)
            und_spent = amt_und_25k / (10 ** quote_und_dec)
            buy_disc = round(((tok_got * rate) / und_spent - 1.0) * 10_000.0, 2)
        if q_sell["ok"]:
            und_got = q_sell["amountOut"] / (10 ** quote_und_dec)
            tok_sold = amt_tok_25k / (10 ** dec)
            sell_prem = round((und_got / (tok_sold * rate) - 1.0) * 10_000.0, 2)

        rec = {
            "chain": chain,
            "label": label,
            "symbol": sym,
            "token": tok,
            "dec": dec,
            "quote_und": quote_und,
            "quote_und_dec": quote_und_dec,
            "quote_und_sym": quote_und_sym,
            "approx_usd": approx_usd,
            "rate_src": rate_src,
            "rate_contract": extra,
            "method": method,
            "primary_rate": round(rate, 8),
            "cooldown_days": cd_days,
            "buy_dex_redeem_25k_bps": buy_disc,
            "buy_exchanges": q_buy.get("exchanges"),
            "mint_sell_dex_25k_bps": sell_prem,
            "sell_exchanges": q_sell.get("exchanges"),
            "gas_usd": q_buy.get("gasUsd") or q_sell.get("gasUsd"),
        }
        verified.append(rec)
        print(
            f"  [{chain:8s}] {sym:12s}/{quote_und_sym:8s} ({rate_src:23s}) rate={rate:.6f} cd={str(cd_days):5s}d "
            f"| BuyDEX->Red={str(buy_disc):>8s}b ({q_buy.get('exchanges')}) "
            f"| Mint->SellDEX={str(sell_prem):>8s}b"
        )
        time.sleep(0.18)

    # Step 2: 4-snapshot persistence check (t=0, +20s, +40s, +60s) on top candidates (|buy_disc| >= 6 bps or |sell_prem| >= 6 bps) + HyperEVM kHYPE
    hot = [
        v for v in verified
        if (v["buy_dex_redeem_25k_bps"] is not None and v["buy_dex_redeem_25k_bps"] >= 5.0 and v["buy_dex_redeem_25k_bps"] < 5000)
        or (v["mint_sell_dex_25k_bps"] is not None and v["mint_sell_dex_25k_bps"] >= 5.0 and v["mint_sell_dex_25k_bps"] < 5000)
    ]
    hot.sort(key=lambda x: -max(x["buy_dex_redeem_25k_bps"] or -999, x["mint_sell_dex_25k_bps"] or -999))
    hot = hot[:10]

    print(f"\nRunning 4-snapshot persistence check (spaced 20s) on {len(hot)} positive-spread assets + HyperEVM kHYPE...")
    snaps = []
    for sn in range(4):
        t0 = time.monotonic()
        ts = datetime.now(timezone.utc).isoformat()
        rows = []
        for v in hot:
            amt_und_25k = int((25_000.0 / v["approx_usd"]) * (10 ** v["quote_und_dec"]))
            qb = kyber_dex_quote(v["chain"], v["quote_und"], v["token"], amt_und_25k)
            disc = None
            if qb["ok"]:
                tok_got = qb["amountOut"] / (10 ** v["dec"])
                und_spent = amt_und_25k / (10 ** v["quote_und_dec"])
                disc = round(((tok_got * v["primary_rate"]) / und_spent - 1.0) * 10_000.0, 2)
            rows.append({
                "chain": v["chain"],
                "symbol": v["symbol"],
                "buy_dex_redeem_25k_bps": disc,
                "gas_usd": qb.get("gasUsd"),
                "exchanges": qb.get("exchanges"),
            })
            time.sleep(0.1)

        # Also read HyperEVM kHYPE SY.exchangeRate() vs Nest + Project-X + Ramses on-chain!
        sy_khype = decode_u256(eth_call(HEVM_RPC, "0x57fc55dff8ceca86ee94a6bf255af2f0ed90eb9e", SEL_EXCHANGE_RATE))
        khype_rate = sy_khype / 1e18 if sy_khype else None
        khype_pools = {}
        for dname, paddr, is_alg in [
            ("nest_1bps", "0xA83D60b1a9CA6Dd1d0D2d9275c700114F2F3a8d6", True),
            ("prjx_1bps", "0xbe352daF66af94ccF2012a154a67DAEF95FAcB91", False),
            ("ramses_0.1bps", "0x705D5dDa03D170384Eb43eB1aA692a6FC548306f", False),
        ]:
            st = eth_call(HEVM_RPC, paddr, "0xe76c01e4" if is_alg else "0x3850c7bd")
            if st and len(st) >= 130 and khype_rate:
                sp = int(st[2:66], 16)
                # token0 is WHYPE, token1 is kHYPE -> kHYPE_in_WHYPE = 1 / (sp/2^96)^2
                px = 1.0 / ((sp / (2 ** 96)) ** 2)
                khype_pools[dname] = round((khype_rate / px - 1.0) * 10_000.0, 2)
        rows.append({"chain": "hyperevm", "symbol": "kHYPE", "primary_rate": round(khype_rate, 6) if khype_rate else None, "pool_discounts_bps": khype_pools})

        snaps.append({"snap": sn, "ts_utc": ts, "rows": rows})
        print(f"  Snap {sn} ({ts}): " + " | ".join(
            f"{r['symbol']}:{r.get('buy_dex_redeem_25k_bps', r.get('pool_discounts_bps'))}" for r in rows
        ))
        if sn < 3:
            time.sleep(max(1.0, 20.0 - (time.monotonic() - t0)))

    out = {
        "ts_start_utc": ts_start,
        "ts_end_utc": datetime.now(timezone.utc).isoformat(),
        "verified_count": len(verified),
        "verified": verified,
        "persistence_4snaps": snaps,
    }
    with open("research/defi/raw/squad3/tier2_erc4626_lst_persistence.json", "w") as f:
        json.dump(out, f, indent=2)
    print("\nSaved research/defi/raw/squad3/tier2_erc4626_lst_persistence.json")


if __name__ == "__main__":
    main()
