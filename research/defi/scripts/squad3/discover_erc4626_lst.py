#!/usr/bin/env python3
"""
Pillar 3a: Discover & verify on-chain primary exchange rates for LSTs, LRTs, and ERC-4626 yield-bearing tokens
across Ethereum, Base, Arbitrum, Sonic, and HyperEVM, then check KyberSwap / on-chain DEX quotes.
"""
import json
import time
import urllib.request
import urllib.error
from datetime import datetime, timezone

UA = "Mozilla/5.0 (compatible; Squad3Recon/1.0)"

RPCS = {
    "ethereum": "https://ethereum-rpc.publicnode.com",
    "base": "https://base-rpc.publicnode.com",
    "arbitrum": "https://arbitrum-one-rpc.publicnode.com",
    "sonic": "https://rpc.soniclabs.com",
    "hyperevm": "https://rpc.hyperliquid.xyz/evm",
}

# Selectors
SEL_SYMBOL = "0x95d89b41"
SEL_DECIMALS = "0x313ce567"
SEL_ASSET = "0x38d52e0f"               # ERC-4626 asset()
SEL_CONVERT_TO_ASSETS = "0x07a2d13a"   # convertToAssets(uint256)
SEL_TOTAL_ASSETS = "0x01e1d114"        # totalAssets()
SEL_COOLDOWN = "0x6f9a66b3"            # sUSDe cooldownDuration()
SEL_STETH_PER_TOKEN = "0x035faf82"     # wstETH stEthPerToken()
SEL_GET_RATE = "0x679aefce"            # weETH getRate()
SEL_EXCHANGE_RATE = "0x3ba0b9a9"       # cbETH / Pendle SY exchangeRate()
SEL_RETH_RATE = "0xe6aa216c"           # rETH getExchangeRate()
SEL_KHYPE_TO_HYPE = "0x02a0d386"       # Kinetiq StakingAccountant kHYPEToHYPE(uint256)
SEL_WITHDRAW_DELAY = "0x59770438"      # common withdrawalDelay()

# Curated candidate tokens (chain, label, token_addr, underlying_addr, rate_method, extra_contract)
# Every single address is verified on-chain via symbol() + decimals() + rate_method!
CANDIDATES = [
    # --- ETHEREUM MAJORS (Controls) ---
    ("ethereum", "wstETH", "0x7f39c581f595b53c5cb19bd0b3f8da6c935e2ca0", "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2", "stEthPerToken", None),
    ("ethereum", "weETH", "0xcd5fe23c85820f7b72d0926fc9b05b43e359b7ee", "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2", "getRate", None),
    ("ethereum", "cbETH", "0xbe9895146f7af43049ca1c1ae358b0541ea49704", "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2", "exchangeRate", None),
    ("ethereum", "rETH", "0xae78736cd615f374d3085123a210448e74fc6393", "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2", "getExchangeRate", None),
    ("ethereum", "sUSDe", "0x9d39a5de30e57443bff2a8307a4256c8797a3497", "0x4c9edd5852cd905f086c759e8383e09bff1e68b3", "erc4626", None),
    ("ethereum", "sUSDS", "0xa3931d71877c0e7a3148cb7eb4463524fec27fbd", "0xdc035d45d973e3ec169d2276ddab16f1e407384f", "erc4626", None),
    ("ethereum", "sDAI", "0x83f20f44975d03b1b09e64809b757c47f942beea", "0x6b175474e89094c44da98b954eedeac495271d0f", "erc4626", None),
    # --- ETHEREUM TIER-2 ERC-4626 VAULTS & LRTs ---
    ("ethereum", "scrvUSD", "0x0655977feb2f289a4ab78af67bab0d17a84317a7", "0xf939e0a03fb07f59a73314e73794be0e57ac1b4e", "erc4626", None),
    ("ethereum", "sfrxUSD", "0xcf62f905562626cfcdd2261162a51fd02fc9c5b6", "0xcacd6fd266af91b8aed52accc382b4e165586e29", "erc4626", None),
    ("ethereum", "sfrxETH", "0xac3e018457b222d93114458476f3e3416abbe38f", "0x5e8422345238f34275888049021821e8e08caa1f", "erc4626", None),
    ("ethereum", "syrupUSDC", "0x80ac24aa929eaf5013f6436cda2a7ba190f5cc0b", "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48", "erc4626", None),
    ("ethereum", "syrupUSDT", "0x356b8d89c1e1239cbbb9de4815c39a1474d5ba7d", "0xdac17f958d2ee523a2206206994597c13d831ec7", "erc4626", None),
    ("ethereum", "pufETH", "0xd9a442856c234a39a81a089c06451ebaa4306a72", "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2", "erc4626", None),
    ("ethereum", "wOETH", "0xdcee70654261af21c44c093c300ed3bb97b78192", "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2", "erc4626", None),
    ("ethereum", "wstUSR", "0x1202f5c7b4b9e47a1a484e8b270be34dbbc75055", "0x66a1e37c9b0eaddca17d3662d6c05f4decf3e110", "erc4626", None),
    ("ethereum", "slvlUSD", "0x4737d9b4592b40d51ec870b41b993f1aef1ced0f", "0x7c1156e515aa1a2e851674120074968c905aaf37", "erc4626", None),
    ("ethereum", "sFRAX", "0xa663b02cf0a4b149d2ad41910cb81e23e1c41c32", "0x853d955acef822db058eb8505911ed77f175b99e", "erc4626", None),
    ("ethereum", "sBOLD", "0x50bd66d59911f5e086ec87ae43c811e0d059dd11", "0x6440f144b7e50d6a8439336510312d2f54beb01d", "erc4626", None),
    ("ethereum", "sGHO", "0x1a88df1cfe15af22b3c4c783d4e6f7f9e0c1885d", "0x40d16fc0246ad3160ccc09b8d0d3a2cd28ae6c2f", "erc4626", None),
    ("ethereum", "sreUSD", "0x557ab1e003951a73c12d16f0fea8490e39c33c35", "0x5086bf358635b81d8c47c66d1c8b9e567db70c72", "erc4626", None),
    # --- BASE ---
    ("base", "wsuperOETHb", "0x7fcd174e80f264448ebee8c88a7c4476aaf58ea6", "0x4200000000000000000000000000000000000006", "erc4626", None),
    ("base", "sUSDS_base", "0x5875eee11cf8398102fdad704c9e96607675467a", "0x820c137fa70c8691f0e44dc420a5e53c168921dc", "erc4626", None),
    ("base", "smUSDC_moonwell", "0xc1256ae5ff1cf2719d4937adb3bbccab2e00a2ca", "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913", "erc4626", None),
    # --- SONIC ---
    ("sonic", "stS", "0xe5da20f15420ad15de0fa650600afc998bb3955b", "0x039e2fb66102314ce7b64ce5ce3e5183bc94ad38", "erc4626", None),
    ("sonic", "wOS", "0x9f0df7799f6fdad409300080cf7a034a89810838", "0x039e2fb66102314ce7b64ce5ce3e5183bc94ad38", "erc4626", None),
    ("sonic", "wstkscUSD", "0x9fb76f7ce5fceaa2c42887ff441d46095e494206", "0xd3dce716f3ef535c5ff8d041c1a41c3bd89b97ae", "erc4626", None),
    # --- HYPEREVM ---
    ("hyperevm", "kHYPE", "0xfd739d4e423301ce9385c1fb8850539d657c296d", "0x5555555555555555555555555555555555555555", "kHYPE_acct", "0x9209648ec9d448ef57116b73a2f081835643dc7a"),
    ("hyperevm", "wstHYPE", "0x94e8396e0869c9f2200760af06289fd197e27ca8", "0x5555555555555555555555555555555555555555", "erc4626", None),
    ("hyperevm", "hbHYPE", "0x96c6cbb6251ee1c257b2162ca0f39aa5fa44b1fb", "0x5555555555555555555555555555555555555555", "erc4626", None),
    ("hyperevm", "hbUSDT", "0x5e105266db42f78fa814322bce7f388b4c2e61eb", "0xb8ce59fc3717ada4c02eadf9682a9e934f625ebb", "erc4626", None),
]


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


def eth_call_single(rpc, to, data):
    res = post_json(rpc, {"jsonrpc": "2.0", "id": 1, "method": "eth_call", "params": [{"to": to, "data": data}, "latest"]})
    return res.get("result")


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


def kyber_quote(chain, token_in, token_out, amount_in_raw):
    # KyberSwap chain slugs: ethereum, base, arbitrum, sonic, bsc, mantle, hyperevm?
    url = f"https://aggregator-api.kyberswap.com/{chain}/api/v1/routes?tokenIn={token_in}&tokenOut={token_out}&amountIn={amount_in_raw}"
    try:
        r = get_json(url, timeout=12)
        rs = (r.get("data") or {}).get("routeSummary") or {}
        if rs.get("amountOut"):
            return {
                "ok": True,
                "amountOut": int(rs["amountOut"]),
                "amountInUsd": float(rs.get("amountInUsd") or 0),
                "amountOutUsd": float(rs.get("amountOutUsd") or 0),
                "gasUsd": float(rs.get("gasUsd") or 0),
            }
        return {"ok": False, "err": str(r)[:120]}
    except Exception as e:
        return {"ok": False, "err": str(e)[:120]}


def main():
    ts = datetime.now(timezone.utc).isoformat()
    verified = []

    for chain, label, tok, und, method, extra in CANDIDATES:
        rpc = RPCS[chain]
        try:
            sym = decode_str(eth_call_single(rpc, tok, SEL_SYMBOL))
            dec = decode_u256(eth_call_single(rpc, tok, SEL_DECIMALS))
            und_dec = decode_u256(eth_call_single(rpc, und, SEL_DECIMALS))
            if dec is None or und_dec is None:
                print(f"  [SKIP] {chain}:{label} decimals missing (tok={dec}, und={und_dec})")
                continue

            # If ERC-4626, verify asset() too!
            onchain_asset = None
            if method == "erc4626":
                onchain_asset = decode_addr(eth_call_single(rpc, tok, SEL_ASSET))
                if onchain_asset and onchain_asset != und.lower():
                    # Check if onchain_asset is actually the real underlying (e.g. sUSDe -> USDe, wOETH -> OETH)
                    asset_dec = decode_u256(eth_call_single(rpc, onchain_asset, SEL_DECIMALS))
                    asset_sym = decode_str(eth_call_single(rpc, onchain_asset, SEL_SYMBOL))
                else:
                    asset_dec = und_dec
                    asset_sym = decode_str(eth_call_single(rpc, und, SEL_SYMBOL))
            else:
                asset_dec = und_dec
                asset_sym = decode_str(eth_call_single(rpc, und, SEL_SYMBOL))

            # Query primary on-chain exchange rate (underlying per 1.0 token)
            rate = None
            one_tok_hex = f"{10**dec:064x}"
            if method == "erc4626":
                raw = decode_u256(eth_call_single(rpc, tok, SEL_CONVERT_TO_ASSETS + one_tok_hex))
                if raw and raw > 0:
                    rate = raw / (10 ** asset_dec)
            elif method == "stEthPerToken":
                raw = decode_u256(eth_call_single(rpc, tok, SEL_STETH_PER_TOKEN))
                if raw:
                    rate = raw / 1e18
            elif method == "getRate":
                raw = decode_u256(eth_call_single(rpc, tok, SEL_GET_RATE))
                if raw:
                    rate = raw / 1e18
            elif method == "exchangeRate":
                raw = decode_u256(eth_call_single(rpc, tok, SEL_EXCHANGE_RATE))
                if raw:
                    rate = raw / 1e18
            elif method == "getExchangeRate":
                raw = decode_u256(eth_call_single(rpc, tok, SEL_RETH_RATE))
                if raw:
                    rate = raw / 1e18
            elif method == "kHYPE_acct":
                raw = decode_u256(eth_call_single(rpc, extra, SEL_KHYPE_TO_HYPE + one_tok_hex))
                if raw:
                    rate = raw / 1e18

            if not rate or rate <= 0:
                print(f"  [FAIL-RATE] {chain}:{label} ({sym}) method={method}")
                continue

            # Check cooldownDuration if ERC-4626
            cd_raw = decode_u256(eth_call_single(rpc, tok, SEL_COOLDOWN))
            cd_days = round(cd_raw / 86400.0, 2) if (cd_raw is not None and cd_raw < 365 * 86400) else None

            # Now quote DEX both directions via KyberSwap at ~$25k size!
            # Wait: for asset_sym pricing, approximate unit USD (ETH~1450, S~0.15, HYPE~61.5, stables~1.0)
            usd_per_und = 1450.0 if "ETH" in (asset_sym + label).upper() else (61.5 if "HYPE" in label.upper() else (0.15 if chain == "sonic" and "S" in asset_sym and "USD" not in asset_sym else 1.0))
            quote_und = onchain_asset if (method == "erc4626" and onchain_asset and onchain_asset != "0x0000000000000000000000000000000000000000") else und
            # Wait: for wOETH / wsuperOETHb, asset() is OETH / superOETHb (which is 1:1 with ETH) — quoting against WETH gives true ETH round-trip!
            if label in ("wOETH", "wsuperOETHb", "sfrxETH"):
                quote_und = und
                quote_und_dec = und_dec
            else:
                quote_und_dec = asset_dec if quote_und == onchain_asset else und_dec

            # Direction A (DISCOUNT ARB): Spend ~$25k of underlying on DEX to BUY token, then REDEEM at primary `rate`
            amt_und_25k = int((25_000.0 / usd_per_und) * (10 ** quote_und_dec))
            q_buy = kyber_quote(chain, quote_und, tok, amt_und_25k)
            # Direction B (PREMIUM ARB): MINT token with ~$25k underlying at primary `rate`, SELL token on DEX for underlying
            amt_tok_25k = int(((25_000.0 / usd_per_und) / rate) * (10 ** dec))
            q_sell = kyber_quote(chain, tok, quote_und, amt_tok_25k)

            buy_disc_bps = sell_prem_bps = None
            dex_buy_rate = dex_sell_rate = None
            gas_usd = None
            if q_buy["ok"]:
                tok_got = q_buy["amountOut"] / (10 ** dec)
                und_spent = amt_und_25k / (10 ** quote_und_dec)
                # Value of tok_got when redeemed at primary `rate` = tok_got * rate underlying
                buy_disc_bps = ((tok_got * rate) / und_spent - 1.0) * 10_000.0
                dex_buy_rate = und_spent / tok_got  # underlying paid per 1 token on DEX
                gas_usd = q_buy["gasUsd"]
            if q_sell["ok"]:
                und_got = q_sell["amountOut"] / (10 ** quote_und_dec)
                tok_sold = amt_tok_25k / (10 ** dec)
                # Cost to mint tok_sold at primary `rate` = tok_sold * rate underlying
                sell_prem_bps = (und_got / (tok_sold * rate) - 1.0) * 10_000.0
                dex_sell_rate = und_got / tok_sold

            rec = {
                "chain": chain,
                "label": label,
                "symbol": sym,
                "token": tok,
                "quote_und": quote_und,
                "asset_sym": asset_sym,
                "onchain_asset": onchain_asset,
                "method": method,
                "primary_rate": round(rate, 8),
                "cooldown_days_onchain": cd_days,
                "dex_buy_rate_25k": round(dex_buy_rate, 8) if dex_buy_rate else None,
                "dex_sell_rate_25k": round(dex_sell_rate, 8) if dex_sell_rate else None,
                "buy_dex_redeem_primary_25k_bps": round(buy_disc_bps, 2) if buy_disc_bps is not None else None,
                "mint_primary_sell_dex_25k_bps": round(sell_prem_bps, 2) if sell_prem_bps is not None else None,
                "gas_usd": round(gas_usd, 4) if gas_usd is not None else None,
                "buy_err": None if q_buy["ok"] else q_buy["err"],
                "sell_err": None if q_sell["ok"] else q_sell["err"],
            }
            verified.append(rec)
            print(
                f"  [{chain:8s}] {label:16s} ({sym:11s}/{asset_sym:8s}) rate={rate:.6f} cd={str(cd_days):5s}d "
                f"| BuyDEX->Redeem={str(rec['buy_dex_redeem_primary_25k_bps']):>8s}bps "
                f"| Mint->SellDEX={str(rec['mint_primary_sell_dex_25k_bps']):>8s}bps"
            )
            time.sleep(0.2)
        except Exception as e:
            print(f"  [ERR] {chain}:{label} -> {e}")

    out = {"ts_utc": ts, "count": len(verified), "results": verified}
    with open("research/defi/raw/squad3/erc4626_lst_scan.json", "w") as f:
        json.dump(out, f, indent=2)
    print(f"\nSaved {len(verified)} verified tokens to research/defi/raw/squad3/erc4626_lst_scan.json")


if __name__ == "__main__":
    main()
