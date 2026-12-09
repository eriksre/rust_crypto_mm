#!/usr/bin/env python3
"""
Squad 1: Global Long-Tail Venue Dragnet (Discovery Phonebook Only)
Pulls public directories (DeFiLlama Derivatives/DEXs, CoinGecko Spot/Derivatives Exchanges,
CCXT exchange catalog) STRICTLY as a discovery phonebook to expand beyond our existing 68 venues
(18 built-in + 50 long_tail_candidates.yaml).

Outputs compact JSON (<500 KB) to research/cex/raw/squad1/global_venue_directory.json
"""

import json
import re
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path("/Users/eriksreinfelds/Documents/github/rust_crypto_mm")
OUT_PATH = ROOT / "research/cex/raw/squad1/global_venue_directory.json"

EXISTING_18 = {
    "backpack", "binance-futures", "binance-spot", "bingx-swap", "bitget-futures",
    "bybit-linear", "coinbase-spot", "deribit", "dydx-v4", "gate-futures",
    "htx-linear", "hyperliquid", "kraken-futures", "kucoin-futures", "lighter",
    "mexc-futures", "okx-swap", "paradex",
}
# Normalize base brand names for deduplication against the 18 + 50 catalog
EXISTING_BRANDS_18 = {
    "backpack", "binance", "bingx", "bitget", "bybit", "coinbase", "deribit",
    "dydx", "gate", "gateio", "htx", "huobi", "hyperliquid", "kraken", "kucoin",
    "lighter", "mexc", "okx", "paradex",
}
EXISTING_50 = {
    "aevo", "extended", "ethereal", "nado", "orderly", "grvt", "edgex", "hibachi",
    "bluefin", "vest", "pacifica", "aster", "standx", "apex-omni", "apex", "drift",
    "reya", "rabbitx", "helix", "injective", "cube-exchange", "cube", "kuru",
    "woox", "woo", "blofin", "phemex", "coinex", "flipster", "bitfinex",
    "cryptocom", "crypto.com", "whitebit", "lbank", "bitmart", "xt", "poloniex",
    "ascendex", "pionex", "deepcoin", "toobit", "zoomex", "hashkey-global",
    "hashkey", "bullish", "arkham-exchange", "arkham", "upbit", "bithumb",
    "coinone", "bitflyer", "gmocoin", "gmo", "bitbank", "bitso", "mercado-bitcoin",
    "coindcx", "indodax",
}
BONUS_10 = {
    "bitrue", "coincheck", "bitmex", "ostium", "variational", "deepbook",
    "korbit", "btcmarkets", "btc-markets", "bitstamp", "gemini",
}


def norm_slug(s: str) -> str:
    s = (s or "").lower().strip()
    s = re.sub(r"[^a-z0-9]+", "-", s).strip("-")
    return s


def fetch_json(url: str, timeout: int = 15):
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
            "Accept": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            data = json.loads(resp.read().decode("utf-8", errors="replace"))
            return {"ok": True, "status": resp.status, "data": data}
    except urllib.error.HTTPError as e:
        return {"ok": False, "status": e.code, "error": f"HTTP {e.code}: {e.reason}"}
    except Exception as e:
        return {"ok": False, "status": None, "error": str(e)}


def classify_known(slug: str, name: str) -> str:
    s = norm_slug(slug)
    n = norm_slug(name)
    tokens = {s, n, s.split("-")[0], n.split("-")[0]}
    if tokens & EXISTING_BRANDS_18:
        return "existing_18"
    if tokens & EXISTING_50 or s in EXISTING_50 or n in EXISTING_50:
        return "existing_50"
    if tokens & BONUS_10 or s in BONUS_10 or n in BONUS_10:
        return "bonus_10"
    return "NEW"


def main():
    sources_status = {}
    records = {}  # key -> record dict

    def upsert(key, name, venue_type, source, extra=None):
        k = norm_slug(key)
        if not k:
            return
        if k not in records:
            records[k] = {
                "id": k,
                "name": name,
                "venue_type": venue_type,
                "catalog_status": classify_known(k, name),
                "sources": [],
                "vol_24h_usd_directory": None,
                "country": None,
                "url": None,
                "chains": [],
            }
        rec = records[k]
        if source not in rec["sources"]:
            rec["sources"].append(source)
        if extra:
            if extra.get("vol_24h_usd") and (
                rec["vol_24h_usd_directory"] is None
                or extra["vol_24h_usd"] > rec["vol_24h_usd_directory"]
            ):
                rec["vol_24h_usd_directory"] = round(float(extra["vol_24h_usd"]), 2)
            if extra.get("country") and not rec["country"]:
                rec["country"] = extra["country"]
            if extra.get("url") and not rec["url"]:
                rec["url"] = extra["url"]
            if extra.get("chains"):
                rec["chains"] = sorted(set(rec["chains"]) | set(extra["chains"]))
            if extra.get("venue_type_override"):
                rec["venue_type"] = extra["venue_type_override"]

    # 1. DeFiLlama Derivatives (perp DEXs / options / CLOBs)
    r = fetch_json(
        "https://api.llama.fi/overview/derivatives?excludeTotalDataChart=true&excludeTotalDataChartBreakdown=true"
    )
    sources_status["defillama_derivatives"] = {
        "ok": r["ok"],
        "status": r.get("status"),
        "error": r.get("error"),
    }
    if r["ok"]:
        prots = r["data"].get("protocols", [])
        sources_status["defillama_derivatives"]["count"] = len(prots)
        for p in prots:
            vol = p.get("total24h") or 0
            # Keep active (>=$10k/24h) or notable CLOB/perp protocols
            if vol >= 10_000 or p.get("total7d", 0) >= 50_000:
                upsert(
                    p.get("slug") or p.get("name"),
                    p.get("displayName") or p.get("name"),
                    "perp_or_deriv_dex",
                    "defillama_derivatives",
                    {
                        "vol_24h_usd": vol,
                        "chains": p.get("chains") or [],
                    },
                )

    # 2. DeFiLlama DEXs (filter specifically for CLOB / orderbook DEX keywords or notable chains)
    r2 = fetch_json(
        "https://api.llama.fi/overview/dexs?excludeTotalDataChart=true&excludeTotalDataChartBreakdown=true"
    )
    sources_status["defillama_dexs"] = {
        "ok": r2["ok"],
        "status": r2.get("status"),
        "error": r2.get("error"),
    }
    CLOB_DEX_KEYWORDS = (
        "clob", "book", "order", "phoenix", "openbook", "manifest", "fermi",
        "kuru", "deepbook", "helix", "injective", "hyperliquid", "clober",
        "mangrove", "carbon", "dydx", "vertex", "nado", "bluefin", "drift",
        "zeta", "bullet", "serum", "dexalot", "demex", "kujira", "fin",
        "polkadex", "brine", "tanx", "idex", "loopring", "degate", "zig",
        "lighter", "paradex", "extended", "ethereal", "aevo", "grvt", "edgex",
        "hibachi", "vest", "pacifica", "aster", "standx", "apex", "reya",
        "derive", "lyra", "cube", "backpack", "variational", "ostium", "synfutures",
        "myx", "kiloex", "avantis", "orderly", "woofi", "gte", "bulba", "crystal",
        "capricorn", "ekubo", "turbos", "cetus", "aftermath", "turbodex", "sui",
    )
    if r2["ok"]:
        prots = r2["data"].get("protocols", [])
        sources_status["defillama_dexs"]["count"] = len(prots)
        for p in prots:
            name_l = (p.get("name") or "").lower()
            slug_l = (p.get("slug") or "").lower()
            vol = p.get("total24h") or 0
            if any(kw in name_l or kw in slug_l for kw in CLOB_DEX_KEYWORDS):
                if vol >= 1_000 or p.get("total7d", 0) >= 10_000:
                    upsert(
                        p.get("slug") or p.get("name"),
                        p.get("displayName") or p.get("name"),
                        "spot_or_clob_dex",
                        "defillama_dexs",
                        {
                            "vol_24h_usd": vol,
                            "chains": p.get("chains") or [],
                        },
                    )

    # 3. CoinGecko Spot Exchanges (page 1 & 2 -> up to 250 exchanges)
    for page in (1, 2):
        rcg = fetch_json(
            f"https://api.coingecko.com/api/v3/exchanges?per_page=150&page={page}"
        )
        sources_status[f"coingecko_exchanges_p{page}"] = {
            "ok": rcg["ok"],
            "status": rcg.get("status"),
            "error": rcg.get("error"),
        }
        if rcg["ok"] and isinstance(rcg["data"], list):
            sources_status[f"coingecko_exchanges_p{page}"]["count"] = len(rcg["data"])
            for ex in rcg["data"]:
                # Estimate USD vol from BTC vol * ~85000 (rough discovery sorting ONLY)
                btc_vol = ex.get("trade_volume_24h_btc") or 0
                upsert(
                    ex.get("id"),
                    ex.get("name"),
                    "cex_spot",
                    "coingecko_exchanges",
                    {
                        "vol_24h_usd": btc_vol * 85000 if btc_vol else None,
                        "country": ex.get("country"),
                        "url": ex.get("url"),
                    },
                )

    # 4. CoinGecko Derivatives Exchanges
    rcgd = fetch_json(
        "https://api.coingecko.com/api/v3/derivatives/exchanges?per_page=100"
    )
    sources_status["coingecko_derivatives"] = {
        "ok": rcgd["ok"],
        "status": rcgd.get("status"),
        "error": rcgd.get("error"),
    }
    if rcgd["ok"] and isinstance(rcgd["data"], list):
        sources_status["coingecko_derivatives"]["count"] = len(rcgd["data"])
        for ex in rcgd["data"]:
            btc_vol = float(ex.get("trade_volume_24h_btc") or 0)
            upsert(
                ex.get("id"),
                ex.get("name"),
                "cex_or_dex_deriv",
                "coingecko_derivatives",
                {
                    "vol_24h_usd": btc_vol * 85000 if btc_vol else None,
                    "country": ex.get("country"),
                    "url": ex.get("url"),
                },
            )

    # 5. CCXT public exchange list from GitHub (fast discovery phonebook)
    rccxt = fetch_json(
        "https://raw.githubusercontent.com/ccxt/ccxt/master/exchanges.json"
    )
    sources_status["ccxt_exchanges"] = {
        "ok": rccxt["ok"],
        "status": rccxt.get("status"),
        "error": rccxt.get("error"),
    }
    if rccxt["ok"]:
        ids = rccxt["data"].get("ids", []) if isinstance(rccxt["data"], dict) else []
        sources_status["ccxt_exchanges"]["count"] = len(ids)
        for ex_id in ids:
            upsert(ex_id, ex_id, "ccxt_listed", "ccxt", {})

    # 6. Curated AU-specific & obscure/emerging CLOB-DEXs / Regional CEXs to guarantee coverage
    curated = [
        ("independent-reserve", "Independent Reserve", "au_local_cex", "Australia", "https://www.independentreserve.com"),
        ("coinjar-exchange", "CoinJar Exchange", "au_local_cex", "Australia", "https://exchange.coinjar.com"),
        ("btc-markets", "BTC Markets", "au_local_cex", "Australia", "https://www.btcmarkets.net"),
        ("coinspot", "CoinSpot", "au_local_cex", "Australia", "https://www.coinspot.com.au"),
        ("swyftx", "Swyftx", "au_local_cex", "Australia", "https://swyftx.com"),
        ("kcex", "KCEX", "long_tail_cex", "Seychelles", "https://www.kcex.com"),
        ("bitunix", "Bitunix", "long_tail_cex", "Saint Vincent", "https://www.bitunix.com"),
        ("weex", "WEEX", "long_tail_cex", "Singapore", "https://www.weex.com"),
        ("tapbit", "Tapbit", "long_tail_cex", "Seychelles", "https://www.tapbit.com"),
        ("ourbit", "Ourbit", "long_tail_cex", "British Virgin Islands", "https://www.ourbit.com"),
        ("coinw", "CoinW", "long_tail_cex", "Dubai", "https://www.coinw.com"),
        ("digifinex", "DigiFinex", "long_tail_cex", "Seychelles", "https://www.digifinex.com"),
        ("probit", "ProBit Global", "long_tail_cex", "Seychelles", "https://www.probit.com"),
        ("biconomy", "Biconomy Exchange", "long_tail_cex", "Canada", "https://www.biconomy.com"),
        ("hotcoin", "Hotcoin Global", "long_tail_cex", "Australia/Global", "https://www.hotcoin.com"),
        ("bigone", "BigONE", "long_tail_cex", "Seychelles", "https://big.one"),
        ("latoken", "LATOKEN", "long_tail_cex", "Cayman Islands", "https://latoken.com"),
        ("cex-io", "CEX.IO", "long_tail_cex", "UK", "https://cex.io"),
        ("valr", "VALR", "regional_cex", "South Africa", "https://www.valr.com"),
        ("luno", "Luno", "regional_cex", "UK/Global", "https://www.luno.com"),
        ("bitvavo", "Bitvavo", "regional_cex", "Netherlands", "https://bitvavo.com"),
        ("nonkyc", "NonKYC.io", "long_tail_cex", "Seychelles", "https://nonkyc.io"),
        ("xeggex", "XeggeX", "long_tail_cex", "Seychelles", "https://xeggex.com"),
        ("tradeogre", "TradeOgre", "long_tail_cex", "Unknown", "https://tradeogre.com"),
        ("mexc-spot", "MEXC Spot", "long_tail_cex", "Seychelles", "https://www.mexc.com"),
        ("derive", "Derive (ex-Lyra)", "perp_or_deriv_dex", "Decentralized", "https://www.derive.xyz"),
        ("dexalot", "Dexalot (Avalanche CLOB)", "spot_or_clob_dex", "Decentralized", "https://dexalot.com"),
        ("phoenix-dex", "Phoenix (Solana CLOB)", "spot_or_clob_dex", "Decentralized", "https://www.phoenix.trade"),
        ("manifest-dex", "Manifest (Solana CLOB)", "spot_or_clob_dex", "Decentralized", "https://manifest.trade"),
        ("bullet-zeta", "Bullet / Zeta Markets", "perp_or_deriv_dex", "Decentralized", "https://bullet.xyz"),
        ("demex", "Demex (Carbon CLOB)", "perp_or_deriv_dex", "Decentralized", "https://app.dem.exchange"),
        ("clober", "Clober (On-Chain CLOB)", "spot_or_clob_dex", "Decentralized", "https://clober.io"),
        ("kiloex", "KiloEx", "perp_or_deriv_dex", "Decentralized", "https://www.kiloex.io"),
        ("myx-finance", "MYX Finance", "perp_or_deriv_dex", "Decentralized", "https://myx.finance"),
        ("synfutures", "SynFutures", "perp_or_deriv_dex", "Decentralized", "https://www.synfutures.com"),
        ("avantis", "Avantis (Base)", "perp_or_deriv_dex", "Decentralized", "https://www.avantisfi.com"),
        ("paradex-hip", "Paradex (Zero-Fee Retail)", "perp_or_deriv_dex", "Decentralized", "https://www.paradex.trade"),
        ("lighter-longtail", "Lighter (ZK Perp CLOB)", "perp_or_deriv_dex", "Decentralized", "https://lighter.xyz"),
        ("hyperliquid-hip3", "Hyperliquid HIP-3 (xyz/io/para/mkts)", "perp_or_deriv_dex", "Decentralized", "https://hyperliquid.xyz"),
        ("reya-network", "Reya Network", "perp_or_deriv_dex", "Decentralized", "https://reya.xyz"),
        ("variational-omni", "Variational Omni", "perp_or_deriv_dex", "Decentralized", "https://variational.io"),
        ("gte-megaeth", "GTE (MegaETH CLOB)", "spot_or_clob_dex", "Decentralized", "https://gte.xyz"),
        ("kuru-monad", "Kuru (Monad CLOB)", "spot_or_clob_dex", "Decentralized", "https://kuru.io"),
        ("deepbook-sui", "DeepBook v3 (Sui CLOB)", "spot_or_clob_dex", "Decentralized", "https://deepbook.tech"),
        ("okx-au", "OKX Australia", "au_local_cex", "Australia", "https://www.okx.com/en-au"),
        ("kraken-au", "Kraken Australia", "au_local_cex", "Australia", "https://www.kraken.com"),
        ("coinhako", "Coinhako", "regional_cex", "Singapore", "https://www.coinhako.com"),
        ("bitkub", "Bitkub", "regional_cex", "Thailand", "https://www.bitkub.com"),
        ("tokocrypto", "Tokocrypto", "regional_cex", "Indonesia", "https://www.tokocrypto.com"),
        ("ndax", "NDAX", "regional_cex", "Canada", "https://ndax.io"),
        ("paribu", "Paribu", "regional_cex", "Turkey", "https://www.paribu.com"),
        ("btcturk", "BtcTurk", "regional_cex", "Turkey", "https://www.btcturk.com"),
        ("zonda", "zondacrypto", "regional_cex", "Estonia/Poland", "https://zondacrypto.com"),
        ("exmo", "EXMO", "long_tail_cex", "UK/Lithuania", "https://exmo.com"),
        ("bit2me", "Bit2Me", "regional_cex", "Spain", "https://bit2me.com"),
        ("backpack-exchange", "Backpack Exchange", "long_tail_cex", "Dubai/Global", "https://backpack.exchange"),
        ("flipster-perp", "Flipster", "long_tail_cex", "Seychelles", "https://flipster.io"),
        ("pionex-cex", "Pionex", "long_tail_cex", "Singapore/US", "https://www.pionex.com"),
        ("p2b", "P2B", "long_tail_cex", "Lithuania", "https://p2pb2b.com"),
        ("azbit", "Azbit", "long_tail_cex", "Seychelles", "https://azbit.com"),
        ("coinstore", "Coinstore", "long_tail_cex", "Singapore", "https://www.coinstore.com"),
        ("fameex", "FameEX", "long_tail_cex", "Australia/Seychelles", "https://www.fameex.com"),
        ("orangex", "OrangeX", "long_tail_cex", "Seychelles", "https://www.orangex.com"),
        ("btcc", "BTCC", "long_tail_cex", "Lithuania/Global", "https://www.btcc.com"),
        ("btse", "BTSE", "long_tail_cex", "BVI", "https://www.btse.com"),
        ("delta-exchange", "Delta Exchange", "long_tail_cex", "Saint Vincent/India", "https://www.delta.exchange"),
        ("powertrade", "PowerTrade", "long_tail_cex", "Global", "https://power.trade"),
        ("thales", "Overtime / Thales", "perp_or_deriv_dex", "Decentralized", "https://overtimemarkets.xyz"),
        ("grvt-dex", "GRVT", "perp_or_deriv_dex", "Decentralized", "https://grvt.io"),
        ("hibachi-dex", "Hibachi", "perp_or_deriv_dex", "Decentralized", "https://hibachi.xyz"),
        ("standx-dex", "StandX", "perp_or_deriv_dex", "Decentralized", "https://standx.com"),
        ("pacifica-dex", "Pacifica", "perp_or_deriv_dex", "Decentralized", "https://pacifica.fi"),
    ]
    for cid, cname, ctype, ccountry, curl in curated:
        upsert(cid, cname, ctype, "curated_squad1", {"country": ccountry, "url": curl})

    # Deduplicate obvious alias duplicates created by curated suffixes
    all_list = sorted(
        records.values(),
        key=lambda x: (x["catalog_status"] == "NEW", x["vol_24h_usd_directory"] or 0),
        reverse=True,
    )
    counts_by_status = {}
    for r in all_list:
        counts_by_status[r["catalog_status"]] = counts_by_status.get(r["catalog_status"], 0) + 1

    # Keep top 280 entries by relevance/status to keep file < 200 KB
    trimmed = all_list[:350]
    out = {
        "generated_utc": datetime.now(timezone.utc).isoformat(),
        "note": "Discovery phonebook ONLY — volume/country fields from public directories are [ASSUMPTION], NOT measured orderbook truth.",
        "sources_status": sources_status,
        "total_discovered": len(records),
        "counts_by_catalog_status": counts_by_status,
        "venues_saved_count": len(trimmed),
        "venues": trimmed,
    }
    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    with open(OUT_PATH, "w") as f:
        json.dump(out, f, indent=2)
    print(f"Wrote {OUT_PATH} ({OUT_PATH.stat().st_size / 1024:.1f} KB)")
    print("Sources:", json.dumps(sources_status, indent=2))
    print("Counts by catalog status:", counts_by_status)
    print("Total distinct venues discovered:", len(records))

    # Print top 50 NEW venues by directory volume
    new_only = [v for v in all_list if v["catalog_status"] == "NEW"]
    print(f"\n=== TOP 40 NEWLY DISCOVERED VENUES (out of {len(new_only)} NEW) ===")
    for v in new_only[:40]:
        vol_m = (v["vol_24h_usd_directory"] or 0) / 1e6
        print(
            f"  {v['id']:<30} {v['venue_type']:<18} vol=${vol_m:>8.2f}M  src={','.join(v['sources'])}  ctry={v['country']}"
        )


if __name__ == "__main__":
    main()
