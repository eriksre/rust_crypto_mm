#!/usr/bin/env python3
"""
Helper: Discover exact GeckoTerminal network IDs for our target EVM chains.
"""
import json
import time
import urllib.request
from pathlib import Path

HEADERS = {"User-Agent": "rust-crypto-mm-research/1.0 (read-only)", "Accept": "application/json"}

def main():
    networks = []
    for page in range(1, 8):
        url = f"https://api.geckoterminal.com/api/v2/networks?page={page}"
        req = urllib.request.Request(url, headers=HEADERS)
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                items = data.get("data", [])
                if not items:
                    break
                for it in items:
                    networks.append({
                        "id": it.get("id"),
                        "name": it.get("attributes", {}).get("name"),
                        "coingecko_asset_platform_id": it.get("attributes", {}).get("coingecko_asset_platform_id"),
                    })
        except Exception as e:
            print(f"page {page} error: {e}")
            break
        time.sleep(0.4)

    targets = [
        "base", "arbitrum", "hyper", "monad", "unichain", "ink", "mantle",
        "sonic", "bera", "sei", "flare", "gnosis", "xdai", "linea", "plasma",
        "robinhood", "arc", "katana", "scroll", "mode", "world", "soneium",
        "megaeth", "elysium", "celo", "avalanche", "avax", "optimism", "xlayer"
    ]
    print(f"Total GeckoTerminal networks fetched: {len(networks)}")
    matched = []
    for n in networks:
        s = f"{n['id']} {n['name']}".lower()
        if any(t in s for t in targets):
            matched.append(n)
            print(f"  {n['id']:<24} | {n['name']}")

    out = Path("research/defi/raw/squad1/geckoterminal_networks.json")
    out.write_text(json.dumps({"total": len(networks), "matched": matched}, indent=2))
    print(f"Saved {out}")

if __name__ == "__main__":
    main()
