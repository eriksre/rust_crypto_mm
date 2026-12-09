#!/usr/bin/env python3
"""
Fetch exact verbatim primary-source Markdown/HTML docs for fees, ToS, restricted jurisdictions,
and rate/volume-quota rules across GRVT, Hyperliquid, Lighter, Extended, CoinJar, IR, Bulk, Ondo, EVEDEX.
"""

import json
import re
import urllib.request
from datetime import datetime, timezone


def get(url, timeout=15):
    hdrs = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36"}
    req = urllib.request.Request(url, headers=hdrs)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.geturl(), r.read().decode("utf-8", errors="replace")
    except Exception as e:
        return None, url, str(e)


def strip_html(h):
    t = re.sub(r"<script[^>]*>.*?</script>", " ", h, flags=re.S | re.I)
    t = re.sub(r"<style[^>]*>.*?</style>", " ", t, flags=re.S | re.I)
    t = re.sub(r"<[^>]+>", "\n", t)
    t = re.sub(r"&nbsp;", " ", t)
    t = re.sub(r"&amp;", "&", t)
    t = re.sub(r"&#x27;|&#39;", "'", t)
    t = re.sub(r"&quot;", '"', t)
    return "\n".join(x.strip() for x in t.splitlines() if x.strip())


def main():
    out = {"utc": datetime.now(timezone.utc).isoformat(), "sources": {}}

    # Discover exact URLs from sitemaps/llms.txt first
    _, _, grvt_sm = get("https://help.grvt.io/sitemap.xml")
    grvt_urls = re.findall(r"<loc>(https://help\.grvt\.io/[^<]+)</loc>", grvt_sm)
    grvt_wanted = [
        u for u in grvt_urls
        if any(w in u.lower() for w in ["restrict", "jurisdict", "eligible", "country", "countr", "kyc", "mm-program", "market-maker", "fee-model", "withdraw"])
    ]

    _, _, lt_llms = get("https://docs.lighter.xyz/llms.txt")
    lt_urls = re.findall(r"https://docs\.lighter\.xyz/[^\s\)\"<>]+\.md", lt_llms)
    lt_wanted = [
        u for u in lt_urls
        if any(w in u.lower() for w in ["fee", "tier", "account", "quota", "rate-limit", "latency", "restrict", "legal", "term"])
    ]

    _, _, bulk_llms = get("https://docs.bulk.trade/llms.txt")
    bulk_urls = re.findall(r"https://docs\.bulk\.trade/[^\s\)\"<>]+\.md", bulk_llms)
    bulk_wanted = [
        u for u in bulk_urls
        if any(w in u.lower() for w in ["fee", "orderbook", "ws", "websocket", "book", "trade", "legal", "term", "restrict", "introduction", "rate-limit"])
    ]

    targets = {
        "extended_fees": "https://docs.extended.exchange/trading/trading-fees-and-rebates.md",
        "extended_restricted": "https://docs.extended.exchange/legal/restricted-countries.md",
        "extended_tos_interface": "https://docs.extended.exchange/legal/terms-of-use/interface-terms-of-use.md",
        "extended_tos_spot": "https://docs.extended.exchange/legal/terms-of-use/spot-trading-service-terms-of-use.md",
        "lighter_fees": "https://docs.lighter.xyz/trading/trading-fees.md",
        "lighter_apidocs_ratelimits": "https://apidocs.lighter.xyz/docs/rate-limits",
        "lighter_apidocs_volumequota": "https://apidocs.lighter.xyz/docs/volume-quota-program",
        "lighter_apidocs_accounttypes": "https://apidocs.lighter.xyz/docs/account-types",
        "hl_fees_md": "https://hyperliquid.gitbook.io/hyperliquid-docs/trading/fees.md",
        "hl_hip3_md": "https://hyperliquid.gitbook.io/hyperliquid-docs/hyperliquid-improvement-proposals-hips/hip-3-builder-deployed-perpetuals.md",
        "coinjar_exchange_fees": "https://support.coinjar.com/hc/en-us/articles/210201303-CoinJar-Exchange-fees",
        "coinjar_support_search": "https://support.coinjar.com/api/v2/help_center/en-us/articles/search.json?query=CoinJar+Exchange+fees",
        "ir_fees": "https://www.independentreserve.com/au/fees",
        "bulk_fees": "https://docs.bulk.trade/bulk-exchange/fees.md",
        "bulk_intro": "https://docs.bulk.trade/api-reference/introduction.md",
        "evedex_llms": "https://docs.evedex.com/llms.txt",
        "evedex_home": "https://docs.evedex.com/",
    }

    for u in grvt_wanted[:8]:
        slug = "grvt_" + u.rstrip("/").split("/")[-1][:40]
        targets[slug] = u
    for u in lt_wanted[:8]:
        slug = "lt_" + u.rstrip("/").split("/")[-1][:40]
        targets[slug] = u
    for u in bulk_wanted[:8]:
        slug = "bulk_" + u.rstrip("/").split("/")[-1][:40]
        targets[slug] = u

    for name, url in targets.items():
        st, fu, body = get(url)
        if st == 200:
            text = body if (url.endswith(".md") or url.endswith(".txt") or url.endswith(".json") or "search.json" in url) else strip_html(body)
            out["sources"][name] = {
                "url": url,
                "final_url": fu,
                "status": st,
                "len": len(text),
                "excerpt": text[:12000],
            }
        else:
            out["sources"][name] = {"url": url, "status": st, "error": body[:300]}

    out["discovered_urls"] = {
        "grvt_wanted": grvt_wanted,
        "lt_wanted": lt_wanted,
        "bulk_wanted": bulk_wanted,
    }

    path = "/Users/eriksreinfelds/Documents/github/rust_crypto_mm/research/cex/raw/wave2/primary_tos_and_fees_exact.json"
    with open(path, "w", encoding="utf-8") as f:
        json.dump(out, f, indent=2)
    print(f"Saved {path} ({len(json.dumps(out))/1024:.1f} KB)")
    for k, v in out["sources"].items():
        print(f"  {k:44s} status={v.get('status')} len={v.get('len', 0)}")


if __name__ == "__main__":
    main()
