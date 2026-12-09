#!/usr/bin/env python3
"""Fix two exact measurements: (1) deBridge DLN fill latency using `blockTimeStamp`, (2) Polygon UniswapX recency & on-chain fillers."""
import concurrent.futures
import json
import ssl
import time
import urllib.error
import urllib.request
from collections import Counter, defaultdict
from datetime import datetime, timezone

CTX = ssl.create_default_context()
HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; squad5-research/1.0)", "Accept": "application/json"}

def http_json(url, body=None, timeout=15, retries=4):
    data = json.dumps(body).encode() if body is not None else None
    h = dict(HEADERS)
    if data: h["Content-Type"] = "application/json"
    for att in range(retries):
        req = urllib.request.Request(url, data=data, headers=h, method="POST" if data else "GET")
        try:
            with urllib.request.urlopen(req, timeout=timeout, context=CTX) as r:
                return json.loads(r.read())
        except urllib.error.HTTPError as e:
            if e.code == 429 and att < retries - 1:
                time.sleep(1.5 * (2 ** att))
                continue
            return None
        except Exception:
            if att < retries - 1:
                time.sleep(1.0)
                continue
            return None
    return None

# 2. UniswapX recency & fillers FIRST (gives DLN 429 window time to cool)
ux_check = {}
for cid, name, rpc_u in [
    (1, "Ethereum", "https://ethereum-rpc.publicnode.com"),
    (42161, "Arbitrum", "https://arb1.arbitrum.io/rpc"),
    (8453, "Base", "https://base-rpc.publicnode.com"),
    (130, "Unichain", "https://mainnet.unichain.org"),
    (137, "Polygon", "https://polygon.drpc.org"),
]:
    r = http_json(f"https://api.uniswap.org/v2/orders?chainId={cid}&limit=50") or {}
    orders = r.get("orders", [])
    ts_list = [o.get("createdAt") for o in orders if o.get("createdAt")]
    newest = datetime.fromtimestamp(max(ts_list), tz=timezone.utc).isoformat() if ts_list else None
    oldest = datetime.fromtimestamp(min(ts_list), tz=timezone.utc).isoformat() if ts_list else None
    fillers = Counter()
    if cid in (137, 130):
        filled = [o for o in orders if o.get("orderStatus") == "filled" and o.get("txHash")][:25]
        def get_from(o):
            try:
                res_tx = http_json(rpc_u, {"jsonrpc": "2.0", "id": 1, "method": "eth_getTransactionByHash", "params": [o["txHash"]]})
                return ((res_tx or {}).get("result") or {}).get("from")
            except Exception:
                return None
        with concurrent.futures.ThreadPoolExecutor(max_workers=5) as ex:
            for fr in ex.map(get_from, filled):
                if fr:
                    fillers[fr.lower()] += 1
    tot_f = sum(fillers.values())
    hhi = round(sum((c / tot_f) ** 2 for c in fillers.values()), 4) if tot_f else None
    ux_check[name] = {
        "n": len(orders), "newest_utc": newest, "oldest_utc": oldest,
        "fillers_checked": tot_f, "unique_fillers": len(fillers), "hhi": hhi, "top_fillers": fillers.most_common(5),
    }
    print(f"UX {name:10s} n={len(orders)} span={oldest}..{newest} | fillers(n={tot_f}) uniq={len(fillers)} hhi={hhi} top={fillers.most_common(3)}")

# 1. deBridge DLN exact latency & realized same-stable spreads (gentle 0.6s spacing)
res = http_json("https://stats-api.dln.trade/api/Orders/filteredList", {"take": 30, "skip": 0, "orderStates": ["Fulfilled", "ClaimedUnlock"]})
oids = [o["orderId"]["stringValue"] for o in (res or {}).get("orders", [])[:20]]
details = []
for oid in oids:
    d = http_json(f"https://stats-api.dln.trade/api/Orders/{oid}")
    if d:
        details.append(d)
    time.sleep(0.6)

lats = []
by_corr = defaultdict(lambda: {"lats": [], "takers": Counter(), "stable_bps": [], "op_bps": []})
takers_all = Counter()
for d in details:
    c = d.get("createdSrcEventMetadata") or {}
    f = d.get("fulfilledDstEventMetadata") or {}
    t0, t1 = c.get("blockTimeStamp"), f.get("blockTimeStamp")
    gc = (d.get("giveOfferWithMetadata") or {}).get("chainId", {}).get("stringValue")
    tc = (d.get("takeOfferWithMetadata") or {}).get("chainId", {}).get("stringValue")
    gsym = ((d.get("giveOfferWithMetadata") or {}).get("symbol") or "").upper()
    tsym = ((d.get("takeOfferWithMetadata") or {}).get("symbol") or "").upper()
    taker = (d.get("taker") or {}).get("stringValue") or (d.get("unlockAuthorityDst") or {}).get("stringValue")
    ck = f"{gc}->{tc}"
    if taker:
        takers_all[taker] += 1
        by_corr[ck]["takers"][taker] += 1
    if t0 and t1:
        lat = int(t1) - int(t0)
        if -30 <= lat <= 3600:
            lats.append(lat)
            by_corr[ck]["lats"].append(lat)
    if gsym in ("USDC", "USDT", "USDC.E") and tsym in ("USDC", "USDT", "USDC.E"):
        try:
            gd = int((d.get("giveOfferWithMetadata") or {}).get("decimals") or 6)
            td = int((d.get("takeOfferWithMetadata") or {}).get("decimals") or 6)
            ga = int((d.get("giveOfferWithMetadata") or {}).get("amount", {}).get("stringValue") or 0) / (10 ** gd)
            ta = int((d.get("actualFulfillAmount") or {}).get("stringValue") or (d.get("takeOfferWithMetadata") or {}).get("amount", {}).get("stringValue") or 0) / (10 ** td)
            if ga > 0 and ta > 0:
                bps = (ga - ta) / ga * 10_000.0
                if -50 <= bps <= 2000:
                    by_corr[ck]["stable_bps"].append((round(ga, 2), round(bps, 2)))
        except Exception:
            pass
    try:
        om = d.get("orderMetadata") or {}
        op_amt = int(om.get("operatingExpensesAmount") or 0)
        give_amt = int((d.get("giveOfferWithMetadata") or {}).get("amount", {}).get("stringValue") or 0)
        if give_amt > 0 and op_amt > 0:
            ob = op_amt / give_amt * 10_000.0
            if ob <= 5000:
                by_corr[ck]["op_bps"].append(round(ob, 2))
    except Exception:
        pass

lats.sort()
if lats:
    print(f"DLN exact latency (N={len(lats)}): min={lats[0]}s p25={lats[len(lats)//4]}s p50={lats[len(lats)//2]}s p75={lats[int(len(lats)*0.75)]}s p95={lats[int(len(lats)*0.95)]}s max={lats[-1]}s")
else:
    print(f"DLN rate-limited / N=0 (details={len(details)})")
print(f"DLN takers (N={sum(takers_all.values())}): unique={len(takers_all)} top5={takers_all.most_common(5)}")
for ck, v in sorted(by_corr.items(), key=lambda kv: -sum(kv[1]["takers"].values()))[:12]:
    ls = sorted(v["lats"])
    print(f"  DLN {ck:18s} n={sum(v['takers'].values()):2d} uniq={len(v['takers'])} p50_lat={ls[len(ls)//2] if ls else None}s stable_samples={v['stable_bps'][:4]}")

out = {
    "checked_at_utc": datetime.now(timezone.utc).isoformat(),
    "dln_latency_summary": {
        "n": len(lats), "min_s": lats[0] if lats else None, "p25_s": lats[len(lats)//4] if lats else None,
        "p50_s": lats[len(lats)//2] if lats else None, "p75_s": lats[int(len(lats)*0.75)] if lats else None,
        "p95_s": lats[int(len(lats)*0.95)] if lats else None, "max_s": lats[-1] if lats else None,
        "unique_takers": len(takers_all), "top_takers": takers_all.most_common(10),
        "corridors": {ck: {"n": sum(v["takers"].values()), "unique_takers": len(v["takers"]), "p50_lat_s": sorted(v["lats"])[len(v["lats"])//2] if v["lats"] else None, "stable_samples": v["stable_bps"][:6]} for ck, v in by_corr.items()},
    },
    "uniswapx_recency_and_fillers": ux_check,
}
with open("research/defi/raw/squad5/latency_and_ux_check.json", "w") as f:
    json.dump(out, f, indent=2)
print("Saved research/defi/raw/squad5/latency_and_ux_check.json")
