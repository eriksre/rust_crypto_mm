#!/usr/bin/env python3
"""Fetch live zero-lock-in (On-Demand / monthly cancel-anytime) cloud pricing.

Queries:
1. AWS Price List Query API (read-only public catalog via `aws pricing get-products`)
   for c7a.xlarge, c7i.xlarge, c8g.xlarge, c7g.xlarge, c7g.2xlarge across 7 regions.
2. Vultr public REST API v2 (`/v2/plans`, `/v2/plans-metal`, `/v2/regions`).
3. Azure Retail Prices public REST API (`prices.azure.com/api/retail/prices`).

Writes compact JSON (<500 KB) to research/cex/raw/squad6/cloud_pricing_measured.json.
"""

from __future__ import annotations

import datetime as dt
import json
import subprocess
import urllib.parse
import urllib.request
from pathlib import Path

HOURS_PER_MONTH = 730.0

AWS_REGIONS = {
    "ap-northeast-1": "Asia Pacific (Tokyo)",
    "ap-southeast-1": "Asia Pacific (Singapore)",
    "ap-northeast-2": "Asia Pacific (Seoul)",
    "eu-west-2": "EU (London)",
    "eu-west-1": "EU (Ireland)",
    "eu-central-1": "EU (Frankfurt)",
    "us-east-1": "US East (N. Virginia)",
}

AWS_INSTANCES = [
    "c7a.xlarge",
    "c7i.xlarge",
    "c8g.xlarge",
    "c7g.xlarge",
    "c7g.2xlarge",
]

AZURE_REGIONS = {
    "japaneast": "Tokyo",
    "southeastasia": "Singapore",
    "koreacentral": "Seoul",
    "uksouth": "London",
    "germanywestcentral": "Frankfurt",
    "eastus": "Virginia",
}


def fetch_json(url: str, timeout: int = 20) -> dict:
    req = urllib.request.Request(url, headers={"User-Agent": "rust_crypto_mm-squad6-pricing/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def query_aws_instance(instance_type: str, profile: str = "personal") -> dict:
    cmd = [
        "aws",
        "--profile",
        profile,
        "--region",
        "us-east-1",
        "pricing",
        "get-products",
        "--service-code",
        "AmazonEC2",
        "--filters",
        f"Type=TERM_MATCH,Field=instanceType,Value={instance_type}",
        "Type=TERM_MATCH,Field=operatingSystem,Value=Linux",
        "Type=TERM_MATCH,Field=tenancy,Value=Shared",
        "Type=TERM_MATCH,Field=preInstalledSw,Value=NA",
        "Type=TERM_MATCH,Field=capacitystatus,Value=Used",
        "--max-results",
        "100",
        "--output",
        "json",
    ]
    out = subprocess.check_output(cmd, text=True)
    data = json.loads(out)
    wanted_locations = {v: k for k, v in AWS_REGIONS.items()}
    results = {}
    for raw in data.get("PriceList", []):
        item = json.loads(raw) if isinstance(raw, str) else raw
        attrs = item.get("product", {}).get("attributes", {})
        loc = attrs.get("location", "")
        if loc not in wanted_locations:
            continue
        region_code = wanted_locations[loc]
        od_terms = item.get("terms", {}).get("OnDemand", {})
        hourly = None
        for term in od_terms.values():
            for dim in term.get("priceDimensions", {}).values():
                usd = dim.get("pricePerUnit", {}).get("USD")
                if usd is not None:
                    hourly = float(usd)
                    break
        if hourly is not None:
            results[region_code] = {
                "location": loc,
                "vcpu": attrs.get("vcpu"),
                "memory": attrs.get("memory"),
                "network_performance": attrs.get("networkPerformance"),
                "processor": attrs.get("physicalProcessor"),
                "hourly_usd": round(hourly, 5),
                "monthly_730h_usd": round(hourly * HOURS_PER_MONTH, 2),
            }
    return results


def query_vultr() -> dict:
    plans = fetch_json("https://api.vultr.com/v2/plans").get("plans", [])
    metal = fetch_json("https://api.vultr.com/v2/plans-metal").get("plans_metal", [])
    regions = fetch_json("https://api.vultr.com/v2/regions").get("regions", [])
    region_map = {r["id"]: f"{r.get('city')}, {r.get('country')}" for r in regions}
    target_rids = {"nrt", "sgp", "icn", "lhr", "fra", "ewr"}

    selected_vps = []
    for p in plans:
        if p.get("vcpu_count") == 4 and p.get("type") in {"vhf", "vhp", "voc", "voc-c", "vc2"}:
            avail = sorted(set(p.get("locations", [])) & target_rids)
            if not avail:
                continue
            selected_vps.append(
                {
                    "id": p["id"],
                    "type": p["type"],
                    "vcpu": p["vcpu_count"],
                    "ram_mb": p["ram"],
                    "disk_gb": p["disk"],
                    "bandwidth_gb": p["bandwidth"],
                    "monthly_usd": p["monthly_cost"],
                    "hourly_usd": p.get("hourly_cost"),
                    "target_locations": avail,
                }
            )
    selected_metal = []
    for m in metal:
        avail = sorted(set(m.get("locations", [])) & target_rids)
        if m.get("monthly_cost", 9999) <= 350 and avail:
            selected_metal.append(
                {
                    "id": m["id"],
                    "cpu_model": m.get("cpu_model"),
                    "cpu_count": m.get("cpu_count"),
                    "cpu_threads": m.get("cpu_threads"),
                    "ram_mb": m.get("ram"),
                    "bandwidth_gb": m.get("bandwidth"),
                    "monthly_usd": m.get("monthly_cost"),
                    "hourly_usd": m.get("hourly_cost"),
                    "target_locations": avail,
                }
            )
    return {
        "regions": {k: region_map.get(k) for k in sorted(target_rids)},
        "vps_4vcpu": sorted(selected_vps, key=lambda x: (x["monthly_usd"], x["id"])),
        "bare_metal_le_350": sorted(selected_metal, key=lambda x: x["monthly_usd"]),
    }


def query_azure() -> dict:
    skus = ["Standard_F4s_v2", "Standard_F4als_v6", "Standard_D4ps_v5"]
    out = {}
    for sku in skus:
        flt = (
            f"serviceName eq 'Virtual Machines' and armSkuName eq '{sku}' "
            "and priceType eq 'Consumption'"
        )
        url = "https://prices.azure.com/api/retail/prices?" + urllib.parse.urlencode({"$filter": flt})
        items = fetch_json(url).get("Items", [])
        sku_regions = {}
        for it in items:
            reg = it.get("armRegionName", "")
            if reg not in AZURE_REGIONS:
                continue
            prod = it.get("productName", "")
            meter = it.get("meterName", "")
            if "Windows" in prod or "Spot" in meter or "Low Priority" in meter:
                continue
            hourly = float(it["retailPrice"])
            # keep lowest standard Linux pay-as-you-go if duplicates
            if reg not in sku_regions or hourly < sku_regions[reg]["hourly_usd"]:
                sku_regions[reg] = {
                    "city": AZURE_REGIONS[reg],
                    "product": prod,
                    "hourly_usd": round(hourly, 5),
                    "monthly_730h_usd": round(hourly * HOURS_PER_MONTH, 2),
                }
        out[sku] = sku_regions
    return out


def main() -> None:
    now_utc = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    payload = {
        "measured_utc": now_utc,
        "hours_per_month": HOURS_PER_MONTH,
        "aws_on_demand_linux": {},
        "vultr_cancel_anytime": {},
        "azure_payg_linux": {},
        "errors": [],
    }

    for inst in AWS_INSTANCES:
        try:
            payload["aws_on_demand_linux"][inst] = query_aws_instance(inst)
        except Exception as exc:  # noqa: BLE001
            payload["errors"].append({"source": f"aws:{inst}", "error": str(exc)})

    try:
        payload["vultr_cancel_anytime"] = query_vultr()
    except Exception as exc:  # noqa: BLE001
        payload["errors"].append({"source": "vultr", "error": str(exc)})

    try:
        payload["azure_payg_linux"] = query_azure()
    except Exception as exc:  # noqa: BLE001
        payload["errors"].append({"source": "azure", "error": str(exc)})

    out_path = Path("research/cex/raw/squad6/cloud_pricing_measured.json")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(payload, indent=2) + "\n")
    print(f"Wrote {out_path} ({out_path.stat().st_size} bytes), errors={len(payload['errors'])}")


if __name__ == "__main__":
    main()
