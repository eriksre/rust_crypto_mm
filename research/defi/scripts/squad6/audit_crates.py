#!/usr/bin/env python3
"""
Squad 6: Rust Crate & Dependency Compatibility Audit via crates.io API.
Fetches exact latest stable versions, MSRV, editions, features, and direct
dependencies for candidate DeFi / EVM / Solana / Sui crates, checking for
OpenSSL, native-tls, aws-lc-sys, and C/C++ build-tool baggage.

Run via:
  uv run --with httpx python3 research/defi/scripts/squad6/audit_crates.py
"""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx

RAW_DIR = Path("research/defi/raw/squad6")

CRATES = [
    # Modular Alloy crates
    "alloy-primitives",
    "alloy-sol-types",
    "alloy-rlp",
    "alloy-eips",
    "alloy-consensus",
    "alloy-signer",
    "alloy-signer-local",
    "alloy-network",
    "alloy-rpc-types-eth",
    "alloy-provider",
    "alloy-transport-http",
    "alloy-transport-ws",
    "alloy",
    # Pure-Rust crypto & math primitives
    "ruint",
    "k256",
    "tiny-keccak",
    "ed25519-dalek",
    "bs58",
    "blake2",
    # EVM simulation
    "revm",
    "revm-primitives",
]

FLAGGED_DEPS = {
    "openssl",
    "openssl-sys",
    "native-tls",
    "aws-lc-sys",
    "aws-lc-rs",
    "secp256k1-sys",
    "c-kzg",
    "blst",
    "reqwest",
}


async def audit_one(client: httpx.AsyncClient, name: str) -> dict[str, Any]:
    meta_url = f"https://crates.io/api/v1/crates/{name}"
    r = await client.get(meta_url)
    if r.status_code != 200:
        return {"crate": name, "error": f"HTTP {r.status_code}"}
    body = r.json()
    c = body["crate"]
    max_stable = c.get("max_stable_version") or c.get("newest_version")
    versions = body.get("versions", [])
    v_obj = next((v for v in versions if v.get("num") == max_stable), versions[0] if versions else {})
    ver_num = v_obj.get("num", max_stable)
    features = v_obj.get("features", {})

    # Fetch dependencies for max_stable
    dep_url = f"https://crates.io/api/v1/crates/{name}/{ver_num}/dependencies"
    r_dep = await client.get(dep_url)
    deps_raw = r_dep.json().get("dependencies", []) if r_dep.status_code == 200 else []
    normal_deps = [d for d in deps_raw if d.get("kind") == "normal"]
    required_normal = [d["crate_id"] for d in normal_deps if not d.get("optional")]
    optional_normal = [d["crate_id"] for d in normal_deps if d.get("optional")]
    flagged_required = [d for d in required_normal if d in FLAGGED_DEPS]
    flagged_optional = [d for d in optional_normal if d in FLAGGED_DEPS]

    return {
        "crate": name,
        "max_stable_version": ver_num,
        "newest_version": c.get("newest_version"),
        "rust_version": v_obj.get("rust_version"),
        "edition": v_obj.get("edition"),
        "license": v_obj.get("license"),
        "crate_size_bytes": v_obj.get("crate_size"),
        "updated_at": v_obj.get("updated_at"),
        "default_features": features.get("default", []),
        "tls_or_crypto_features": {
            k: v
            for k, v in features.items()
            if any(tok in k.lower() for tok in ("tls", "rustls", "native", "k256", "kzg", "reqwest", "ws", "http", "std", "signer"))
        },
        "required_normal_dep_count": len(required_normal),
        "optional_normal_dep_count": len(optional_normal),
        "required_normal_deps": sorted(required_normal),
        "flagged_required_deps": sorted(flagged_required),
        "flagged_optional_deps": sorted(flagged_optional),
    }


async def main() -> None:
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    utc_start = datetime.now(timezone.utc).isoformat()
    headers = {"User-Agent": "rust_crypto_mm-squad6-audit (research)"}
    results: list[dict[str, Any]] = []
    async with httpx.AsyncClient(headers=headers, timeout=10.0) as client:
        for name in CRATES:
            res = await audit_one(client, name)
            results.append(res)
            print(
                f"{name:22s} v={str(res.get('max_stable_version')):10s} "
                f"msrv={str(res.get('rust_version')):6s} "
                f"req_deps={str(res.get('required_normal_dep_count')):3s} "
                f"flagged_req={res.get('flagged_required_deps')}",
                flush=True,
            )
            await asyncio.sleep(0.15)  # Polite crates.io crawl rate

    out = {
        "audit": "squad6_crates_io_compatibility",
        "utc_start": utc_start,
        "utc_end": datetime.now(timezone.utc).isoformat(),
        "crates": results,
    }
    out_path = RAW_DIR / "crates_io_audit.json"
    out_path.write_text(json.dumps(out, indent=2))
    print(f"\nSaved audit of {len(results)} crates to {out_path}")


if __name__ == "__main__":
    asyncio.run(main())
