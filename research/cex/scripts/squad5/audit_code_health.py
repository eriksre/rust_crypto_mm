#!/usr/bin/env python3
"""Read-only workspace code-health & hot-path hygiene scanner for rust_crypto_mm."""

import glob
import os
import re
import sys


def main() -> None:
    crates = sorted(glob.glob("crates/*"))
    print(f"Workspace crates: {len(crates)}")
    tot_loc = 0
    for c in crates:
        rs_files = glob.glob(f"{c}/src/**/*.rs", recursive=True)
        test_files = glob.glob(f"{c}/tests/**/*.rs", recursive=True)
        bench_files = glob.glob(f"{c}/benches/**/*.rs", recursive=True)
        loc = sum(sum(1 for _ in open(f)) for f in rs_files)
        tot_loc += loc
        t_inline = sum(len(re.findall(r"#\[(?:tokio::)?test\]", open(f).read())) for f in rs_files)
        t_integ = sum(len(re.findall(r"#\[(?:tokio::)?test\]", open(f).read())) for f in test_files)
        allows_dead = sum(
            len(re.findall(r"#\[allow\([^)]*(?:dead_code|unused)[^)]*\)\]", open(f).read()))
            for f in rs_files
        )
        json_val = sum(
            len(re.findall(r"serde_json::Value", open(f).read().split("#[cfg(test)]")[0]))
            for f in rs_files
        )
        std_mutex = sum(len(re.findall(r"std::sync::Mutex", open(f).read())) for f in rs_files)
        unwraps = sum(
            len(re.findall(r"\.unwrap\(\)", open(f).read().split("#[cfg(test)]")[0]))
            for f in rs_files
        )
        print(
            f"{os.path.basename(c):18s} files={len(rs_files):2d} loc={loc:5d} "
            f"tests={t_inline:3d}+{t_integ:2d} benches={len(bench_files)} "
            f"allow_dead={allows_dead:2d} json_val={json_val:2d} "
            f"std_mtx={std_mutex} non_test_unwrap={unwraps:2d}"
        )
    print(f"Total src LOC: {tot_loc:,}")


if __name__ == "__main__":
    main()
