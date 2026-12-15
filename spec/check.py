#!/usr/bin/env python3
"""Exhaustive TLC checks, including counterexamples to overstrong claims."""

import argparse
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile


ROOT = Path(__file__).resolve().parent
CASES = (
    ("pull", "CacheCoherence", "Pull", {}, None),
    ("polling", "CacheCoherence", "Polling", {}, None),
    ("eviction", "CacheCoherence", "Eviction", {}, None),
    ("tiered", "TieredCoherence", "Tiered", {}, None),
    ("caller-write", "CacheCoherence", "Pull",
     {"CallerWrites = FALSE": "CallerWrites = TRUE"}, "StoreAuthenticity"),
    ("lying-validator", "CacheCoherence", "Pull",
     {"LyingValidator = FALSE": "LyingValidator = TRUE"}, "ResponseSafety"),
    ("fresh-at-return", "CacheCoherence", "Pull", {}, "FreshAtReturn"),
    ("out-of-order-fetch", "CacheCoherence", "Pull", {}, "NoStoreRollback"),
    ("tier-divergence", "TieredCoherence", "Tiered", {}, "EqualCopies"),
    ("top-first", "TieredCoherence", "Tiered",
     {"TopFirst = FALSE": "TopFirst = TRUE"}, "NoOlderLower"),
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jar", required=True, type=Path, help="Official tla2tools.jar")
    parser.add_argument("--java", default="java", help="Java executable (Java 11+)")
    parser.add_argument(
        "--show-counterexamples", action="store_true",
        help="Print TLC traces for the expected invariant violations",
    )
    args = parser.parse_args()
    jar = args.jar.resolve()
    if not jar.is_file():
        parser.error(f"TLC jar does not exist: {jar}")

    # Keep TLC state, generated configs, and counterexample artifacts out of git.
    with tempfile.TemporaryDirectory(
        prefix="cache-browns-tlc-", dir=os.environ.get("TMPDIR")
    ) as scratch:
        for module in ("CacheCoherence", "TieredCoherence"):
            shutil.copyfile(ROOT / f"{module}.tla", Path(scratch) / f"{module}.tla")
        for label, module, base, changes, expected in CASES:
            config = (ROOT / f"{base}.cfg").read_text()
            for old, new in changes.items():
                if config.count(old) != 1:
                    raise ValueError(f"{label}: expected exactly one {old!r}")
                config = config.replace(old, new)
            if expected:
                # Check the target alone, so a different failing invariant cannot
                # accidentally satisfy a negative control.
                config = "\n".join(
                    line for line in config.splitlines()
                    if not line.startswith("INVARIANTS ")
                ) + f"\nINVARIANT {expected}\n"
            cfg = Path(scratch) / f"{label}.cfg"
            cfg.write_text(config)
            result = subprocess.run(
                [args.java, "-XX:+UseParallelGC", "-Xmx1g", "-cp", str(jar),
                 "tlc2.TLC", "-workers", "1",
                 "-metadir", str(Path(scratch) / label),
                 "-config", cfg.name, f"{module}.tla"],
                cwd=scratch, text=True, stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT, check=False,
            )
            if expected:
                passed = (
                    result.returncode == 12
                    and f"Invariant {expected} is violated." in result.stdout
                )
            else:
                passed = (
                    result.returncode == 0
                    and "Model checking completed. No error has been found."
                    in result.stdout
                )
            if not passed:
                print(result.stdout, file=sys.stderr)
                print(f"FAIL {label} (exit {result.returncode})", file=sys.stderr)
                return 1
            detail = f"expected counterexample: {expected}" if expected else "exhaustive"
            counts = next(
                (line for line in result.stdout.splitlines()
                 if "distinct states found" in line), ""
            )
            print(f"PASS {label}: {detail}", flush=True)
            if counts:
                print(f"  {counts}", flush=True)
            if expected and args.show_counterexamples:
                print(result.stdout, flush=True)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except OSError as error:
        print(f"Could not run model checks: {error}", file=sys.stderr)
        sys.exit(1)
