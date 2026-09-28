#!/usr/bin/env python3
from __future__ import annotations

import importlib
import inspect
import os
import sys
import tempfile
import traceback
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
site = Path.home() / ".local/lib/python3.12/site-packages"
if site.is_dir():
    sys.path.insert(0, str(site))

os.environ.setdefault("OPEN_BATCH_BYTES", "50000")
(ROOT / "tests" / "__init__.py").write_text("", encoding="utf-8")

MODULES = [
    "tests.test_data_integrity",
    "tests.test_batch_ops",
    "tests.test_writer_async",
    "tests.test_checkpoint_logging",
    "tests.test_steam_maintenance",
    "tests.test_queue_released",
    "tests.test_release_date_due",
    "tests.test_pics_due_refresh",
    "tests.test_pics_interrupt",
    "tests.test_release_schedule",
]


def main() -> int:
    passed = 0
    failed = []
    for mod_name in MODULES:
        mod = importlib.import_module(mod_name)
        for name, fn in inspect.getmembers(mod, inspect.isfunction):
            if not name.startswith("test_"):
                continue

            full = f"{mod_name}.{name}"
            try:
                if "tmp" in inspect.signature(fn).parameters:
                    with tempfile.TemporaryDirectory(prefix="srlm_") as td:
                        fn(Path(td))
                else:
                    fn()
                print(f"  PASS  {full}")
                passed += 1

            except Exception as e:
                print(f"  FAIL  {full}: {e}")
                traceback.print_exc()
                failed.append(full)

    print(f"\nresults: {passed} passed, {len(failed)} failed")

    if failed:
        for f in failed:
            print(f"  - {f}")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
