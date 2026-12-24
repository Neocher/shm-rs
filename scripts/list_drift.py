#!/usr/bin/env python3
"""可读打印 golden/drift.json（漂移清单，供人工审，stdlib-only）。"""

from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def main() -> int:
    path = ROOT / "golden" / "drift.json"
    if not path.exists():
        print(f"missing {path}", file=sys.stderr)
        return 1
    with path.open(encoding="utf-8") as f:
        drift = json.load(f)
    print(f"共 {len(drift)} 条冻结漂移：")
    for d in drift:
        frozen = "frozen" if d.get("frozen") else "OPEN"
        print(f"  [{d.get('id')}] ({d.get('surface')}, {frozen}) {d.get('desc')}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
