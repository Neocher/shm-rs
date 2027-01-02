#!/usr/bin/env python3
"""汇总使用记录：python3 scripts/usage_report.py <data 目录> [天数]"""
import collections
import json
import pathlib
import sys
import time

data = pathlib.Path(sys.argv[1])
since = time.time() - float(sys.argv[2] if len(sys.argv) > 2 else 30) * 86400
asked, useful, missing, overlap = {}, {}, {}, {}
for name in ("usage_log.jsonl.1", "usage_log.jsonl"):
    path = data / name
    for line in path.read_text("utf-8", "replace").splitlines() if path.exists() else ():
        try:
            e = json.loads(line)
        except ValueError:
            continue  # 断电留下的半行
        if e["t"] < since:
            continue
        if e["kind"] != "feedback":
            asked[e["id"]] = e
            continue
        for key, into in (("useful", useful), ("missing", missing), ("overlap", overlap)):
            if key in e:
                into[e["id"]] = e[key]

print("检索", len(asked), dict(collections.Counter(e["caller"] for e in asked.values())))
print("没有结果", sum(not e["hits"] for e in asked.values()), "降级", sum(e["degraded"] for e in asked.values()))
print("有用", sum(bool(v) for v in useful.values()), "都没用", sum(not v for v in useful.values()), "没查到", len(missing))
print("回答与注入内容有重合（≥0.3，仅供参考）", sum(max(v.values(), default=0) >= 0.3 for v in overlap.values()), "/", len(overlap))
for rid in [i for i in asked if i in missing or useful.get(i) == []]:
    print("-", (asked[rid]["query"] or "（含密钥，未记）")[:80], "| 没查到:", missing.get(rid) or "未说明")
