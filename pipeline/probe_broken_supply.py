"""批量探测「真坏片」的替代供给，输出可决策的清单。

只探测、不下载：给出每部片的候选（源、体积、码率、时长），
人选「时长正确里体积最小」的那条，再走换片流程。
"""
import json
import os
import sqlite3
import subprocess
import sys

HERE = "/opt/embytg/pipeline"
OUT = os.path.join(HERE, "logs", "broken_films_supply.json")


def main():
    con = sqlite3.connect(os.path.join(HERE, "tg.db"), timeout=30)
    rels = [r[0] for r in con.execute(
        "select rel from resource_state where note like 'incomplete:%' order by size desc")]
    con.close()
    print("  待探测 %d 部" % len(rels))
    res = []
    for i, rel in enumerate(rels, 1):
        print("  [%d/%d] %s" % (i, len(rels), rel.rsplit("/", 1)[-1][:44]), flush=True)
        try:
            r = subprocess.run([sys.executable, os.path.join(HERE, "movie_source_probe.py"),
                                "--rel", rel, "--json", OUT + ".tmp"],
                               capture_output=True, text=True, timeout=900)
            line = [l for l in (r.stdout or "").splitlines() if "值得换" in l or "找到" in l]
            res.append({"rel": rel, "out": (line[-1].strip() if line else "")[:160]})
            print("      %s" % res[-1]["out"], flush=True)
        except Exception as e:                                    # noqa: BLE001
            res.append({"rel": rel, "out": "探测失败 %s" % str(e)[:60]})
            print("      ✗ %s" % str(e)[:60], flush=True)
    json.dump(res, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print("  → %s" % OUT)


if __name__ == "__main__":
    main()
