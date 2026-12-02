"""为「真坏片」生成换片计划并汇总成可执行清单（只出计划，不下载）。"""
import json
import os
import sqlite3
import subprocess
import sys

HERE = "/opt/embytg/pipeline"
OUT = os.path.join(HERE, "logs", "broken_films_plan.json")


def main():
    con = sqlite3.connect(os.path.join(HERE, "tg.db"), timeout=30)
    rels = [r[0] for r in con.execute(
        "select rel from resource_state where note like 'incomplete:%' order by size desc")]
    con.close()
    rows = []
    for rel in rels:
        tmp = "/tmp/plan_%s.json" % abs(hash(rel))
        try:
            subprocess.run([sys.executable, os.path.join(HERE, "movie_upgrade.py"),
                            "--rel", rel, "--json", tmp],
                           capture_output=True, text=True, timeout=400)
            d = json.load(open(tmp, encoding="utf-8"))
            it = (d.get("items") or [{}])[0]
            pick = it.get("pick") or {}
            rows.append({
                "rel": rel, "title": it.get("title"), "cur_mbps": it.get("cur_mbps"),
                "pick_mbps": pick.get("mbps"), "pick_gb": round((pick.get("size") or 0) / 1e9, 2),
                "pick_tier": pick.get("tier"), "pick_src": pick.get("source"),
                "verdict": it.get("verdict"), "target": it.get("target"),
            })
            print("  %-22s 现%5.2f → %5.2fMbps %6.2fGB %s"
                  % ((it.get("title") or "?")[:22], it.get("cur_mbps") or 0,
                     pick.get("mbps") or 0, (pick.get("size") or 0) / 1e9,
                     pick.get("source") or "无"), flush=True)
        except Exception as e:                                    # noqa: BLE001
            rows.append({"rel": rel, "error": str(e)[:80]})
            print("  ✗ %s：%s" % (rel.rsplit("/", 1)[-1][:30], str(e)[:50]), flush=True)
    json.dump(rows, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    ok = [r for r in rows if r.get("pick_gb")]
    print("  可换 %d 部，合计 %.1f GB" % (len(ok), sum(r["pick_gb"] for r in ok)))
    print("  → %s" % OUT)


if __name__ == "__main__":
    main()
