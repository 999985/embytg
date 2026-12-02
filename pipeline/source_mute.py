"""源站暂停/恢复：带到期时间的自动解禁。

为什么需要：源站维护、迁移、限流都是临时的。手工 disable 再手工 enable，
一定会忘——忘了就是永久少一个源（video.emos.best 至今还挂着 E110 的禁用）。

约定
----
  config/sources.json 里：
    "disabled": true,
    "disabled_until": "2026-12-05T12:00:00+08:00",
    "disabled_reason": "维护三天"
  到了 disabled_until，本脚本把 disabled / disabled_until / disabled_reason 清掉。
  **没有 disabled_until 的禁用视为永久**（如 E110），永远不自动解禁。

用法：python3 source_mute.py [--dry]
"""
import argparse
import datetime as dt
import json
import os
import sys

CFG = "/opt/embytg/pipeline/config/sources.json"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry", action="store_true")
    a = ap.parse_args()

    d = json.load(open(CFG, encoding="utf-8"))
    now = dt.datetime.now(dt.timezone(dt.timedelta(hours=8)))
    woke = []
    for s in d:
        until = s.get("disabled_until")
        if not s.get("disabled") or not until:
            continue
        try:
            t = dt.datetime.fromisoformat(until)
        except ValueError:
            print("  ! %s 的 disabled_until 格式不对：%s" % (s.get("label"), until))
            continue
        if t <= now:
            woke.append((s.get("label"), until))
            if not a.dry:
                s.pop("disabled", None)
                s.pop("disabled_until", None)
                s.pop("disabled_reason", None)
    if woke:
        for lab, until in woke:
            print("  ✓ 恢复 %s（到期 %s）" % (lab, until))
        if not a.dry:
            json.dump(d, open(CFG, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    else:
        print("  没有到期的暂停源（现在 %s）" % now.strftime("%F %H:%M"))
    # 列出仍在暂停的，便于肉眼确认
    for s in d:
        if s.get("disabled"):
            print("  · 仍暂停：%-22s %s" % (s.get("label"),
                                          s.get("disabled_until") or "永久"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
