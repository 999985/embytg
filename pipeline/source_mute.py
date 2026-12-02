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


def muted_until(prefix="emos"):
    """该前缀的源被暂停到什么时候（返回带时区的 datetime；没暂停返回 None）。

    2026-12-03 根因：源站维护（emos 停到 12-05 12:00）时把 `embytg-emos-night.timer`
    手工停掉了，于是两个坑同时出现：
      ① daily_ops 每天报「夜间4K补版 28 小时未更新，定时器可能失效」——那是预期状态，
         纯噪音，会盖住真故障；
      ② 维护到期后没人记得重新 enable 定时器 —— 4K 补版会永久静默停摆。
    判据必须来自同一份真源（config/sources.json），不能让「谁记得手工 enable」当机制。
    永久禁用（无 disabled_until）按「暂停」算，返回 datetime.max —— 调用方自然判为「不跑」。
    """
    try:
        d = json.load(open(CFG, encoding="utf-8"))
    except (OSError, ValueError):
        return None
    best = None
    for s in d:
        if not s.get("disabled"):
            continue
        if not str(s.get("label") or "").startswith(prefix):
            continue
        until = s.get("disabled_until")
        if not until:
            return dt.datetime.max.replace(tzinfo=dt.timezone.utc)
        try:
            t = dt.datetime.fromisoformat(until)
        except ValueError:
            continue
        if t.tzinfo is None:
            t = t.replace(tzinfo=dt.timezone(dt.timedelta(hours=8)))
        if best is None or t > best:
            best = t
    return best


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
