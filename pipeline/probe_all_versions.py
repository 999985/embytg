#!/usr/bin/env python3
"""按文档 quality-thresholds.md 第4步：列出同集在源站的全部 MediaSource 版本。

探测工具 probe_lowq_sources 报的码率不等于真相——必须直接看 item 的全部版本。
复用 probe_lowq_sources.collect_all 的源连接（g），把每个候选 episode 的
MediaSources 数组逐个打印，确认有没有被 MediaSources[0] 漏掉的高码率版本。

用法：python3 probe_all_versions.py "剧名" [季] [集]
"""
import sys

sys.path.insert(0, "/opt/embytg/pipeline")
import probe_lowq_sources as PL  # noqa: E402
import source_pull as SP  # noqa: E402


def main():
    series = sys.argv[1]
    season = int(sys.argv[2]) if len(sys.argv) > 2 else 1
    ep = int(sys.argv[3]) if len(sys.argv) > 3 else 1
    import src_guard as SG
    import gha_state as GS
    g = SG.Guard(verbose=False)
    allowed = GS.eligible_sources(sorted(g.states), set(), load={})
    rows, errs = PL.collect_all(g, series, season, ep, 0, 0, allowed)
    print(f"=== {series} S{season}E{ep}: {len(rows)} 个源有此集 ===")
    for r in rows:
        e = r["episode"]
        mss = e.get("MediaSources") or []
        q = SP.quality_of(e)
        print(f"\n[{r['label']}] item={e.get('Id')} 版本数={len(mss)} "
              f"quality_of选={q.get('width')}x{q.get('height')} {q.get('bitrate')/1e6:.2f}Mbps")
        for i, ms in enumerate(mss):
            v = next((s for s in (ms.get("MediaStreams") or [])
                      if s.get("Type") == "Video"), {})
            br = int(ms.get("Bitrate") or 0) or int(v.get("BitRate") or 0)
            sz = int(ms.get("Size") or 0)
            print(f"    版本{i}: id={ms.get('Id')} {v.get('Width')}x{v.get('Height')} "
                  f"{br/1e6:.2f}Mbps {sz/1e9:.2f}GB codec={v.get('Codec')}")
    if errs:
        print("\n其他源:", errs[:8])


if __name__ == "__main__":
    main()
