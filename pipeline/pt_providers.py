#!/usr/bin/env python3
"""pt_providers.py —— PT 站点的可插拔层。

为什么要这层
-----------
`pt_search` / `pt_fetch` 原来把「财神的域名、cookie 路径、列表页 DOM」写死在一起。
加第二个 PT 站就得复制一份改，正是用户最反感的「写死配置 + 人工调参」。

现在：**加一个站 = 写一个 Site 子类 + 注册一行**，其余代码（匹配、闸门、取种、入库）
全部复用。站点之间的差异只有三件事：

    1. 怎么取页面（域名 + 凭据）
    2. 怎么解析列表页（DOM 各家不同，必须各写各的）
    3. 怎么拿 .torrent（首次下载有没有确认页）

已实现：
    cspt   财神 cspt.cc（NexusPHP + tailwind 列表页）
"""
import os
import re
import subprocess

UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"


class Site:
    """一个 PT 站。子类只需实现 search_parse / torrent_bytes。"""

    name = ""
    base = ""
    cookie_path = ""
    # 站点列表页的「行容器」类名：解析时按它切块
    row_class = ""

    # ---- 取页面 ----
    def cookie(self):
        try:
            return open(self.cookie_path, encoding="utf-8").read().strip()
        except Exception:                                      # noqa: BLE001
            return ""

    def get(self, url, timeout=30):
        ck = self.cookie()
        r = subprocess.run(["curl", "-sL", "-H", "Cookie: " + ck, "-A", UA,
                            "--max-time", str(timeout), url],
                           capture_output=True, text=True)
        return r.stdout or ""

    # ---- 搜索 ----
    def search_url(self, title):
        import urllib.parse
        return "%s/torrents.php?search=%s&incldead=0" % (self.base, urllib.parse.quote(title))

    def search(self, title):
        return self.search_parse(self.get(self.search_url(title)))

    def search_parse(self, html):
        raise NotImplementedError

    # ---- 取种 ----
    def torrent_bytes(self, tid):
        raise NotImplementedError


class Cspt(Site):
    """财神 cspt.cc。"""

    name = "cspt"
    base = "https://cspt.cc"
    cookie_path = "/opt/embytg/config/.cspt_cookies.txt"
    row_class = "torrent-table-sub-info"

    PROMO = {"pro_free": "免费", "pro_2up": "2x", "pro_50pct": "50%",
             "pro_30pct": "30%", "pro_2xfree": "2x免费", "pro_2x50pct": "2x50%"}

    @staticmethod
    def _txt(s):
        import html as _h
        return re.sub(r"\s+", " ", _h.unescape(re.sub(r"<[^>]+>", " ", s or ""))).strip()

    @classmethod
    def _size_gb(cls, s):
        m = re.search(r"([\d.]+)\s*(TB|GB|MB|KB)", s or "")
        if not m:
            return 0.0
        v, u = float(m.group(1)), m.group(2)
        return {"TB": v * 1024, "GB": v, "MB": v / 1024.0, "KB": v / 1048576.0}[u]

    @classmethod
    def _num(cls, s):
        m = re.search(r"(\d+)", cls._txt(s))
        return int(m.group(1)) if m else 0

    def search_parse(self, html):
        out, seen = [], set()
        blocks = re.split(r'(?=<div class="[^"]*%s)' % re.escape(self.row_class), html)
        for block in blocks:
            m = re.search(r'details\.php\?id=(\d+)', block)
            if not m:
                continue
            tid = m.group(1)
            if tid in seen:
                continue
            seen.add(tid)

            def grab(cls):
                mm = re.search(r'class=["\'][^"\']*\b%s\b[^"\']*["\'][^>]*>(.*?)</div>'
                               % re.escape(cls), block, re.S)
                return self._txt(mm.group(1)) if mm else ""

            name = grab("torrent-info-text-name")
            if name:
                mb = re.search(r"<b[^>]*>(.*?)</b>", block, re.S)
                if mb and self._txt(mb.group(1)):
                    name = self._txt(mb.group(1))
            if not name:
                mm = re.search(r'title="([^"]{8,220})"', block)
                name = self._txt(mm.group(1)) if mm else ""
            if not name:
                continue
            size = self._size_gb(grab("torrent-info-text-size"))
            seeds = self._num(grab("torrent-info-text-seeders"))
            leech = self._num(grab("torrent-info-text-leechers"))
            snaps = self._num(grab("torrent-info-text-finished"))
            added = grab("torrent-info-text-added")
            small = grab("torrent-info-text-small_name")
            promo = [v for k, v in self.PROMO.items()
                     if re.search(r'class="[^"]*\b%s\b' % re.escape(k), block)]
            mc = re.search(r"\?cat=(\d+)", block)
            me = re.search(r"(S\d{1,2}(?:E\d{1,4})?|第\s*\d{1,3}\s*集)", name, re.I)
            # 2026-12-12 用户口径：「PT 也记得用起来，最好双倍上传、免费下载」。
            # 促销分档：2x免费(不吃下载还有双倍上传) > 免费 > 2x > 50%/30% > 无。
            # 注意分数**不压在分辨率之上**（画质政策优先），只在同分辨率里做次序，
            # 见 pt_match.rank 的排序键。
            _pr = 0
            if "2x免费" in promo:
                _pr = 3
            elif "免费" in promo:
                _pr = 2
            elif "2x" in promo or "2x50%" in promo:
                _pr = 1
            out.append({"id": tid, "name": name, "gb": round(size, 2),
                        "seeds": seeds, "leech": leech, "snatches": snaps,
                        "promo": promo, "free": ("免费" in promo or "2x免费" in promo),
                        "promo_rank": _pr,
                        "added": added, "cn": small[:120],
                        "cat": mc.group(1) if mc else "",
                        "ep": me.group(1).upper().replace(" ", "") if me else "",
                        "site": self.name})
        return out

    def torrent_bytes(self, tid):
        """拿 .torrent。首次下载会 302 到 downloadnotice，要 POST 表单。"""
        ck = self.cookie()
        url = "%s/download.php?id=%s" % (self.base, tid)
        subprocess.run(["curl", "-s", "-L", "-c", "/tmp/ptjar.txt", "-b", ck, "-A", UA,
                        "--max-time", "40", "-D", "/tmp/pthdr.txt", "-o", "/tmp/ptbody.bin", url],
                       capture_output=True, text=True)
        hdr = ""
        try:
            hdr = open("/tmp/pthdr.txt", encoding="utf-8", errors="ignore").read()
        except Exception:                                      # noqa: BLE001
            pass
        try:
            data = open("/tmp/ptbody.bin", "rb").read()
        except Exception:                                      # noqa: BLE001
            data = b""
        if data[:1] == b"d":
            return data, ""
        if "downloadnotice" in hdr or b"downloadnotice" in data[:4000] or b"firsttime" in data[:4000]:
            subprocess.run(["curl", "-s", "-L", "-c", "/tmp/ptjar.txt", "-b", ck, "-A", UA,
                            "--max-time", "40",
                            "-d", "id=%s&type=firsttime&hidenotice=1&submit=提交" % tid,
                            "%s/downloadnotice.php" % self.base],
                           capture_output=True, text=True)
            r3 = subprocess.run(["curl", "-s", "-L", "-c", "/tmp/ptjar.txt", "-b", ck, "-A", UA,
                                 "--max-time", "60", "-o", "/tmp/ptbody.bin", "-w", "%{http_code}",
                                 url], capture_output=True, text=True)
            try:
                data = open("/tmp/ptbody.bin", "rb").read()
            except Exception:                                  # noqa: BLE001
                data = b""
            if data[:1] != b"d":
                return b"", "确认后仍拿不到 .torrent（http=%s, %d bytes）" % (
                    r3.stdout.strip(), len(data))
            return data, ""
        return b"", "download.php 返回的不是种子（%d bytes）" % len(data)


SITES = {s.name: s for s in (Cspt(),)}
DEFAULT = "cspt"


def get(name=None):
    return SITES.get(name or DEFAULT) or SITES[DEFAULT]
