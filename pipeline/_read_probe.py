#!/usr/bin/python3
"""读回探针（被 read_verify 以子进程方式调用，只为拿一个硬超时）。

为什么不直接在 read_verify 里读
--------------------------------
FUSE 挂载上的读一旦卡住，Python 的阻塞 read 没法超时——线程也救不了
（线程卡在内核态，join 只会一起卡）。2026-12-01 实测：窗口验证跑 12 分钟
一条进度都没有，就是卡在一个读不出来的文件上。

子进程 + subprocess timeout 是唯一能真正「掐断」的办法：超时就 kill，
父进程继续跑，坏文件记一笔「读超时」而不是把整轮审计拖死。

用法：_read_probe.py <path> <chunk_bytes>
退出码 0 正常 / 1 读失败（stderr 给原因）
"""
import os
import sys


def main():
    if len(sys.argv) < 3:
        print("usage: _read_probe.py <path> <chunk>", file=sys.stderr)
        return 2
    path, chunk = sys.argv[1], int(sys.argv[2])
    try:
        size = os.path.getsize(path)
        if size <= 0:
            print("size=0", file=sys.stderr)
            return 1
        with open(path, "rb") as f:
            if not f.read(min(chunk, size)):
                print("头读为空", file=sys.stderr)
                return 1
            if size > chunk * 3:
                f.seek(int(size * 0.5))
                if not f.read(chunk):
                    print("中段读为空", file=sys.stderr)
                    return 1
                f.seek(max(0, size - chunk))
                if not f.read(chunk):
                    print("尾读为空", file=sys.stderr)
                    return 1
        return 0
    except FileNotFoundError:
        print("幽灵（路径不存在）", file=sys.stderr)
        return 1
    except OSError as e:
        print("IOError: %s" % (str(e)[:60],), file=sys.stderr)
        return 1
    except Exception as e:                                   # noqa: BLE001
        print(type(e).__name__ + ": " + str(e)[:50], file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
