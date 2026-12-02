import sys, time
p = sys.argv[1]
for i in (1, 2):
    t = time.time()
    try:
        with open(p, "rb") as f:
            d = f.read(65536)
        print("  第%d次 OK %.1fs %d 字节" % (i, time.time() - t, len(d)), flush=True)
    except Exception as e:                                        # noqa: BLE001
        print("  第%d次 FAIL %.1fs %s" % (i, time.time() - t, str(e)[:60]), flush=True)
    time.sleep(2)
