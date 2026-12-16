#!/usr/bin/env python3
"""tsrun.py — chạy 1 lệnh, gắn epoch timestamp cho từng dòng stdout/stderr.

Usage: tsrun.py <events_file> -- <cmd> [args...]
Mỗi dòng ghi vào events_file dạng: "<epoch>\t<out|err>\t<text>", đồng thời in ra console.
Dòng đầu "#START <epoch> <cmd>" và dòng cuối "#END <epoch> rc=<rc>". Exit code = rc của lệnh.
"""
import subprocess
import sys
import threading
import time


def pump(stream, tag, fout, lock, console):
    for raw in iter(stream.readline, b""):
        line = raw.decode("utf-8", errors="replace").rstrip("\n")
        now = time.time()
        with lock:
            fout.write("%.6f\t%s\t%s\n" % (now, tag, line))
            fout.flush()
            console.write("[%s] %s\n" % (time.strftime("%H:%M:%S", time.localtime(now)), line))
            console.flush()
    stream.close()


def main():
    if len(sys.argv) < 4 or sys.argv[2] != "--":
        sys.stderr.write(__doc__)
        return 2
    events, cmd = sys.argv[1], sys.argv[3:]
    lock = threading.Lock()
    with open(events, "a", encoding="utf-8") as fout:
        fout.write("#START %.6f %s\n" % (time.time(), " ".join(cmd)))
        fout.flush()
        p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        ts = [
            threading.Thread(target=pump, args=(p.stdout, "out", fout, lock, sys.stdout)),
            threading.Thread(target=pump, args=(p.stderr, "err", fout, lock, sys.stdout)),
        ]
        for t in ts:
            t.start()
        rc = p.wait()
        for t in ts:
            t.join()
        fout.write("#END %.6f rc=%d\n" % (time.time(), rc))
    return rc


if __name__ == "__main__":
    sys.exit(main())
