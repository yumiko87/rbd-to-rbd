#!/usr/bin/env python3
"""writer.py — mô phỏng ứng dụng đang ghi vào image nguồn.

Mỗi --interval giây ghi 1 dòng "seq|thời gian local|epoch" vào file hiện tại trong --dir,
đủ --lines dòng thì tạo file mới (log_0001.txt, log_0002.txt, ...). Mỗi dòng được fsync
(file + thư mục khi tạo file mới) để dữ liệu thực sự xuống block device RBD.
Song song ghi "ledger" ngoài image (ground truth) để đối chiếu.
Dừng khi file --stop-file xuất hiện hoặc nhận SIGTERM/SIGINT.
"""
import argparse
import os
import signal
import time

_stop = False


def _on_signal(signum, frame):
    global _stop
    _stop = True


def fsync_dir(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", required=True)
    ap.add_argument("--ledger", required=True)
    ap.add_argument("--stop-file", required=True)
    ap.add_argument("--lines", type=int, default=100)
    ap.add_argument("--interval", type=float, default=1.0)
    args = ap.parse_args()

    signal.signal(signal.SIGTERM, _on_signal)
    signal.signal(signal.SIGINT, _on_signal)
    os.makedirs(args.dir, exist_ok=True)

    # Tiếp tục đánh số nếu thư mục đã có file từ lần chạy trước
    existing = sorted(f for f in os.listdir(args.dir) if f.startswith("log_") and f.endswith(".txt"))
    file_idx = int(existing[-1][4:8]) + 1 if existing else 1
    seq = 0
    if existing:
        for name in existing:
            with open(os.path.join(args.dir, name)) as f:
                seq += sum(1 for _ in f)

    led = open(args.ledger, "a", buffering=1)
    line_in_file = 0
    fh = None
    next_tick = time.time()
    try:
        while not _stop and not os.path.exists(args.stop_file):
            if fh is None:
                path = os.path.join(args.dir, "log_%04d.txt" % file_idx)
                fh = open(path, "a")
                fsync_dir(args.dir)
                line_in_file = 0
            seq += 1
            now = time.time()
            local = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(now)) + ".%03d" % int((now % 1) * 1000)
            fh.write("%06d|%s|%.6f\n" % (seq, local, now))
            fh.flush()
            os.fsync(fh.fileno())
            done = time.time()
            led.write("%06d|%s|%.6f|%.6f|%s\n" % (seq, local, now, done, os.path.basename(fh.name)))
            line_in_file += 1
            if line_in_file >= args.lines:
                fh.close()
                fh = None
                file_idx += 1
            next_tick += args.interval
            delay = next_tick - time.time()
            if delay > 0:
                time.sleep(delay)
            else:
                next_tick = time.time()
    finally:
        if fh is not None:
            fh.close()
        led.write("#STOP %.6f seq=%d\n" % (time.time(), seq))
        led.close()


if __name__ == "__main__":
    main()
