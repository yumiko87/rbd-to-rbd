#!/usr/bin/env python3
"""High-speed Ceph-to-Ceph sync engine using persistent librbd handles + diff_iterate + parallel I/O.

Pure helpers (split_extents, RateLimiter) are importable without librbd installed for unit testing.
When invoked as a script under SYS_PY (where python3-rbd / librbd lives), opens one RADOS/RBD
connection on each side, queries changed extents via diff_iterate (with whole_object support),
transfers 4 MiB chunks concurrently with bounded memory, preserves thin provisioning via discard,
and optionally creates the matching destination snapshot on the already-open handle.
"""
import argparse
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
import json
import os
import re
import sys
import threading
import time

CHUNK = 4 * 1024 * 1024  # 4 MiB — matches default RBD object size
MIB = 1024 * 1024

LIBRBD_LINE = re.compile(r"^\[librbd\] (\d+)% (\d+)/(\d+) ([0-9.]+) MB/s$")


def split_extents(extents, chunk_size=CHUNK):
    """Slice (offset, length, exists) extents into tasks of at most chunk_size bytes.

    Adjacent segments are NOT merged across exists boundaries so thin-provisioned
    holes (exists=False) remain discard operations.
    """
    if chunk_size <= 0:
        raise ValueError("chunk_size must be > 0")
    tasks = []
    for off, length, exists in extents:
        off = int(off)
        rem = int(length)
        ex = bool(exists)
        while rem > 0:
            step = chunk_size if rem > chunk_size else rem
            tasks.append((off, step, ex))
            off += step
            rem -= step
    return tasks


class RateLimiter:
    """Thread-safe byte-rate limiter (0 = unlimited)."""

    def __init__(self, mbps=0, clock=time.monotonic, sleeper=time.sleep):
        self.bps = int(mbps) * MIB if mbps and int(mbps) > 0 else 0
        self._clock = clock
        self._sleep = sleeper
        self._lock = threading.Lock()
        self._next_t = None

    def consume(self, nbytes):
        if self.bps <= 0 or nbytes <= 0:
            return 0.0
        dur = nbytes / float(self.bps)
        with self._lock:
            now = self._clock()
            if self._next_t is None or now >= self._next_t:
                self._next_t = now + dur
                delay = 0.0
            else:
                delay = self._next_t - now
                self._next_t += dur
        if delay > 0:
            self._sleep(delay)
        return delay


def _emit_progress(pct, transferred, total, mbps):
    sys.stderr.write("[librbd] %d%% %d/%d %.2f MB/s\n" % (pct, transferred, total, mbps))
    sys.stderr.flush()


def _main():
    import rados
    import rbd

    p = argparse.ArgumentParser()
    p.add_argument("--src-conf", required=True)
    p.add_argument("--src-id", required=True)
    p.add_argument("--src-keyring", default="")
    p.add_argument("--src-pool", required=True)
    p.add_argument("--src-image", required=True)
    p.add_argument("--src-snap", required=True)
    p.add_argument("--from-snap", default="")
    p.add_argument("--dst-conf", required=True)
    p.add_argument("--dst-id", required=True)
    p.add_argument("--dst-keyring", default="")
    p.add_argument("--dst-pool", required=True)
    p.add_argument("--dst-image", required=True)
    p.add_argument("--create-dst-snap", default="")
    p.add_argument("--first", action="store_true")
    p.add_argument("--whole-object", action="store_true")
    p.add_argument("--concurrency", type=int, default=16)
    p.add_argument("--bwlimit-mbps", type=int, default=0)
    args = p.parse_args()

    concurrency = max(1, min(128, int(args.concurrency or 16)))
    from_snap = args.from_snap or None
    src_opts = {"keyring": args.src_keyring} if args.src_keyring else {}
    dst_opts = {"keyring": args.dst_keyring} if args.dst_keyring else {}

    src_cluster = rados.Rados(conffile=args.src_conf, rados_id=args.src_id, conf=src_opts)
    dst_cluster = rados.Rados(conffile=args.dst_conf, rados_id=args.dst_id, conf=dst_opts)
    src_cluster.connect()
    dst_cluster.connect()

    src_ioctx = src_cluster.open_ioctx(args.src_pool)
    dst_ioctx = dst_cluster.open_ioctx(args.dst_pool)

    src_img = rbd.Image(src_ioctx, args.src_image, snapshot=args.src_snap, read_only=True)
    dst_img = rbd.Image(dst_ioctx, args.dst_image)

    try:
        size = src_img.size()
        if dst_img.size() < size:
            sys.exit("destination RBD image %s/%s (%d) is smaller than source (%d)"
                     % (args.dst_pool, args.dst_image, dst_img.size(), size))

        extents = []

        def collect_cb(offset, length, exists):
            extents.append((offset, length, bool(exists)))

        try:
            src_img.diff_iterate(
                0, size, from_snap, collect_cb,
                include_parent=True, whole_object=bool(args.whole_object),
            )
        except (TypeError, rbd.InvalidArgument, rbd.OperationNotSupported):
            extents.clear()
            src_img.diff_iterate(0, size, from_snap, collect_cb)

        delta_bytes = sum(int(ln) for _, ln, _ in extents)
        tasks = split_extents(extents, chunk_size=CHUNK)
        limiter = RateLimiter(args.bwlimit_mbps)
        zero_buf = bytes(CHUNK)

        t0 = time.monotonic()
        transferred = 0
        written_bytes = 0
        discarded_bytes = 0
        stat_lock = threading.Lock()
        last_report = [0.0]

        def process_task(task):
            off, length, exists = task
            if not exists:
                dst_img.discard(off, length)
                return 0, length, length
            data = src_img.read(off, length)
            if len(data) != length:
                raise IOError("short read at offset %d (got %d/%d)" % (off, len(data), length))
            if data == zero_buf[:length]:
                if not args.first:
                    dst_img.discard(off, length)
                return 0, length, length
            limiter.consume(length)
            dst_img.write(data, off)
            return length, 0, length

        max_pending = concurrency * 2
        it = iter(tasks)
        pending = set()

        with ThreadPoolExecutor(max_workers=concurrency) as pool:
            while True:
                while len(pending) < max_pending:
                    try:
                        t = next(it)
                    except StopIteration:
                        break
                    pending.add(pool.submit(process_task, t))
                if not pending:
                    break
                done, pending = wait(pending, return_when=FIRST_COMPLETED)
                for fut in done:
                    w_b, d_b, p_b = fut.result()
                    with stat_lock:
                        written_bytes += w_b
                        discarded_bytes += d_b
                        transferred += p_b
                        now = time.monotonic()
                        if now - last_report[0] >= 1.0:
                            last_report[0] = now
                            elapsed = max(now - t0, 1e-6)
                            pct = min(99, int(transferred * 100 // max(delta_bytes, 1))) if delta_bytes else 99
                            _emit_progress(pct, transferred, delta_bytes, transferred / MIB / elapsed)

        dst_img.flush()
        dst_snap_created = False
        if args.create_dst_snap:
            dst_img.create_snap(args.create_dst_snap)
            dst_snap_created = True

        elapsed = max(time.monotonic() - t0, 1e-3)
        avg_mbps = round(written_bytes / float(MIB) / elapsed, 2)
        _emit_progress(100, transferred, delta_bytes, avg_mbps)

        print(json.dumps({
            "image_bytes": size,
            "extents": len(extents),
            "chunks": len(tasks),
            "delta_bytes": delta_bytes,
            "transferred_bytes": written_bytes,
            "discarded_bytes": discarded_bytes,
            "dst_snap_created": dst_snap_created,
            "seconds": round(elapsed, 2),
            "mbps": avg_mbps,
        }))
    finally:
        for obj, fn in (
            (src_img, "close"),
            (dst_img, "close"),
            (src_ioctx, "close"),
            (dst_ioctx, "close"),
            (src_cluster, "shutdown"),
            (dst_cluster, "shutdown"),
        ):
            try:
                getattr(obj, fn)()
            except Exception:
                pass


def run_librbd_pass(
    cfg,
    src_cluster,
    dst_cluster,
    src_pool,
    src_image,
    dst_pool,
    dst_image,
    snap_name,
    from_snap=None,
    bwlimit_mbps=0,
    pass_no=1,
    kind="base",
    concurrency=16,
    whole_object=False,
    verify_dst_snap=True,
    quiesce_fn=None,
    unquiesce_fn=None,
):
    """Take a source snapshot and transfer changed extents directly via persistent librbd handles."""
    from . import proc, progress
    from .util import Die, format_bytes, log, utc

    log("pass %s (%s, librbd x%d): creating source snapshot %s/%s@%s"
        % (pass_no, kind, concurrency, src_pool, src_image, snap_name))
    if quiesce_fn:
        quiesce_fn()
    try:
        src_cluster.snap_create(src_pool, src_image, snap_name)
    finally:
        if unquiesce_fn:
            unquiesce_fn()

    try:
        progress.emit(
            "pass_start",
            force=True,
            pass_no=pass_no,
            kind=kind,
            snap=snap_name,
            from_snap=from_snap,
            delta_bytes=0,
        )
        cmd = [
            cfg.SYS_PY,
            "-I",
            os.path.abspath(__file__),
            "--src-conf", src_cluster.conf,
            "--src-id", src_cluster.user,
            "--src-keyring", src_cluster.keyring,
            "--src-pool", src_pool,
            "--src-image", src_image,
            "--src-snap", snap_name,
            "--dst-conf", dst_cluster.conf,
            "--dst-id", dst_cluster.user,
            "--dst-keyring", dst_cluster.keyring,
            "--dst-pool", dst_pool,
            "--dst-image", dst_image,
            "--create-dst-snap", snap_name,
            "--concurrency", str(int(concurrency or 16)),
            "--bwlimit-mbps", str(int(bwlimit_mbps or 0)),
        ]
        if from_snap:
            cmd += ["--from-snap", from_snap]
        else:
            cmd.append("--first")
        if whole_object:
            cmd.append("--whole-object")

        def on_err(line):
            sys.stderr.write(line)
            sys.stderr.flush()
            m = LIBRBD_LINE.match(line.strip())
            if m:
                pct = int(m.group(1))
                transferred = int(m.group(2))
                total = int(m.group(3))
                mbps = float(m.group(4))
                rem = max(0, total - transferred)
                eta_s = int(rem / (mbps * MIB)) if mbps > 0 else 0
                progress.emit(
                    "copy",
                    force=(pct == 100),
                    pass_no=pass_no,
                    pct=pct,
                    transferred_bytes=transferred,
                    total_bytes=total,
                    mbps=mbps,
                    eta_s=eta_s,
                )

        res = proc.run_stream(cmd, on_stderr_line=on_err)
        if res.rc != 0:
            raise Die("librbd sync failed on pass %s (exit %d)" % (pass_no, res.rc))
        try:
            stats = json.loads(res.stdout.strip().splitlines()[-1])
        except (ValueError, IndexError):
            raise Die("librbd sync printed invalid statistics on pass %s: %r" % (pass_no, res.stdout[-200:]))

        if verify_dst_snap and not stats.get("dst_snap_created"):
            dst_snaps = {s.get("name") for s in dst_cluster.snap_ls(dst_pool, dst_image)}
            if snap_name not in dst_snaps:
                raise Die("destination snapshot %s/%s@%s missing after librbd sync" % (dst_pool, dst_image, snap_name))

        secs = max(float(stats.get("seconds") or 0.01), 0.01)
        delta_bytes = int(stats.get("delta_bytes") or 0)
        written = int(stats.get("transferred_bytes") or 0)
        mbps = float(stats.get("mbps") or round(written / float(MIB) / secs, 2))
        record = {
            "pass_no": pass_no,
            "kind": kind,
            "snap": snap_name,
            "from_snap": from_snap,
            "delta_bytes": delta_bytes,
            "transferred_bytes": written,
            "seconds": round(secs, 2),
            "mbps": mbps,
            "at": utc(),
        }
        log(
            "pass %s (%s, librbd) complete: delta=%s, written=%s in %.2fs (%.2f MB/s)"
            % (pass_no, kind, format_bytes(delta_bytes), format_bytes(written), secs, mbps)
        )
        progress.emit("pass_done", force=True, **record)
        return record
    except BaseException:
        for cluster, pool, img in (
            (src_cluster, src_pool, src_image),
            (dst_cluster, dst_pool, dst_image),
        ):
            try:
                cluster.snap_rm(pool, img, snap_name, ignore_missing=True)
            except Exception:
                pass
        raise


if __name__ == "__main__":
    _main()
