#!/usr/bin/env python3
"""Secondary sync engine: direct librbd 4 MiB blake2b-128 chunk hash sync (RBD -> RBD).

Can run standalone under SYS_PY (where python3-rbd / librbd lives) or via run_blocksync_pass().
Every dirty 4 MiB chunk of the source snapshot is hashed; unchanged chunks are skipped on later
passes, and all-zero chunks are discarded on the destination image. When --from-snap is given on
incremental passes, diff_iterate filters out clean chunks to avoid full-image rescans.
"""
import argparse
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
import hashlib
import json
import os
import re
import sys
import threading
import time

CHUNK = 4 * 1024 * 1024
DIGEST = 16
MIB = 1024 * 1024
GIB = 1024 * MIB

BLOCKSYNC_LINE = re.compile(r"^\[blocksync\] (\d+)% .*changed (\d+) MiB")


def _progress_line(done, total, changed):
    pct = (done * 100 // total) if total else 100
    sys.stderr.write(
        "[blocksync] %d%% (%.1f/%.1f GiB), changed %d MiB\n"
        % (pct, done * CHUNK / GIB, total * CHUNK / GIB, changed * CHUNK // MIB)
    )
    sys.stderr.flush()


class _RateLimiter:
    """Thread-safe byte-rate limiter (0 = unlimited)."""

    def __init__(self, mbps=0):
        self.bps = int(mbps) * MIB if mbps and int(mbps) > 0 else 0
        self._lock = threading.Lock()
        self._next_t = None

    def consume(self, nbytes):
        if self.bps <= 0 or nbytes <= 0:
            return
        dur = nbytes / float(self.bps)
        with self._lock:
            now = time.monotonic()
            if self._next_t is None or now >= self._next_t:
                self._next_t = now + dur
                delay = 0.0
            else:
                delay = self._next_t - now
                self._next_t += dur
        if delay > 0:
            time.sleep(delay)


def _dirty_chunks_from_diff(src_img, from_snap, size, chunk_size=CHUNK):
    """Return sorted list of dirty chunk indices using diff_iterate, or None if unavailable."""
    dirty = set()

    def cb(offset, length, _exists):
        start = int(offset) // chunk_size
        end = (int(offset) + max(int(length), 1) - 1) // chunk_size
        for idx in range(start, end + 1):
            dirty.add(idx)

    try:
        src_img.diff_iterate(0, size, from_snap, cb, include_parent=True, whole_object=True)
        return sorted(dirty)
    except Exception:
        return None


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
    p.add_argument("--state", required=True)
    p.add_argument("--first", action="store_true")
    p.add_argument("--verify", choices=("readback", "none"), default="readback")
    p.add_argument("--concurrency", type=int, default=8)
    p.add_argument("--bwlimit-mbps", type=int, default=0)
    args = p.parse_args()

    concurrency = max(1, min(128, int(args.concurrency or 8)))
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

        nchunks = (size + CHUNK - 1) // CHUNK
        old = None
        if not args.first:
            try:
                with open(args.state, "rb") as f:
                    old = f.read()
            except FileNotFoundError:
                sys.exit("state file %s missing: run a --first pass before a delta pass" % args.state)
            if len(old) != nchunks * DIGEST:
                sys.exit("state file %s size mismatch (%d chunks expected)" % (args.state, nchunks))

        # On incremental passes with --from-snap, skip clean chunks via diff_iterate
        target_indices = None
        if not args.first and args.from_snap:
            target_indices = _dirty_chunks_from_diff(src_img, args.from_snap, size, CHUNK)
        if target_indices is None:
            target_indices = list(range(nchunks))

        zero = bytes(CHUNK)
        new = bytearray(old) if old is not None else bytearray(nchunks * DIGEST)
        changed = written_bytes = zeroed = completed = 0
        t0 = time.monotonic()
        total_targets = len(target_indices)
        step = max(1, total_targets // 20) if total_targets else 1
        limiter = _RateLimiter(args.bwlimit_mbps)
        stat_lock = threading.Lock()

        def process_chunk(i):
            off = i * CHUNK
            length = min(CHUNK, size - off)
            data = src_img.read(off, length)
            if len(data) != length:
                raise IOError("short read at chunk %d (%d/%d)" % (i, len(data), length))
            h = hashlib.blake2b(data, digest_size=DIGEST).digest()
            if old is not None and h == old[i * DIGEST:(i + 1) * DIGEST]:
                return i, h, 0, 0, 0
            if data == zero[:length]:
                if args.first:
                    return i, h, 1, 0, 1
                dst_img.discard(off, length)
                w = 0
                if dst_img.read(off, length) != data:
                    dst_img.write(data, off)
                    w = length
                return i, h, 1, w, 1
            limiter.consume(length)
            dst_img.write(data, off)
            if args.verify == "readback" and dst_img.read(off, length) != data:
                raise RuntimeError("readback mismatch at offset %d" % off)
            return i, h, 1, length, 0

        max_pending = concurrency * 2
        it = iter(target_indices)
        pending = set()
        with ThreadPoolExecutor(max_workers=concurrency) as pool:
            while True:
                while len(pending) < max_pending:
                    try:
                        idx = next(it)
                    except StopIteration:
                        break
                    pending.add(pool.submit(process_chunk, idx))
                if not pending:
                    break
                done, pending = wait(pending, return_when=FIRST_COMPLETED)
                for fut in done:
                    i, h, ch, wb, zr = fut.result()
                    with stat_lock:
                        new[i * DIGEST:(i + 1) * DIGEST] = h
                        changed += ch
                        written_bytes += wb
                        zeroed += zr
                        completed += 1
                        if completed % step == 0 or completed == total_targets:
                            _progress_line(completed, total_targets, changed)

        if total_targets == 0:
            _progress_line(1, 1, 0)

        dst_img.flush()

        tmp = args.state + ".tmp"
        with open(tmp, "wb") as f:
            f.write(bytes(new))
        os.replace(tmp, args.state)

        print(json.dumps({
            "image_bytes": size,
            "chunks": nchunks,
            "scanned_chunks": total_targets,
            "changed": changed,
            "delta_bytes": changed * CHUNK if changed else 0,
            "written_bytes": written_bytes,
            "zero_chunks": zeroed,
            "seconds": round(time.monotonic() - t0, 2),
            "first": args.first,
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


def run_blocksync_pass(
    cfg,
    src_cluster,
    dst_cluster,
    src_pool,
    src_image,
    dst_pool,
    dst_image,
    snap_name,
    hash_state_path,
    first=False,
    verify="diff",
    bwlimit_mbps=0,
    pass_no=1,
    kind="base",
    from_snap=None,
    concurrency=8,
    quiesce_fn=None,
    unquiesce_fn=None,
):
    """Run one blocksync pass via SYS_PY against a crash-consistent source snapshot."""
    from . import proc, progress
    from .util import Die, format_bytes, log, utc

    log("pass %s (%s, blocksync x%d): creating source snapshot %s/%s@%s"
        % (pass_no, kind, concurrency, src_pool, src_image, snap_name))
    if quiesce_fn:
        quiesce_fn()
    try:
        src_cluster.snap_create(src_pool, src_image, snap_name)
    finally:
        if unquiesce_fn:
            unquiesce_fn()

    try:
        progress.emit("pass_start", force=True, pass_no=pass_no, kind=kind, snap=snap_name,
                      from_snap=from_snap, delta_bytes=0)
        vmode = "none" if verify == "none" else "readback"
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
            "--state", hash_state_path,
            "--verify", vmode,
            "--concurrency", str(int(concurrency or 8)),
            "--bwlimit-mbps", str(int(bwlimit_mbps or 0)),
        ]
        if first:
            cmd.append("--first")
        elif from_snap:
            cmd += ["--from-snap", from_snap]

        def on_err(line):
            sys.stderr.write(line)
            sys.stderr.flush()
            m = BLOCKSYNC_LINE.match(line)
            if m:
                pct = int(m.group(1))
                progress.emit("blocksync", force=(pct == 100), pass_no=pass_no, pct=pct, changed_mib=int(m.group(2)))

        res = proc.run_stream(cmd, on_stderr_line=on_err)
        if res.rc != 0:
            raise Die("blocksync failed on pass %s (exit %d)" % (pass_no, res.rc))
        try:
            stats = json.loads(res.stdout.strip().splitlines()[-1])
        except (ValueError, IndexError):
            raise Die("blocksync printed invalid statistics on pass %s: %r" % (pass_no, res.stdout[-200:]))

        secs = max(float(stats.get("seconds") or 0.01), 0.01)
        written = int(stats.get("written_bytes") or 0)
        delta_bytes = int(stats.get("delta_bytes") or 0)
        mbps = round(written / 1048576.0 / secs, 2)
        record = {
            "pass_no": pass_no,
            "kind": kind,
            "snap": snap_name,
            "from_snap": from_snap if not first else None,
            "delta_bytes": delta_bytes,
            "transferred_bytes": written,
            "seconds": round(secs, 2),
            "mbps": mbps,
            "at": utc(),
        }
        log(
            "pass %s (%s, blocksync) complete: changed=%s, written=%s in %.2fs (%.2f MB/s)"
            % (pass_no, kind, format_bytes(delta_bytes), format_bytes(written), secs, mbps)
        )
        progress.emit("pass_done", force=True, **record)
        return record
    except BaseException:
        try:
            src_cluster.snap_rm(src_pool, src_image, snap_name, ignore_missing=True)
        except Exception:
            pass
        raise


if __name__ == "__main__":
    _main()
