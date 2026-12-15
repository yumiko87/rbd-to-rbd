"""Primary Ceph-to-Ceph sync engine using RBD snapshots + export-diff | import-diff."""
import subprocess
import threading
import time

from . import proc, progress
from .util import Die, format_bytes, log, utc

PUMP_CHUNK = 1024 * 1024  # 1 MiB


def _drain_stream(stream, sink):
    try:
        while True:
            data = stream.read(65536)
            if not data:
                break
            sink.append(data)
    except Exception:
        pass
    finally:
        try:
            stream.close()
        except Exception:
            pass


def _cleanup_failed_snap(cluster, pool, image, snap_name):
    try:
        cluster.snap_rm(pool, image, snap_name, ignore_missing=True)
    except Exception:
        pass


def run_diff_pass(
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
):
    """Take a source snapshot and stream its full or incremental diff to destination."""
    log("pass %s (%s): creating source snapshot %s/%s@%s" % (pass_no, kind, src_pool, src_image, snap_name))
    src_cluster.snap_create(src_pool, src_image, snap_name)

    p_exp = None
    p_imp = None
    try:
        stats = src_cluster.diff_stats(src_pool, src_image, snap_name, from_snap=from_snap)
        delta_bytes = int(stats["changed_bytes"])
        extents = int(stats["extents"])
        log(
            "pass %s (%s): delta %s (%d extent(s)%s)"
            % (
                pass_no,
                kind,
                format_bytes(delta_bytes),
                extents,
                (", from @" + from_snap) if from_snap else ", base",
            )
        )
        progress.emit(
            "pass_start",
            force=True,
            pass_no=pass_no,
            kind=kind,
            snap=snap_name,
            from_snap=from_snap,
            delta_bytes=delta_bytes,
            extents=extents,
        )

        exp_cmd = src_cluster.export_diff_cmd(src_pool, src_image, snap_name, from_snap=from_snap)
        imp_cmd = dst_cluster.import_diff_cmd(dst_pool, dst_image)

        p_exp = subprocess.Popen(
            exp_cmd,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        p_imp = subprocess.Popen(
            imp_cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )

        exp_err_chunks = []
        imp_out_chunks = []
        imp_err_chunks = []
        threads = [
            threading.Thread(target=_drain_stream, args=(p_exp.stderr, exp_err_chunks), daemon=True),
            threading.Thread(target=_drain_stream, args=(p_imp.stdout, imp_out_chunks), daemon=True),
            threading.Thread(target=_drain_stream, args=(p_imp.stderr, imp_err_chunks), daemon=True),
        ]
        for t in threads:
            t.start()

        t0 = time.monotonic()
        transferred = 0
        bw_bps = int(bwlimit_mbps) * 1024 * 1024 if bwlimit_mbps and int(bwlimit_mbps) > 0 else 0

        while True:
            buf = p_exp.stdout.read(PUMP_CHUNK)
            if not buf:
                break
            try:
                p_imp.stdin.write(buf)
                p_imp.stdin.flush()
            except BrokenPipeError:
                break
            transferred += len(buf)

            elapsed = max(time.monotonic() - t0, 1e-6)
            if bw_bps > 0:
                expected = transferred / bw_bps
                if expected > elapsed:
                    time.sleep(expected - elapsed)
                    elapsed = max(time.monotonic() - t0, 1e-6)

            mbps = round(transferred / 1048576.0 / elapsed, 2)
            if delta_bytes > 0:
                pct = min(99, int(transferred * 100 // max(delta_bytes, transferred)))
                rem = max(0, delta_bytes - transferred)
                eta_s = int(rem / (transferred / elapsed)) if transferred > 0 else 0
            else:
                pct = 99
                eta_s = 0
            progress.emit(
                "copy",
                pass_no=pass_no,
                pct=pct,
                transferred_bytes=transferred,
                total_bytes=delta_bytes,
                mbps=mbps,
                eta_s=eta_s,
            )

        try:
            p_exp.stdout.close()
        except Exception:
            pass
        try:
            p_imp.stdin.close()
        except Exception:
            pass

        rc_exp = p_exp.wait()
        rc_imp = p_imp.wait()
        for t in threads:
            t.join(timeout=5)

        elapsed = max(time.monotonic() - t0, 1e-3)
        avg_mbps = round(transferred / 1048576.0 / elapsed, 2)

        if rc_exp != 0 or rc_imp != 0:
            exp_err = b"".join(exp_err_chunks).decode("utf-8", errors="replace").strip()
            imp_err = b"".join(imp_err_chunks).decode("utf-8", errors="replace").strip()
            raise Die(
                "diff sync failed on pass %s (export rc=%d, import rc=%d): exp=%r imp=%r"
                % (pass_no, rc_exp, rc_imp, exp_err[-300:], imp_err[-300:])
            )

        # Verify destination snapshot exists
        dst_snaps = {s.get("name") for s in dst_cluster.snap_ls(dst_pool, dst_image)}
        if snap_name not in dst_snaps:
            raise Die("destination snapshot %s/%s@%s missing after import-diff" % (dst_pool, dst_image, snap_name))

        progress.emit(
            "copy",
            force=True,
            pass_no=pass_no,
            pct=100,
            transferred_bytes=transferred,
            total_bytes=delta_bytes,
            mbps=avg_mbps,
            eta_s=0,
        )

        record = {
            "pass_no": pass_no,
            "kind": kind,
            "snap": snap_name,
            "from_snap": from_snap,
            "delta_bytes": delta_bytes,
            "transferred_bytes": transferred,
            "seconds": round(elapsed, 2),
            "mbps": avg_mbps,
            "at": utc(),
        }
        log(
            "pass %s (%s) complete: delta=%s, stream=%s in %.2fs (%.2f MB/s)"
            % (pass_no, kind, format_bytes(delta_bytes), format_bytes(transferred), elapsed, avg_mbps)
        )
        progress.emit("pass_done", force=True, **record)
        return record

    except BaseException:
        for p in (p_exp, p_imp):
            if p is not None and p.poll() is None:
                try:
                    proc.stop(p, grace=5)
                except Exception:
                    pass
        _cleanup_failed_snap(src_cluster, src_pool, src_image, snap_name)
        _cleanup_failed_snap(dst_cluster, dst_pool, dst_image, snap_name)
        raise
