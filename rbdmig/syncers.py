"""Pluggable sync engine registry, capability probing, and adaptive policy helpers."""
from dataclasses import dataclass
import os
import threading

from . import blocksync, diffsync, directsync, proc
from .util import Die


@dataclass(frozen=True)
class EngineSpec:
    name: str
    supports_dst_snaps: bool
    needs_sys_py: bool
    run_pass: object


_LIBRBD_CACHE = {}
_CACHE_LOCK = threading.Lock()


def _is_custom_rbd_shim(cfg):
    rbd_bin = (cfg.RBD_BIN or "rbd").strip()
    base = os.path.basename(rbd_bin).lower()
    return base not in ("rbd", "rbd.exe")


def librbd_available(cfg, use_cache=True):
    """Return True if SYS_PY can import rados and rbd and RBD_BIN is not a custom test shim."""
    if _is_custom_rbd_shim(cfg):
        return False
    sys_py = cfg.SYS_PY or "/usr/bin/python3"
    if use_cache:
        with _CACHE_LOCK:
            if sys_py in _LIBRBD_CACHE:
                return _LIBRBD_CACHE[sys_py]
    ok = proc.run(
        [sys_py, "-I", "-c", "import rados, rbd"],
        capture=True,
        stderr=proc.CAPTURE,
        timeout=15,
    ).rc == 0
    with _CACHE_LOCK:
        _LIBRBD_CACHE[sys_py] = ok
    return ok


def clear_cache():
    with _CACHE_LOCK:
        _LIBRBD_CACHE.clear()


def resolve_engine(cfg, requested):
    """Resolve 'auto' to 'librbd' when python3-rbd is usable on real Ceph, else 'diff'."""
    req = (requested or cfg.SYNC_ENGINE or "diff").strip()
    if req == "auto":
        return "librbd" if librbd_available(cfg) else "diff"
    if req not in ENGINES:
        raise Die("invalid engine %r (expected diff, librbd, blocksync, or auto)" % req)
    return req


def should_use_whole_object(mode, kind, has_fast_diff=True):
    """Decide whether --whole-object should be enabled for a diff/librbd pass."""
    m = (mode or "never").strip()
    if m == "always":
        return True
    if m == "auto":
        return kind == "base" and bool(has_fast_diff)
    return False


def _run_diff(cfg, src, dst, st_dir, st_data, opts, pass_no, snap_name, kind,
              from_snap=None, skip_diff_stats=False, verify_dst_snap=True,
              whole_object=False, quiesce_fn=None, unquiesce_fn=None):
    return diffsync.run_diff_pass(
        src, dst,
        st_data["src_pool"], st_data["src_image"],
        st_data["dst_pool"], st_data["dst_image"],
        snap_name=snap_name,
        from_snap=from_snap,
        bwlimit_mbps=opts.bwlimit_mbps,
        pass_no=pass_no,
        kind=kind,
        skip_diff_stats=skip_diff_stats,
        verify_dst_snap=verify_dst_snap,
        whole_object=whole_object,
        pipe_buf_kb=opts.pipe_buf_kb,
        quiesce_fn=quiesce_fn,
        unquiesce_fn=unquiesce_fn,
    )


def _run_librbd(cfg, src, dst, st_dir, st_data, opts, pass_no, snap_name, kind,
                from_snap=None, skip_diff_stats=False, verify_dst_snap=True,
                whole_object=False, quiesce_fn=None, unquiesce_fn=None):
    return directsync.run_librbd_pass(
        cfg, src, dst,
        st_data["src_pool"], st_data["src_image"],
        st_data["dst_pool"], st_data["dst_image"],
        snap_name=snap_name,
        from_snap=from_snap,
        bwlimit_mbps=opts.bwlimit_mbps,
        pass_no=pass_no,
        kind=kind,
        concurrency=opts.concurrency,
        whole_object=whole_object,
        verify_dst_snap=verify_dst_snap,
        quiesce_fn=quiesce_fn,
        unquiesce_fn=unquiesce_fn,
    )


def _run_blocksync(cfg, src, dst, st_dir, st_data, opts, pass_no, snap_name, kind,
                   from_snap=None, skip_diff_stats=False, verify_dst_snap=True,
                   whole_object=False, quiesce_fn=None, unquiesce_fn=None):
    return blocksync.run_blocksync_pass(
        cfg, src, dst,
        st_data["src_pool"], st_data["src_image"],
        st_data["dst_pool"], st_data["dst_image"],
        snap_name=snap_name,
        hash_state_path=st_dir.p("hash.bin"),
        first=(pass_no == 1),
        verify=opts.verify,
        bwlimit_mbps=opts.bwlimit_mbps,
        pass_no=pass_no,
        kind=kind,
        from_snap=from_snap,
        concurrency=opts.concurrency,
        quiesce_fn=quiesce_fn,
        unquiesce_fn=unquiesce_fn,
    )


ENGINES = {
    "diff": EngineSpec("diff", supports_dst_snaps=True, needs_sys_py=False, run_pass=_run_diff),
    "librbd": EngineSpec("librbd", supports_dst_snaps=True, needs_sys_py=True, run_pass=_run_librbd),
    "blocksync": EngineSpec("blocksync", supports_dst_snaps=False, needs_sys_py=True, run_pass=_run_blocksync),
}
