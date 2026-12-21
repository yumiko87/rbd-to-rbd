"""Migration orchestrator: list, plan, presync, sync, cutover, migrate, abort, watchers, status."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
import os
import shlex
import time

from . import contract, locking, proc, progress, state, syncers
from .ceph import CephCluster
from .util import CommandFailed, Die, Exit, format_bytes, log, out, pair_key, pair_tag, parse_image_spec, utc

MIB = 1024 * 1024


@dataclass
class RunOpts:
    engine: str = "diff"
    concurrency: int = 16
    pipe_buf_kb: int = 4096
    whole_object: str = "never"
    max_passes: int = 5
    delta_limit_mb: int = 64
    target_downtime_s: float = 0.0
    warm_cutover: bool = True
    warm_cutover_age_s: int = 30
    skip_final_diff_stats: bool = True
    bwlimit_mbps: int = 0
    verify: str = "diff"
    allow_resize: bool = False
    keep_final_snap: bool = False
    force_online: bool = False
    cold: bool = False
    quiesce_cmd: str = ""
    unquiesce_cmd: str = ""

    @classmethod
    def from_cfg(cls, cfg, **overrides):
        obj = cls(
            engine=cfg.SYNC_ENGINE,
            concurrency=int(cfg.CONCURRENCY),
            pipe_buf_kb=int(cfg.PIPE_BUF_KB),
            whole_object=cfg.DIFF_WHOLE_OBJECT,
            max_passes=int(cfg.MAX_PASSES),
            delta_limit_mb=int(cfg.DELTA_LIMIT_MB),
            target_downtime_s=float(cfg.TARGET_DOWNTIME_S),
            warm_cutover=cfg.WARM_CUTOVER == "1",
            warm_cutover_age_s=int(cfg.WARM_CUTOVER_AGE_S),
            skip_final_diff_stats=cfg.SKIP_FINAL_DIFF_STATS == "1",
            bwlimit_mbps=int(cfg.BW_LIMIT_MBPS),
            verify=cfg.VERIFY_MODE,
            keep_final_snap=cfg.KEEP_FINAL_SNAP == "1",
            quiesce_cmd=cfg.QUIESCE_CMD,
            unquiesce_cmd=cfg.UNQUIESCE_CMD,
        )
        for k, v in overrides.items():
            if v is not None:
                setattr(obj, k, v)
        if obj.engine not in ("diff", "librbd", "blocksync", "auto"):
            raise Die("invalid engine %r (expected diff, librbd, blocksync, or auto)" % obj.engine)
        if obj.whole_object not in ("never", "auto", "always"):
            raise Die("invalid --whole-object %r (expected never, auto, or always)" % obj.whole_object)
        if obj.verify not in ("diff", "full", "none"):
            raise Die("invalid verify mode %r (expected diff, full, or none)" % obj.verify)
        if obj.concurrency < 1 or obj.concurrency > 128:
            raise Die("--concurrency must be 1..128")
        if obj.pipe_buf_kb < 0 or obj.pipe_buf_kb > 65536:
            raise Die("PIPE_BUF_KB must be 0..65536")
        if obj.max_passes < 1:
            raise Die("--max-passes must be >= 1")
        if obj.delta_limit_mb < 0:
            raise Die("--delta-limit must be >= 0")
        if obj.target_downtime_s < 0:
            raise Die("--target-downtime must be >= 0")
        if obj.warm_cutover_age_s < 0:
            raise Die("WARM_CUTOVER_AGE_S must be >= 0")
        if obj.bwlimit_mbps < 0:
            raise Die("--bwlimit must be >= 0")
        return obj


def _run_hook(label, cmd_str):
    if not cmd_str or not cmd_str.strip():
        return
    argv = shlex.split(cmd_str)
    if not argv:
        return
    log("running %s hook: %s" % (label, argv[0]))
    res = proc.run(argv, capture=True, stderr=proc.CAPTURE)
    if res.rc != 0:
        raise Die("%s hook failed (exit %d): %s" % (label, res.rc, (res.stderr or res.stdout).strip()))


def _parse_utc_epoch(ts):
    if not ts:
        return None
    try:
        import calendar
        return float(calendar.timegm(time.strptime(ts, "%Y-%m-%dT%H:%M:%SZ")))
    except (ValueError, TypeError):
        return None


def _prune_pair_snap(cluster, pool, image, snap_name, prefix_scope):
    if not snap_name or not snap_name.startswith(prefix_scope):
        return False
    try:
        removed = cluster.snap_rm(pool, image, snap_name, ignore_missing=True)
        if removed:
            log("pruned temporary snapshot %s:%s/%s@%s" % (cluster.side, pool, image, snap_name))
        return removed
    except CommandFailed as e:
        log("WARN failed to prune snapshot %s:%s/%s@%s: %s" % (cluster.side, pool, image, snap_name, e))
        return False


def _prune_snaps_parallel(items):
    """Prune snapshots concurrently across clusters (src vs dst), sequentially within each side.

    Grouping by cluster.side gives 2x parallelism across independent clusters while avoiding
    concurrent header lock contention on the same RBD image (and avoiding meta.json races in sim).
    """
    by_side = {}
    for item in items:
        cluster, pool, image, snap_name, scope = item
        if not snap_name or not snap_name.startswith(scope):
            continue
        by_side.setdefault(cluster.side, []).append(item)
    if not by_side:
        return {}
    if len(by_side) == 1:
        side, side_items = next(iter(by_side.items()))
        removed = []
        for cluster, pool, image, snap_name, scope in side_items:
            if _prune_pair_snap(cluster, pool, image, snap_name, scope):
                removed.append(snap_name)
        return {side: removed}

    def run_side(side_items):
        removed = []
        for cluster, pool, image, snap_name, scope in side_items:
            if _prune_pair_snap(cluster, pool, image, snap_name, scope):
                removed.append(snap_name)
        return removed

    out_map = {}
    with ThreadPoolExecutor(max_workers=len(by_side)) as ex:
        futs = {side: ex.submit(run_side, side_items) for side, side_items in by_side.items()}
        for side, fut in futs.items():
            out_map[side] = fut.result()
    return out_map


def resolve_pair(cfg, arg1, arg2=None):
    """Resolve (src_pool, src_image, dst_pool, dst_image, key, tag) from either <pair-key> or <src> <dst>."""
    if arg2 is not None:
        sp, si = parse_image_spec(arg1, cfg.SRC_RBD_POOL)
        dp, di = parse_image_spec(arg2, cfg.DST_RBD_POOL)
        key = pair_key(sp, si, dp, di)
        tag = pair_tag(sp, si, dp, di)
        return sp, si, dp, di, key, tag

    st_dir = state.StateDir(arg1, cfg.STATE_ROOT)
    st = st_dir.read_state()
    if not st:
        raise Die("no migration state found for pair %r (pass '<src> <dst>' or an active pair key)" % arg1)
    sp = st["src_pool"]
    si = st["src_image"]
    dp = st["dst_pool"]
    di = st["dst_image"]
    return sp, si, dp, di, st_dir.key, st.get("tag") or pair_tag(sp, si, dp, di)


def _enrich_one_image(cluster, pool, row, include_status):
    name = row.get("image") or row.get("name")
    if not name:
        return None
    info = cluster.image_info(pool, name) or {}
    size = int(info.get("size") or row.get("size") or 0)
    features = list(info.get("features") or [])
    watchers = []
    if include_status:
        st = cluster.image_status(pool, name)
        watchers = list(st.get("watchers") or [])
    du = cluster.image_du(pool, name)
    used = int(du["used_size"]) if du else None
    return {
        "side": cluster.side,
        "pool": pool,
        "image": name,
        "spec": "%s/%s" % (pool, name),
        "id": info.get("id") or "",
        "size": size,
        "used_size": used,
        "format": info.get("format") or row.get("format") or 2,
        "features": features,
        "fast_diff": "fast-diff" in features,
        "watchers": watchers,
        "watcher_count": len(watchers),
    }


def _enrich_images(cluster, pool, include_status=True, max_workers=8):
    rows = cluster.list_images(pool)
    if not rows:
        return []
    if len(rows) == 1 or max_workers <= 1:
        res = [_enrich_one_image(cluster, pool, r, include_status) for r in rows]
        return [r for r in res if r is not None]
    workers = min(max_workers, len(rows))
    with ThreadPoolExecutor(max_workers=workers) as ex:
        res = list(ex.map(lambda r: _enrich_one_image(cluster, pool, r, include_status), rows))
    return [r for r in res if r is not None]


def list_images(cfg, side="both", src_pool=None, dst_pool=None, include_status=True):
    src = CephCluster.from_config(cfg, "src")
    dst = CephCluster.from_config(cfg, "dst")
    res = {
        "src": [],
        "dst": [],
        "src_pools": src.pools,
        "dst_pools": dst.pools,
        "pairs": state.list_states(cfg.STATE_ROOT),
    }

    def fetch_side(cluster, pools):
        items = []
        for p in pools:
            items.extend(_enrich_images(cluster, p, include_status=include_status))
        return items

    src_pools = [src_pool] if src_pool else src.pools
    dst_pools = [dst_pool] if dst_pool else dst.pools
    if side == "both":
        with ThreadPoolExecutor(max_workers=2) as ex:
            f_src = ex.submit(fetch_side, src, src_pools)
            f_dst = ex.submit(fetch_side, dst, dst_pools)
            res["src"] = f_src.result()
            res["dst"] = f_dst.result()
    elif side == "src":
        res["src"] = fetch_side(src, src_pools)
    elif side == "dst":
        res["dst"] = fetch_side(dst, dst_pools)
    return res


def check_watchers(cfg, src_spec, dst_spec=None):
    src = CephCluster.from_config(cfg, "src")
    sp, si = parse_image_spec(src_spec, cfg.SRC_RBD_POOL)
    if not dst_spec:
        s_watchers = list(src.image_status(sp, si).get("watchers") or [])
        return {
            "src": {"spec": "%s/%s" % (sp, si), "watchers": s_watchers, "count": len(s_watchers)},
            "dst": None,
            "ready_for_cutover": len(s_watchers) == 0,
        }
    dst = CephCluster.from_config(cfg, "dst")
    dp, di = parse_image_spec(dst_spec, cfg.DST_RBD_POOL)
    with ThreadPoolExecutor(max_workers=2) as ex:
        f_src = ex.submit(src.image_status, sp, si)
        f_dst = ex.submit(dst.image_status, dp, di)
        s_watchers = list(f_src.result().get("watchers") or [])
        d_watchers = list(f_dst.result().get("watchers") or [])
    return {
        "src": {"spec": "%s/%s" % (sp, si), "watchers": s_watchers, "count": len(s_watchers)},
        "dst": {"spec": "%s/%s" % (dp, di), "watchers": d_watchers, "count": len(d_watchers)},
        "ready_for_cutover": len(s_watchers) == 0 and len(d_watchers) == 0,
    }


def plan_pair(cfg, src_spec, dst_spec, opts=None, emit_lines=True):
    opts = opts or RunOpts.from_cfg(cfg)
    src = CephCluster.from_config(cfg, "src")
    dst = CephCluster.from_config(cfg, "dst")
    sp, si = parse_image_spec(src_spec, cfg.SRC_RBD_POOL)
    dp, di = parse_image_spec(dst_spec, cfg.DST_RBD_POOL)
    key = pair_key(sp, si, dp, di)
    tag = pair_tag(sp, si, dp, di)

    checks = []
    fails = 0
    warns = 0

    def rec(level, msg):
        nonlocal fails, warns
        if level == "FAIL":
            fails += 1
        elif level == "WARN":
            warns += 1
        checks.append({"level": level, "message": msg})
        if emit_lines:
            prefix = {"OK": contract.OK, "WARN": contract.WARN, "FAIL": contract.FAIL}.get(level, contract.INFO)
            out("%s%s" % (prefix, msg))

    # Batch 1: core image existence & cluster FSIDs in parallel
    s_fsid = d_fsid = ""
    fsid_err = None
    with ThreadPoolExecutor(max_workers=4) as ex:
        f_sinfo = ex.submit(src.image_info, sp, si)
        f_dinfo = ex.submit(dst.image_info, dp, di)
        f_sfsid = ex.submit(src.fsid)
        f_dfsid = ex.submit(dst.fsid)
        s_info = f_sinfo.result()
        d_info = f_dinfo.result()
        try:
            s_fsid = f_sfsid.result()
            d_fsid = f_dfsid.result()
        except CommandFailed as e:
            fsid_err = e

    # Batch 2: status, du, and pool df in parallel (only for existing images)
    s_status = {"watchers": []}
    d_status = {"watchers": []}
    s_du = d_du = df = None
    df_err = None
    with ThreadPoolExecutor(max_workers=5) as ex:
        f_sstat = ex.submit(src.image_status, sp, si) if s_info else None
        f_dstat = ex.submit(dst.image_status, dp, di) if d_info else None
        f_sdu = ex.submit(src.image_du, sp, si) if s_info else None
        f_ddu = ex.submit(dst.image_du, dp, di) if d_info else None
        f_df = ex.submit(dst.pool_df, dp) if (s_info and d_info) else None
        if f_sstat:
            s_status = f_sstat.result()
        if f_dstat:
            d_status = f_dstat.result()
        if f_sdu:
            s_du = f_sdu.result()
        if f_ddu:
            d_du = f_ddu.result()
        if f_df:
            try:
                df = f_df.result()
            except CommandFailed as e:
                df_err = e

    if not s_info:
        rec("FAIL", "source image %s/%s does not exist" % (sp, si))
    else:
        rec("OK", "source image %s/%s exists (%s)" % (sp, si, format_bytes(s_info.get("size"))))

    if not d_info:
        rec("FAIL", "destination image %s/%s does not exist (create or select an existing dest image)" % (dp, di))
    else:
        rec("OK", "destination image %s/%s exists (%s)" % (dp, di, format_bytes(d_info.get("size"))))

    if fsid_err is not None:
        rec("FAIL", "cluster fsid check failed: %s" % fsid_err)

    if s_fsid and d_fsid and s_fsid == d_fsid and sp == dp and si == di:
        rec("FAIL", "source and destination point to the exact same RBD image (%s/%s on %s)" % (sp, si, s_fsid))

    s_size = int(s_info.get("size") or 0) if s_info else 0
    d_size = int(d_info.get("size") or 0) if d_info else 0
    if s_info and d_info:
        if d_size == s_size:
            rec("OK", "image size matches (%s)" % format_bytes(s_size))
        elif d_size > s_size:
            rec("WARN", "destination image (%s) is larger than source (%s)" % (format_bytes(d_size), format_bytes(s_size)))
        elif opts.allow_resize:
            rec("WARN", "destination image (%s) is smaller than source (%s); will resize before sync (--allow-resize)"
                % (format_bytes(d_size), format_bytes(s_size)))
        else:
            rec("FAIL", "destination image (%s) is smaller than source (%s); resize dest or pass --allow-resize"
                % (format_bytes(d_size), format_bytes(s_size)))

    d_watchers = list(d_status.get("watchers") or []) if d_info else []
    s_watchers = list(s_status.get("watchers") or []) if s_info else []
    if d_info:
        if d_watchers:
            rec("FAIL", "destination image %s/%s has %d active watcher(s): stop client on dest first"
                % (dp, di, len(d_watchers)))
        else:
            rec("OK", "destination image has 0 active watchers")

    if s_info:
        if s_watchers:
            rec("INFO", "source image currently has %d active watcher(s) (online pre-sync is safe; detach before cutover)"
                % len(s_watchers))
        else:
            rec("OK", "source image currently has 0 active watchers")

    eff_engine = syncers.resolve_engine(cfg, opts.engine)
    if opts.engine == "auto":
        rec("INFO", "engine=auto resolved to '%s'" % eff_engine)

    st_dir = state.StateDir(key, cfg.STATE_ROOT)
    existing = st_dir.read_state()
    if existing:
        rec("INFO", "existing migration state: phase=%s, passes=%s, last_snap=%s"
            % (existing.get("phase"), existing.get("pass_no"), existing.get("last_snap") or "-"))

    if d_info and d_du and int(d_du.get("used_size") or 0) > 0 and not existing and eff_engine in ("diff", "librbd"):
        rec("WARN", "destination image already allocates %s; with engine=%s an empty dest image is recommended "
            "(or use --engine blocksync)" % (format_bytes(d_du["used_size"]), eff_engine))

    if s_info and d_info:
        need = int(s_du["used_size"]) if s_du and s_du.get("used_size") is not None else s_size
        if df_err is not None:
            rec("WARN", "could not query destination pool df: %s" % df_err)
        elif df:
            avail = int(df["max_avail_bytes"])
            if avail < need:
                rec("FAIL", "destination pool '%s' max_avail (%s) < source used (%s)"
                    % (dp, format_bytes(avail), format_bytes(need)))
            else:
                rec("OK", "destination pool '%s' capacity OK (avail %s >= need %s)"
                    % (dp, format_bytes(avail), format_bytes(need)))

    if s_info:
        feats = s_info.get("features") or []
        if "fast-diff" in feats:
            rec("OK", "source image has fast-diff enabled")
        else:
            rec("INFO", "source image lacks fast-diff; rbd diff will scan object map/objects")

    spec = syncers.ENGINES[eff_engine]
    if spec.needs_sys_py:
        py_ok = proc.run([cfg.SYS_PY, "-I", "-c", "import rados, rbd"], capture=True, stderr=proc.CAPTURE, timeout=15).rc == 0
        if py_ok:
            rec("OK", "%s librbd bindings available (%s)" % (eff_engine, cfg.SYS_PY))
        else:
            rec("FAIL", "%s selected but SYS_PY=%s cannot import rados/rbd" % (eff_engine, cfg.SYS_PY))

    if opts.verify == "full":
        q_ok = proc.run(["qemu-img", "--version"], capture=True, stderr=proc.CAPTURE, timeout=15).rc == 0
        if q_ok:
            rec("OK", "qemu-img available for --verify full")
        else:
            rec("FAIL", "--verify full requested but qemu-img is not installed")

    return {
        "passed": fails == 0,
        "fails": fails,
        "warns": warns,
        "pair": {
            "key": key,
            "tag": tag,
            "src_pool": sp,
            "src_image": si,
            "dst_pool": dp,
            "dst_image": di,
            "src_spec": "%s/%s" % (sp, si),
            "dst_spec": "%s/%s" % (dp, di),
        },
        "src": {
            "exists": bool(s_info),
            "size": s_size,
            "used_size": s_du["used_size"] if s_du else None,
            "watchers": s_watchers,
            "watcher_count": len(s_watchers),
            "features": s_info.get("features") if s_info else [],
        },
        "dst": {
            "exists": bool(d_info),
            "size": d_size,
            "used_size": d_du["used_size"] if d_du else None,
            "watchers": d_watchers,
            "watcher_count": len(d_watchers),
        },
        "checks": checks,
        "existing_state": existing,
        "effective": {
            "engine": eff_engine,
            "concurrency": opts.concurrency,
            "whole_object": opts.whole_object,
            "max_passes": opts.max_passes,
            "delta_limit_mb": opts.delta_limit_mb,
            "target_downtime_s": opts.target_downtime_s,
            "bwlimit_mbps": opts.bwlimit_mbps,
            "verify": opts.verify,
            "allow_resize": opts.allow_resize,
            "keep_final_snap": opts.keep_final_snap,
            "warm_cutover": opts.warm_cutover,
            "skip_final_diff_stats": opts.skip_final_diff_stats,
        },
    }


def _run_one_pass(
    cfg,
    src,
    dst,
    st_dir,
    st_data,
    opts,
    pass_no,
    snap_name,
    kind,
    has_fast_diff=True,
    skip_diff_stats=False,
    verify_dst_snap=True,
    quiesce_fn=None,
    unquiesce_fn=None,
):
    eng_name = st_data.get("engine") or syncers.resolve_engine(cfg, opts.engine)
    spec = syncers.ENGINES[eng_name]
    from_snap = st_data.get("last_snap") if pass_no > 1 else None
    whole_obj = syncers.should_use_whole_object(opts.whole_object, kind, has_fast_diff=has_fast_diff)
    return spec.run_pass(
        cfg, src, dst, st_dir, st_data, opts, pass_no, snap_name, kind,
        from_snap=from_snap,
        skip_diff_stats=skip_diff_stats,
        verify_dst_snap=verify_dst_snap,
        whole_object=whole_obj,
        quiesce_fn=quiesce_fn,
        unquiesce_fn=unquiesce_fn,
    )


def _make_quiesce_hooks(opts):
    q_cmd = (opts.quiesce_cmd or "").strip()
    uq_cmd = (opts.unquiesce_cmd or "").strip()
    quiesce_fn = (lambda: _run_hook("QUIESCE_CMD", q_cmd)) if q_cmd else None

    def unquiesce_safe():
        try:
            _run_hook("UNQUIESCE_CMD", uq_cmd)
        except Exception as e:
            log("WARN UNQUIESCE_CMD failed: %s" % e)

    unquiesce_fn = unquiesce_safe if uq_cmd else None
    return quiesce_fn, unquiesce_fn


def presync_pair(cfg, src_spec, dst_spec, opts=None):
    opts = opts or RunOpts.from_cfg(cfg)
    plan = plan_pair(cfg, src_spec, dst_spec, opts=opts, emit_lines=True)
    if not plan["passed"]:
        raise Exit(contract.EXIT_FAIL)

    pair = plan["pair"]
    sp, si, dp, di = pair["src_pool"], pair["src_image"], pair["dst_pool"], pair["dst_image"]
    key, tag = pair["key"], pair["tag"]
    scope = "%s-%s-" % (cfg.SNAP_PREFIX, tag)
    eff_engine = plan["effective"]["engine"]
    has_fast_diff = "fast-diff" in (plan["src"].get("features") or [])

    src = CephCluster.from_config(cfg, "src")
    dst = CephCluster.from_config(cfg, "dst")
    st_dir = state.StateDir(key, cfg.STATE_ROOT)

    with locking.held(cfg):
        st_dir.lock()
        bg_prune = ThreadPoolExecutor(max_workers=1)
        pending_prunes = []
        try:
            existing = st_dir.read_state()
            if existing and existing.get("phase") == contract.PHASE_DONE:
                raise Die("pair %s is already DONE; abort/clear state first if re-migrating" % key)

            # Resize dest if needed and allowed
            if plan["dst"]["size"] < plan["src"]["size"] and opts.allow_resize:
                log("resizing destination %s/%s from %d to %d bytes"
                    % (dp, di, plan["dst"]["size"], plan["src"]["size"]))
                dst.resize(dp, di, plan["src"]["size"])

            # Resume from existing last_snap if valid on both sides
            can_resume = False
            if existing and existing.get("last_snap") and existing.get("engine") == eff_engine:
                last_s = existing["last_snap"]
                spec = syncers.ENGINES[eff_engine]
                if spec.supports_dst_snaps:
                    with ThreadPoolExecutor(max_workers=2) as ex:
                        fs = ex.submit(src.snap_ls, sp, si)
                        fd = ex.submit(dst.snap_ls, dp, di)
                        s_snaps = {x.get("name") for x in fs.result()}
                        d_snaps = {x.get("name") for x in fd.result()}
                    can_resume = last_s in s_snaps and last_s in d_snaps
                else:
                    can_resume = st_dir.exists("hash.bin")

            if can_resume:
                st_data = dict(existing)
                start_pass = int(st_data.get("pass_no") or 0) + 1
                log("resuming incremental pre-sync from pass %d (last_snap=%s)" % (start_pass, st_data["last_snap"]))
            else:
                st_data = {
                    "key": key,
                    "tag": tag,
                    "src_pool": sp,
                    "src_image": si,
                    "dst_pool": dp,
                    "dst_image": di,
                    "engine": eff_engine,
                    "phase": contract.PHASE_PRESYNCING,
                    "pass_no": 0,
                    "last_snap": None,
                    "created_at": utc(),
                    "updated_at": utc(),
                    "t_cutover_start": None,
                    "t_cutover_end": None,
                    "downtime": None,
                    "cleanup_seconds": None,
                    "last_delta_bytes": 0,
                    "est_cutover_s": None,
                    "total_written_bytes": 0,
                    "last_error": "",
                    "options": plan["effective"],
                }
                start_pass = 1

            st_data["phase"] = contract.PHASE_PRESYNCING
            st_data["last_error"] = ""
            st_data["updated_at"] = utc()
            st_dir.write_state(st_data)
            progress.phase("presync", pair=key, src=pair["src_spec"], dst=pair["dst_spec"])

            end_pass = start_pass + opts.max_passes - 1
            limit_bytes = opts.delta_limit_mb * MIB
            converged = False
            prev_delta = None
            eng_spec = syncers.ENGINES[eff_engine]

            for pass_no in range(start_pass, end_pass + 1):
                # Pass 1 was just checked by plan_pair; re-check destination stays unwatched on subsequent passes
                if pass_no > start_pass and dst.image_status(dp, di).get("watchers"):
                    raise Die("destination image %s/%s became active during pre-sync; aborting" % (dp, di))

                snap_name = "%sp%d" % (scope, pass_no)
                kind = "base" if pass_no == 1 else "delta"
                prev_snap = st_data.get("last_snap")
                rec = _run_one_pass(
                    cfg, src, dst, st_dir, st_data, opts, pass_no, snap_name, kind,
                    has_fast_diff=has_fast_diff,
                    skip_diff_stats=False,
                    verify_dst_snap=(pass_no == start_pass),
                )

                sync_rate_bps = rec["transferred_bytes"] / max(float(rec["seconds"] or 0.01), 0.01)
                est_cutover_s = round(rec["delta_bytes"] / max(sync_rate_bps, 1.0), 2) if rec["delta_bytes"] > 0 else 0.0

                st_dir.append_pass(rec)
                st_data["pass_no"] = pass_no
                st_data["last_snap"] = snap_name
                st_data["last_delta_bytes"] = rec["delta_bytes"]
                st_data["est_cutover_s"] = est_cutover_s
                st_data["total_written_bytes"] = int(st_data.get("total_written_bytes") or 0) + int(rec["transferred_bytes"])
                st_data["updated_at"] = utc()
                st_dir.write_state(st_data)

                # Wait for any previous background prune before submitting the next one
                while pending_prunes:
                    pending_prunes.pop(0).result()

                if prev_snap and prev_snap != snap_name:
                    prune_items = [(src, sp, si, prev_snap, scope)]
                    if eng_spec.supports_dst_snaps:
                        prune_items.append((dst, dp, di, prev_snap, scope))
                    pending_prunes.append(bg_prune.submit(_prune_snaps_parallel, prune_items))

                if pass_no >= 2:
                    delta_ok = rec["delta_bytes"] <= limit_bytes
                    time_ok = (opts.target_downtime_s <= 0) or (est_cutover_s <= opts.target_downtime_s)
                    if delta_ok and time_ok:
                        if opts.target_downtime_s > 0:
                            log("pre-sync converged at pass %d (delta %s <= %d MiB, est_cutover %.2fs <= %.2fs)"
                                % (pass_no, format_bytes(rec["delta_bytes"]), opts.delta_limit_mb,
                                   est_cutover_s, opts.target_downtime_s))
                        else:
                            log("pre-sync converged at pass %d (delta %s <= %d MiB)"
                                % (pass_no, format_bytes(rec["delta_bytes"]), opts.delta_limit_mb))
                        converged = True
                        break
                    if (
                        pass_no >= 3
                        and prev_delta is not None
                        and prev_delta > limit_bytes
                        and rec["delta_bytes"] >= prev_delta * 0.90
                    ):
                        log("WARN pre-sync not converging (delta %s >= 90%% of previous %s); stopping pre-sync early"
                            % (format_bytes(rec["delta_bytes"]), format_bytes(prev_delta)))
                        break
                prev_delta = rec["delta_bytes"]

            # Ensure all overlapping snapshot prunes finish before returning READY_CUTOVER
            while pending_prunes:
                pending_prunes.pop(0).result()

            if not converged and opts.max_passes > 1:
                log("pre-sync reached end at pass %d; last delta=%s — ready for cutover or extra sync"
                    % (st_data["pass_no"], format_bytes(st_data["last_delta_bytes"])))

            st_data["phase"] = contract.PHASE_READY_CUTOVER
            st_data["updated_at"] = utc()
            st_dir.write_state(st_data)
            progress.phase("ready_cutover", pair=key, pass_no=st_data["pass_no"],
                           last_delta_bytes=st_data["last_delta_bytes"],
                           est_cutover_s=st_data.get("est_cutover_s"))
            progress.emit(
                "result",
                force=True,
                pair=key,
                state=contract.PHASE_READY_CUTOVER,
                pass_no=st_data["pass_no"],
                last_delta_bytes=st_data["last_delta_bytes"],
                last_snap=st_data["last_snap"],
                est_cutover_s=st_data.get("est_cutover_s"),
            )
            out("Pre-sync complete (%s -> %s). Pair key: %s. Ready for cutover."
                % (pair["src_spec"], pair["dst_spec"], key))
            return st_data
        except BaseException as e:
            while pending_prunes:
                try:
                    pending_prunes.pop(0).result()
                except Exception:
                    pass
            try:
                cur = st_dir.read_state()
                if cur and cur.get("phase") != contract.PHASE_DONE:
                    cur["phase"] = contract.PHASE_FAILED
                    cur["last_error"] = str(e)
                    cur["updated_at"] = utc()
                    st_dir.write_state(cur)
            except Exception:
                pass
            raise
        finally:
            bg_prune.shutdown(wait=True)
            st_dir.unlock()


def sync_pair(cfg, arg1, arg2=None, opts=None):
    """Run one online incremental delta pass for an existing pair in READY_CUTOVER/PRESYNCING."""
    opts = opts or RunOpts.from_cfg(cfg)
    sp, si, dp, di, key, tag = resolve_pair(cfg, arg1, arg2)
    scope = "%s-%s-" % (cfg.SNAP_PREFIX, tag)
    src = CephCluster.from_config(cfg, "src")
    dst = CephCluster.from_config(cfg, "dst")
    st_dir = state.StateDir(key, cfg.STATE_ROOT)

    with locking.held(cfg):
        st_dir.lock()
        try:
            st_data = st_dir.read_state()
            if not st_data:
                raise Die("no migration state for %s" % key)
            if st_data.get("phase") == contract.PHASE_DONE:
                raise Die("pair %s is already DONE" % key)
            if not st_data.get("last_snap"):
                raise Die("pair %s has no baseline snapshot; run presync first" % key)
            if dst.image_status(dp, di).get("watchers"):
                raise Die("destination image %s/%s has active watchers; refusing sync" % (dp, di))

            eng_name = st_data.get("engine") or syncers.resolve_engine(cfg, opts.engine)
            eng_spec = syncers.ENGINES[eng_name]
            pass_no = int(st_data.get("pass_no") or 0) + 1
            prev_snap = st_data["last_snap"]
            snap_name = "%sp%d" % (scope, pass_no)

            progress.phase("sync", pair=key, pass_no=pass_no)
            rec = _run_one_pass(
                cfg, src, dst, st_dir, st_data, opts, pass_no, snap_name, "delta",
                skip_diff_stats=False,
                verify_dst_snap=False,
            )
            st_dir.append_pass(rec)

            st_data["phase"] = contract.PHASE_READY_CUTOVER
            st_data["pass_no"] = pass_no
            st_data["last_snap"] = snap_name
            st_data["last_delta_bytes"] = rec["delta_bytes"]
            st_data["total_written_bytes"] = int(st_data.get("total_written_bytes") or 0) + int(rec["transferred_bytes"])
            st_data["last_error"] = ""
            st_data["updated_at"] = utc()
            st_dir.write_state(st_data)

            prune_items = [(src, sp, si, prev_snap, scope)]
            if eng_spec.supports_dst_snaps:
                prune_items.append((dst, dp, di, prev_snap, scope))
            _prune_snaps_parallel(prune_items)

            progress.phase("ready_cutover", pair=key, pass_no=pass_no, last_delta_bytes=rec["delta_bytes"])
            progress.emit("result", force=True, pair=key, state=contract.PHASE_READY_CUTOVER,
                          pass_no=pass_no, last_delta_bytes=rec["delta_bytes"])
            out("Delta sync pass %d complete (%s): delta %s" % (pass_no, key, format_bytes(rec["delta_bytes"])))
            return st_data
        finally:
            st_dir.unlock()


def _verify_cutover(cfg, src, dst, sp, si, dp, di, final_snap, verify_mode, dst_snap_verified=False):
    if verify_mode == "none":
        log("verification skipped (--verify none)")
        return
    progress.phase("verify", snap=final_snap)
    if verify_mode == "diff" and dst_snap_verified:
        log("verification (diff) OK")
        progress.emit("verify", force=True, mode=verify_mode, ok=True)
        return
    with ThreadPoolExecutor(max_workers=3) as ex:
        f_si = ex.submit(src.image_info, sp, si)
        f_di = ex.submit(dst.image_info, dp, di)
        f_ds = ex.submit(dst.snap_ls, dp, di) if not dst_snap_verified else None
        s_info = f_si.result()
        d_info = f_di.result()
        d_snaps = {s.get("name") for s in f_ds.result()} if f_ds else {final_snap}
    if not s_info or not d_info:
        raise Die("verification failed: missing source or destination image")
    if int(d_info.get("size") or 0) < int(s_info.get("size") or 0):
        raise Die("verification failed: destination size < source size")
    if final_snap not in d_snaps:
        raise Die("verification failed: final snapshot %s missing on destination" % final_snap)

    if verify_mode == "full":
        s_rbd = "rbd:%s/%s@%s:id=%s:conf=%s" % (sp, si, final_snap, src.user, src.conf)
        d_rbd = "rbd:%s/%s@%s:id=%s:conf=%s" % (dp, di, final_snap, dst.user, dst.conf)
        log("running full byte-for-byte qemu-img compare")
        res = proc.run(["qemu-img", "compare", "-f", "raw", "-F", "raw", s_rbd, d_rbd], capture=True, stderr=proc.CAPTURE)
        if res.rc != 0:
            raise Die("full verification failed (qemu-img compare rc=%d): %s" % (res.rc, res.stderr.strip()))
    log("verification (%s) OK" % verify_mode)
    progress.emit("verify", force=True, mode=verify_mode, ok=True)


def cutover_pair(cfg, arg1, arg2=None, opts=None):
    """Execute final delta sync during the minimal cutover window and finalize migration.

    Stage 0 (0 downtime): optional warm delta pass if last snapshot is stale and hooks are used.
    Stage 1 (0 downtime): PRE_CUTOVER_CMD + active-watcher safety check.
    Stage 2 (downtime window): optional quiesce/unquiesce around final snap -> final delta ->
            verify -> end downtime clock -> POST_CUTOVER_CMD immediately.
    Stage 3 (outside downtime window): parallel cleanup of temporary snapshots on src & dst.
    """
    opts = opts or RunOpts.from_cfg(cfg)
    sp, si, dp, di, key, tag = resolve_pair(cfg, arg1, arg2)
    scope = "%s-%s-" % (cfg.SNAP_PREFIX, tag)

    src = CephCluster.from_config(cfg, "src")
    dst = CephCluster.from_config(cfg, "dst")
    st_dir = state.StateDir(key, cfg.STATE_ROOT)

    with locking.held(cfg):
        st_dir.lock()
        try:
            st_data = st_dir.read_state()
            if not st_data:
                if not opts.cold:
                    raise Die("no pre-sync state for %s; run presync first (or pass --cold)" % key)
                eff_engine = syncers.resolve_engine(cfg, opts.engine)
                st_data = {
                    "key": key,
                    "tag": tag,
                    "src_pool": sp,
                    "src_image": si,
                    "dst_pool": dp,
                    "dst_image": di,
                    "engine": eff_engine,
                    "phase": contract.PHASE_CUTOVER,
                    "pass_no": 0,
                    "last_snap": None,
                    "created_at": utc(),
                    "updated_at": utc(),
                    "total_written_bytes": 0,
                    "options": {},
                }
            elif st_data.get("phase") == contract.PHASE_DONE:
                raise Die("pair %s is already DONE" % key)

            eng_name = st_data.get("engine") or syncers.resolve_engine(cfg, opts.engine)
            eng_spec = syncers.ENGINES[eng_name]

            with ThreadPoolExecutor(max_workers=2) as ex:
                f_dst = ex.submit(dst.image_status, dp, di)
                f_src = ex.submit(src.image_status, sp, si)
                d_watchers = list(f_dst.result().get("watchers") or [])
                s_watchers = list(f_src.result().get("watchers") or [])

            if d_watchers:
                raise Die("destination image %s/%s has active watchers; refusing cutover" % (dp, di))

            # Stage 0: Warm pre-cutover online delta pass (0 downtime) when baseline snapshot is stale
            if (
                opts.warm_cutover
                and not opts.cold
                and st_data.get("last_snap")
                and s_watchers
                and (cfg.PRE_CUTOVER_CMD or opts.quiesce_cmd)
            ):
                last_epoch = _parse_utc_epoch(st_data.get("updated_at"))
                age_s = (time.time() - last_epoch) if last_epoch is not None else (opts.warm_cutover_age_s + 1)
                if age_s >= opts.warm_cutover_age_s:
                    warm_no = int(st_data.get("pass_no") or 0) + 1
                    warm_snap = "%sp%d" % (scope, warm_no)
                    old_snap = st_data["last_snap"]
                    log("warm cutover: baseline snap is %.0fs old (>= %ds); running online delta pass %d before cutover"
                        % (age_s, opts.warm_cutover_age_s, warm_no))
                    warm_rec = _run_one_pass(
                        cfg, src, dst, st_dir, st_data, opts, warm_no, warm_snap, "warm",
                        skip_diff_stats=False,
                        verify_dst_snap=False,
                    )
                    st_dir.append_pass(warm_rec)
                    st_data["pass_no"] = warm_no
                    st_data["last_snap"] = warm_snap
                    st_data["last_delta_bytes"] = warm_rec["delta_bytes"]
                    st_data["total_written_bytes"] = int(st_data.get("total_written_bytes") or 0) + int(warm_rec["transferred_bytes"])
                    st_data["updated_at"] = utc()
                    st_dir.write_state(st_data)
                    prune_warm = [(src, sp, si, old_snap, scope)]
                    if eng_spec.supports_dst_snaps:
                        prune_warm.append((dst, dp, di, old_snap, scope))
                    _prune_snaps_parallel(prune_warm)

            # Stage 1: PRE_CUTOVER_CMD & watcher guard
            if cfg.PRE_CUTOVER_CMD:
                _run_hook("PRE_CUTOVER_CMD", cfg.PRE_CUTOVER_CMD)
                s_watchers = list(src.image_status(sp, si).get("watchers") or [])

            if s_watchers and not opts.force_online:
                desc = ", ".join(str(w.get("address") or w.get("id") or w) for w in s_watchers)
                log("FAIL cutover refused: source %s/%s still has %d active watcher(s): %s"
                    % (sp, si, len(s_watchers), desc))
                raise Exit(contract.EXIT_WATCHER_ACTIVE)

            if s_watchers and opts.force_online:
                log("WARN --force-online set while source has %d active watcher(s); final snapshot is crash-consistent only"
                    % len(s_watchers))

            # Stage 2: Downtime window begins
            t0 = time.monotonic()
            t_stop_utc = utc()
            st_data["phase"] = contract.PHASE_CUTOVER
            st_data["t_cutover_start"] = t_stop_utc
            st_data["last_error"] = ""
            st_data["updated_at"] = t_stop_utc
            st_dir.write_state(st_data)

            progress.phase("cutover", pair=key)
            progress.emit("t_stop", force=True, at=t_stop_utc)

            pass_no = int(st_data.get("pass_no") or 0) + 1
            prev_snap = st_data.get("last_snap")
            final_snap = "%sfinal" % scope
            quiesce_fn, unquiesce_fn = _make_quiesce_hooks(opts)
            verify_dst_snap = (opts.verify != "none") and eng_spec.supports_dst_snaps

            t_sync_0 = time.monotonic()
            rec = _run_one_pass(
                cfg, src, dst, st_dir, st_data, opts, pass_no, final_snap, "final",
                skip_diff_stats=(opts.skip_final_diff_stats and eng_name == "diff"),
                verify_dst_snap=verify_dst_snap,
                quiesce_fn=quiesce_fn,
                unquiesce_fn=unquiesce_fn,
            )
            sync_s = round(time.monotonic() - t_sync_0, 2)
            st_dir.append_pass(rec)

            t_ver_0 = time.monotonic()
            if eng_spec.supports_dst_snaps:
                _verify_cutover(
                    cfg, src, dst, sp, si, dp, di, final_snap, opts.verify,
                    dst_snap_verified=verify_dst_snap,
                )
            elif opts.verify == "full":
                _verify_cutover(cfg, src, dst, sp, si, dp, di, final_snap, "full", dst_snap_verified=False)
            verify_s = round(time.monotonic() - t_ver_0, 2)

            # Downtime window ENDS here — start destination service BEFORE deferred snapshot cleanup
            total_downtime = round(time.monotonic() - t0, 2)
            t_end_utc = utc()

            if cfg.POST_CUTOVER_CMD:
                _run_hook("POST_CUTOVER_CMD", cfg.POST_CUTOVER_CMD)

            # Stage 3: Deferred parallel cleanup (outside service downtime window)
            t_cln_0 = time.monotonic()
            prune_items = []
            if prev_snap:
                prune_items.append((src, sp, si, prev_snap, scope))
                if eng_spec.supports_dst_snaps:
                    prune_items.append((dst, dp, di, prev_snap, scope))
            if not opts.keep_final_snap:
                prune_items.append((src, sp, si, final_snap, scope))
                if eng_spec.supports_dst_snaps:
                    prune_items.append((dst, dp, di, final_snap, scope))
            _prune_snaps_parallel(prune_items)
            cleanup_s = round(time.monotonic() - t_cln_0, 2)

            st_data["phase"] = contract.PHASE_DONE
            st_data["pass_no"] = pass_no
            st_data["last_snap"] = final_snap if opts.keep_final_snap else None
            st_data["last_delta_bytes"] = rec["delta_bytes"]
            st_data["total_written_bytes"] = int(st_data.get("total_written_bytes") or 0) + int(rec["transferred_bytes"])
            st_data["t_cutover_end"] = t_end_utc
            st_data["downtime"] = total_downtime
            st_data["cleanup_seconds"] = cleanup_s
            st_data["updated_at"] = utc()
            st_dir.write_state(st_data)

            progress.emit(
                "downtime",
                force=True,
                total=total_downtime,
                sync=sync_s,
                verify=verify_s,
                cleanup=cleanup_s,
                final_delta_bytes=rec["delta_bytes"],
            )
            progress.phase("done", pair=key)
            progress.emit(
                "result",
                force=True,
                pair=key,
                state=contract.PHASE_DONE,
                downtime=total_downtime,
                cleanup_seconds=cleanup_s,
                final_delta_bytes=rec["delta_bytes"],
                pass_no=pass_no,
            )
            out(
                "Cutover DONE (%s -> %s). Downtime: %.2fs (sync %.2fs, verify %.2fs; post-cleanup %.2fs), final delta %s."
                % (pair_spec(sp, si), pair_spec(dp, di), total_downtime, sync_s, verify_s, cleanup_s, format_bytes(rec["delta_bytes"]))
            )
            return st_data
        except BaseException as e:
            if not isinstance(e, Exit) or e.code != contract.EXIT_WATCHER_ACTIVE:
                try:
                    cur = st_dir.read_state()
                    if cur and cur.get("phase") != contract.PHASE_DONE:
                        cur["phase"] = contract.PHASE_FAILED
                        cur["last_error"] = str(e)
                        cur["updated_at"] = utc()
                        st_dir.write_state(cur)
                except Exception:
                    pass
            raise
        finally:
            st_dir.unlock()


def pair_spec(pool, image):
    return "%s/%s" % (pool, image)


def migrate_pair(cfg, src_spec, dst_spec, opts=None):
    """One-shot nearly-zero-downtime migration: presync online -> cutover."""
    opts = opts or RunOpts.from_cfg(cfg)
    st_data = presync_pair(cfg, src_spec, dst_spec, opts=opts)
    return cutover_pair(cfg, st_data["key"], opts=opts)


def abort_pair(cfg, arg1, arg2=None):
    """Abort an incomplete migration and delete ONLY temporary snapshots created by this tool."""
    sp, si, dp, di, key, tag = resolve_pair(cfg, arg1, arg2)
    scope = "%s-%s-" % (cfg.SNAP_PREFIX, tag)
    src = CephCluster.from_config(cfg, "src")
    dst = CephCluster.from_config(cfg, "dst")
    st_dir = state.StateDir(key, cfg.STATE_ROOT)

    st_dir.lock()
    removed_src = []
    removed_dst = []
    try:
        def cleanup_side(cluster, pool, image):
            removed = []
            try:
                for s in cluster.snap_ls(pool, image):
                    name = s.get("name") or ""
                    if name.startswith(scope):
                        if cluster.snap_rm(pool, image, name, ignore_missing=True):
                            removed.append(name)
            except CommandFailed as e:
                log("WARN abort %s snap cleanup error: %s" % (cluster.side, e))
            return removed

        with ThreadPoolExecutor(max_workers=2) as ex:
            f_src = ex.submit(cleanup_side, src, sp, si)
            f_dst = ex.submit(cleanup_side, dst, dp, di)
            removed_src = f_src.result()
            removed_dst = f_dst.result()

        retired = st_dir.retire("aborted")
    finally:
        st_dir.unlock()

    out("Aborted pair %s. Removed %d src snap(s), %d dst snap(s). Retired state -> %s"
        % (key, len(removed_src), len(removed_dst), retired))
    return {"key": key, "removed_src": removed_src, "removed_dst": removed_dst, "retired": retired}


def status_all(cfg):
    pairs = state.list_states(cfg.STATE_ROOT)
    lock_holder = ""
    if os.path.exists(cfg.MIG_LOCK):
        try:
            with open(cfg.MIG_LOCK, encoding="utf-8", errors="replace") as f:
                lock_holder = f.read(64).strip()
        except OSError:
            pass
    enriched = []
    for st in pairs:
        st_dir = state.StateDir(st["key"], cfg.STATE_ROOT)
        st_copy = dict(st)
        st_copy["passes"] = st_dir.read_passes()
        enriched.append(st_copy)
    return {
        "state_root": cfg.STATE_ROOT,
        "mig_lock": cfg.MIG_LOCK,
        "lock_holder": lock_holder,
        "pairs": enriched,
    }
