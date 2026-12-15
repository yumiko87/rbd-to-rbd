"""Migration orchestrator: list, plan, presync, sync, cutover, migrate, abort, watchers, status."""
import os
import shlex
import time
from dataclasses import dataclass

from . import blocksync, contract, diffsync, locking, proc, progress, state
from .ceph import CephCluster
from .util import CommandFailed, Die, Exit, format_bytes, log, out, pair_key, pair_tag, parse_image_spec, utc

MIB = 1024 * 1024


@dataclass
class RunOpts:
    engine: str = "diff"
    max_passes: int = 5
    delta_limit_mb: int = 64
    bwlimit_mbps: int = 0
    verify: str = "diff"
    allow_resize: bool = False
    keep_final_snap: bool = False
    force_online: bool = False
    cold: bool = False

    @classmethod
    def from_cfg(cls, cfg, **overrides):
        obj = cls(
            engine=cfg.SYNC_ENGINE,
            max_passes=int(cfg.MAX_PASSES),
            delta_limit_mb=int(cfg.DELTA_LIMIT_MB),
            bwlimit_mbps=int(cfg.BW_LIMIT_MBPS),
            verify=cfg.VERIFY_MODE,
            keep_final_snap=cfg.KEEP_FINAL_SNAP == "1",
        )
        for k, v in overrides.items():
            if v is not None:
                setattr(obj, k, v)
        if obj.engine not in ("diff", "blocksync"):
            raise Die("invalid engine %r (expected diff or blocksync)" % obj.engine)
        if obj.verify not in ("diff", "full", "none"):
            raise Die("invalid verify mode %r (expected diff, full, or none)" % obj.verify)
        if obj.max_passes < 1:
            raise Die("--max-passes must be >= 1")
        if obj.delta_limit_mb < 0:
            raise Die("--delta-limit must be >= 0")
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


def _prune_pair_snap(cluster, pool, image, snap_name, prefix_scope):
    if not snap_name or not snap_name.startswith(prefix_scope):
        return
    try:
        removed = cluster.snap_rm(pool, image, snap_name, ignore_missing=True)
        if removed:
            log("pruned temporary snapshot %s:%s/%s@%s" % (cluster.side, pool, image, snap_name))
    except CommandFailed as e:
        log("WARN failed to prune snapshot %s:%s/%s@%s: %s" % (cluster.side, pool, image, snap_name, e))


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


def _enrich_images(cluster, pool, include_status=True):
    rows = cluster.list_images(pool)
    out_rows = []
    for row in rows:
        name = row.get("image") or row.get("name")
        if not name:
            continue
        info = cluster.image_info(pool, name) or {}
        size = int(info.get("size") or row.get("size") or 0)
        features = list(info.get("features") or [])
        watchers = []
        if include_status:
            st = cluster.image_status(pool, name)
            watchers = list(st.get("watchers") or [])
        du = cluster.image_du(pool, name)
        used = int(du["used_size"]) if du else None
        out_rows.append({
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
        })
    return out_rows


def list_images(cfg, side="both", src_pool=None, dst_pool=None, include_status=True):
    src = CephCluster.from_config(cfg, "src")
    dst = CephCluster.from_config(cfg, "dst")
    res = {"src": [], "dst": [], "src_pools": src.pools, "dst_pools": dst.pools, "pairs": state.list_states(cfg.STATE_ROOT)}
    if side in ("src", "both"):
        pools = [src_pool] if src_pool else src.pools
        for p in pools:
            res["src"].extend(_enrich_images(src, p, include_status=include_status))
    if side in ("dst", "both"):
        pools = [dst_pool] if dst_pool else dst.pools
        for p in pools:
            res["dst"].extend(_enrich_images(dst, p, include_status=include_status))
    return res


def check_watchers(cfg, src_spec, dst_spec=None):
    src = CephCluster.from_config(cfg, "src")
    sp, si = parse_image_spec(src_spec, cfg.SRC_RBD_POOL)
    s_status = src.image_status(sp, si)
    s_watchers = list(s_status.get("watchers") or [])
    out_obj = {
        "src": {"spec": "%s/%s" % (sp, si), "watchers": s_watchers, "count": len(s_watchers)},
        "dst": None,
        "ready_for_cutover": len(s_watchers) == 0,
    }
    if dst_spec:
        dst = CephCluster.from_config(cfg, "dst")
        dp, di = parse_image_spec(dst_spec, cfg.DST_RBD_POOL)
        d_status = dst.image_status(dp, di)
        d_watchers = list(d_status.get("watchers") or [])
        out_obj["dst"] = {"spec": "%s/%s" % (dp, di), "watchers": d_watchers, "count": len(d_watchers)}
        out_obj["ready_for_cutover"] = len(s_watchers) == 0 and len(d_watchers) == 0
    return out_obj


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

    s_info = src.image_info(sp, si)
    d_info = dst.image_info(dp, di)
    if not s_info:
        rec("FAIL", "source image %s/%s does not exist" % (sp, si))
    else:
        rec("OK", "source image %s/%s exists (%s)" % (sp, si, format_bytes(s_info.get("size"))))

    if not d_info:
        rec("FAIL", "destination image %s/%s does not exist (create or select an existing dest image)" % (dp, di))
    else:
        rec("OK", "destination image %s/%s exists (%s)" % (dp, di, format_bytes(d_info.get("size"))))

    s_fsid = d_fsid = ""
    try:
        s_fsid = src.fsid()
        d_fsid = dst.fsid()
    except CommandFailed as e:
        rec("FAIL", "cluster fsid check failed: %s" % e)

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

    d_watchers = []
    s_watchers = []
    if d_info:
        d_watchers = list(dst.image_status(dp, di).get("watchers") or [])
        if d_watchers:
            rec("FAIL", "destination image %s/%s has %d active watcher(s): stop client on dest first"
                % (dp, di, len(d_watchers)))
        else:
            rec("OK", "destination image has 0 active watchers")

    if s_info:
        s_watchers = list(src.image_status(sp, si).get("watchers") or [])
        if s_watchers:
            rec("INFO", "source image currently has %d active watcher(s) (online pre-sync is safe; detach before cutover)"
                % len(s_watchers))
        else:
            rec("OK", "source image currently has 0 active watchers")

    st_dir = state.StateDir(key, cfg.STATE_ROOT)
    existing = st_dir.read_state()
    if existing:
        rec("INFO", "existing migration state: phase=%s, passes=%s, last_snap=%s"
            % (existing.get("phase"), existing.get("pass_no"), existing.get("last_snap") or "-"))

    s_du = src.image_du(sp, si) if s_info else None
    d_du = dst.image_du(dp, di) if d_info else None
    if d_info and d_du and int(d_du.get("used_size") or 0) > 0 and not existing and opts.engine == "diff":
        rec("WARN", "destination image already allocates %s; with engine=diff an empty dest image is recommended "
            "(or use --engine blocksync)" % format_bytes(d_du["used_size"]))

    if s_info and d_info:
        try:
            df = dst.pool_df(dp)
            need = int(s_du["used_size"]) if s_du and s_du.get("used_size") is not None else s_size
            if df:
                avail = int(df["max_avail_bytes"])
                if avail < need:
                    rec("FAIL", "destination pool '%s' max_avail (%s) < source used (%s)"
                        % (dp, format_bytes(avail), format_bytes(need)))
                else:
                    rec("OK", "destination pool '%s' capacity OK (avail %s >= need %s)"
                        % (dp, format_bytes(avail), format_bytes(need)))
        except CommandFailed as e:
            rec("WARN", "could not query destination pool df: %s" % e)

    if s_info:
        feats = s_info.get("features") or []
        if "fast-diff" in feats:
            rec("OK", "source image has fast-diff enabled")
        else:
            rec("INFO", "source image lacks fast-diff; rbd diff will scan object map/objects")

    if opts.engine == "blocksync":
        py_ok = proc.run([cfg.SYS_PY, "-I", "-c", "import rados, rbd"], capture=True, stderr=proc.CAPTURE, timeout=15).rc == 0
        if py_ok:
            rec("OK", "blocksync librbd bindings available (%s)" % cfg.SYS_PY)
        else:
            rec("FAIL", "blocksync selected but SYS_PY=%s cannot import rados/rbd" % cfg.SYS_PY)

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
            "engine": opts.engine,
            "max_passes": opts.max_passes,
            "delta_limit_mb": opts.delta_limit_mb,
            "bwlimit_mbps": opts.bwlimit_mbps,
            "verify": opts.verify,
            "allow_resize": opts.allow_resize,
            "keep_final_snap": opts.keep_final_snap,
        },
    }


def _run_one_pass(cfg, src, dst, st_dir, st_data, opts, pass_no, snap_name, kind):
    sp, si = st_data["src_pool"], st_data["src_image"]
    dp, di = st_data["dst_pool"], st_data["dst_image"]
    engine = st_data.get("engine") or opts.engine
    from_snap = st_data.get("last_snap") if pass_no > 1 else None

    if engine == "diff":
        return diffsync.run_diff_pass(
            src, dst, sp, si, dp, di,
            snap_name=snap_name,
            from_snap=from_snap,
            bwlimit_mbps=opts.bwlimit_mbps,
            pass_no=pass_no,
            kind=kind,
        )
    return blocksync.run_blocksync_pass(
        cfg, src, dst, sp, si, dp, di,
        snap_name=snap_name,
        hash_state_path=st_dir.p("hash.bin"),
        first=(pass_no == 1),
        verify=opts.verify,
        bwlimit_mbps=opts.bwlimit_mbps,
        pass_no=pass_no,
        kind=kind,
    )


def presync_pair(cfg, src_spec, dst_spec, opts=None):
    opts = opts or RunOpts.from_cfg(cfg)
    plan = plan_pair(cfg, src_spec, dst_spec, opts=opts, emit_lines=True)
    if not plan["passed"]:
        raise Exit(contract.EXIT_FAIL)

    pair = plan["pair"]
    sp, si, dp, di = pair["src_pool"], pair["src_image"], pair["dst_pool"], pair["dst_image"]
    key, tag = pair["key"], pair["tag"]
    scope = "%s-%s-" % (cfg.SNAP_PREFIX, tag)

    src = CephCluster.from_config(cfg, "src")
    dst = CephCluster.from_config(cfg, "dst")
    st_dir = state.StateDir(key, cfg.STATE_ROOT)

    with locking.held(cfg):
        st_dir.lock()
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
            if existing and existing.get("last_snap") and existing.get("engine") == opts.engine:
                last_s = existing["last_snap"]
                if opts.engine == "diff":
                    s_snaps = {x.get("name") for x in src.snap_ls(sp, si)}
                    d_snaps = {x.get("name") for x in dst.snap_ls(dp, di)}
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
                    "engine": opts.engine,
                    "phase": contract.PHASE_PRESYNCING,
                    "pass_no": 0,
                    "last_snap": None,
                    "created_at": utc(),
                    "updated_at": utc(),
                    "t_cutover_start": None,
                    "t_cutover_end": None,
                    "downtime": None,
                    "last_delta_bytes": 0,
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

            for pass_no in range(start_pass, end_pass + 1):
                # Ensure destination stays unwatched
                if dst.image_status(dp, di).get("watchers"):
                    raise Die("destination image %s/%s became active during pre-sync; aborting" % (dp, di))

                snap_name = "%sp%d" % (scope, pass_no)
                kind = "base" if pass_no == 1 else "delta"
                prev_snap = st_data.get("last_snap")
                rec = _run_one_pass(cfg, src, dst, st_dir, st_data, opts, pass_no, snap_name, kind)

                st_dir.append_pass(rec)
                st_data["pass_no"] = pass_no
                st_data["last_snap"] = snap_name
                st_data["last_delta_bytes"] = rec["delta_bytes"]
                st_data["total_written_bytes"] = int(st_data.get("total_written_bytes") or 0) + int(rec["transferred_bytes"])
                st_data["updated_at"] = utc()
                st_dir.write_state(st_data)

                if prev_snap and prev_snap != snap_name:
                    _prune_pair_snap(src, sp, si, prev_snap, scope)
                    if (st_data.get("engine") or opts.engine) == "diff":
                        _prune_pair_snap(dst, dp, di, prev_snap, scope)

                if pass_no >= 2 and rec["delta_bytes"] <= limit_bytes:
                    log("pre-sync converged at pass %d (delta %s <= %d MiB)"
                        % (pass_no, format_bytes(rec["delta_bytes"]), opts.delta_limit_mb))
                    converged = True
                    break

            if not converged and opts.max_passes > 1:
                log("pre-sync reached max passes (%d); last delta=%s — ready for cutover or extra sync"
                    % (end_pass, format_bytes(st_data["last_delta_bytes"])))

            st_data["phase"] = contract.PHASE_READY_CUTOVER
            st_data["updated_at"] = utc()
            st_dir.write_state(st_data)
            progress.phase("ready_cutover", pair=key, pass_no=st_data["pass_no"], last_delta_bytes=st_data["last_delta_bytes"])
            progress.emit(
                "result",
                force=True,
                pair=key,
                state=contract.PHASE_READY_CUTOVER,
                pass_no=st_data["pass_no"],
                last_delta_bytes=st_data["last_delta_bytes"],
                last_snap=st_data["last_snap"],
            )
            out("Pre-sync complete (%s -> %s). Pair key: %s. Ready for cutover."
                % (pair["src_spec"], pair["dst_spec"], key))
            return st_data
        except BaseException as e:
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

            pass_no = int(st_data.get("pass_no") or 0) + 1
            prev_snap = st_data["last_snap"]
            snap_name = "%sp%d" % (scope, pass_no)

            progress.phase("sync", pair=key, pass_no=pass_no)
            rec = _run_one_pass(cfg, src, dst, st_dir, st_data, opts, pass_no, snap_name, "delta")
            st_dir.append_pass(rec)

            st_data["phase"] = contract.PHASE_READY_CUTOVER
            st_data["pass_no"] = pass_no
            st_data["last_snap"] = snap_name
            st_data["last_delta_bytes"] = rec["delta_bytes"]
            st_data["total_written_bytes"] = int(st_data.get("total_written_bytes") or 0) + int(rec["transferred_bytes"])
            st_data["last_error"] = ""
            st_data["updated_at"] = utc()
            st_dir.write_state(st_data)

            _prune_pair_snap(src, sp, si, prev_snap, scope)
            if st_data.get("engine") == "diff":
                _prune_pair_snap(dst, dp, di, prev_snap, scope)

            progress.phase("ready_cutover", pair=key, pass_no=pass_no, last_delta_bytes=rec["delta_bytes"])
            progress.emit("result", force=True, pair=key, state=contract.PHASE_READY_CUTOVER,
                          pass_no=pass_no, last_delta_bytes=rec["delta_bytes"])
            out("Delta sync pass %d complete (%s): delta %s" % (pass_no, key, format_bytes(rec["delta_bytes"])))
            return st_data
        finally:
            st_dir.unlock()


def _verify_cutover(cfg, src, dst, sp, si, dp, di, final_snap, verify_mode):
    if verify_mode == "none":
        log("verification skipped (--verify none)")
        return
    progress.phase("verify", snap=final_snap)
    s_info = src.image_info(sp, si)
    d_info = dst.image_info(dp, di)
    if not s_info or not d_info:
        raise Die("verification failed: missing source or destination image")
    if int(d_info.get("size") or 0) < int(s_info.get("size") or 0):
        raise Die("verification failed: destination size < source size")
    d_snaps = {s.get("name") for s in dst.snap_ls(dp, di)}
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
    """Execute final delta sync during the minimal cutover window and finalize migration."""
    opts = opts or RunOpts.from_cfg(cfg)
    if arg2 is not None:
        sp, si, dp, di, key, tag = resolve_pair(cfg, arg1, arg2)
    else:
        sp, si, dp, di, key, tag = resolve_pair(cfg, arg1)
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
                st_data = {
                    "key": key,
                    "tag": tag,
                    "src_pool": sp,
                    "src_image": si,
                    "dst_pool": dp,
                    "dst_image": di,
                    "engine": opts.engine,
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

            if dst.image_status(dp, di).get("watchers"):
                raise Die("destination image %s/%s has active watchers; refusing cutover" % (dp, di))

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

            # Downtime window begins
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

            t_sync_0 = time.monotonic()
            rec = _run_one_pass(cfg, src, dst, st_dir, st_data, opts, pass_no, final_snap, "final")
            sync_s = round(time.monotonic() - t_sync_0, 2)
            st_dir.append_pass(rec)

            t_ver_0 = time.monotonic()
            if (st_data.get("engine") or opts.engine) == "diff":
                _verify_cutover(cfg, src, dst, sp, si, dp, di, final_snap, opts.verify)
            elif opts.verify == "full":
                _verify_cutover(cfg, src, dst, sp, si, dp, di, final_snap, "full")
            verify_s = round(time.monotonic() - t_ver_0, 2)

            t_cln_0 = time.monotonic()
            if prev_snap:
                _prune_pair_snap(src, sp, si, prev_snap, scope)
                _prune_pair_snap(dst, dp, di, prev_snap, scope)
            if not opts.keep_final_snap:
                _prune_pair_snap(src, sp, si, final_snap, scope)
                _prune_pair_snap(dst, dp, di, final_snap, scope)
            cleanup_s = round(time.monotonic() - t_cln_0, 2)

            total_downtime = round(time.monotonic() - t0, 2)
            t_end_utc = utc()

            if cfg.POST_CUTOVER_CMD:
                _run_hook("POST_CUTOVER_CMD", cfg.POST_CUTOVER_CMD)

            st_data["phase"] = contract.PHASE_DONE
            st_data["pass_no"] = pass_no
            st_data["last_snap"] = final_snap if opts.keep_final_snap else None
            st_data["last_delta_bytes"] = rec["delta_bytes"]
            st_data["total_written_bytes"] = int(st_data.get("total_written_bytes") or 0) + int(rec["transferred_bytes"])
            st_data["t_cutover_end"] = t_end_utc
            st_data["downtime"] = total_downtime
            st_data["updated_at"] = t_end_utc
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
                final_delta_bytes=rec["delta_bytes"],
                pass_no=pass_no,
            )
            out(
                "Cutover DONE (%s -> %s). Downtime: %.2fs (sync %.2fs, verify %.2fs), final delta %s."
                % (pair_spec(sp, si), pair_spec(dp, di), total_downtime, sync_s, verify_s, format_bytes(rec["delta_bytes"]))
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
        try:
            for s in src.snap_ls(sp, si):
                name = s.get("name") or ""
                if name.startswith(scope):
                    if src.snap_rm(sp, si, name, ignore_missing=True):
                        removed_src.append(name)
        except CommandFailed as e:
            log("WARN abort source snap cleanup error: %s" % e)
        try:
            for s in dst.snap_ls(dp, di):
                name = s.get("name") or ""
                if name.startswith(scope):
                    if dst.snap_rm(dp, di, name, ignore_missing=True):
                        removed_dst.append(name)
        except CommandFailed as e:
            log("WARN abort dest snap cleanup error: %s" % e)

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
