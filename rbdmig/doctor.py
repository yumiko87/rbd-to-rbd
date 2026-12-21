"""Environment & 2-cluster Ceph RBD readiness checks ('rbd-migrate doctor')."""
from concurrent.futures import ThreadPoolExecutor
import os

from . import __version__, config, contract, proc, syncers
from .ceph import CephCluster
from .util import CommandFailed, Die, format_bytes, out


class Checker:
    def __init__(self):
        self.ok = 0
        self.warn = 0
        self.fail = 0
        self.info = 0
        self.rows = []

    def add(self, level, message):
        if level == "OK":
            self.ok += 1
            prefix = contract.OK
        elif level == "WARN":
            self.warn += 1
            prefix = contract.WARN
        elif level == "FAIL":
            self.fail += 1
            prefix = contract.FAIL
        else:
            self.info += 1
            prefix = contract.INFO
        self.rows.append({"level": level, "message": message})
        out("%s%s" % (prefix, message))

    def passed_ok(self, msg):
        self.add("OK", msg)

    def warned(self, msg):
        self.add("WARN", msg)

    def failed(self, msg):
        self.add("FAIL", msg)

    def noted(self, msg):
        self.add("INFO", msg)

    def counts(self):
        return {"ok": self.ok, "warn": self.warn, "fail": self.fail, "info": self.info}


def _first_line(res):
    txt = (res.stdout or "").strip() or (res.stderr or "").strip()
    return (txt.splitlines() or [""])[0]


def _check_dir_writable(c, label, path, is_file_parent=False):
    target = os.path.dirname(path) if is_file_parent else path
    if not target:
        target = "."
    if os.path.isdir(target):
        if os.access(target, os.W_OK | os.X_OK):
            c.passed_ok("%s directory writable: %s" % (label, target))
        else:
            c.failed("%s directory not writable: %s" % (label, target))
        return
    # Check nearest existing parent can create it
    parent = os.path.dirname(os.path.abspath(target))
    while parent and not os.path.exists(parent):
        nxt = os.path.dirname(parent)
        if nxt == parent:
            break
        parent = nxt
    if parent and os.access(parent, os.W_OK | os.X_OK):
        c.passed_ok("%s directory can be created under %s (%s)" % (label, parent, target))
    else:
        c.failed("%s directory %s cannot be created (parent %s not writable)" % (label, target, parent))


def _check_cluster(cluster):
    """Run cluster health/pool checks and return (rows, meta) for deterministic output ordering."""
    rows = []
    label = "Source" if cluster.side == "src" else "Dest"
    if not os.path.isfile(cluster.conf) or not os.access(cluster.conf, os.R_OK):
        rows.append(("FAIL", "%s ceph.conf not readable: %s" % (label, cluster.conf)))
        return rows, None
    rows.append(("OK", "%s ceph.conf readable: %s (user=%s)" % (label, cluster.conf, cluster.user)))

    if cluster.keyring:
        if os.path.isfile(cluster.keyring) and os.access(cluster.keyring, os.R_OK):
            rows.append(("OK", "%s keyring readable: %s" % (label, cluster.keyring)))
        else:
            rows.append(("FAIL", "%s keyring not readable: %s" % (label, cluster.keyring)))
            return rows, None

    try:
        fsid = cluster.fsid()
        rows.append(("OK", "%s cluster reachable (fsid=%s)" % (label, fsid)))
    except CommandFailed as e:
        rows.append(("FAIL", "%s ceph fsid failed: %s" % (label, e)))
        return rows, None

    df_info = {}
    for pool in cluster.pools:
        try:
            with ThreadPoolExecutor(max_workers=2) as ex:
                f_imgs = ex.submit(cluster.list_images, pool)
                f_df = ex.submit(cluster.pool_df, pool)
                imgs = f_imgs.result()
                df = f_df.result()
            avail = format_bytes(df["max_avail_bytes"]) if df else "unknown"
            df_info[pool] = df
            rows.append(("OK", "%s pool '%s' accessible (%d image(s), max_avail=%s)"
                         % (label, pool, len(imgs), avail)))
        except CommandFailed as e:
            rows.append(("FAIL", "%s pool '%s' check failed: %s" % (label, pool, e)))
    return rows, {"fsid": fsid, "pools": cluster.pools, "df": df_info}


def run_doctor(cfg=None, write_check=False):
    c = Checker()
    conf_path = os.environ.get("RBDMIG_CONF") or config.DEFAULT_CONF
    if cfg is None:
        try:
            cfg = config.load()
        except Die as e:
            c.failed("conf %s: %s" % (conf_path, e))
            return {
                "version": __version__,
                "passed": False,
                "counts": c.counts(),
                "checks": c.rows,
                "clusters": {},
            }

    if cfg.conf_loaded:
        c.passed_ok("conf loaded: %s (engine=%s)" % (cfg.conf_path, cfg.SYNC_ENGINE))
    else:
        c.noted("conf %s not found; using environment and defaults (engine=%s)" % (cfg.conf_path, cfg.SYNC_ENGINE))

    # Run binary checks, librbd probe, and both cluster checks in parallel
    src = CephCluster.from_config(cfg, "src")
    dst = CephCluster.from_config(cfg, "dst")
    bins = (
        ("rbd", cfg.RBD_BIN, True),
        ("ceph", cfg.CEPH_BIN, True),
        ("qemu-img", "qemu-img", False),
    )
    with ThreadPoolExecutor(max_workers=6) as ex:
        f_bins = {name: ex.submit(proc.run, [binary, "--version"], None, True, proc.CAPTURE, 15)
                  for name, binary, _ in bins}
        f_py = ex.submit(proc.run, [cfg.SYS_PY, "-I", "-c", "import rados, rbd"], None, True, proc.CAPTURE, 15)
        f_src = ex.submit(_check_cluster, src)
        f_dst = ex.submit(_check_cluster, dst)

        for name, binary, required in bins:
            res = f_bins[name].result()
            if res.rc == 0:
                c.passed_ok("%s: %s" % (name, _first_line(res)))
            elif required:
                c.failed("%s (%s) not usable (exit %d): %s" % (name, binary, res.rc, _first_line(res)))
            else:
                c.noted("%s not found (optional; only needed for --verify full)" % name)

        res_py = f_py.result()
        if res_py.rc == 0:
            c.passed_ok("librbd python bindings available in SYS_PY=%s" % cfg.SYS_PY)
            if cfg.SYNC_ENGINE == "auto":
                eff = syncers.resolve_engine(cfg, "auto")
                c.noted("SYNC_ENGINE=auto resolved to '%s'" % eff)
        elif cfg.SYNC_ENGINE in ("blocksync", "librbd"):
            c.failed("SYS_PY=%s cannot import rados, rbd (required for SYNC_ENGINE=%s)" % (cfg.SYS_PY, cfg.SYNC_ENGINE))
        else:
            c.noted("python3-rbd not found in SYS_PY=%s (only needed for --engine librbd/blocksync)" % cfg.SYS_PY)

        # Local directories
        _check_dir_writable(c, "STATE_ROOT", cfg.STATE_ROOT)
        _check_dir_writable(c, "LOG_ROOT", cfg.LOG_ROOT)
        _check_dir_writable(c, "MIG_LOCK", cfg.MIG_LOCK, is_file_parent=True)

        src_rows, src_meta = f_src.result()
        dst_rows, dst_meta = f_dst.result()
        for level, msg in src_rows:
            c.add(level, msg)
        for level, msg in dst_rows:
            c.add(level, msg)

    if src_meta and dst_meta:
        if src_meta["fsid"] == dst_meta["fsid"] and cfg.SRC_RBD_POOL == cfg.DST_RBD_POOL:
            c.warned("source and destination share fsid=%s and default pool=%s; only distinct image names allowed"
                     % (src_meta["fsid"], cfg.SRC_RBD_POOL))
        elif src_meta["fsid"] == dst_meta["fsid"]:
            c.passed_ok("same Ceph cluster (fsid=%s) across pools (%s -> %s)"
                        % (src_meta["fsid"], cfg.SRC_RBD_POOL, cfg.DST_RBD_POOL))
        else:
            c.passed_ok("two independent Ceph clusters verified (src=%s, dst=%s)"
                        % (src_meta["fsid"], dst_meta["fsid"]))

    if write_check:
        if not dst_meta:
            c.failed("write-check skipped: destination cluster is not healthy")
        else:
            probe_name = "__rbdmig_probe_%d" % os.getpid()
            pool = cfg.DST_RBD_POOL
            try:
                dst.create_image(pool, probe_name, 4 * 1024 * 1024)
                dst.snap_create(pool, probe_name, "probe-s1")
                dst.snap_rm(pool, probe_name, "probe-s1", ignore_missing=False)
                dst.remove_image(pool, probe_name, ignore_missing=False)
                c.passed_ok("write-check passed on dst pool '%s' (create/snap/rm %s)" % (pool, probe_name))
            except CommandFailed as e:
                try:
                    dst.snap_rm(pool, probe_name, "probe-s1", ignore_missing=True)
                    dst.remove_image(pool, probe_name, ignore_missing=True)
                except Exception:
                    pass
                c.failed("write-check failed on dst pool '%s': %s" % (pool, e))

    return {
        "version": __version__,
        "passed": c.fail == 0,
        "counts": c.counts(),
        "checks": c.rows,
        "clusters": {"src": src_meta, "dst": dst_meta},
    }
