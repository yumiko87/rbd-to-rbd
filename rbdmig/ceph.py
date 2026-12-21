"""Ceph RBD / Ceph CLI wrapper for source and destination clusters."""
import json

from . import proc
from .util import CommandFailed, Die


class CephCluster:
    """Thin, safe wrapper around `rbd` and `ceph` CLI commands for one cluster."""

    def __init__(self, side, conf, user, keyring, default_pool, pools=None, rbd_bin="rbd", ceph_bin="ceph"):
        self.side = side
        self.conf = conf
        self.user = user
        self.keyring = keyring or ""
        self.default_pool = default_pool
        self.pools = list(pools) if pools else [default_pool]
        self.rbd_bin = rbd_bin or "rbd"
        self.ceph_bin = ceph_bin or "ceph"

    @classmethod
    def from_config(cls, cfg, side):
        if side == "src":
            return cls(
                "src",
                cfg.SRC_CEPH_CONF,
                cfg.SRC_RBD_USER,
                cfg.SRC_KEYRING,
                cfg.SRC_RBD_POOL,
                cfg.src_pools(),
                cfg.RBD_BIN,
                cfg.CEPH_BIN,
            )
        if side == "dst":
            return cls(
                "dst",
                cfg.DST_CEPH_CONF,
                cfg.DST_RBD_USER,
                cfg.DST_KEYRING,
                cfg.DST_RBD_POOL,
                cfg.dst_pools(),
                cfg.RBD_BIN,
                cfg.CEPH_BIN,
            )
        raise Die("unknown cluster side %r" % side)

    def _base(self, binary):
        args = [binary, "--conf", self.conf, "--id", self.user]
        if self.keyring:
            args += ["--keyring", self.keyring]
        return args

    def rbd_cmd(self, *args):
        return self._base(self.rbd_bin) + list(args)

    def ceph_cmd(self, *args):
        return self._base(self.ceph_bin) + list(args)

    def run_rbd(self, *args, check=True, timeout=None):
        res = proc.run(self.rbd_cmd(*args), capture=True, stderr=proc.CAPTURE, timeout=timeout)
        if check and res.rc != 0:
            detail = (res.stderr or res.stdout or "").strip()
            raise CommandFailed("%s rbd %s failed (exit %d)%s"
                                % (self.side, " ".join(args[:3]), res.rc, (": " + detail) if detail else ""))
        return res

    def run_ceph(self, *args, check=True, timeout=None):
        res = proc.run(self.ceph_cmd(*args), capture=True, stderr=proc.CAPTURE, timeout=timeout)
        if check and res.rc != 0:
            detail = (res.stderr or res.stdout or "").strip()
            raise CommandFailed("%s ceph %s failed (exit %d)%s"
                                % (self.side, " ".join(args[:2]), res.rc, (": " + detail) if detail else ""))
        return res

    def fsid(self):
        res = self.run_ceph("fsid", check=True)
        return res.stdout.strip()

    def health(self):
        res = self.run_ceph("health", "--format", "json", check=False)
        if res.rc != 0:
            return None
        try:
            return json.loads(res.stdout)
        except ValueError:
            return {"status": res.stdout.strip()}

    def df(self):
        res = self.run_ceph("df", "--format", "json", check=True)
        try:
            return json.loads(res.stdout)
        except ValueError as e:
            raise CommandFailed("%s ceph df returned invalid JSON: %s" % (self.side, e))

    def pool_df(self, pool):
        data = self.df()
        for entry in data.get("pools") or []:
            if entry.get("name") == pool:
                st = entry.get("stats") or {}
                return {
                    "pool": pool,
                    "used_bytes": int(st.get("bytes_used") or st.get("stored") or 0),
                    "max_avail_bytes": int(st.get("max_avail") or 0),
                    "percent_used": float(st.get("percent_used") or 0.0),
                }
        return None

    def list_images(self, pool):
        res = self.run_rbd("-p", pool, "ls", "-l", "--format", "json", check=True)
        txt = (res.stdout or "").strip()
        if not txt:
            return []
        try:
            rows = json.loads(txt)
        except ValueError as e:
            raise CommandFailed("%s rbd ls returned invalid JSON: %s" % (self.side, e))
        return rows if isinstance(rows, list) else []

    def image_info(self, pool, image):
        res = self.run_rbd("info", "%s/%s" % (pool, image), "--format", "json", check=False)
        if res.rc != 0:
            err = (res.stderr or "").lower()
            if "no such file" in err or "not found" in err or "does not exist" in err:
                return None
            raise CommandFailed("%s rbd info %s/%s failed: %s" % (self.side, pool, image, res.stderr.strip()))
        try:
            return json.loads(res.stdout)
        except ValueError as e:
            raise CommandFailed("%s rbd info returned invalid JSON: %s" % (self.side, e))

    def image_status(self, pool, image):
        res = self.run_rbd("status", "%s/%s" % (pool, image), "--format", "json", check=False)
        if res.rc != 0:
            return {"watchers": []}
        try:
            data = json.loads(res.stdout)
            if isinstance(data, dict):
                data.setdefault("watchers", [])
                return data
        except ValueError:
            pass
        return {"watchers": []}

    def image_du(self, pool, image):
        res = self.run_rbd("du", "%s/%s" % (pool, image), "--format", "json", check=False)
        if res.rc != 0:
            return None
        try:
            data = json.loads(res.stdout)
        except ValueError:
            return None
        images = data.get("images") if isinstance(data, dict) else None
        if not isinstance(images, list) or not images:
            return None
        # Sum across snapshots + head if multiple rows share the image name, or pick matching row
        used = 0
        prov = 0
        for row in images:
            if row.get("name") == image:
                prov = max(prov, int(row.get("provisioned_size") or 0))
                used += int(row.get("used_size") or 0)
        return {"provisioned_size": prov, "used_size": used}

    def snap_ls(self, pool, image):
        res = self.run_rbd("snap", "ls", "%s/%s" % (pool, image), "--format", "json", check=True)
        txt = (res.stdout or "").strip()
        if not txt:
            return []
        try:
            rows = json.loads(txt)
        except ValueError as e:
            raise CommandFailed("%s rbd snap ls returned invalid JSON: %s" % (self.side, e))
        return rows if isinstance(rows, list) else []

    def snap_create(self, pool, image, snap):
        self.run_rbd("snap", "create", "%s/%s@%s" % (pool, image, snap), check=True)

    def snap_rm(self, pool, image, snap, ignore_missing=True):
        res = self.run_rbd("snap", "rm", "%s/%s@%s" % (pool, image, snap), check=False)
        if res.rc != 0:
            err = (res.stderr or "").lower()
            if ignore_missing and ("no such file" in err or "not found" in err or "does not exist" in err):
                return False
            raise CommandFailed("%s rbd snap rm %s/%s@%s failed: %s" % (self.side, pool, image, snap, res.stderr.strip()))
        return True

    def diff_stats(self, pool, image, snap, from_snap=None, whole_object=False):
        args = ["diff"]
        if from_snap:
            args += ["--from-snap", from_snap]
        if whole_object:
            args.append("--whole-object")
        args += ["%s/%s@%s" % (pool, image, snap), "--format", "json"]
        res = self.run_rbd(*args, check=True)
        txt = (res.stdout or "").strip()
        rows = json.loads(txt) if txt else []
        data_bytes = 0
        zero_bytes = 0
        for ext in rows:
            length = int(ext.get("length") or 0)
            exists = str(ext.get("exists", "true")).lower()
            if exists in ("true", "1"):
                data_bytes += length
            else:
                zero_bytes += length
        return {
            "extents": len(rows),
            "changed_bytes": data_bytes + zero_bytes,
            "data_bytes": data_bytes,
            "zero_bytes": zero_bytes,
        }

    def resize(self, pool, image, size_bytes):
        self.run_rbd("resize", "--size", "%dB" % int(size_bytes), "%s/%s" % (pool, image), check=True)

    def create_image(self, pool, image, size_bytes):
        self.run_rbd("create", "%s/%s" % (pool, image), "--size", "%dB" % int(size_bytes), check=True)

    def remove_image(self, pool, image, ignore_missing=True):
        res = self.run_rbd("rm", "%s/%s" % (pool, image), check=False)
        if res.rc != 0:
            err = (res.stderr or "").lower()
            if ignore_missing and ("no such file" in err or "not found" in err):
                return False
            raise CommandFailed("%s rbd rm %s/%s failed: %s" % (self.side, pool, image, res.stderr.strip()))
        return True

    def export_diff_cmd(self, pool, image, snap, from_snap=None, whole_object=False):
        args = ["export-diff", "--no-progress"]
        if from_snap:
            args += ["--from-snap", from_snap]
        if whole_object:
            args.append("--whole-object")
        args += ["%s/%s@%s" % (pool, image, snap), "-"]
        return self.rbd_cmd(*args)

    def import_diff_cmd(self, pool, image):
        return self.rbd_cmd("import-diff", "--no-progress", "-", "%s/%s" % (pool, image))
