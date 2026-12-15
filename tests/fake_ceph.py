"""Test fixture helper backed by rbdui.sim."""
import os
import shutil
import sys
import tempfile

from rbdui import sim


class FakeCephEnv:
    """Isolated 2-cluster Ceph RBD test harness with real binary images and CLI shims."""

    def __init__(self):
        self.root = tempfile.mkdtemp(prefix="rbdmig-test-")
        self.src_dir = os.path.join(self.root, "src")
        self.dst_dir = os.path.join(self.root, "dst")
        self.bin_dir = os.path.join(self.root, "bin")
        self.state_dir = os.path.join(self.root, "state")
        self.log_dir = os.path.join(self.root, "logs")
        self.data_dir = os.path.join(self.root, "ui-data")
        for d in (self.bin_dir, self.state_dir, self.log_dir, self.data_dir):
            os.makedirs(d, exist_ok=True)

        self.src_conf = sim.init_cluster(
            self.src_dir,
            fsid="aaaaaaaa-1111-4111-8111-111111111111",
            pools={"volumes": 100 * 1024 ** 3, "fast": 100 * 1024 ** 3},
        )
        self.dst_conf = sim.init_cluster(
            self.dst_dir,
            fsid="bbbbbbbb-2222-4222-8222-222222222222",
            pools={"volumes": 100 * 1024 ** 3, "fast": 100 * 1024 ** 3},
        )

        repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        self.rbd_bin = self._write_shim("rbd", repo_root)
        self.ceph_bin = self._write_shim("ceph", repo_root)
        self.conf_path = os.path.join(self.root, "rbd-migrate.conf")
        self.lock_path = os.path.join(self.root, "migrate.lock")
        self.write_conf()

    def _write_shim(self, name, repo_root):
        if sys.platform == "win32":
            p = os.path.join(self.bin_dir, name + ".cmd")
            with open(p, "w", encoding="utf-8") as f:
                f.write('@echo off\r\nset "PYTHONPATH=%s"\r\n"%s" -m rbdui.sim %s %%*\r\n'
                        % (repo_root, sys.executable, name))
            return p
        p = os.path.join(self.bin_dir, name)
        with open(p, "w", encoding="utf-8") as f:
            f.write('#!/usr/bin/env sh\nexport PYTHONPATH="%s"\nexec "%s" -m rbdui.sim %s "$@"\n'
                    % (repo_root, sys.executable, name))
        os.chmod(p, 0o755)
        return p

    def write_conf(self, extra=""):
        with open(self.conf_path, "w", encoding="utf-8") as f:
            f.write(
                "SRC_CEPH_CONF='%s'\n"
                "SRC_RBD_USER=mig-src\n"
                "SRC_RBD_POOL=volumes\n"
                "DST_CEPH_CONF='%s'\n"
                "DST_RBD_USER=mig-dst\n"
                "DST_RBD_POOL=volumes\n"
                "SYNC_ENGINE=diff\n"
                "MAX_PASSES=5\n"
                "DELTA_LIMIT_MB=64\n"
                "VERIFY_MODE=diff\n"
                "STATE_ROOT='%s'\n"
                "LOG_ROOT='%s'\n"
                "MIG_LOCK='%s'\n"
                "RBD_BIN='%s'\n"
                "CEPH_BIN='%s'\n"
                "%s"
                % (
                    self.src_conf,
                    self.dst_conf,
                    self.state_dir,
                    self.log_dir,
                    self.lock_path,
                    self.rbd_bin,
                    self.ceph_bin,
                    extra,
                )
            )

    def cleanup(self):
        shutil.rmtree(self.root, ignore_errors=True)
