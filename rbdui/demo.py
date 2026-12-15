"""Interactive '--demo' sandbox environment for rbd-ui."""
import os
import sys
import tempfile

from . import sim


def _write_shim(bin_dir, name, repo_root):
    if sys.platform == "win32":
        path = os.path.join(bin_dir, name + ".cmd")
        content = '@echo off\r\nset "PYTHONPATH=%s"\r\n"%s" -m rbdui.sim %s %%*\r\n' % (repo_root, sys.executable, name)
        with open(path, "w", encoding="utf-8") as f:
            f.write(content)
        return path
    path = os.path.join(bin_dir, name)
    content = "#!/usr/bin/env sh\nexport PYTHONPATH=\"%s\"\nexec \"%s\" -m rbdui.sim %s \"$@\"\n" % (
        repo_root, sys.executable, name
    )
    with open(path, "w", encoding="utf-8") as f:
        f.write(content)
    os.chmod(path, 0o755)
    return path


def setup_demo_env():
    """Create a temporary 2-cluster Ceph simulation environment and return dict with conf & paths."""
    root = tempfile.mkdtemp(prefix="rbd-to-rbd-demo-")
    src_dir = os.path.join(root, "src-cluster")
    dst_dir = os.path.join(root, "dst-cluster")
    bin_dir = os.path.join(root, "bin")
    state_dir = os.path.join(root, "state")
    log_dir = os.path.join(root, "logs")
    data_dir = os.path.join(root, "ui-data")
    os.makedirs(bin_dir, exist_ok=True)
    os.makedirs(state_dir, exist_ok=True)
    os.makedirs(log_dir, exist_ok=True)
    os.makedirs(data_dir, exist_ok=True)

    src_conf = sim.init_cluster(
        src_dir,
        fsid="11111111-1111-4111-8111-111111111111",
        pools={"volumes": 200 * 1024 ** 3, "vms": 200 * 1024 ** 3},
    )
    dst_conf = sim.init_cluster(
        dst_dir,
        fsid="22222222-2222-4222-8222-222222222222",
        pools={"volumes": 500 * 1024 ** 3, "vms": 500 * 1024 ** 3},
    )

    # Sample images present on both source and destination
    samples = [
        ("volumes", "vm-web-01", 8 * 1024 * 1024, b"WEB01-DATA-" * 40000,
         [{"address": "10.10.1.21:0/1001", "client": 1001, "cookie": 1}]),
        ("volumes", "vm-db-01", 16 * 1024 * 1024, b"DB01-BLOCK-" * 80000,
         [{"address": "10.10.1.22:0/1002", "client": 1002, "cookie": 1}]),
        ("volumes", "vm-api-02", 4 * 1024 * 1024, b"API02-DATA-" * 20000, []),
        ("vms", "vm-cache-01", 8 * 1024 * 1024, b"CACHE01-SYS-" * 30000,
         [{"address": "10.10.2.15:0/2001", "client": 2001, "cookie": 1}]),
    ]
    for pool, name, size, data, watchers in samples:
        sim.create_image(src_dir, pool, name, size, initial_data=data, watchers=watchers)
        sim.create_image(dst_dir, pool, name, size, initial_data=None, watchers=[])

    repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    rbd_bin = _write_shim(bin_dir, "rbd", repo_root)
    ceph_bin = _write_shim(bin_dir, "ceph", repo_root)

    conf_path = os.path.join(root, "rbd-migrate.conf")
    lock_path = os.path.join(root, "migrate.lock")
    with open(conf_path, "w", encoding="utf-8") as f:
        f.write(
            "SRC_CEPH_CONF='%s'\n"
            "SRC_RBD_USER=mig-src\n"
            "SRC_RBD_POOL=volumes\n"
            "SRC_RBD_POOLS=volumes,vms\n"
            "DST_CEPH_CONF='%s'\n"
            "DST_RBD_USER=mig-dst\n"
            "DST_RBD_POOL=volumes\n"
            "DST_RBD_POOLS=volumes,vms\n"
            "SYNC_ENGINE=diff\n"
            "MAX_PASSES=5\n"
            "DELTA_LIMIT_MB=64\n"
            "VERIFY_MODE=diff\n"
            "STATE_ROOT='%s'\n"
            "LOG_ROOT='%s'\n"
            "MIG_LOCK='%s'\n"
            "RBD_BIN='%s'\n"
            "CEPH_BIN='%s'\n"
            % (src_conf, dst_conf, state_dir, log_dir, lock_path, rbd_bin, ceph_bin)
        )

    return {
        "root": root,
        "src_dir": src_dir,
        "dst_dir": dst_dir,
        "conf_path": conf_path,
        "data_dir": data_dir,
    }
