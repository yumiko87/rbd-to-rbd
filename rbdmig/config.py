"""Configuration layer: $RBDMIG_CONF (KEY=VALUE) + environment + built-in defaults."""
import os
import re
import shlex
from dataclasses import dataclass, field

from .util import Die, ifs_split, validate_name

DEFAULT_CONF = "/etc/rbd-mig/rbd-migrate.conf"

CONF_VARS = (
    "SRC_CEPH_CONF",
    "SRC_RBD_USER",
    "SRC_KEYRING",
    "SRC_RBD_POOL",
    "SRC_RBD_POOLS",
    "DST_CEPH_CONF",
    "DST_RBD_USER",
    "DST_KEYRING",
    "DST_RBD_POOL",
    "DST_RBD_POOLS",
    "SYNC_ENGINE",
    "CONCURRENCY",
    "PIPE_BUF_KB",
    "DIFF_WHOLE_OBJECT",
    "MAX_PASSES",
    "DELTA_LIMIT_MB",
    "TARGET_DOWNTIME_S",
    "WARM_CUTOVER",
    "WARM_CUTOVER_AGE_S",
    "SKIP_FINAL_DIFF_STATS",
    "BW_LIMIT_MBPS",
    "VERIFY_MODE",
    "SNAP_PREFIX",
    "KEEP_FINAL_SNAP",
    "PRE_CUTOVER_CMD",
    "POST_CUTOVER_CMD",
    "QUIESCE_CMD",
    "UNQUIESCE_CMD",
    "STATE_ROOT",
    "LOG_ROOT",
    "MIG_LOCK",
    "MIG_CMD_TIMEOUT",
    "SYS_PY",
    "RBD_BIN",
    "CEPH_BIN",
)

DEFAULTS = {
    "SRC_CEPH_CONF": "/etc/ceph/src.conf",
    "SRC_RBD_USER": "mig-src",
    "SRC_KEYRING": "",
    "SRC_RBD_POOL": "volumes",
    "SRC_RBD_POOLS": "",
    "DST_CEPH_CONF": "/etc/ceph/dst.conf",
    "DST_RBD_USER": "mig-dst",
    "DST_KEYRING": "",
    "DST_RBD_POOL": "volumes",
    "DST_RBD_POOLS": "",
    "SYNC_ENGINE": "diff",
    "CONCURRENCY": "16",
    "PIPE_BUF_KB": "4096",
    "DIFF_WHOLE_OBJECT": "never",
    "MAX_PASSES": "5",
    "DELTA_LIMIT_MB": "64",
    "TARGET_DOWNTIME_S": "0",
    "WARM_CUTOVER": "1",
    "WARM_CUTOVER_AGE_S": "30",
    "SKIP_FINAL_DIFF_STATS": "1",
    "BW_LIMIT_MBPS": "0",
    "VERIFY_MODE": "diff",
    "SNAP_PREFIX": "mig-sync",
    "KEEP_FINAL_SNAP": "0",
    "PRE_CUTOVER_CMD": "",
    "POST_CUTOVER_CMD": "",
    "QUIESCE_CMD": "",
    "UNQUIESCE_CMD": "",
    "STATE_ROOT": "/var/lib/rbd-mig",
    "LOG_ROOT": "/var/log/rbd-mig",
    "MIG_LOCK": "/run/rbd-mig/migrate.lock",
    "MIG_CMD_TIMEOUT": "600",
    "SYS_PY": "/usr/bin/python3",
    "RBD_BIN": "rbd",
    "CEPH_BIN": "ceph",
}

_ASSIGN = re.compile(r"^([A-Za-z_][A-Za-z0-9_]*)=(.*)$", re.S)


@dataclass
class Config:
    conf_path: str = DEFAULT_CONF
    values: dict = field(default_factory=dict)
    conf_loaded: bool = False

    def __getattr__(self, name):
        try:
            return self.__dict__["values"][name]
        except KeyError:
            raise AttributeError(name)

    def src_pools(self):
        pools = ifs_split(self.SRC_RBD_POOLS, ",")
        return pools if pools else [self.SRC_RBD_POOL]

    def dst_pools(self):
        pools = ifs_split(self.DST_RBD_POOLS, ",")
        return pools if pools else [self.DST_RBD_POOL]


def _single_quoted_only(line):
    inside = False
    for ch in line:
        if ch == "'":
            inside = not inside
        elif ch == "$" and not inside:
            return False
        elif ch == "#" and not inside:
            break
    return True


def parse_conf_file(path):
    """Parse KEY=VALUE config file without running a shell."""
    result = {}
    with open(path, encoding="utf-8", errors="replace") as f:
        for no, raw in enumerate(f, 1):
            line = raw.strip()
            if not line or line.startswith("#"):
                continue
            if line.startswith("export ") or line.startswith("export\t"):
                line = line[6:].lstrip()
            try:
                tokens = shlex.split(line, comments=True, posix=True)
            except ValueError as e:
                raise Die("%s line %d: cannot parse %r (%s)" % (path, no, raw.rstrip("\n"), e))
            if not tokens:
                continue
            if "$" in line.split("#", 1)[0] and not _single_quoted_only(line):
                raise Die("%s line %d: $-expansion is not supported, write the literal value: %s"
                          % (path, no, raw.rstrip("\n")))
            for tok in tokens:
                m = _ASSIGN.match(tok)
                if not m:
                    raise Die("%s line %d: expected KEY=VALUE, got: %s" % (path, no, raw.rstrip("\n")))
                result[m.group(1)] = m.group(2)
    return result


def load(environ=None, conf_override=None):
    env = os.environ if environ is None else environ
    conf_path = conf_override or env.get("RBDMIG_CONF") or DEFAULT_CONF
    conf = {}
    conf_loaded = False
    if os.path.isfile(conf_path) and os.access(conf_path, os.R_OK):
        conf = parse_conf_file(conf_path)
        conf_loaded = True
    cfg = Config(conf_path=conf_path, conf_loaded=conf_loaded)
    for var in CONF_VARS:
        if var in env:
            value = env[var]
        elif var in conf:
            value = conf[var]
        else:
            value = None
        if not value and var in DEFAULTS:
            value = DEFAULTS[var]
        cfg.values[var] = value if value is not None else ""

    if cfg.SYNC_ENGINE not in ("diff", "librbd", "blocksync", "auto"):
        raise Die("SYNC_ENGINE must be 'diff', 'librbd', 'blocksync', or 'auto', not %r" % cfg.SYNC_ENGINE)
    if cfg.DIFF_WHOLE_OBJECT not in ("never", "auto", "always"):
        raise Die("DIFF_WHOLE_OBJECT must be 'never', 'auto', or 'always', not %r" % cfg.DIFF_WHOLE_OBJECT)
    if cfg.VERIFY_MODE not in ("diff", "full", "none"):
        raise Die("VERIFY_MODE must be 'diff', 'full', or 'none', not %r" % cfg.VERIFY_MODE)
    for var, least, most in (
        ("CONCURRENCY", 1, 128),
        ("PIPE_BUF_KB", 0, 65536),
        ("MAX_PASSES", 1, None),
        ("DELTA_LIMIT_MB", 0, None),
        ("WARM_CUTOVER_AGE_S", 0, None),
        ("BW_LIMIT_MBPS", 0, None),
        ("MIG_CMD_TIMEOUT", 0, None),
    ):
        val = cfg.values[var]
        if not str(val).isdigit() or int(val) < least or (most is not None and int(val) > most):
            bound = "%d..%d" % (least, most) if most is not None else ">= %d" % least
            raise Die("%s takes a whole number %s, not %r" % (var, bound, val))
    try:
        td = float(cfg.TARGET_DOWNTIME_S)
        if td < 0:
            raise ValueError("negative")
    except ValueError:
        raise Die("TARGET_DOWNTIME_S takes a number >= 0, not %r" % cfg.TARGET_DOWNTIME_S)
    for var in ("WARM_CUTOVER", "SKIP_FINAL_DIFF_STATS", "KEEP_FINAL_SNAP"):
        if cfg.values[var] not in ("0", "1"):
            raise Die("%s must be '0' or '1', not %r" % (var, cfg.values[var]))
    validate_name(cfg.SNAP_PREFIX, "SNAP_PREFIX")
    validate_name(cfg.SRC_RBD_POOL, "SRC_RBD_POOL")
    validate_name(cfg.DST_RBD_POOL, "DST_RBD_POOL")

    from . import proc
    proc.CMD_TIMEOUT = int(cfg.MIG_CMD_TIMEOUT)
    return cfg
