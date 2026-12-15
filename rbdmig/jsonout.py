"""Machine-readable JSON output with secret scrubbing."""
import json
import os
import re
import sys
from contextlib import contextmanager, redirect_stdout

from .util import Die

SECRET_KEY = re.compile(r"(?i)(PASSWORD|SECRET|TOKEN|KEYRING|KEY$|^AQ)")
AQ_RE = re.compile(r"AQ[A-Za-z0-9+/=]{20,}")
CONTROL = re.compile(r"[\x00-\x1f\x7f]")


def dumps(obj):
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def find_leak(obj, path="$"):
    if isinstance(obj, dict):
        for k, v in obj.items():
            if not isinstance(k, str):
                return "non-string key at %s" % path
            if SECRET_KEY.search(k) and v not in (None, "", [], {}):
                # Keyring file paths in config summary are harmless if masked, but reject raw keys
                if isinstance(v, str) and AQ_RE.search(v):
                    return "key %r at %s looks like a Ceph secret" % (k, path)
            why = find_leak(v, "%s.%s" % (path, k))
            if why:
                return why
    elif isinstance(obj, (list, tuple)):
        for i, v in enumerate(obj):
            why = find_leak(v, "%s[%d]" % (path, i))
            if why:
                return why
    elif isinstance(obj, str) and AQ_RE.search(obj):
        return "value at %s contains a Ceph secret key" % path
    return None


def emit_json(obj, stream=None, prefix="", on_leak="die"):
    why = find_leak(obj)
    if why:
        if on_leak == "die":
            raise Die("refusing to print JSON: " + why)
        sys.stderr.write("WARN JSON line dropped: %s\n" % why)
        sys.stderr.flush()
        return False
    s = stream or sys.stdout
    s.write(prefix + dumps(obj) + "\n")
    s.flush()
    return True


@contextmanager
def stdout_to_stderr():
    """With --json, redirect human text to stderr and keep real stdout for JSON."""
    real = sys.stdout
    with redirect_stdout(sys.stderr):
        yield real


def write_private_json(path, obj):
    why = find_leak(obj)
    if why:
        raise Die("refusing to write %s: %s" % (path, why))
    tmp = path + ".tmp.%d" % os.getpid()
    flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(tmp, flags, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(json.dumps(obj, ensure_ascii=False, sort_keys=True, indent=2) + "\n")
            f.flush()
            try:
                os.fsync(f.fileno())
            except OSError:
                pass
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise
    os.replace(tmp, path)
