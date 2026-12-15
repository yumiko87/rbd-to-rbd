"""Shared exceptions, logging, validation, and formatting helpers."""
import hashlib
import re
import sys
import time

NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
PAIR_KEY_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,200}\Z")


class Die(Exception):
    """Fatal operational error printed to stderr without a traceback."""


class Exit(Exception):
    """Exit cleanly with a specific return code."""

    def __init__(self, code=1):
        super().__init__(str(code))
        self.code = code


class CommandFailed(Die):
    """External command failed."""


def log(msg):
    ts = time.strftime("%H:%M:%S")
    sys.stderr.write("[%s] %s\n" % (ts, msg))
    sys.stderr.flush()


def out(msg):
    sys.stdout.write(str(msg) + "\n")
    sys.stdout.flush()


def utc(epoch=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() if epoch is None else epoch))


def validate_name(value, label="name"):
    if not isinstance(value, str) or not NAME_RE.match(value):
        raise Die("invalid %s %r: must match ^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$" % (label, value))
    if ".." in value and value in (".", ".."):
        raise Die("invalid %s %r" % (label, value))
    return value


def parse_image_spec(spec, default_pool):
    """Parse 'pool/image' or 'image' (using default_pool) and validate both parts."""
    if not isinstance(spec, str) or not spec.strip():
        raise Die("image spec must not be empty")
    spec = spec.strip()
    if "@" in spec:
        raise Die("image spec %r must not include a snapshot (@...)" % spec)
    if "/" in spec:
        parts = spec.split("/")
        if len(parts) != 2 or not parts[0] or not parts[1]:
            raise Die("invalid image spec %r: expected <pool>/<image> or <image>" % spec)
        pool, image = parts
    else:
        pool, image = default_pool, spec
    return validate_name(pool, "pool"), validate_name(image, "image")


def pair_tag(src_pool, src_image, dst_pool, dst_image):
    """Short deterministic 6-char hex tag uniquely scoping temporary snapshots for this pair."""
    raw = ("%s/%s->%s/%s" % (src_pool, src_image, dst_pool, dst_image)).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:6]


def _safe_seg(text, limit=48):
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", text).strip("._-") or "img"
    return cleaned[:limit]


def pair_key(src_pool, src_image, dst_pool, dst_image):
    """Deterministic filesystem-safe state key for a migration pair."""
    tag = pair_tag(src_pool, src_image, dst_pool, dst_image)
    return "%s.%s--%s.%s--%s" % (
        _safe_seg(src_pool, 32),
        _safe_seg(src_image, 48),
        _safe_seg(dst_pool, 32),
        _safe_seg(dst_image, 48),
        tag,
    )


def format_bytes(n):
    if n is None:
        return "-"
    n = int(n)
    if n < 1024:
        return "%d B" % n
    for unit in ("KiB", "MiB", "GiB", "TiB", "PiB"):
        n_f = n / 1024.0
        if n_f < 1024.0 or unit == "PiB":
            return "%.2f %s" % (n_f, unit)
        n = n_f
    return "%s B" % n


def ifs_split(text, sep=","):
    return [x.strip() for x in (text or "").split(sep) if x.strip()]
