"""Shared validation, secret scrubbing, and audit logging for rbdui."""
import json
import os
import re
import time

NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
SPEC_RE = re.compile(r"^(?:[A-Za-z0-9][A-Za-z0-9._-]{0,127}/)?[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
PAIR_KEY_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,200}\Z")
JOB_ID_RE = re.compile(r"^[0-9a-f]{16}\Z")
MAX_BODY = 64 * 1024
MAX_PAIRS = 50

SCRUBBED = "[scrubbed]"
SCRUB = (
    (re.compile(r"AQ[A-Za-z0-9+/=]{20,}"), SCRUBBED),
    (re.compile(r"""(?i)(["']?[\w.-]*(?:password|secret|token)["']?\s*[:=]\s*)(["'])(?:(?!\2).)*\2"""),
     r"\1\2" + SCRUBBED + r"\2"),
)


class Reject(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status
        self.message = message


def scrub(text):
    if not isinstance(text, str):
        return text
    for rx, repl in SCRUB:
        text = rx.sub(repl, text)
    return text


def scrub_obj(obj):
    if isinstance(obj, str):
        return scrub(obj)
    if isinstance(obj, list):
        return [scrub_obj(x) for x in obj]
    if isinstance(obj, dict):
        return {k: scrub_obj(v) for k, v in obj.items()}
    return obj


def dumps(obj):
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def utc(epoch=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() if epoch is None else epoch))


def check_spec(v, label="image spec"):
    if not isinstance(v, str) or not SPEC_RE.match(v):
        raise Reject(400, "%s: invalid pool/image format" % label)
    return v


def check_pair_key(v):
    if not isinstance(v, str) or not PAIR_KEY_RE.match(v) or "/" in v or v in (".", ".."):
        raise Reject(400, "invalid pair key")
    return v


def check_pool(v):
    if v in (None, ""):
        return None
    if not isinstance(v, str) or not NAME_RE.match(v):
        raise Reject(400, "invalid pool name")
    return v


def validate_pairs(pairs):
    if not isinstance(pairs, list) or not pairs or len(pairs) > MAX_PAIRS:
        raise Reject(400, "pairs: expected 1-%d {src, dst} entries" % MAX_PAIRS)
    out = []
    seen = set()
    for p in pairs:
        if not isinstance(p, dict):
            raise Reject(400, "each pair must be {src, dst}")
        src = check_spec(p.get("src"), "src")
        dst = check_spec(p.get("dst"), "dst")
        key = (src, dst)
        if key in seen:
            raise Reject(400, "duplicate pair %s -> %s" % (src, dst))
        seen.add(key)
        out.append({"src": src, "dst": dst})
    return out


def validate_options(opts):
    if opts is None:
        return {}
    if not isinstance(opts, dict):
        raise Reject(400, "options must be an object")
    clean = {}
    if "engine" in opts and opts["engine"] not in (None, ""):
        if opts["engine"] not in ("diff", "librbd", "blocksync", "auto"):
            raise Reject(400, "engine must be diff, librbd, blocksync, or auto")
        clean["engine"] = opts["engine"]
    if "whole_object" in opts and opts["whole_object"] not in (None, ""):
        if opts["whole_object"] not in ("never", "auto", "always"):
            raise Reject(400, "whole_object must be never, auto, or always")
        clean["whole_object"] = opts["whole_object"]
    if "verify" in opts and opts["verify"] not in (None, ""):
        if opts["verify"] not in ("diff", "full", "none"):
            raise Reject(400, "verify must be diff, full, or none")
        clean["verify"] = opts["verify"]
    for key, lo, hi in (
        ("concurrency", 1, 128),
        ("max_passes", 1, 50),
        ("delta_limit_mb", 0, 65536),
        ("bwlimit_mbps", 0, 100000),
    ):
        if key in opts and opts[key] not in (None, ""):
            val = opts[key]
            if isinstance(val, bool) or not isinstance(val, int) or not lo <= val <= hi:
                raise Reject(400, "%s must be an integer %d-%d" % (key, lo, hi))
            clean[key] = val
    if "target_downtime_s" in opts and opts["target_downtime_s"] not in (None, ""):
        val = opts["target_downtime_s"]
        if isinstance(val, bool) or not isinstance(val, (int, float)) or not 0 <= float(val) <= 3600:
            raise Reject(400, "target_downtime_s must be a number 0-3600")
        clean["target_downtime_s"] = float(val)
    for key in ("allow_resize", "keep_final_snap", "force_online", "cold"):
        if key in opts and opts[key] is not None:
            if not isinstance(opts[key], bool):
                raise Reject(400, "%s must be boolean" % key)
            if opts[key]:
                clean[key] = True
    return clean


class Audit:
    def __init__(self, path):
        self.path = path
        d = os.path.dirname(os.path.abspath(path))
        if d:
            os.makedirs(d, mode=0o750, exist_ok=True)

    def __call__(self, action, user=None, session=None, job=None, rc=None, **detail):
        rec = {"ts": utc(), "action": action, "user": user, "session": session, "job": job, "rc": rc}
        if detail:
            rec["detail"] = scrub_obj(detail)
        line = (dumps(rec) + "\n").encode("utf-8")
        try:
            fd = os.open(self.path, os.O_WRONLY | os.O_APPEND | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0), 0o620)
            try:
                os.write(fd, line)
            finally:
                os.close(fd)
            return True
        except OSError:
            return False
