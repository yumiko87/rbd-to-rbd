"""scrypt user account store for rbd-ui (adapted from migui/auth.py)."""
import hashlib
import hmac
import json
import os
import re
import secrets
import time

DEFAULT_USERS = "/var/lib/rbd-ui/users"
VERSION = 1
KDF = {"n": 1 << 15, "r": 8, "p": 1}
DKLEN = 32
SALT_LEN = 16
MAXMEM = 64 * 1024 * 1024
PW_MIN, PW_MAX = 12, 128
MAX_FILE = 64 * 1024
MAX_USERS = 50
USER_RE = re.compile(r"^[a-z][a-z0-9._-]{0,31}\Z")
RECORD_KEYS = {"kdf", "n", "r", "p", "salt", "hash", "created", "changed"}

_DUMMY_SALT = secrets.token_bytes(SALT_LEN)
_DUMMY_HASH = secrets.token_bytes(DKLEN)


def utc():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


class UsersFileError(Exception):
    def __init__(self, message, missing=False):
        super().__init__(message)
        self.message = message
        self.missing = missing


class ScryptError(Exception):
    message = "scrypt unavailable or memory limit exceeded"


class PolicyError(Exception):
    pass


def scrypt(password, salt, n, r, p):
    try:
        return hashlib.scrypt(password.encode("utf-8"), salt=salt, n=n, r=r, p=p, maxmem=MAXMEM, dklen=DKLEN)
    except (AttributeError, ValueError, MemoryError):
        raise ScryptError()


def check_name(name):
    if not isinstance(name, str) or not USER_RE.match(name):
        raise PolicyError("username: lower-case letter followed by a-z 0-9 . _ - (max 32 chars)")
    return name


def check_password(name, password):
    if not isinstance(password, str) or not PW_MIN <= len(password) <= PW_MAX:
        raise PolicyError("password: %d to %d characters" % (PW_MIN, PW_MAX))
    if not all(ch.isprintable() for ch in password):
        raise PolicyError("password: printable characters only")
    if password.casefold() == name.casefold():
        raise PolicyError("password: must not equal username")
    return password


def new_record(password, created=None):
    salt = secrets.token_bytes(SALT_LEN)
    dk = scrypt(password, salt, KDF["n"], KDF["r"], KDF["p"])
    now = utc()
    return {
        "kdf": "scrypt",
        "n": KDF["n"],
        "r": KDF["r"],
        "p": KDF["p"],
        "salt": salt.hex(),
        "hash": dk.hex(),
        "created": created or now,
        "changed": now,
    }


def verify_password(users, name, password):
    rec = users.get(name) if isinstance(users, dict) else None
    if not isinstance(password, str):
        password = ""
    if rec is None:
        dk = scrypt(password, _DUMMY_SALT, KDF["n"], KDF["r"], KDF["p"])
        hmac.compare_digest(dk, _DUMMY_HASH)
        return False
    dk = scrypt(password, bytes.fromhex(rec["salt"]), rec["n"], rec["r"], rec["p"])
    return hmac.compare_digest(dk, bytes.fromhex(rec["hash"]))


def _hex(v, nbytes):
    if not isinstance(v, str) or len(v) != 2 * nbytes:
        return False
    try:
        bytes.fromhex(v)
    except ValueError:
        return False
    return True


def check_record(rec):
    if not isinstance(rec, dict) or set(rec) != RECORD_KEYS or rec["kdf"] != "scrypt":
        return False
    n, r, p = rec["n"], rec["r"], rec["p"]
    if not all(isinstance(x, int) and not isinstance(x, bool) for x in (n, r, p)):
        return False
    if n < (1 << 14) or (n & (n - 1)) or not 1 <= r <= 32 or not 1 <= p <= 4:
        return False
    if 128 * n * r > MAXMEM // 2:
        return False
    return (_hex(rec["salt"], SALT_LEN) and _hex(rec["hash"], DKLEN)
            and isinstance(rec["created"], str) and isinstance(rec["changed"], str))


def parse_users(raw):
    if len(raw) > MAX_FILE:
        raise UsersFileError("users file larger than %d KB" % (MAX_FILE // 1024))
    try:
        obj = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        raise UsersFileError("users file is not valid JSON")
    if not isinstance(obj, dict) or obj.get("version") != VERSION or not isinstance(obj.get("users"), dict):
        raise UsersFileError("users file is not a version %d users file" % VERSION)
    users = obj["users"]
    if len(users) > MAX_USERS:
        raise UsersFileError("users file exceeds %d users" % MAX_USERS)
    for name, rec in users.items():
        if not USER_RE.match(name) or not check_record(rec):
            raise UsersFileError("users file has an invalid entry")
    return users


def load_users(path):
    try:
        fd = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
    except FileNotFoundError:
        raise UsersFileError("no users file: run rbd-ui-passwd add", missing=True)
    except OSError as e:
        raise UsersFileError("cannot read users file: %s" % (e.strerror or e))
    try:
        with os.fdopen(fd, "rb") as f:
            raw = f.read(MAX_FILE + 1)
    except OSError as e:
        raise UsersFileError("cannot read users file: %s" % (e.strerror or e))
    return parse_users(raw)


def save_users(path, users):
    d = os.path.dirname(os.path.abspath(path))
    os.makedirs(d, mode=0o750, exist_ok=True)
    payload = json.dumps({"version": VERSION, "users": users}, indent=2, sort_keys=True) + "\n"
    tmp = "%s.tmp.%d" % (path, os.getpid())
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, "O_NOFOLLOW", 0), 0o640)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(payload)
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
