"""Atomic state directory per image pair: <STATE_ROOT>/<pair_key>/."""
import errno
import json
import os
import time

try:
    import fcntl
except ImportError:
    fcntl = None

from . import jsonout
from .util import Die, PAIR_KEY_RE


def _fsync_dir(path):
    if not hasattr(os, "O_DIRECTORY"):
        return
    try:
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


class StateDir:
    def __init__(self, key, root):
        if not key or not PAIR_KEY_RE.match(key) or "/" in key or key in (".", ".."):
            raise Die("invalid state key %r" % key)
        self.key = key
        self.root = root
        self.path = os.path.join(root, key)
        self.lock_fd = None
        self.win_lock_path = None
        self.retired = None

    def p(self, name):
        return os.path.join(self.path, name)

    def exists(self, name="state.json"):
        return os.path.exists(self.p(name))

    def create(self):
        os.makedirs(self.path, mode=0o700, exist_ok=True)
        try:
            os.chmod(self.path, 0o700)
        except OSError:
            pass

    def lock(self):
        if self.lock_fd is not None or self.win_lock_path is not None:
            return
        self.create()
        lpath = self.p("pair.lock")
        if fcntl is None:
            try:
                fd = os.open(lpath, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                try:
                    os.write(fd, ("%d\n" % os.getpid()).encode())
                finally:
                    os.close(fd)
                self.win_lock_path = lpath
                return
            except FileExistsError:
                try:
                    with open(lpath, encoding="utf-8") as f:
                        pid_txt = f.read().strip()
                    if pid_txt.isdigit():
                        try:
                            os.kill(int(pid_txt), 0)
                            raise Die("pair state %s is locked by pid %s" % (self.key, pid_txt))
                        except OSError:
                            os.unlink(lpath)
                            return self.lock()
                except OSError:
                    pass
                raise Die("pair state %s is currently locked by another process" % self.key)

        fd = os.open(lpath, os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0), 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as e:
            os.close(fd)
            if e.errno in (errno.EWOULDBLOCK, errno.EAGAIN, errno.EACCES):
                raise Die("pair state %s is currently locked by another process" % self.key)
            raise
        self.lock_fd = fd

    def unlock(self):
        if self.lock_fd is not None:
            try:
                os.close(self.lock_fd)
            except OSError:
                pass
            self.lock_fd = None
        if self.win_lock_path is not None:
            try:
                os.unlink(self.win_lock_path)
            except OSError:
                pass
            self.win_lock_path = None

    def read_state(self):
        path = self.p("state.json")
        if not os.path.exists(path):
            return None
        try:
            with open(path, encoding="utf-8") as f:
                return json.load(f)
        except (OSError, ValueError) as e:
            raise Die("cannot read state %s: %s" % (path, e))

    def write_state(self, data):
        self.create()
        jsonout.write_private_json(self.p("state.json"), data)

    def append_pass(self, record):
        self.create()
        path = self.p("passes.jsonl")
        new = not os.path.exists(path)
        line = json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n"
        with open(path, "a", encoding="utf-8") as f:
            f.write(line)
            f.flush()
            try:
                os.fsync(f.fileno())
            except OSError:
                pass
        if new:
            _fsync_dir(self.path)

    def read_passes(self):
        path = self.p("passes.jsonl")
        if not os.path.exists(path):
            return []
        rows = []
        with open(path, encoding="utf-8", errors="replace") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    rows.append(json.loads(line))
                except ValueError:
                    pass
        return rows

    def retire(self, suffix="aborted"):
        self.unlock()
        base = "%s.%s.%d" % (self.path, suffix, int(time.time()))
        target, n = base, 0
        while os.path.exists(target):
            n += 1
            target = "%s.%d" % (base, n)
        os.rename(self.path, target)
        _fsync_dir(self.root)
        self.retired = target
        return target


def list_states(root):
    """Return list of state.json dicts from active (non-retired) state directories."""
    if not os.path.isdir(root):
        return []
    out = []
    for name in sorted(os.listdir(root)):
        if ".aborted." in name or ".retired." in name:
            continue
        p = os.path.join(root, name, "state.json")
        if not os.path.isfile(p):
            continue
        try:
            with open(p, encoding="utf-8") as f:
                st = json.load(f)
            if isinstance(st, dict):
                st.setdefault("key", name)
                out.append(st)
        except (OSError, ValueError):
            continue
    return out
