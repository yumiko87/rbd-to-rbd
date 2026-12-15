"""Host transfer lock: one active data transfer command at a time (cross-platform)."""
import errno
import os

try:
    import fcntl
except ImportError:
    fcntl = None

from .util import Die

ENV_FD = "RBDMIG_LOCK_FD"
_held = {"fd": None, "path": None, "depth": 0, "own": False, "win_path": None}


def _same_file(fd, path):
    try:
        a, b = os.fstat(fd), os.stat(path)
    except OSError:
        return False
    return (a.st_dev, a.st_ino) == (b.st_dev, b.st_ino)


def _holder(path):
    try:
        with open(path, encoding="utf-8", errors="replace") as f:
            return f.read(64).strip()
    except OSError:
        return ""


def _pid_alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def host(cfg):
    """Acquire (or re-enter) the exclusive host transfer lock."""
    path = cfg.MIG_LOCK
    if _held["fd"] is not None or _held["win_path"] is not None:
        if _held["path"] != path:
            raise Die("MIG_LOCK changed inside one run (%s -> %s)" % (_held["path"], path))
        _held["depth"] += 1
        return _held["fd"]

    d = os.path.dirname(path)
    if d and not os.path.isdir(d):
        os.makedirs(d, mode=0o700, exist_ok=True)

    if fcntl is None:
        # Windows fallback: atomic O_CREAT|O_EXCL PID lock file
        for _ in range(2):
            try:
                fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                try:
                    os.write(fd, ("pid %d\n" % os.getpid()).encode())
                finally:
                    os.close(fd)
                _held.update(fd=None, path=path, depth=1, own=True, win_path=path)
                return None
            except FileExistsError:
                who = _holder(path)
                if who.startswith("pid ") and who[4:].isdigit():
                    if not _pid_alive(int(who[4:])):
                        try:
                            os.unlink(path)
                            continue
                        except OSError:
                            pass
                raise Die("another rbd-migrate transfer runs on this host (lock %s%s)"
                          % (path, (", held by " + who) if who else ""))
        raise Die("could not acquire host lock %s" % path)

    inherited = os.environ.get(ENV_FD, "")
    if inherited:
        if not inherited.isdigit() or not _same_file(int(inherited), path):
            raise Die("%s=%s does not match MIG_LOCK=%s" % (ENV_FD, inherited, path))
        fd = int(inherited)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            raise Die("inherited lock %s is not held by parent" % path)
        _held.update(fd=fd, path=path, depth=1, own=False, win_path=None)
        return fd

    fd = os.open(path, os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_CLOEXEC", 0), 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as e:
        os.close(fd)
        if e.errno in (errno.EWOULDBLOCK, errno.EAGAIN, errno.EACCES):
            who = _holder(path)
            raise Die("another rbd-migrate transfer runs on this host (lock %s%s)"
                      % (path, (", held by " + who) if who else ""))
        raise
    try:
        os.ftruncate(fd, 0)
        os.write(fd, ("pid %d\n" % os.getpid()).encode())
    except OSError:
        pass
    _held.update(fd=fd, path=path, depth=1, own=True, win_path=None)
    return fd


def release():
    if _held["fd"] is None and _held["win_path"] is None:
        return
    _held["depth"] -= 1
    if _held["depth"] > 0:
        return
    if _held.get("own"):
        if _held["fd"] is not None:
            try:
                os.close(_held["fd"])
            except OSError:
                pass
        if _held["win_path"] is not None:
            try:
                os.unlink(_held["win_path"])
            except OSError:
                pass
    _held.update(fd=None, path=None, depth=0, own=False, win_path=None)


def child_env(env):
    if _held["fd"] is None:
        return env, ()
    env = dict(env)
    env[ENV_FD] = str(_held["fd"])
    return env, (_held["fd"],)


class held:
    def __init__(self, cfg):
        self.cfg = cfg

    def __enter__(self):
        return host(self.cfg)

    def __exit__(self, *exc):
        release()
        return False
