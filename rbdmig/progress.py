"""Rate-limited '@@ {"event": ...}' stdout emitter for --progress-json."""
import threading
import time

from . import contract, jsonout

ENABLED = False
LIMITED = ("copy", "verify", "blocksync")
MIN_INTERVAL = 1.0
clock = time.monotonic
_last = {}
_lock = threading.Lock()


def enable():
    global ENABLED
    ENABLED = True
    _last.clear()


def reset():
    global ENABLED
    ENABLED = False
    _last.clear()


def emit(event, force=False, **fields):
    if not ENABLED:
        return False
    with _lock:
        if event in LIMITED and not force:
            now = clock()
            if event in _last and now - _last[event] < MIN_INTERVAL:
                return False
            _last[event] = now
        obj = {"event": event}
        obj.update(fields)
        return jsonout.emit_json(obj, prefix=contract.PROGRESS_PREFIX, on_leak="drop")


def phase(name, **fields):
    return emit("phase", force=True, name=name, **fields)
