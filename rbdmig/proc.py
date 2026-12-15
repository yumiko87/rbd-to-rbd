"""Safe external process execution (list arguments only, never shell=True)."""
import os
import signal
import subprocess
import sys
import threading
import time
from dataclasses import dataclass

INHERIT = "inherit"
DEVNULL = "devnull"
CAPTURE = "capture"
CMD_TIMEOUT = 600
TIMEOUT_RC = 124

# Control-plane commands that get CMD_TIMEOUT; data-path subcommands are untimed.
UNTIMED_RBD_SUBCMDS = ("export-diff", "import-diff", "export", "import")


@dataclass
class Result:
    rc: int
    stdout: str
    stderr: str


def deadline(cmd):
    if not cmd or not CMD_TIMEOUT:
        return None
    base = os.path.basename(cmd[0]).lower()
    if base.endswith(".exe"):
        base = base[:-4]
    if base not in ("rbd", "ceph", "rbd-migrate"):
        return None
    if base == "rbd":
        words = [a for a in cmd[1:] if not a.startswith("-")]
        if any(sub in words for sub in UNTIMED_RBD_SUBCMDS):
            return None
    return CMD_TIMEOUT


def run(cmd, env=None, capture=True, stderr=CAPTURE, timeout=None):
    """Run cmd (list of strings). Never invokes a shell."""
    err = subprocess.DEVNULL if stderr == DEVNULL else (subprocess.PIPE if stderr == CAPTURE else None)
    eff_timeout = deadline(cmd) if timeout is None else timeout
    try:
        p = subprocess.run(
            cmd,
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE if capture else None,
            stderr=err,
            text=True,
            errors="replace",
            timeout=eff_timeout,
        )
        return Result(p.returncode, p.stdout or "", p.stderr or "")
    except FileNotFoundError:
        msg = "%s: command not found" % cmd[0]
        return Result(127, "", msg if stderr == CAPTURE else "")
    except subprocess.TimeoutExpired as e:
        msg = "%s: timed out after %s s" % (" ".join(cmd[:4]), eff_timeout)
        out = e.stdout if isinstance(e.stdout, str) else ""
        return Result(TIMEOUT_RC, out, msg if stderr == CAPTURE else "")


def run_stream(cmd, env=None, on_stderr_line=None):
    """Run cmd with stdout captured and stderr streamed line-by-line (no deadline)."""
    try:
        p = subprocess.Popen(
            cmd,
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            errors="replace",
        )
    except FileNotFoundError:
        if on_stderr_line:
            on_stderr_line("%s: command not found\n" % cmd[0])
        return Result(127, "", "")
    got = []
    reader = threading.Thread(target=lambda: got.append(p.stdout.read()), daemon=True)
    try:
        reader.start()
        for line in p.stderr:
            if on_stderr_line:
                on_stderr_line(line)
        reader.join()
        return Result(p.wait(), "".join(got), "")
    except BaseException:
        stop(p)
        raise
    finally:
        if reader.is_alive():
            reader.join(timeout=5)
        for f in (p.stdout, p.stderr):
            try:
                f.close()
            except (OSError, ValueError):
                pass


def stop(p, grace=15):
    """Gracefully stop a subprocess (SIGINT on POSIX, terminate on Windows), then SIGKILL."""
    pending = None
    sent = False
    end = time.monotonic() + grace
    while True:
        try:
            if p.poll() is not None:
                break
            if not sent:
                sent = True
                try:
                    if hasattr(signal, "SIGINT") and sys.platform != "win32":
                        p.send_signal(signal.SIGINT)
                    else:
                        p.terminate()
                except ProcessLookupError:
                    pass
                except OSError:
                    pass
            left = end - time.monotonic()
            if pending is not None or left <= 0:
                p.kill()
                p.wait()
            else:
                p.wait(timeout=left)
        except subprocess.TimeoutExpired:
            continue
        except KeyboardInterrupt as e:
            pending = e
    if pending is not None:
        raise pending
