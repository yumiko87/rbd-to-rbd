"""Shared constants, output prefixes, exit codes, and pair states for rbd-migrate and rbd-ui."""
import re

# Preflight / doctor line prefixes (2 spaces + padded level)
OK = "  OK    "
WARN = "  WARN  "
FAIL = "  FAIL  "
INFO = "  INFO  "
LEVELS = ((OK, "OK"), (WARN, "WARN"), (FAIL, "FAIL"), (INFO, "INFO"))
CHECK_RE = re.compile(r"^  (OK|WARN|FAIL|INFO)\s{2,}(.*)$")

# Machine-readable progress event prefix on stdout when --progress-json is enabled
PROGRESS_PREFIX = "@@ "

# Exit codes
EXIT_OK = 0
EXIT_FAIL = 1
EXIT_USAGE = 2
EXIT_WATCHER_ACTIVE = 3   # cutover refused because source image still has active watchers
EXIT_LOCKED = 4           # host or pair lock held by another process
EXIT_INTERRUPTED = 130    # Ctrl-C / SIGINT

# Pair migration lifecycle phases
PHASE_NEW = "NEW"
PHASE_PRESYNCING = "PRESYNCING"
PHASE_READY_CUTOVER = "READY_CUTOVER"
PHASE_CUTOVER = "CUTOVER"
PHASE_DONE = "DONE"
PHASE_FAILED = "FAILED"
PHASE_ABORTED = "ABORTED"
ACTIVE_PHASES = (PHASE_PRESYNCING, PHASE_READY_CUTOVER, PHASE_CUTOVER, PHASE_FAILED)
