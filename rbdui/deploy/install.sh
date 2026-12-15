#!/usr/bin/env bash
# Idempotent installer for rbd-to-rbd CLI + Web UI systemd service on Linux convert host.
set -eu

HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
VENV=${VENV:-/opt/rbd-to-rbd-venv}
UNIT=/etc/systemd/system/rbd-ui.service

[ "$(id -u)" = 0 ] || { echo "Run as root (sudo $0)" >&2; exit 1; }

if [ ! -d "$VENV" ]; then
  python3 -m venv "$VENV"
fi
"$VENV/bin/pip" install --no-deps "$ROOT"
ln -sf "$VENV/bin/rbd-migrate" /usr/local/bin/rbd-migrate
ln -sf "$VENV/bin/rbd-ui" /usr/local/bin/rbd-ui
ln -sf "$VENV/bin/rbd-ui-passwd" /usr/local/bin/rbd-ui-passwd

install -d -m 0700 /etc/rbd-mig /var/lib/rbd-mig /var/log/rbd-mig /var/lib/rbd-ui /run/rbd-mig
if [ ! -f /etc/rbd-mig/rbd-migrate.conf ]; then
  install -m 0600 "$ROOT/rbd-migrate.conf.example" /etc/rbd-mig/rbd-migrate.conf
fi

install -m 0644 "$HERE/rbd-ui.service" "$UNIT"
systemctl daemon-reload
systemctl enable --now rbd-ui.service
echo "Installed rbd-migrate, rbd-ui, rbd-ui-passwd. Create a UI operator with: sudo rbd-ui-passwd add operator"
