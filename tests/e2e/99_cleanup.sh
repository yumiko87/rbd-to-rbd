#!/usr/bin/env bash
# 99_cleanup.sh — dừng writer, umount, unmap; với --images: xóa snapshot + image test ở cả 2 pool.
set -uo pipefail
source "$(dirname "$0")/env.sh"
require_root

pkill -f "$E2E_DIR/writer.py" 2>/dev/null && log "writer stopped" || true
umount_quiet "$MNT_DST"
umount_quiet "$MNT_SRC"
unmap_image "$DST_POOL" "$DST_IMAGE" || true
unmap_image "$SRC_POOL" "$SRC_IMAGE" || true

if [ "${1:-}" = "--images" ]; then
    if rbd_src info "$SRC_POOL/$SRC_IMAGE" >/dev/null 2>&1; then
        rbd_src snap purge "$SRC_POOL/$SRC_IMAGE" >/dev/null 2>&1 || true
        rbd_src rm --no-progress "$SRC_POOL/$SRC_IMAGE" && log "removed $SRC_POOL/$SRC_IMAGE"
    fi
    if rbd_dst info "$DST_POOL/$DST_IMAGE" >/dev/null 2>&1; then
        rbd_dst snap purge "$DST_POOL/$DST_IMAGE" >/dev/null 2>&1 || true
        rbd_dst rm --no-progress "$DST_POOL/$DST_IMAGE" && log "removed $DST_POOL/$DST_IMAGE"
    fi
    rm -rf "$WORK/state"/* 2>/dev/null || true
fi
exit 0
