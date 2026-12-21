#!/usr/bin/env bash
# 00_setup.sh — chuẩn bị môi trường test:
#   1. keyring client.cinder_one / client.cinder_two
#   2. file cấu hình rbd-migrate (SRC = cinder_one@data_one, DST = cinder_two@data_two)
#   3. tạo mới image nguồn & đích (100 MB)
#   4. map + mkfs + mount image nguồn lên $MNT_SRC, ghi dữ liệu nền (prefill)
#   5. rbd-migrate doctor + plan
set -euo pipefail
source "$(dirname "$0")/env.sh"
require_root

log "== 1. Keyring"
for u in "$SRC_USER" "$DST_USER"; do
    kr="/etc/ceph/ceph.client.${u}.keyring"
    ceph auth get "client.${u}" -o "$kr" >/dev/null 2>&1 || die "không lấy được client.${u}"
    chmod 600 "$kr"
    log "   client.${u} -> $kr"
done

log "== 2. Config rbd-migrate: $CONF"
mkdir -p "$WORK"/{state,log,run,results}
cat > "$CONF" <<EOF
SRC_CEPH_CONF=$CEPH_CONF
SRC_RBD_USER=$SRC_USER
SRC_KEYRING=$SRC_KEYRING
SRC_RBD_POOL=$SRC_POOL
DST_CEPH_CONF=$CEPH_CONF
DST_RBD_USER=$DST_USER
DST_KEYRING=$DST_KEYRING
DST_RBD_POOL=$DST_POOL
SYNC_ENGINE=$MIG_ENGINE
CONCURRENCY=$MIG_CONCURRENCY
DIFF_WHOLE_OBJECT=$MIG_WHOLE_OBJECT
MAX_PASSES=$MIG_MAX_PASSES
DELTA_LIMIT_MB=$MIG_DELTA_LIMIT_MB
VERIFY_MODE=$MIG_VERIFY
STATE_ROOT=$WORK/state
LOG_ROOT=$WORK/log
MIG_LOCK=$WORK/run/migrate.lock
EOF
chmod 600 "$CONF"

log "== 3. Dọn & tạo lại image"
"$E2E_DIR/99_cleanup.sh" --images
rbd_src create "$SRC_POOL/$SRC_IMAGE" --size "$IMAGE_SIZE"
rbd_dst create "$DST_POOL/$DST_IMAGE" --size "$IMAGE_SIZE"
rbd_src info "$SRC_POOL/$SRC_IMAGE" | sed 's/^/   /'
rbd_dst info "$DST_POOL/$DST_IMAGE" | sed 's/^/   /'

log "== 4. Map + mkfs + mount nguồn"
[ "$MAP_TYPE" = nbd ] && { command -v rbd-nbd >/dev/null || die "thiếu rbd-nbd (apt install rbd-nbd)"; modprobe nbd nbds_max=16 || true; }
dev="$(map_src)"
log "   $SRC_POOL/$SRC_IMAGE -> $dev"
mkfs."$FS_TYPE" -q -L rbdtest "$dev"
mkdir -p "$MNT_SRC" "$MNT_DST"
mount "$dev" "$MNT_SRC"
mkdir -p "$MNT_SRC/data"
if [ "$PREFILL_MB" -gt 0 ]; then
    log "   prefill ${PREFILL_MB} MiB dữ liệu ngẫu nhiên -> $MNT_SRC/prefill.bin"
    dd if=/dev/urandom of="$MNT_SRC/prefill.bin" bs=1M count="$PREFILL_MB" conv=fsync status=none
    ( cd "$MNT_SRC" && sha256sum prefill.bin > prefill.sha256 )
fi
sync
df -h "$MNT_SRC" | sed 's/^/   /'

log "== 5. doctor + plan"
rbdmig doctor || log "WARN doctor báo lỗi (xem trên)"
rbdmig plan "$SRC_POOL/$SRC_IMAGE" "$DST_POOL/$DST_IMAGE" || die "plan FAILED"
log "Setup xong. Nguồn đang mount tại $MNT_SRC"
