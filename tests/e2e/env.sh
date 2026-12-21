#!/usr/bin/env bash
# env.sh — cấu hình chung cho bộ test E2E rbd-to-rbd (chạy trên host Ceph, ví dụ 10.20.20.10)
# Mọi biến đều có thể ghi đè bằng biến môi trường trước khi chạy script.

E2E_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

CEPH_CONF="${CEPH_CONF:-/etc/ceph/ceph.conf}"

# Nguồn: client.cinder_one / pool data_one
SRC_USER="${SRC_USER:-cinder_one}"
SRC_POOL="${SRC_POOL:-data_one}"
SRC_IMAGE="${SRC_IMAGE:-rbdtest-src}"
SRC_KEYRING="${SRC_KEYRING:-/etc/ceph/ceph.client.${SRC_USER}.keyring}"

# Đích: client.cinder_two / pool data_two
DST_USER="${DST_USER:-cinder_two}"
DST_POOL="${DST_POOL:-data_two}"
DST_IMAGE="${DST_IMAGE:-rbdtest-dst}"
DST_KEYRING="${DST_KEYRING:-/etc/ceph/ceph.client.${DST_USER}.keyring}"

# Image & dữ liệu
IMAGE_SIZE="${IMAGE_SIZE:-100M}"     # kích thước image nguồn/đích (100 MB)
FS_TYPE="${FS_TYPE:-ext4}"           # ext4: cho phép mount src & dst cùng lúc (cùng UUID vẫn OK)
PREFILL_MB="${PREFILL_MB:-50}"       # dữ liệu nền ghi sẵn vào src để đo tốc độ base sync (0 = tắt)

# Writer: mỗi INTERVAL_S giây ghi 1 dòng thời gian, đủ LINES_PER_FILE dòng thì sang file mới
LINES_PER_FILE="${LINES_PER_FILE:-100}"
INTERVAL_S="${INTERVAL_S:-1}"
WARMUP_S="${WARMUP_S:-150}"          # writer chạy trước khi migrate (150s -> >100 dòng, có xoay file)
PRESYNC_GAP_S="${PRESYNC_GAP_S:-15}" # (mode cutover) writer chạy tiếp sau presync trước khi dừng

# Tham số migrate
MIG_MAX_PASSES="${MIG_MAX_PASSES:-5}"
MIG_DELTA_LIMIT_MB="${MIG_DELTA_LIMIT_MB:-1}"
MIG_VERIFY="${MIG_VERIFY:-diff}"
MIG_BWLIMIT="${MIG_BWLIMIT:-0}"     # MB/s, 0 = không giới hạn
MIG_ENGINE="${MIG_ENGINE:-diff}"    # diff | librbd | blocksync | auto
MIG_CONCURRENCY="${MIG_CONCURRENCY:-16}"
MIG_WHOLE_OBJECT="${MIG_WHOLE_OBJECT:-never}"
MIG_QUIESCE="${MIG_QUIESCE:-0}"     # 1 = bọc fsfreeze quanh snapshot final

# Thư mục làm việc
WORK="${WORK:-/root/rbdtest}"
TOOL_DIR="${TOOL_DIR:-$(cd "$E2E_DIR/../.." && pwd)}"
CONF="${CONF:-$WORK/rbd-migrate.conf}"
MNT_SRC="${MNT_SRC:-/mnt/rbdtest/src}"
MNT_DST="${MNT_DST:-/mnt/rbdtest/dst}"

log()  { echo "[$(date '+%F %T')] $*"; }
die()  { echo "[$(date '+%F %T')] ERROR: $*" >&2; exit 1; }

rbd_src() { rbd --conf "$CEPH_CONF" --id "$SRC_USER" --keyring "$SRC_KEYRING" "$@"; }
rbd_dst() { rbd --conf "$CEPH_CONF" --id "$DST_USER" --keyring "$DST_KEYRING" "$@"; }

# Kiểu map block device: nbd (rbd-nbd, librbd userspace) hoặc krbd.
# Cluster dùng cephx key AES-256 ("Ag...", 32 byte) -> kernel libceph 6.8 báo "secret too big",
# nên mặc định dùng rbd-nbd (apt install rbd-nbd).
MAP_TYPE="${MAP_TYPE:-nbd}"
map_src() { rbd_src device map -t "$MAP_TYPE" "$@" "$SRC_POOL/$SRC_IMAGE"; }
map_dst() { rbd_dst device map -t "$MAP_TYPE" "$@" "$DST_POOL/$DST_IMAGE"; }

# Chạy rbd-migrate từ mã nguồn (không cần pip install)
rbdmig() { ( cd "$TOOL_DIR" && python3 -m rbdmig --conf "$CONF" "$@" ); }

# Tìm /dev/rbdX đang map cho pool/image (rỗng nếu chưa map)
rbd_dev_of() {
    local pool="$1" image="$2"
    rbd device list -t "$MAP_TYPE" --format json 2>/dev/null | python3 -c '
import json,sys
pool,img=sys.argv[1],sys.argv[2]
try: rows=json.load(sys.stdin)
except Exception: rows=[]
for r in rows:
    name=r.get("image") or r.get("name")   # nbd: "image", krbd: "name"
    if r.get("pool")==pool and name==img and r.get("snap","-") in ("-",""):
        print(r.get("device","")); break
' "$pool" "$image"
}

umount_quiet() { mountpoint -q "$1" && umount "$1" || true; }

unmap_image() {   # unmap_image <pool> <image>
    local dev
    dev="$(rbd_dev_of "$1" "$2")"
    while [ -n "$dev" ]; do
        if grep -q "^$dev " /proc/mounts; then umount "$dev" || true; fi
        rbd device unmap -t "$MAP_TYPE" "$dev" || return 1
        sleep 1
        dev="$(rbd_dev_of "$1" "$2")"
    done
}

require_root() { [ "$(id -u)" = 0 ] || die "cần chạy bằng root"; }
