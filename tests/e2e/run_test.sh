#!/usr/bin/env bash
# run_test.sh — test migrate image ĐANG SỬ DỤNG từ nguồn (cinder_one@data_one) sang đích (cinder_two@data_two)
#
#   ./run_test.sh live      TC-01: migrate một lệnh (presync + cutover --force-online) trong khi writer
#                           vẫn ghi vào image nguồn; migrate xong mới dừng writer -> đo độ lệch dữ liệu.
#   ./run_test.sh cutover   TC-02: quy trình chuẩn nearly-zero-downtime: presync online khi writer chạy,
#                           dừng writer + umount nguồn (0 watcher) rồi cutover -> kỳ vọng độ lệch = 0.
#
# Kết quả: $WORK/results/<run-id>/ (run.log, events.tsv, marks.txt, writer_ledger.log, report.md/json/csv)
set -euo pipefail
source "$(dirname "$0")/env.sh"
require_root

MODE="${1:-live}"
case "$MODE" in live|cutover) ;; *) die "mode phải là live|cutover" ;; esac

RUN_ID="$(date +%Y%m%d-%H%M%S)-${MODE}-${MIG_ENGINE}$([ "$MIG_QUIESCE" = 1 ] && echo -quiesce || true)"
R="$WORK/results/$RUN_ID"
mkdir -p "$R"
exec > >(tee -a "$R/run.log") 2>&1

mark() { echo "$(date +%s.%N) $1" >> "$R/marks.txt"; log "MARK $1"; }
SRC="$SRC_POOL/$SRC_IMAGE"
DST="$DST_POOL/$DST_IMAGE"
STOP_FILE="$R/STOP"
WPID=""

on_exit() {
    local rc=$?
    fsfreeze -u "$MNT_SRC" 2>/dev/null || true
    if [ -n "$WPID" ] && kill -0 "$WPID" 2>/dev/null; then touch "$STOP_FILE"; wait "$WPID" || true; fi
    [ $rc -ne 0 ] && log "run_test kết thúc với lỗi rc=$rc (kết quả: $R)"
}
trap on_exit EXIT

log "===== RUN $RUN_ID  (mode=$MODE)  $SRC -> $DST ====="
if [ "${SKIP_SETUP:-0}" != 1 ]; then
    "$E2E_DIR/00_setup.sh"
fi
mountpoint -q "$MNT_SRC" || die "$MNT_SRC chưa mount (chạy 00_setup.sh)"

# State riêng cho mỗi lần chạy để không đụng lịch sử cũ
export STATE_ROOT="$R/state"
mkdir -p "$STATE_ROOT"
MIG_COMMON=(--engine "$MIG_ENGINE" --concurrency "$MIG_CONCURRENCY" --whole-object "$MIG_WHOLE_OBJECT" --max-passes "$MIG_MAX_PASSES" --delta-limit "$MIG_DELTA_LIMIT_MB" --bwlimit "$MIG_BWLIMIT")
QUIESCE_ARGS=()
if [ "$MIG_QUIESCE" = 1 ]; then
    QUIESCE_ARGS=(--quiesce-cmd "fsfreeze -f $MNT_SRC" --unquiesce-cmd "fsfreeze -u $MNT_SRC")
fi
tsrun() { ( cd "$TOOL_DIR" && python3 "$E2E_DIR/tsrun.py" "$R/events.tsv" -- python3 -m rbdmig --conf "$CONF" "$@" ); }

mark setup_done

# ---- 1. Writer ghi liên tục vào image nguồn đang mount -------------------------------------
python3 "$E2E_DIR/writer.py" --dir "$MNT_SRC/data" --ledger "$R/writer_ledger.log" \
    --stop-file "$STOP_FILE" --lines "$LINES_PER_FILE" --interval "$INTERVAL_S" &
WPID=$!
mark writer_start
log "writer pid=$WPID, warm-up ${WARMUP_S}s ..."
sleep "$WARMUP_S"
rbd_src status "$SRC" | sed 's/^/   /'

stop_writer() {
    touch "$STOP_FILE"
    wait "$WPID" || true
    WPID=""
    mark writer_stop
}

release_src() {
    sync
    umount "$MNT_SRC"
    unmap_image "$SRC_POOL" "$SRC_IMAGE"
    mark src_released
}

# ---- 2. Migrate -----------------------------------------------------------------------------
set +e
if [ "$MODE" = live ]; then
    mark migrate_start
    tsrun migrate "$SRC" "$DST" "${MIG_COMMON[@]}" "${QUIESCE_ARGS[@]}" --verify "$MIG_VERIFY" --force-online --progress-json
    MRC=$?
    mark migrate_end
    stop_writer               # migrate xong -> dừng ngay quá trình ghi
    release_src
else
    mark migrate_start
    tsrun presync "$SRC" "$DST" "${MIG_COMMON[@]}" --progress-json
    MRC=$?
    mark presync_end
    if [ $MRC -eq 0 ]; then
        log "presync xong, writer chạy tiếp ${PRESYNC_GAP_S}s rồi dừng ứng dụng (bảo trì)"
        sleep "$PRESYNC_GAP_S"
        stop_writer
        release_src
        rbdmig watchers "$SRC" "$DST"
        mark cutover_start
        tsrun cutover "$SRC" "$DST" "${QUIESCE_ARGS[@]}" --bwlimit "$MIG_BWLIMIT" --verify "$MIG_VERIFY" --progress-json
        MRC=$?
    else
        stop_writer
        release_src
    fi
    mark migrate_end
fi
set -e
log "rbd-migrate rc=$MRC"
rbdmig status --json > "$R/status.json" 2>/dev/null || true
cp -a "$STATE_ROOT"/. "$R/state_copy" 2>/dev/null || true
[ $MRC -eq 0 ] || die "migrate thất bại (rc=$MRC), xem $R/events.tsv"

# ---- 3. Mount đích (và nguồn read-only) để đối chiếu -------------------------------------
DST_DEV="$(map_dst)"
mark dst_mapped
mount "$DST_DEV" "$MNT_DST"          # rw: ext4 tự replay journal (snapshot crash-consistent)
mark dst_mounted
SRC_DEV="$(map_src --read-only)"
mount -o ro "$SRC_DEV" "$MNT_SRC"
log "dst $DST -> $DST_DEV @ $MNT_DST ; src $SRC -> $SRC_DEV @ $MNT_SRC (ro)"

PASSES="$(ls "$STATE_ROOT"/*/passes.jsonl 2>/dev/null | head -1 || true)"
CRC=0
python3 "$E2E_DIR/compare.py" --mode "$MODE" --run-id "$RUN_ID" \
    --src "$MNT_SRC" --dst "$MNT_DST" \
    --ledger "$R/writer_ledger.log" --events "$R/events.tsv" --marks "$R/marks.txt" \
    --passes "${PASSES:-/dev/null}" --out "$R" \
    --meta "src=$SRC ($SRC_USER)" "dst=$DST ($DST_USER)" "image_size=$IMAGE_SIZE" \
           "prefill_mb=$PREFILL_MB" "fs=$FS_TYPE" "interval_s=$INTERVAL_S" "lines_per_file=$LINES_PER_FILE" \
           "warmup_s=$WARMUP_S" "max_passes=$MIG_MAX_PASSES" "delta_limit_mb=$MIG_DELTA_LIMIT_MB" "verify=$MIG_VERIFY" "bwlimit=$MIG_BWLIMIT" \
           "engine=$MIG_ENGINE" "concurrency=$MIG_CONCURRENCY" "whole_object=$MIG_WHOLE_OBJECT" "quiesce=$MIG_QUIESCE" \
    || CRC=$?

# ---- 4. Dọn mount -----------------------------------------------------------------------------
umount "$MNT_DST"; umount "$MNT_SRC"
unmap_image "$DST_POOL" "$DST_IMAGE"; unmap_image "$SRC_POOL" "$SRC_IMAGE"
log "===== DONE $RUN_ID -> $R/report.md ====="
exit $CRC
