# Bộ Test E2E `rbd-to-rbd` (Nearly-Zero-Downtime Ceph RBD Migration)

Bộ kịch bản kiểm thử end-to-end (E2E) mô phỏng tình huống image RBD ở nguồn đang được mount và ghi dữ liệu liên tục theo thời gian thực, kiểm chứng quá trình migrate sang image RBD đích bằng `rbd-migrate` và đo chính xác độ lệch dữ liệu giữa nguồn và đích.

## Cấu hình mặc định (`env.sh`)

| Thành phần | Giá trị mặc định |
|---|---|
| Cụm Ceph | `/etc/ceph/ceph.conf` (test trên Ceph `10.20.20.10`) |
| Nguồn (Source) | User `client.cinder_one`, pool `data_one`, image `rbdtest-src` |
| Đích (Destination) | User `client.cinder_two`, pool `data_two`, image `rbdtest-dst` |
| Kích thước image | `100M` (100 MiB), filesystem `ext4`, dữ liệu nền `PREFILL_MB=50` MiB |
| Cơ chế map block device | `MAP_TYPE=nbd` (`rbd-nbd`) — tránh lỗi `secret too big 32` của `krbd` trên kernel 6.8 với key AES-256 (`Ag...`) |
| Writer (`writer.py`) | Ghi 1 dòng/giây (`INTERVAL_S=1`), đủ `100` dòng (`LINES_PER_FILE=100`) tự tạo file mới (`log_0001.txt`, `log_0002.txt`, ...), mỗi dòng đều `fsync()` |
| Tham số `rbd-migrate` | `--max-passes 5`, `--delta-limit 1` (MiB), `--verify diff`, `--bwlimit 0` |

Mọi biến trong [`env.sh`](./env.sh) đều có thể ghi đè qua biến môi trường (ví dụ: `WARMUP_S=150 PRESYNC_GAP_S=15 ./run_test.sh cutover`).

## Các Test Case

1. **TC-01 — Live Migrate (`./run_test.sh live`)**:
   - Thiết lập image nguồn & đích (`100M`), mount image nguồn tại `/mnt/rbdtest/src`, tạo file dữ liệu nền `prefill.bin` (50 MiB + sha256).
   - Chạy `writer.py` ghi liên tục vào `/mnt/rbdtest/src/data/log_XXXX.txt` trong thời gian warm-up (`WARMUP_S=150`s), sau đó chạy `rbd-migrate migrate ... --force-online` khi nguồn vẫn đang mount và ghi.
   - Khi migrate hoàn tất, dừng ngay `writer.py`, unmount/unmap nguồn, map/mount đích (`/mnt/rbdtest/dst`) và nguồn read-only để đối chiếu từng file, từng dòng, checksum `prefill.bin`, thời gian, tốc độ MB/s và độ lệch giữa nguồn ↔ đích.

2. **TC-02 — Online Pre-sync + Cutover chuẩn (`./run_test.sh cutover`)**:
   - Chạy `rbd-migrate presync` trong khi `writer.py` vẫn đang ghi vào image nguồn (0 downtime).
   - Sau khi hội tụ (`READY_CUTOVER`), `writer.py` tiếp tục ghi thêm `PRESYNC_GAP_S=15`s, rồi dừng ứng dụng ghi, `umount` + `unmap` nguồn (đảm bảo `0 watcher`).
   - Chạy `rbd-migrate cutover` để đồng bộ phần delta cuối và verify; đối chiếu nguồn ↔ đích (kỳ vọng độ lệch = 0 dòng).

3. **TC-03 — Watcher Guard (chạy trực tiếp qua `rbd-migrate`)**:
   - Kiểm chứng khi image nguồn vẫn còn active watcher mà chạy `rbd-migrate cutover` không có `--force-online`, tool từ chối thực hiện với exit code `3` (`EXIT_WATCHER_ACTIVE`) để chống mất dữ liệu.

## Cách chạy

```bash
cd /root/rbd-to-rbd/tests/e2e

# 1. Chuẩn bị riêng lẻ (nếu chạy thủ công; run_test.sh tự gọi bước này)
./00_setup.sh

# 2. Chạy TC-01 (live migrate với --force-online)
./run_test.sh live

# 3. Chạy TC-02 (presync online + dừng writer + cutover chuẩn)
./run_test.sh cutover

# 4. Dọn sạch mount, map, snapshot và image test
./99_cleanup.sh --images
```

## Kết quả xuất ra (`$WORK/results/<run-id>/`)

- `report.md` & `report.json`: Báo cáo tổng hợp (thời gian, tốc độ từng pass, downtime, bảng so sánh từng file, bảng độ lệch, kết luận PASS/FAIL).
- `files.csv`, `passes.csv`, `timeline.csv`: Dữ liệu bảng chi tiết dạng CSV.
- `writer_ledger.log`: Nhật ký ground truth từng dòng đã `fsync` kèm timestamp trước/sau `fsync`.
- `events.tsv` & `run.log`: Nhật ký lệnh `rbd-migrate` gắn timestamp từng dòng và toàn bộ log chạy.
