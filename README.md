# rbd-to-rbd — Di chuyển Ceph RBD → Ceph RBD (Nearly-Zero-Downtime)

Giải pháp chuyển dữ liệu RBD image trực tiếp giữa hai cụm Ceph độc lập (**Source Ceph → Dest Ceph**) khi **cả nguồn và đích đều đã có sẵn RBD image**. Phát triển tinh gọn dựa trên kiến trúc `rbd-migration`, loại bỏ hoàn toàn các bước OpenStack/iSCSI/os-brick/Nova/Cinder/Glance.

```text
Operator / Browser (Web UI) ---> rbd-ui (HTTP + SSE live progress)
                                     │
                                     ▼
Operator CLI -------------------> rbd-migrate
                                     │
   [Phase 1: Online Pre-sync - 0 downtime]
   Source RBD image (VM đang chạy) ---> @mig-sync-<tag>-p1 (base export-diff | import-diff) ---> Dest RBD image
                                   ---> @mig-sync-<tag>-p2..pN (delta giảm dần, tự xóa snap cũ)
   [Phase 2: Ready for Cutover]
   Tùy chọn: rbd-migrate sync      ---> đồng bộ thêm delta mới bất kỳ lúc nào (0 downtime)
   [Phase 3: Final Cutover]
   Tắt VM nguồn (0 watcher) -------> @mig-sync-<tag>-final (delta cuối siêu nhỏ) ---> Verify ---> Xong!
```

## Tính năng chính

1. **Nguồn và Đích đều có sẵn image**: Kiểm tra tồn tại, kích thước (hỗ trợ `--allow-resize`), dung lượng pool đích (`ceph df`), kiểm tra watcher đích (= 0 để chống ghi đè).
2. **Nearly-Zero-Downtime**:
   - **Pre-sync trực tuyến** khi client/VM nguồn vẫn đang chạy bình thường (`0 downtime`), hỗ trợ nhiều vòng hội tụ (`--max-passes`, `--delta-limit`) và tự động dọn snapshot trung gian.
   - **Sync delta bổ sung** (`sync`) bất kỳ lúc nào trước giờ bảo trì.
   - **Cutover an toàn**: kiểm tra source watcher (`exit 3` nếu còn client đang mount, trừ khi truyền `--force-online`), chỉ khóa trong cửa sổ truyền delta cuối + verify (`diff` hoặc `qemu-img compare` với `--verify full`), đo chính xác thời gian downtime.
   - **2 Engine**: `diff` (mặc định, dùng `rbd export-diff | rbd import-diff`) và `blocksync` (đọc chunk 4 MiB + hash `blake2b-128` qua `librbd`, hữu ích khi image đích đã có dữ liệu sẵn).
3. **Giao diện Web quản lý & theo dõi (`rbd-ui`)**:
   - Tổng quan KPI, danh sách các cặp đang sync / chờ cutover.
   - Doctor kiểm tra 2 cụm Ceph & quyền ghi pool đích.
   - Ghép cặp Source Image → Dest Image & chạy Plan kiểm tra trước.
   - Theo dõi tiến trình trực tiếp qua **SSE** (progress bar %, tốc độ MB/s, ETA, bảng từng vòng pass, console log lọc `WARN+` / `@@`).
   - Điều khiển **Sync Delta**, **Cutover** (tự kiểm tra watcher + xác nhận tên image), **Abort** (chỉ xóa snapshot tạm của tool), và **Lịch sử / Xuất CSV**.

---

## Cài đặt nhanh trên Linux Convert Host

### 1. Yêu cầu hệ thống
- Host Linux có đường mạng tới cả cụm Ceph nguồn và cụm Ceph đích.
- Gói hệ thống: `ceph-common` (có `rbd`, `ceph`), `python3 >= 3.10`. Tùy chọn: `qemu-utils` (nếu dùng `--verify full`), `python3-rbd` (nếu dùng `--engine blocksync`).

### 2. Quyền Ceph tối thiểu (Capabilities)
Tạo client key trên 2 cụm:
- **Cụm nguồn** (`client.mig-src`): cần quyền đọc image và tạo/xóa snapshot tạm:
  ```bash
  ceph auth get-or-create client.mig-src mon 'profile rbd' osd 'profile rbd pool=<src_pool>'
  ```
- **Cụm đích** (`client.mig-dst`): cần quyền ghi vào pool đích:
  ```bash
  ceph auth get-or-create client.mig-dst mon 'profile rbd' osd 'profile rbd pool=<dst_pool>'
  ```

### 3. Cài đặt từ mã nguồn
```bash
python3 -m venv /opt/rbd-to-rbd-venv
/opt/rbd-to-rbd-venv/bin/pip install --no-deps /path/to/rbd-to-rbd
ln -sfn /opt/rbd-to-rbd-venv/bin/rbd-migrate /usr/local/bin/rbd-migrate
ln -sfn /opt/rbd-to-rbd-venv/bin/rbd-ui /usr/local/bin/rbd-ui
ln -sfn /opt/rbd-to-rbd-venv/bin/rbd-ui-passwd /usr/local/bin/rbd-ui-passwd
```

Hoặc cài cả service systemd cho Web UI:
```bash
sudo ./rbdui/deploy/install.sh
sudo rbd-ui-passwd add operator
```

### 4. Cấu hình (`/etc/rbd-mig/rbd-migrate.conf`)
```bash
install -d -m 0700 /etc/rbd-mig /var/lib/rbd-mig /var/log/rbd-mig /run/rbd-mig
cp rbd-migrate.conf.example /etc/rbd-mig/rbd-migrate.conf
chmod 0600 /etc/rbd-mig/rbd-migrate.conf
```
Chỉnh sửa thông số hai cụm trong `/etc/rbd-mig/rbd-migrate.conf` (`SRC_CEPH_CONF`, `SRC_RBD_USER`, `SRC_RBD_POOL`, `DST_CEPH_CONF`, `DST_RBD_USER`, `DST_RBD_POOL`, `SRC_KEYRING`, `DST_KEYRING`).

---

## Sử dụng CLI (`rbd-migrate`)

```bash
# 1. Kiểm tra kết nối 2 cụm Ceph (+ --write-check kiểm tra ghi đích)
rbd-migrate doctor --write-check

# 2. Xem danh sách image ở 2 cụm
rbd-migrate list

# 3. Kiểm tra trước (read-only) một cặp image
rbd-migrate plan volumes/vm-01 volumes/vm-01

# 4. Pre-sync trực tuyến trong lúc VM nguồn vẫn chạy (0 downtime)
rbd-migrate presync volumes/vm-01 volumes/vm-01 --max-passes 5 --delta-limit 64

# 5. (Tùy chọn) Đồng bộ thêm delta mới trước giờ cutover
rbd-migrate sync volumes/vm-01 volumes/vm-01

# 6. Dừng VM / ngắt client ở cụm nguồn rồi chạy Cutover
rbd-migrate cutover volumes/vm-01 volumes/vm-01 --verify diff

# Hoặc chạy 1 lệnh gộp (khi có PRE_CUTOVER_CMD hoặc nguồn đã tắt)
rbd-migrate migrate volumes/vm-01 volumes/vm-01

# Hủy giữa chừng (chỉ dọn snapshot tạm của tool, giữ nguyên image gốc & user snapshot)
rbd-migrate abort volumes/vm-01 volumes/vm-01

# Xem trạng thái tất cả cặp
rbd-migrate status
```

---

## Chạy Web UI & Chế độ Demo Sandbox

Mở Web UI gắn kết với cấu hình thật:
```bash
rbd-ui --host 127.0.0.1 --port 8787 --conf /etc/rbd-mig/rbd-migrate.conf
# Trên máy cá nhân mở SSH tunnel:
ssh -L 8787:127.0.0.1:8787 operator@<convert-host>
```

Hoặc chạy thử ngay **không cần cụm Ceph thật** với chế độ `--demo`:
```bash
rbd-ui --demo --no-auth
```
Truy cập `http://127.0.0.1:8787/` để trải nghiệm đầy đủ Doctor → Chọn cặp image → Plan → Pre-sync → Mô phỏng tắt watcher nguồn → Cutover → Xem lịch sử.
