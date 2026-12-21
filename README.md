# rbd-to-rbd — Di chuyển Ceph RBD → Ceph RBD (High-Speed, Nearly-Zero-Downtime)

Giải pháp chuyển dữ liệu RBD image trực tiếp giữa hai cụm hoặc hai pool Ceph độc lập (**Source Ceph → Dest Ceph**) khi **cả nguồn và đích đều đã có sẵn RBD image**. Phát triển tinh gọn không phụ thuộc OpenStack/iSCSI/os-brick/Nova/Cinder/Glance, tối ưu cho **tốc độ đồng bộ cao**, **downtime cutover tối thiểu** và **độ lệch dữ liệu (RPO) thấp nhất**.

---

## 1. Kiến trúc hệ thống

```text
Operator / Browser (Web UI) ──► rbd-ui (HTTP + SSE live progress, rbdui/)
                                       │
                                       ▼
Operator CLI ─────────────────► rbd-migrate (rbdmig/cli.py)
                                       │
                                       ▼
                 ┌───────────────────────────────────────────┐
                 │  Orchestrator (rbdmig/engine.py)          │
                 │  • Parallel Control Plane (plan/list/     │
                 │    doctor/abort dùng ThreadPoolExecutor)  │
                 │  • Adaptive Convergence & Stall Detection │
                 │  • Two-Stage Warm Cutover + Quiesce Hooks │
                 │  • Post-Cutover Parallel Cleanup          │
                 └─────────────────────┬─────────────────────┘
                                       │
                                       ▼
                 ┌───────────────────────────────────────────┐
                 │  Engine Registry (rbdmig/syncers.py)      │
                 ├──────────────┬──────────────┬─────────────┤
                 │   librbd     │     diff     │  blocksync  │
                 │ (directsync) │  (diffsync)  │ (blake2b)   │
                 │ persistent   │ 4 MiB raw fd │ dirty-chunk │
                 │ diff_iterate │ F_SETPIPE_SZ │ hash +      │
                 │ parallel I/O │ export/import│ parallel IO │
                 └──────────────┴──────────────┴─────────────┘
                                       │
                        State & Lock (state.py / locking.py)
                 • <STATE_ROOT>/<pair_key>/{state.json, passes.jsonl}
                 • Exclusive host lock (MIG_LOCK) + per-pair lock
```

### Luồng thực thi 3 pha tối ưu

```text
[Phase 0: Parallel Preflight - 0 downtime]
  plan (2 đợt gọi song song thay vì 9 lệnh tuần tự) → kiểm tra tồn tại, size, watcher đích (=0), ceph df, fast-diff

[Phase 1: Online Pre-sync - 0 downtime]
  Source (đang chạy) ──► @mig-sync-<tag>-p1 (base)
                     ──► @mig-sync-<tag>-p2..pN (delta giảm dần, xóa snap cũ chạy nền chồng lấn pass kế)
                     ──► hội tụ khi (delta <= DELTA_LIMIT_MB) AND (est_cutover_s <= TARGET_DOWNTIME_S)
                         hoặc dừng sớm khi phát hiện stall (delta >= 90% pass trước)

[Phase 2: Ready for Cutover]
  Tùy chọn: rbd-migrate sync (đồng bộ thêm delta mới bất kỳ lúc nào, 0 downtime)

[Phase 3: Minimal-Downtime Cutover]
  Stage 0 (0 downtime): Warm pre-cutover delta pass nếu snapshot cũ >= WARM_CUTOVER_AGE_S & có hook
  Stage 1 (0 downtime): PRE_CUTOVER_CMD + kiểm tra watcher nguồn (exit 3 nếu còn active watcher)
  Stage 2 (DOWNTIME)  : [QUIESCE_CMD] → snap @final → [UNQUIESCE_CMD] → sync delta cuối (bỏ diff_stats thừa)
                        → verify (tái sử dụng kết quả xác thực snap đích) → DỪNG ĐỒNG HỒ DOWNTIME
                        → chạy POST_CUTOVER_CMD ngay để mở dịch vụ đích
  Stage 3 (ngoài DT)  : Xóa song song toàn bộ snapshot tạm trên nguồn và đích (group theo cluster.side)
```

---

## 2. Các giải thuật sử dụng, hiệu quả & hạn chế

### 2.1. So sánh 3 Sync Engines (+ chế độ `auto`)

| Engine | Tệp nguồn | Cơ chế cốt lõi | Ưu điểm / Hiệu quả | Hạn chế & Yêu cầu | Trường hợp nên dùng |
|---|---|---|---|---|---|
| **`librbd`** | [`rbdmig/directsync.py`](file:///d:/netMind/rbd-to-rbd/rbdmig/directsync.py) | Mở **1 kết nối RADOS/RBD thường trực** mỗi bên; lấy extent thay đổi qua `diff_iterate(0, size, from_snap, cb, include_parent=True, whole_object=...)`; cắt thành chunk `4 MiB`; đọc/ghi song song qua `ThreadPoolExecutor` (giới hạn `max_pending = 2 × concurrency` để giữ RAM ổn định); `discard()` vùng all-zero giữ thin-provisioning; tạo snap đích ngay trên handle đang mở | Nhanh nhất trên cụm thật (loại bỏ overhead spawn CLI + connect RADOS mỗi lần); tận dụng băng thông đa OSD nhờ I/O song song; đạt **`83.88 MB/s`** trên Ceph 19.2.7 | Cần `python3-rbd` (`librbd`) ở `SYS_PY`; khi dùng `--engine auto` tool tự động chọn `librbd` nếu khả dụng | Production ưu tiên tốc độ cao nhất, image lớn (hàng trăm GiB → multi-TiB) |
| **`diff`** *(mặc định)* | [`rbdmig/diffsync.py`](file:///d:/netMind/rbd-to-rbd/rbdmig/diffsync.py) | Chụp snapshot RBD và stream `rbd export-diff \| rbd import-diff`; tối ưu **4 MiB raw `os.read`/`os.write` + `memoryview`** (không `BufferedWriter.flush()` mỗi chunk); mở rộng pipe buffer Linux **`F_SETPIPE_SZ`** (`PIPE_BUF_KB=4096`); hỗ trợ `--whole-object`; bỏ qua `rbd diff` pre-scan ở vòng `final` | Chuẩn Ceph, không cần `python3-rbd`, streaming ít RAM, đáng tin cậy cao và có `delta_bytes` chính xác; hỗ trợ giữ thin-provisioning qua format export-diff | Chỉ 1 luồng stream trên mỗi cặp image; overhead khởi tạo tiến trình CLI `rbd` khoảng ~0.2–0.5s/pass | Mặc định an toàn cho mọi môi trường Linux hoặc khi không có `python3-rbd` |
| **`blocksync`** | [`rbdmig/blocksync.py`](file:///d:/netMind/rbd-to-rbd/rbdmig/blocksync.py) | Băm `blake2b-128` từng chunk `4 MiB` qua `librbd` đa luồng (`--concurrency`); ở pass incremental có `--from-snap`, dùng `diff_iterate(..., whole_object=True)` **lọc bỏ chunk sạch** trước khi băm | **Hữu ích khi image đích đã có sẵn dữ liệu** (không ghi đè chunk trùng hash); chỉ quét lại vùng bẩn khi có `fast-diff`; hỗ trợ readback verify từng chunk | Độ mịn `4 MiB` khiến delta tối thiểu thường lớn hơn `diff`/`librbd` (ví dụ ghi vài KB vào ext4 journal + log vẫn chạm 2 chunk = `8 MiB`); không tạo chuỗi snapshot đồng bộ trên đích | Đồng bộ lại/chuyển tiếp vào image đích đã chứa sẵn phần lớn dữ liệu cũ |
| **`auto`** | [`rbdmig/syncers.py`](file:///d:/netMind/rbd-to-rbd/rbdmig/syncers.py) | Tự kiểm tra khả dụng của `rados`/`rbd` trong `SYS_PY` (và không phải test shim) → chọn `librbd`, ngược lại fallback `diff` | Tối ưu tự động không cần chỉnh tay cấu hình | Phụ thuộc môi trường `SYS_PY` | Khuyến nghị dùng trên production |

### 2.2. Giải thuật Adaptive Multi-Pass Pre-sync & Stall Detection

Ở cuối mỗi vòng `pass_no >= 2`, orchestrator tính tốc độ truyền thực tế và ước lượng thời gian cutover:

```text
sync_rate_bps = transferred_bytes / max(seconds, 0.01)
est_cutover_s = delta_bytes / max(sync_rate_bps, 1.0)
```

- **Điều kiện hội tụ**: dừng pre-sync sang `READY_CUTOVER` khi:
  - `delta_bytes <= DELTA_LIMIT_MB * 1 MiB` **VÀ**
  - `TARGET_DOWNTIME_S == 0` **HOẶC** `est_cutover_s <= TARGET_DOWNTIME_S`.
- **Phát hiện không hội tụ (Stall Detection)**: nếu `pass_no >= 3`, `prev_delta > limit_bytes` và `delta_bytes >= 0.90 × prev_delta` (tức tốc độ ghi bẩn trên nguồn ngang hoặc vượt tốc độ đồng bộ), tool phát cảnh báo `WARN pre-sync not converging` và **dừng sớm** để chuyển sang bảo trì thay vì tốn vô ích các vòng `MAX_PASSES`.
- **Chồng lấn xóa snapshot nền (Overlapping Background Prune)**: sau khi vòng `k` ghi xong `state.json`, việc xóa snapshot vòng `k-1` được đẩy sang thread nền chạy song song trong lúc vòng `k+1` truyền dữ liệu, rút ngắn tổng thời gian pre-sync.

### 2.3. Tối ưu Control Plane song song

- **`plan_pair`**: Gom 9 lệnh tuần tự thành 2 batch song song (`image_info`/`fsid` → `status`/`du`/`pool_df`).
- **`list_images`**: Song song hóa cả 2 cụm (`src`/`dst`) và enrich từng image (`info`/`status`/`du`) với tối đa 8 worker.
- **`doctor`**: Chạy song song kiểm tra binary, `SYS_PY` probe và kiểm tra 2 cụm nhưng in kết quả theo thứ tự cố định.
- **`_prune_snaps_parallel`**: Gom nhóm theo `cluster.side` (`src` chạy song song `dst`, tuần tự trong cùng 1 image) — vừa giảm ~50% thời gian dọn snapshot, vừa tránh xung đột khóa header RBD trên cùng 1 image.

### 2.4. Nghiên cứu giải pháp Snapshot đạt Nearly-Zero Downtime & Độ lệch (RPO) thấp nhất

Từ số liệu đo thực tế trên cụm **Ceph 19.2.7 (Squid)** (`10.20.20.10`), trong phiên bản ban đầu cửa sổ cutover là `5.51s – 6.90s`, trong đó:
- **`cleanup` (4 lệnh `rbd snap rm` tuần tự)**: `3.69s – 4.49s` (**~65% tổng downtime**).
- **`sync` (tạo snap `final` + `diff_stats` + stream + `snap_ls`)**: `1.43s – 1.85s` (**~26–27%**).
- **`verify` (kiểm tra trùng lặp `info` + `snap_ls`)**: `0.38s – 0.54s` (**~7–8%**).

Dựa trên phân tích đó, `rbd-to-rbd` kết hợp **4 chiến lược snapshot & cutover** để giảm tối đa cả downtime lẫn độ lệch dữ liệu:

| Chiến lược | Cách kích hoạt | Mức nhất quán | Độ lệch dữ liệu (RPO) | Downtime điển hình | Đánh giá |
|---|---|---|---|---|---|
| **1. Two-Stage Warm Cutover + Clean Detach** *(Khuyên dùng)* | `presync` → `cutover` (mặc định `WARM_CUTOVER=1`, `PRE_CUTOVER_CMD` dừng app/unmount) | **Clean / Application-consistent** | **0 byte (0 dòng)** | Thấp (~chỉ bằng thời gian truyền delta vài trăm ms + verify) | An toàn nhất; vòng warm chạy online ngay trước giờ bảo trì nên delta cuối gần như bằng 0 |
| **2. Quiesced Freeze-Snapshot** | `--quiesce-cmd "fsfreeze -f /mnt" --unquiesce-cmd "fsfreeze -u /mnt"` (hoặc `virsh domfsfreeze`/`domfsthaw`) | **Application/FS-consistent** (không cần tắt VM) | **0** tại mốc snapshot *(nếu ngừng ghi hẳn sau snap)* hoặc rất nhỏ | Đóng băng I/O chỉ trong thời gian chụp snapshot (**~50–200 ms**) | Giảm mạnh thời gian freeze; `UNQUIESCE_CMD` luôn nằm trong khối `finally` kể cả khi `snap_create` lỗi |
| **3. Crash-Consistent Online** | `migrate/cutover --force-online` | **Crash-consistent** (phụ thuộc journal của ext4/XFS/DB) | Bằng lượng dữ liệu ghi từ thời điểm chụp snap `final` đến khi dừng app nguồn *(TC-01: 7 dòng / 7s trước tối ưu)* | Không dừng I/O nguồn | Chỉ dùng cho test/dry-run hoặc dữ liệu chịu được journal replay; không thay thế clean cutover |
| **4. Đối chiếu Ceph `rbd-mirror`** | Native Ceph (ngoài phạm vi tool) | Snapshot-based hoặc Journal-based | Snapshot-based: theo chu kỳ lịch; Journal-based: gần thời gian thực (async) | Thấp khi promote/demote | `rbd-mirror` yêu cầu cấu hình ngang cụm + feature `journaling` (giảm hiệu năng ghi IOPS đáng kể); `rbd-to-rbd` không đòi hỏi daemon mirror hay `journaling` và di chuyển trực tiếp vào image đích có sẵn |

> **Tối ưu cốt lõi cho downtime trong `cutover_pair()`**:
> 1. **Chạy `warm` pass** (online) ngay trước `PRE_CUTOVER_CMD` nếu snapshot nền đã cũ `>= WARM_CUTOVER_AGE_S` giây.
> 2. **Bỏ qua `rbd diff` pre-scan** (`SKIP_FINAL_DIFF_STATS=1`) ở vòng `final` với engine `diff` để cắt hẳn 1 round-trip control-plane.
> 3. **Tái sử dụng xác thực snapshot đích** từ pass `final` cho `--verify diff` (tránh gọi lại `image_info` + `snap_ls`).
> 4. **Đưa cleanup ra ngoài cửa sổ downtime**: dừng đồng hồ downtime và gọi `POST_CUTOVER_CMD` (mở lại dịch vụ trên image đích) **trước**, sau đó mới xóa song song snapshot tạm ở Stage 3.

---

## 3. Kết quả kiểm thử & hiệu quả tối ưu

### 3.1. Thực nghiệm E2E trên Ceph 19.2.7 (Squid) — `10.20.20.10` (Trước vs Sau tối ưu)

Cấu hình: `client.cinder_one` (`data_one/rbdtest-src`) → `client.cinder_two` (`data_two/rbdtest-dst`), image `100 MiB`, `ext4`, `prefill.bin` `50 MiB`, writer ghi `1 dòng/giây + fsync()`, xoay file mỗi `100` dòng.

| Test Case / Engine | Kịch bản | Kết quả | Base speed | Avg copy speed | Tổng TG migrate | Cutover Downtime *(post-cleanup tách riêng)* | Độ lệch nguồn ↔ đích |
|---|---|---|---|---|---|---|---|
| **v1 `diff`** *(trước tối ưu, `180047-live`)* | Live (`--force-online`) | **PASS** (8/8) | `24.00 MB/s` | `14.97 MB/s` | `19.025 s` | **`6.90 s`** *(gồm `4.49 s` cleanup)* | **7 dòng (`7.000 s`)** |
| **v2 `diff`** *(sau tối ưu, `141712-live-diff`)* | Live (`--force-online`) | **PASS** (8/8) | **`35.35 MB/s`** *(+47.3%)* | **`18.21 MB/s`** *(+21.6%)* | **`12.631 s`** *(−33.6%)* | **`2.03 s`** *(−70.6%; post-clean `1.90 s`)* | **4 dòng (`3.998 s`)** *(−42.9%)* |
| **v2 `librbd` ×16 + `fsfreeze`** *(`141938-live-librbd-quiesce`)* | Live + quiesce `fsfreeze` | **PASS** (8/8) | **`38.45 MB/s`** *(+60.2%)* | **`20.40 MB/s`** *(+36.3%)* | **`13.143 s`** *(−30.9%)* | **`1.69 s`** *(−75.5%; post-clean `2.14 s`)* | **4 dòng (`3.996 s`)**, *FS-consistent* |
| **v1 `diff`** *(trước tối ưu, `181728-cutover`)* | Clean cutover *(15s gap)* | **PASS** (9/9) | `32.32 MB/s` | `17.37 MB/s` | `33.104 s` | **`5.51 s`** *(app `7.725 s`, clean `3.69 s`)* | **0 dòng (`0.000 s`)** *(170/170, 2 file)* |
| **v2 `librbd` ×16** *(`142206-cutover-librbd`)* | Clean cutover *(15s gap)* | **PASS** (9/9) | **`83.88 MB/s`** *(**2.60×**)* | **`28.59 MB/s`** *(+64.6%)* | **`27.663 s`** *(−16.4%)* | **`1.61 s`** *(−70.8%; app `5.730 s`, post-clean `2.12 s`)* | **0 dòng (`0.000 s`)** *(137/137, 2 file)* |
| **v2 `blocksync` ×8** *(`142446-cutover-blocksync`)* | Clean cutover *(5s gap)* | **PASS** (9/9) | **`69.57 MB/s`** | **`64.34 MB/s`** | **`18.022 s`** | **`1.50 s`** *(app `5.135 s`, post-clean `1.50 s`)* | **0 dòng (`0.000 s`)** *(43/43, stall detect ở pass 3)* |
| **TC-03** *(`rbdtest-guard-*`)* | Cutover khi còn 1 watcher | **PASS** | — | — | — | — | Bị chặn đúng thiết kế **`rc=3`** (`EXIT_WATCHER_ACTIVE`) |

*Ghi chú: Toàn bộ 6 bài E2E có dữ liệu đều đạt `lost_acked = 0`, `corrupt = 0`, `extra = 0` và `prefill.bin` (`50 MiB`) khớp `sha256` 100%. Riêng `blocksync` có độ mịn chunk `4 MiB` nên delta vòng 2 & 3 cùng là `8 MiB` (`> 1 MiB`), kích hoạt đúng **Stall Detection** dừng sớm tại pass 3 trước khi cutover.*

### 3.2. Hiệu quả đo được sau tối ưu kiến trúc (Unit & Integration Tests)

| Chỉ số | Trước tối ưu | Sau tối ưu | Cải thiện |
|---|---|---|---|
| Thời gian chạy bộ test | `47.633 s` (7 tests) | **`32.553 s` (12 tests)** | **−31.7%** (dù thêm 5 test mới) |
| Cutover downtime (`test_nearly_zero_downtime_lifecycle`) | `2.43 s` (`sync 0.93s, verify 0.60s, cleanup 0.89s`) | **`0.53 s`** (`sync 0.53s, verify 0.00s; post-cleanup 0.36s`) | **−78.2% (nhanh gấp 4.6×)** |
| Thời gian dọn snapshot sau cutover | `0.89 s` (tuần tự, nằm trong downtime) | **`0.36 s`** (song song `src`/`dst`, ngoài downtime) | **−59.6% (ra khỏi cửa sổ downtime)** |

---

## 4. Hạn chế & Lưu ý vận hành

1. **Tương thích `krbd` với key Ceph AES-256 trên Linux kernel 6.8**: Ceph 19.2.7 dùng cephx key 32-byte (`Ag...`), có thể khiến `rbd device map` (krbd) báo `libceph: secret too big 32`. Khi cần mount trực tiếp trên host Ubuntu 24.04/kernel 6.8, hãy cài gói `rbd-nbd` và dùng `rbd device map -t nbd` (chi tiết xem [`tests/e2e/README.md`](file:///d:/netMind/rbd-to-rbd/tests/e2e/README.md)).
2. **Image thiếu `fast-diff`**: Nếu nguồn không bật feature `fast-diff`, `rbd diff` / `diff_iterate` phải quét toàn bộ object → chậm hơn đáng kể trên image lớn. Nên giữ bật `exclusive-lock, object-map, fast-diff`.
3. **Dirty rate ≥ tốc độ đồng bộ**: Với ứng dụng ghi liên tục vượt băng thông mạng/OSD đích, không thuật toán pre-sync nào hội tụ được. `rbd-to-rbd` phát hiện stall sớm và cảnh báo để người vận hành chủ động giảm tải, tăng `--concurrency`, dùng `--engine librbd` hoặc mở cửa sổ bảo trì.
4. **Rủi ro `--force-online`**: Snapshot chụp khi nguồn còn watcher chỉ đạt mức *crash-consistent*, dữ liệu ghi trong/sau mốc chụp snap `final` sẽ lệch sang nguồn. Chỉ dùng cho môi trường test hoặc khi đã kết hợp `--quiesce-cmd`/`--unquiesce-cmd` phù hợp.
5. **An toàn snapshot người dùng**: Tool chỉ tạo và xóa snapshot mang tiền tố `<SNAP_PREFIX>-<pair_tag>-`; các snapshot thủ công của người dùng trên cả 2 cụm không bao giờ bị đụng chạm.
6. **Ghi chú về `librbd` đa luồng**: Engine `librbd` và `blocksync` cần chạy thực tế trên Linux có `python3-rbd` (môi trường test giả lập `rbdui.sim` không có `librbd` nên `--engine auto` tự động chạy `diff`).

---

## 5. Hướng dẫn triển khai

### 5.1. Yêu cầu hệ thống & Quyền Ceph tối thiểu

- Host Linux (Convert Host) có kết nối mạng tới cả cụm nguồn và cụm đích.
- Gói bắt buộc: `ceph-common` (`rbd`, `ceph`), `python3 >= 3.10`.
- Gói khuyến nghị: `python3-rbd` (để dùng `--engine librbd` / `auto` / `blocksync`), `qemu-utils` (nếu dùng `--verify full`).
- Tạo client key tối thiểu trên 2 cụm:

```bash
# Cụm nguồn (đọc + tạo/xóa snapshot tạm)
ceph auth get-or-create client.mig-src mon 'profile rbd' osd 'profile rbd pool=<src_pool>'

# Cụm đích (đọc/ghi image đích + snapshot)
ceph auth get-or-create client.mig-dst mon 'profile rbd' osd 'profile rbd pool=<dst_pool>'
```

### 5.2. Cài đặt từ mã nguồn

```bash
python3 -m venv /opt/rbd-to-rbd-venv
/opt/rbd-to-rbd-venv/bin/pip install --no-deps /path/to/rbd-to-rbd
ln -sfn /opt/rbd-to-rbd-venv/bin/rbd-migrate /usr/local/bin/rbd-migrate
ln -sfn /opt/rbd-to-rbd-venv/bin/rbd-ui /usr/local/bin/rbd-ui
ln -sfn /opt/rbd-to-rbd-venv/bin/rbd-ui-passwd /usr/local/bin/rbd-ui-passwd

# Hoặc cài luôn systemd service cho Web UI
sudo ./rbdui/deploy/install.sh
sudo rbd-ui-passwd add operator
```

### 5.3. Cấu hình (`/etc/rbd-mig/rbd-migrate.conf`)

```bash
install -d -m 0700 /etc/rbd-mig /var/lib/rbd-mig /var/log/rbd-mig /run/rbd-mig
cp rbd-migrate.conf.example /etc/rbd-mig/rbd-migrate.conf
chmod 0600 /etc/rbd-mig/rbd-migrate.conf
```

Các tham số hiệu năng & snapshot quan trọng (xem đầy đủ trong [`rbd-migrate.conf.example`](file:///d:/netMind/rbd-to-rbd/rbd-migrate.conf.example)):

| Biến cấu hình | Mặc định | Ý nghĩa |
|---|---|---|
| `SYNC_ENGINE` | `diff` | `auto` (khuyên dùng trên Linux có `python3-rbd`), `librbd`, `diff`, `blocksync` |
| `CONCURRENCY` | `16` | Số luồng đọc/ghi song song cho `librbd`/`blocksync` (`1..128`) |
| `PIPE_BUF_KB` | `4096` | Kích thước pipe buffer Linux (`F_SETPIPE_SZ`) cho `diff` (`0` = mặc định OS) |
| `DIFF_WHOLE_OBJECT` | `never` | `never` \| `auto` (bật ở pass base khi có `fast-diff`) \| `always` |
| `MAX_PASSES` | `5` | Số vòng pre-sync online tối đa |
| `DELTA_LIMIT_MB` | `64` | Ngưỡng hội tụ lượng thay đổi (MiB) |
| `TARGET_DOWNTIME_S` | `0` | Mục tiêu downtime ước lượng (giây, `0` = tắt) |
| `WARM_CUTOVER` / `WARM_CUTOVER_AGE_S` | `1` / `30` | Tự chạy 1 pass delta online trước `PRE_CUTOVER_CMD` nếu snap cũ hơn N giây |
| `SKIP_FINAL_DIFF_STATS` | `1` | Bỏ qua `rbd diff` pre-scan thừa ở vòng `final` |
| `QUIESCE_CMD` / `UNQUIESCE_CMD` | `""` | Hook đóng băng/mở băng I/O chỉ quanh bước chụp snapshot cuối |
| `PRE_CUTOVER_CMD` / `POST_CUTOVER_CMD` | `""` | Hook tắt nguồn / bật dịch vụ đích (`POST_CUTOVER_CMD` chạy **trước** cleanup) |
| `VERIFY_MODE` | `diff` | `diff` \| `full` (`qemu-img compare`) \| `none` |

---

## 6. Hướng dẫn sử dụng

### 6.1. CLI (`rbd-migrate`)

```bash
# 1. Kiểm tra kết nối 2 cụm Ceph & quyền ghi pool đích
rbd-migrate doctor --write-check

# 2. Liệt kê image nguồn & đích (chạy song song 2 cụm)
rbd-migrate list

# 3. Preflight kiểm tra cặp image (read-only)
rbd-migrate plan data_one/vm-01 data_two/vm-01 --engine auto --whole-object auto

# 4. Pre-sync trực tuyến (0 downtime) với mục tiêu downtime <= 2s
rbd-migrate presync data_one/vm-01 data_two/vm-01 \
  --engine auto --concurrency 16 --whole-object auto \
  --max-passes 5 --delta-limit 64 --target-downtime 2

# 5. (Tùy chọn) Đồng bộ thêm delta mới trước giờ bảo trì
rbd-migrate sync data_one/vm-01 data_two/vm-01

# 6a. Cutover chuẩn sau khi dừng client/unmount nguồn (RPO = 0)
rbd-migrate cutover data_one/vm-01 data_two/vm-01 --verify diff

# 6b. Hoặc cutover với hook đóng băng filesystem chỉ trong lúc chụp snap cuối
rbd-migrate cutover data_one/vm-01 data_two/vm-01 \
  --quiesce-cmd "fsfreeze -f /mnt/data" \
  --unquiesce-cmd "fsfreeze -u /mnt/data" \
  --force-online --verify diff

# Hủy giữa chừng (chỉ xóa snapshot tạm của tool, giữ nguyên user snapshot)
rbd-migrate abort data_one/vm-01 data_two/vm-01

# Xem trạng thái tất cả cặp
rbd-migrate status
```

### 6.2. Web UI (`rbd-ui`) & Chế độ Demo Sandbox

```bash
# Kết nối cấu hình thật
rbd-ui --host 127.0.0.1 --port 8787 --conf /etc/rbd-mig/rbd-migrate.conf
# Truy cập qua SSH tunnel: ssh -L 8787:127.0.0.1:8787 operator@<convert-host>

# Chạy thử không cần cụm Ceph thật
rbd-ui --demo --no-auth
```

### 6.3. Chạy Unit Test & E2E Test trên Ceph thật

```bash
# Unit & integration tests (giả lập 2 cụm qua rbdui.sim)
python3 -m unittest discover -s tests -v

# Bộ kiểm thử E2E trên cụm Ceph thật (xem tests/e2e/README.md)
cd tests/e2e
./run_test.sh live      # TC-01: migrate live khi đang ghi 1 dòng/s
./run_test.sh cutover   # TC-02: presync online + dừng writer + cutover chuẩn (RPO = 0)
./99_cleanup.sh --images
```
