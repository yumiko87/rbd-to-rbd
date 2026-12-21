#!/usr/bin/env python3
"""compare.py — đối chiếu dữ liệu writer giữa image nguồn và đích sau migrate, xuất bảng thống kê.

Đầu vào:
  --src/--dst   : mountpoint nguồn / đích (file nằm trong <mnt>/data/log_XXXX.txt)
  --ledger      : writer_ledger.log (ground truth: seq|local|epoch_start|epoch_fsync_done|file)
  --events      : events.tsv của tsrun.py (stdout/stderr rbd-migrate có timestamp, gồm @@ progress JSON)
  --marks       : marks.txt (mốc thời gian do run_test.sh ghi)
  --passes      : passes.jsonl trong STATE_ROOT của cặp
Đầu ra (--out): report.md, report.json, files.csv, passes.csv, timeline.csv
Exit code: 0 = PASS, 1 = FAIL (sai lệch không mong đợi / hỏng dữ liệu).
"""
import argparse
import csv
import glob
import hashlib
import json
import os
import re
import sys
import time

SNAP_RE = re.compile(r"pass (\d+) \((\w+)[^)]*\): creating source snapshot (\S+)")


def lt(epoch, ms=True):
    if epoch is None:
        return "-"
    s = time.strftime("%H:%M:%S", time.localtime(epoch))
    return s + (".%03d" % int((epoch % 1) * 1000) if ms else "")


def fmt_b(n):
    if n is None:
        return "-"
    n = float(n)
    for u in ("B", "KiB", "MiB", "GiB"):
        if n < 1024 or u == "GiB":
            return ("%d %s" % (n, u)) if u == "B" else ("%.2f %s" % (n, u))
        n /= 1024.0


def fmt_s(x):
    return "-" if x is None else "%.3f s" % x


# ----------------------------------------------------------------------------------------------
def read_ledger(path):
    rows, stop = [], None
    with open(path, encoding="utf-8", errors="replace") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            if line.startswith("#STOP"):
                stop = float(line.split()[1])
                continue
            p = line.split("|")
            rows.append({"seq": int(p[0]), "local": p[1], "epoch": float(p[2]), "done": float(p[3]), "file": p[4],
                         "text": "%s|%s|%s" % (p[0], p[1], p[2])})
    return rows, stop


def read_tree(mnt):
    files = {}
    for path in sorted(glob.glob(os.path.join(mnt, "data", "log_*.txt"))):
        name = os.path.basename(path)
        with open(path, encoding="utf-8", errors="replace") as f:
            lines = [ln.rstrip("\n") for ln in f]
        # dòng cuối có thể bị cắt dở (crash-consistent) -> vẫn giữ để phát hiện
        files[name] = lines
    return files


def parse_line(text):
    p = text.split("|")
    if len(p) != 3:
        return None
    try:
        return int(p[0]), p[1], float(p[2])
    except ValueError:
        return None


def read_marks(path):
    marks = {}
    with open(path) as f:
        for line in f:
            p = line.split()
            if len(p) == 2:
                marks[p[1]] = float(p[0])
    return marks


def read_events(path):
    ev = {"cmds": [], "snap_begin": {}, "pass_start": {}, "pass_done": {}, "phases": [], "downtime": None,
          "verify": None, "t_stop": None, "errors": []}
    if not os.path.exists(path):
        return ev
    with open(path, encoding="utf-8", errors="replace") as f:
        for line in f:
            line = line.rstrip("\n")
            if line.startswith("#START"):
                p = line.split(" ", 2)
                ev["cmds"].append({"start": float(p[1]), "cmd": p[2] if len(p) > 2 else "", "end": None, "rc": None})
                continue
            if line.startswith("#END"):
                p = line.split()
                if ev["cmds"]:
                    ev["cmds"][-1]["end"] = float(p[1])
                    ev["cmds"][-1]["rc"] = int(p[2].split("=")[1])
                continue
            p = line.split("\t", 2)
            if len(p) != 3:
                continue
            t, tag, text = float(p[0]), p[1], p[2]
            m = SNAP_RE.search(text)
            if m:
                ev["snap_begin"][int(m.group(1))] = t
            if "ERROR" in text or "FAIL" in text:
                ev["errors"].append((t, text))
            if tag == "out" and text.startswith("@@ "):
                try:
                    obj = json.loads(text[3:])
                except ValueError:
                    continue
                e = obj.get("event")
                if e == "pass_start":
                    ev["pass_start"][int(obj["pass_no"])] = (t, obj)
                elif e == "pass_done":
                    ev["pass_done"][int(obj["pass_no"])] = (t, obj)
                elif e == "phase":
                    ev["phases"].append((t, obj.get("name")))
                elif e == "downtime":
                    ev["downtime"] = obj
                elif e == "verify":
                    ev["verify"] = t
                elif e == "t_stop":
                    ev["t_stop"] = t
    return ev


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def md_table(headers, rows):
    out = ["| " + " | ".join(headers) + " |", "|" + "|".join("---" for _ in headers) + "|"]
    for r in rows:
        out.append("| " + " | ".join(str(c) for c in r) + " |")
    return "\n".join(out)


# ----------------------------------------------------------------------------------------------
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", default="live")
    ap.add_argument("--run-id", default="")
    ap.add_argument("--src", required=True)
    ap.add_argument("--dst", required=True)
    ap.add_argument("--ledger", required=True)
    ap.add_argument("--events", required=True)
    ap.add_argument("--marks", required=True)
    ap.add_argument("--passes", default="/dev/null")
    ap.add_argument("--out", required=True)
    ap.add_argument("--meta", nargs="*", default=[])
    a = ap.parse_args()

    ledger, ledger_stop = read_ledger(a.ledger)
    src_files = read_tree(a.src)
    dst_files = read_tree(a.dst)
    marks = read_marks(a.marks)
    ev = read_events(a.events)
    passes = []
    if a.passes and os.path.exists(a.passes) and a.passes != "/dev/null":
        with open(a.passes) as f:
            passes = [json.loads(x) for x in f if x.strip()]

    t0 = marks.get("migrate_start")

    def rel(t):
        return "-" if (t is None or t0 is None) else "%+.3f s" % (t - t0)

    # ---- map seq -> dòng ------------------------------------------------------------------
    def index(files):
        idx, bad = {}, []
        for name, lines in files.items():
            for i, ln in enumerate(lines):
                pr = parse_line(ln)
                if pr is None:
                    bad.append((name, i + 1, ln))
                else:
                    idx[pr[0]] = (name, ln, pr)
        return idx, bad

    s_idx, s_bad = index(src_files)
    d_idx, d_bad = index(dst_files)
    led_idx = {r["seq"]: r for r in ledger}

    src_total, dst_total = len(s_idx), len(d_idx)
    missing = sorted(set(s_idx) - set(d_idx))
    extra = sorted(set(d_idx) - set(s_idx))
    corrupt = [s for s in d_idx if s in s_idx and d_idx[s][1] != s_idx[s][1]]
    ledger_vs_src_missing = sorted(set(led_idx) - set(s_idx))
    ledger_vs_src_mismatch = [s for s in s_idx if s in led_idx and led_idx[s]["text"] != s_idx[s][1]]

    s_last = s_idx[max(s_idx)][2] if s_idx else None
    d_last = d_idx[max(d_idx)][2] if d_idx else None
    deviation_s = (s_last[2] - d_last[2]) if (s_last and d_last) else None

    # ---- snapshot cuối (final) --------------------------------------------------------------
    final_no = None
    for pno, (t, obj) in ev["pass_start"].items():
        if obj.get("kind") == "final":
            final_no = pno
    snap_b = ev["snap_begin"].get(final_no) if final_no else None
    snap_e = ev["pass_start"][final_no][0] if final_no else None

    must_have = [r["seq"] for r in ledger if snap_b and r["done"] < snap_b]
    must_not = [r["seq"] for r in ledger if snap_e and r["epoch"] > snap_e]
    ambiguous = [r["seq"] for r in ledger if snap_b and snap_e and r["done"] >= snap_b and r["epoch"] <= snap_e]
    lost_acked = [s for s in must_have if s not in d_idx]
    leaked_after = [s for s in must_not if s in d_idx]
    mig_end = marks.get("migrate_end")
    w_after_snap_to_end = [r for r in ledger if snap_e and mig_end and snap_e < r["epoch"] <= mig_end]
    w_after_end = [r for r in ledger if mig_end and r["epoch"] > mig_end]
    lag_snap_vs_dst_last = (snap_b - led_idx[d_last[0]]["done"]) if (snap_b and d_last and d_last[0] in led_idx) else None

    # ---- prefill --------------------------------------------------------------------------
    prefill = {"checked": False}
    shaf = os.path.join(a.src, "prefill.sha256")
    if os.path.exists(shaf):
        want = open(shaf).read().split()[0]
        dpath = os.path.join(a.dst, "prefill.bin")
        got = sha256_file(dpath) if os.path.exists(dpath) else None
        prefill = {"checked": True, "src_sha256": want, "dst_sha256": got, "match": want == got,
                   "size": os.path.getsize(dpath) if got else 0}

    # ---- per file -------------------------------------------------------------------------
    file_rows = []
    prefix_ok_all = True
    for name in sorted(set(src_files) | set(dst_files)):
        sl = src_files.get(name, [])
        dl = dst_files.get(name, [])
        is_prefix = dl == sl[:len(dl)]
        prefix_ok_all &= is_prefix
        sp = [parse_line(x) for x in sl if parse_line(x)]
        dp = [parse_line(x) for x in dl if parse_line(x)]
        if not dl:
            status = "THIẾU FILE"
        elif len(dl) == len(sl) and is_prefix:
            status = "KHỚP"
        elif is_prefix:
            status = "THIẾU DÒNG"
        else:
            status = "SAI NỘI DUNG"
        lag = (sp[-1][2] - dp[-1][2]) if (sp and dp) else None
        file_rows.append({
            "file": name, "src_lines": len(sl), "dst_lines": len(dl), "diff_lines": len(sl) - len(dl),
            "src_first": sp[0][1] if sp else "-", "src_last": sp[-1][1] if sp else "-",
            "dst_last": dp[-1][1] if dp else "-", "lag_s": round(lag, 3) if lag is not None else "",
            "status": status,
        })

    # ---- passes ---------------------------------------------------------------------------
    pass_rows = []
    for rec in passes:
        pno = int(rec["pass_no"])
        sb = ev["snap_begin"].get(pno)
        pass_rows.append({
            "pass": pno, "kind": rec.get("kind"), "snap_at": lt(sb), "t_rel": rel(sb),
            "delta_bytes": rec.get("delta_bytes"), "transferred_bytes": rec.get("transferred_bytes"),
            "seconds": rec.get("seconds"), "mbps": rec.get("mbps"),
            "pass_end": lt(ev["pass_done"][pno][0]) if pno in ev["pass_done"] else "-",
        })
    tot_bytes = sum(int(r["transferred_bytes"] or 0) for r in pass_rows)
    tot_secs = sum(float(r["seconds"] or 0) for r in pass_rows)
    mig_dur = (mig_end - t0) if (mig_end and t0) else None

    # ---- timeline -------------------------------------------------------------------------
    tl = []
    labels = {
        "setup_done": "Setup xong (image tạo, src mount)", "writer_start": "Writer bắt đầu ghi",
        "migrate_start": "Bắt đầu migrate", "presync_end": "Presync xong (READY_CUTOVER)",
        "writer_stop": "Dừng writer", "src_released": "Umount + unmap nguồn",
        "cutover_start": "Bắt đầu cutover", "migrate_end": "Migrate hoàn tất",
        "dst_mapped": "Map image đích", "dst_mounted": "Mount image đích",
    }
    for k, t in marks.items():
        tl.append((t, labels.get(k, k)))
    for t, name in ev["phases"]:
        tl.append((t, "phase: %s" % name))
    for pno, t in ev["snap_begin"].items():
        kind = ev["pass_start"].get(pno, (0, {}))[1].get("kind", "?")
        tl.append((t, "Snapshot pass %d (%s)" % (pno, kind)))
    for pno, (t, obj) in ev["pass_done"].items():
        tl.append((t, "Pass %d xong (%s, %s MB/s)" % (pno, fmt_b(obj.get("transferred_bytes")), obj.get("mbps"))))
    if ev["verify"]:
        tl.append((ev["verify"], "Verify OK"))
    if s_idx:
        tl.append((s_idx[max(s_idx)][2][2], "Dòng cuối ở NGUỒN (seq %d)" % max(s_idx)))
    if d_idx:
        tl.append((d_idx[max(d_idx)][2][2], "Dòng cuối ở ĐÍCH (seq %d)" % max(d_idx)))
    tl.sort()

    # ---- verdict --------------------------------------------------------------------------
    checks = [
        ("Không có dòng hỏng/không parse được ở đích", not d_bad),
        ("Nội dung dòng ở đích trùng khớp nguồn (không sai lệch nội dung)", not corrupt),
        ("Không có dòng lạ ở đích (không có ở nguồn)", not extra),
        ("Mỗi file đích là tiền tố của file nguồn", prefix_ok_all),
        ("Mọi dòng đã fsync TRƯỚC snapshot final đều có ở đích", not lost_acked),
        ("Không dòng nào ghi SAU snapshot final xuất hiện ở đích", not leaked_after),
        ("Nguồn khớp ledger writer", not ledger_vs_src_missing and not ledger_vs_src_mismatch),
    ]
    if prefill.get("checked"):
        checks.append(("prefill.bin sha256 đích == nguồn", prefill["match"]))
    if a.mode == "cutover":
        checks.append(("Cutover chuẩn: đích đầy đủ 100% dòng của nguồn (lệch = 0)", not missing))
    passed = all(ok for _, ok in checks)

    meta = dict(x.split("=", 1) for x in a.meta if "=" in x)
    dt = ev["downtime"] or {}
    app_downtime = (mig_end - marks["writer_stop"]) if (a.mode == "cutover" and mig_end and "writer_stop" in marks) else None

    summary = [
        ("Run ID", a.run_id),
        ("Test case", "TC-01 live migrate (--force-online, writer chạy suốt quá trình)" if a.mode == "live"
         else "TC-02 presync online + cutover chuẩn (dừng writer, 0 watcher)"),
        ("Engine / concurrency / whole-object / quiesce", "%s / %s / %s / %s" % (
            meta.get("engine", "diff"), meta.get("concurrency", "-"), meta.get("whole_object", "never"),
            "fsfreeze" if meta.get("quiesce") == "1" else "off")),
        ("Nguồn → Đích", "%s → %s" % (meta.get("src", "?"), meta.get("dst", "?"))),
        ("Image / FS / prefill", "%s / %s / %s MiB" % (meta.get("image_size"), meta.get("fs"), meta.get("prefill_mb"))),
        ("Bắt đầu migrate", lt(t0)),
        ("Kết thúc migrate", lt(mig_end)),
        ("Tổng thời gian migrate", fmt_s(mig_dur)),
        ("Số pass", "%d (%s)" % (len(pass_rows), ", ".join("%s" % r["kind"] for r in pass_rows))),
        ("Tổng dữ liệu truyền (stream)", fmt_b(tot_bytes)),
        ("Tốc độ trung bình (stream/thời gian copy)", "%.2f MB/s" % (tot_bytes / 1048576.0 / tot_secs) if tot_secs else "-"),
        ("Tốc độ trung bình (tổng/tổng thời gian migrate)", "%.2f MB/s" % (tot_bytes / 1048576.0 / mig_dur) if mig_dur else "-"),
        ("Cửa sổ cutover do tool đo (downtime)", "%s s (sync %s, verify %s; post-cleanup %s)" % (
            dt.get("total", "-"), dt.get("sync", "-"), dt.get("verify", "-"), dt.get("cleanup", "-"))),
    ]
    if app_downtime is not None:
        summary.append(("Downtime ứng dụng thực tế (dừng writer → cutover xong)", fmt_s(app_downtime)))

    deviation = [
        ("Tổng dòng writer đã ghi (ledger)", len(ledger)),
        ("Tổng dòng ở NGUỒN", src_total),
        ("Tổng dòng ở ĐÍCH", dst_total),
        ("Số dòng lệch (nguồn − đích)", len(missing)),
        ("Số file nguồn / đích", "%d / %d" % (len(src_files), len(dst_files))),
        ("File khớp hoàn toàn", sum(1 for r in file_rows if r["status"] == "KHỚP")),
        ("Dòng cuối ở NGUỒN", "seq %s @ %s" % (s_last[0], s_last[1]) if s_last else "-"),
        ("Dòng cuối ở ĐÍCH", "seq %s @ %s" % (d_last[0], d_last[1]) if d_last else "-"),
        ("Độ lệch thời gian dữ liệu (nguồn − đích)", fmt_s(deviation_s)),
        ("Snapshot final tạo lúc", "%s → %s" % (lt(snap_b), lt(snap_e)) if snap_b else "-"),
        ("Snapshot final bắt đầu − fsync dòng cuối ở đích (âm = dòng ghi trong lúc tạo snap)", fmt_s(lag_snap_vs_dst_last)),
        ("Dòng ghi sau snapshot final → migrate xong", len(w_after_snap_to_end)),
        ("Dòng ghi sau migrate xong → dừng writer", len(w_after_end)),
        ("Dòng ở vùng biên snapshot (không xác định)", len(ambiguous)),
        ("Dòng đã fsync trước snapshot nhưng MẤT ở đích", len(lost_acked)),
        ("Dòng hỏng nội dung ở đích", len(corrupt) + len(d_bad)),
    ]
    if missing:
        deviation.append(("Khoảng seq bị lệch", "%d → %d" % (missing[0], missing[-1])))
    if prefill.get("checked"):
        deviation.append(("prefill.bin (%s)" % fmt_b(prefill.get("size")), "KHỚP sha256" if prefill["match"] else "KHÁC sha256"))

    # ---- write outputs --------------------------------------------------------------------
    os.makedirs(a.out, exist_ok=True)
    md = []
    md.append("# Báo cáo test migrate RBD → RBD: %s\n" % a.run_id)
    md.append("**Kết luận: %s**\n" % ("✅ PASS" if passed else "❌ FAIL"))
    md.append("## 1. Tổng quan quá trình\n")
    md.append(md_table(["Chỉ số", "Giá trị"], summary) + "\n")
    md.append("## 2. Từng pass đồng bộ (thời gian & tốc độ)\n")
    md.append(md_table(["Pass", "Loại", "Snapshot lúc", "T+ (từ start)", "Delta", "Đã truyền", "Thời gian (s)", "MB/s", "Xong lúc"],
                       [[r["pass"], r["kind"], r["snap_at"], r["t_rel"], fmt_b(r["delta_bytes"]),
                         fmt_b(r["transferred_bytes"]), r["seconds"], r["mbps"], r["pass_end"]] for r in pass_rows]) + "\n")
    md.append("## 3. Độ lệch dữ liệu nguồn ↔ đích\n")
    md.append(md_table(["Chỉ số", "Giá trị"], deviation) + "\n")
    md.append("## 4. Chi tiết từng file\n")
    md.append(md_table(["File", "Dòng nguồn", "Dòng đích", "Lệch", "Nguồn: đầu", "Nguồn: cuối", "Đích: cuối", "Lệch (s)", "Trạng thái"],
                       [[r["file"], r["src_lines"], r["dst_lines"], r["diff_lines"], r["src_first"], r["src_last"],
                         r["dst_last"], r["lag_s"], r["status"]] for r in file_rows]) + "\n")
    md.append("## 5. Timeline\n")
    md.append(md_table(["Thời điểm", "T+ (từ start migrate)", "Sự kiện"], [[lt(t), rel(t), e] for t, e in tl]) + "\n")
    md.append("## 6. Kiểm tra tự động\n")
    md.append(md_table(["Kiểm tra", "Kết quả"], [[c, "✅" if ok else "❌"] for c, ok in checks]) + "\n")
    if missing:
        md.append("## 7. Các dòng có ở nguồn nhưng chưa có ở đích\n")
        md.append("```\n" + "\n".join("%s  (%s)" % (s_idx[s][1], s_idx[s][0]) for s in missing[:50])
                  + ("\n... (+%d dòng)" % (len(missing) - 50) if len(missing) > 50 else "") + "\n```\n")
    if d_bad:
        md.append("## Dòng không parse được ở đích\n```\n" + "\n".join("%s:%d %r" % b for b in d_bad[:20]) + "\n```\n")
    report_md = "\n".join(md)
    with open(os.path.join(a.out, "report.md"), "w", encoding="utf-8") as f:
        f.write(report_md)

    with open(os.path.join(a.out, "files.csv"), "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(file_rows[0].keys()) if file_rows else ["file"])
        w.writeheader()
        w.writerows(file_rows)
    with open(os.path.join(a.out, "passes.csv"), "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(pass_rows[0].keys()) if pass_rows else ["pass"])
        w.writeheader()
        w.writerows(pass_rows)
    with open(os.path.join(a.out, "timeline.csv"), "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["epoch", "local", "t_rel", "event"])
        for t, e in tl:
            w.writerow(["%.6f" % t, lt(t), rel(t), e])
    with open(os.path.join(a.out, "report.json"), "w", encoding="utf-8") as f:
        json.dump({
            "run_id": a.run_id, "mode": a.mode, "passed": passed, "meta": meta,
            "summary": dict(summary), "deviation": {k: v for k, v in deviation},
            "migrate_seconds": mig_dur, "transferred_bytes": tot_bytes, "copy_seconds": tot_secs,
            "downtime": dt, "app_downtime_s": app_downtime, "deviation_s": deviation_s,
            "missing_seqs": missing, "lost_acked": lost_acked, "corrupt": corrupt, "extra": extra,
            "passes": pass_rows, "files": file_rows, "checks": [{"check": c, "ok": ok} for c, ok in checks],
            "prefill": prefill,
        }, f, ensure_ascii=False, indent=2)

    print(report_md)
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
