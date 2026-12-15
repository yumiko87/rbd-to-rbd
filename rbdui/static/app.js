/* rbd-to-rbd Web UI SPA */
"use strict";

const S = {
  session: null,
  overview: null,
  images: { src: [], dst: [], src_pools: [], dst_pools: [] },
  selected: new Map(), // src_spec -> { src, dst }
  planRows: new Map(), // src_spec -> planRow
  currentJobId: null,
  currentJob: null,
  currentPairKey: null,
  sse: null,
  logEntries: [],
  demoWatcherActive: true,
};

const $ = (id) => document.getElementById(id);

function fmtBytes(n) {
  if (n === null || n === undefined) return "-";
  let v = Number(n);
  if (v < 1024) return v + " B";
  const units = ["KiB", "MiB", "GiB", "TiB", "PiB"];
  for (const u of units) {
    v /= 1024;
    if (v < 1024 || u === "PiB") return v.toFixed(2) + " " + u;
  }
  return v + " B";
}

function flash(msg, cls = "info") {
  const el = $("flash");
  el.textContent = msg;
  el.className = "msg " + cls;
  clearTimeout(flash._t);
  flash._t = setTimeout(() => el.classList.add("hidden"), 6000);
}
$("flash").addEventListener("click", () => $("flash").classList.add("hidden"));

async function api(method, url, body = null, bg = false) {
  const headers = { "X-Requested-With": "rbdui" };
  if (bg) headers["X-Migui-Background"] = "1";
  const opts = { method, headers, credentials: "same-origin" };
  if (body !== null) {
    headers["Content-Type"] = "application/json";
    opts.body = JSON.stringify(body);
  }
  const resp = await fetch(url, opts);
  const text = await resp.text();
  let data = null;
  try { data = text ? JSON.parse(text) : {}; } catch (_) { data = { error: text }; }
  if (!resp.ok) {
    if (resp.status === 401 && S.session && !S.session.no_auth) {
      S.session = null;
      route("login");
    }
    throw new Error((data && data.error) || ("HTTP " + resp.status));
  }
  return data;
}

function phasePill(phase) {
  const map = {
    NEW: ["skip", "Mới"],
    PRESYNCING: ["run", "Đang Pre-sync"],
    READY_CUTOVER: ["warn", "Chờ Cutover"],
    CUTOVER: ["run", "Đang Cutover"],
    DONE: ["ok", "Hoàn thành"],
    FAILED: ["fail", "Lỗi"],
    ABORTED: ["skip", "Đã hủy"],
    OK: ["ok", "OK"],
    FAIL: ["fail", "FAIL"],
    RUNNING: ["run", "Đang chạy"],
    QUEUED: ["skip", "Đang chờ"],
    CANCELLED: ["warn", "Đã hủy"],
  };
  const [cls, label] = map[phase] || ["skip", phase || "-"];
  const span = document.createElement("span");
  span.className = "pill " + cls;
  span.textContent = label;
  return span;
}

function clearEl(el) {
  while (el.firstChild) el.removeChild(el.firstChild);
}

/* ---- Theme ---- */
function initTheme() {
  const saved = localStorage.getItem("rbdui-theme");
  if (saved) document.documentElement.setAttribute("data-theme", saved);
  $("theme-toggle").addEventListener("click", () => {
    const cur = document.documentElement.getAttribute("data-theme");
    const next = cur === "dark" ? "light" : "dark";
    document.documentElement.setAttribute("data-theme", next);
    localStorage.setItem("rbdui-theme", next);
  });
}

/* ---- Routing ---- */
const SCREENS = ["login", "overview", "doctor", "create", "monitor", "history"];

function route(screen) {
  if (!S.session && screen !== "login") screen = "login";
  for (const s of SCREENS) {
    $("screen-" + s).classList.toggle("hidden", s !== screen);
  }
  const loggedIn = Boolean(S.session);
  $("nav").classList.toggle("hidden", !loggedIn);
  $("logout-btn").classList.toggle("hidden", !loggedIn || Boolean(S.session && S.session.no_auth));
  for (const a of document.querySelectorAll("nav a")) {
    a.classList.toggle("active", a.dataset.screen === screen);
  }
  if (location.hash !== "#" + screen && screen !== "login") {
    history.replaceState(null, "", "#" + screen);
  }
  if (screen === "overview") loadOverview();
  if (screen === "create" && !S.images.src.length) loadImages();
  if (screen === "history") loadHistory();
}

window.addEventListener("hashchange", () => {
  const h = (location.hash || "#overview").slice(1);
  if (SCREENS.includes(h) && h !== "login") route(h);
});

/* ---- Session & Login ---- */
async function boot() {
  initTheme();
  try {
    const sess = await api("GET", "/api/session");
    onSession(sess);
    const h = (location.hash || "#overview").slice(1);
    route(SCREENS.includes(h) && h !== "login" ? h : "overview");
  } catch (_) {
    route("login");
  }
}

function onSession(sess) {
  S.session = sess;
  $("app-version").textContent = "v" + (sess.version || "1.0.0");
  $("session-info").textContent = sess.no_auth ? "Operator (no-auth)" : sess.user;
  $("demo-badge").classList.toggle("hidden", !sess.demo);
  updateDoctorDot(sess.doctor_ok);
}

function updateDoctorDot(ok) {
  const d = $("doctor-dot");
  d.className = ok ? "dot-ok" : "dot-none";
}

$("login-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  try {
    const sess = await api("POST", "/api/login", {
      username: $("login-user").value.trim(),
      password: $("login-password").value,
    });
    $("login-password").value = "";
    onSession(sess);
    route("overview");
  } catch (err) {
    flash(err.message, "err");
  }
});

$("logout-btn").addEventListener("click", async () => {
  try { await api("POST", "/api/logout", {}); } catch (_) {}
  S.session = null;
  route("login");
});

/* ---- Overview ---- */
async function loadOverview() {
  try {
    const data = await api("GET", "/api/overview", null, true);
    S.overview = data;
    renderOverview(data);
  } catch (err) {
    flash("Lỗi tải tổng quan: " + err.message, "err");
  }
}

function renderOverview(data) {
  const c = data.counts || {};
  const statsEl = $("ov-stats");
  clearEl(statsEl);
  const cards = [
    ["ĐANG ĐỒNG BỘ", c.running || 0],
    ["CHỜ CUTOVER", c.ready_cutover || 0],
    ["HOÀN THÀNH", c.done || 0],
    ["LỖI / CẦN XỬ LÝ", c.failed || 0],
  ];
  for (const [k, v] of cards) {
    const d = document.createElement("div");
    d.className = "stat";
    d.innerHTML = `<div class="k"></div><div class="v"></div>`;
    d.querySelector(".k").textContent = k;
    d.querySelector(".v").textContent = String(v);
    statsEl.appendChild(d);
  }

  $("active-badge").classList.toggle("hidden", !data.active_job);

  const pairsTb = $("ov-pairs");
  clearEl(pairsTb);
  if (!data.pairs || !data.pairs.length) {
    const tr = document.createElement("tr");
    const td = document.createElement("td");
    td.colSpan = 7;
    td.className = "hint";
    td.textContent = "Chưa có cặp image nào. Nhấn '+ Tạo Migration mới' để bắt đầu.";
    tr.appendChild(td);
    pairsTb.appendChild(tr);
  } else {
    for (const p of data.pairs) {
      const tr = document.createElement("tr");
      const spec = `${p.src_pool}/${p.src_image} → ${p.dst_pool}/${p.dst_image}`;
      const tdSpec = document.createElement("td");
      tdSpec.className = "mono";
      tdSpec.textContent = spec;
      const tdEng = document.createElement("td");
      tdEng.textContent = p.engine || "diff";
      const tdPh = document.createElement("td");
      tdPh.appendChild(phasePill(p.phase));
      const tdPass = document.createElement("td");
      tdPass.textContent = String(p.pass_no || 0);
      const tdDelta = document.createElement("td");
      tdDelta.textContent = fmtBytes(p.last_delta_bytes);
      const tdDt = document.createElement("td");
      tdDt.textContent = p.downtime !== null && p.downtime !== undefined ? p.downtime + "s" : "-";

      const tdAct = document.createElement("td");
      const box = document.createElement("div");
      box.className = "inline";
      if (p.phase === "READY_CUTOVER" || p.phase === "FAILED") {
        const bSync = document.createElement("button");
        bSync.className = "btn small";
        bSync.textContent = "Sync Delta";
        bSync.onclick = () => triggerPairSync(p.key);
        box.appendChild(bSync);

        const bCut = document.createElement("button");
        bCut.className = "btn small primary";
        bCut.textContent = "Cutover";
        bCut.onclick = () => openCutoverDialog(p);
        box.appendChild(bCut);
      }
      if (p.phase !== "DONE") {
        const bAb = document.createElement("button");
        bAb.className = "btn small danger";
        bAb.textContent = "Abort";
        bAb.onclick = () => openAbortDialog(p);
        box.appendChild(bAb);
      }
      tdAct.appendChild(box);
      tr.append(tdSpec, tdEng, tdPh, tdPass, tdDelta, tdDt, tdAct);
      pairsTb.appendChild(tr);
    }
  }

  const sysEl = $("ov-sys");
  clearEl(sysEl);
  const cfg = data.config || {};
  const items = [
    ["Config", cfg.conf_path || "-"],
    ["Pool nguồn", (cfg.src_pools || []).join(", ")],
    ["Pool đích", (cfg.dst_pools || []).join(", ")],
    ["Engine mặc định", `${cfg.engine} (max ${cfg.max_passes} pass, delta <= ${cfg.delta_limit_mb} MB)`],
  ];
  for (const [k, v] of items) {
    const p = document.createElement("p");
    p.className = "hint";
    p.innerHTML = `<strong></strong> <span class="mono"></span>`;
    p.querySelector("strong").textContent = k + ": ";
    p.querySelector("span").textContent = v;
    sysEl.appendChild(p);
  }

  const recTb = $("ov-recent");
  clearEl(recTb);
  for (const j of (data.recent_jobs || []).slice(0, 10)) {
    recTb.appendChild(renderJobRow(j));
  }
}

$("ov-refresh").addEventListener("click", loadOverview);
$("ov-doctor-btn").addEventListener("click", () => { route("doctor"); runDoctor(false); });

/* ---- Doctor ---- */
async function runDoctor(writeCheck) {
  $("doc-summary").textContent = "Đang kiểm tra...";
  try {
    const res = await api("POST", "/api/doctor", { write_check: writeCheck });
    const d = res.data || {};
    updateDoctorDot(Boolean(d.passed));
    const cnt = d.counts || {};
    const sum = $("doc-summary");
    clearEl(sum);
    sum.appendChild(phasePill(d.passed ? "OK" : "FAIL"));
    const span = document.createElement("span");
    span.className = "hint";
    span.textContent = ` OK: ${cnt.ok || 0} · WARN: ${cnt.warn || 0} · FAIL: ${cnt.fail || 0} · INFO: ${cnt.info || 0}`;
    sum.appendChild(span);

    const tb = $("doc-rows");
    clearEl(tb);
    for (const row of d.checks || []) {
      const tr = document.createElement("tr");
      const td1 = document.createElement("td");
      const lvlMap = { OK: "ok", WARN: "warn", FAIL: "fail", INFO: "skip" };
      const p = document.createElement("span");
      p.className = "pill " + (lvlMap[row.level] || "skip");
      p.textContent = row.level;
      td1.appendChild(p);
      const td2 = document.createElement("td");
      td2.className = "mono";
      td2.textContent = row.message;
      tr.append(td1, td2);
      tb.appendChild(tr);
    }
  } catch (err) {
    $("doc-summary").textContent = "Lỗi: " + err.message;
    flash(err.message, "err");
  }
}
$("doc-run").addEventListener("click", () => runDoctor(false));
$("doc-write").addEventListener("click", () => runDoctor(true));

/* ---- Create Migration ---- */
async function loadImages() {
  try {
    const sp = $("cr-src-pool").value || "";
    const dp = $("cr-dst-pool").value || "";
    const q = new URLSearchParams();
    if (sp) q.set("src_pool", sp);
    if (dp) q.set("dst_pool", dp);
    const data = await api("GET", "/api/images?" + q.toString());
    S.images = data;
    populatePoolSelect($("cr-src-pool"), data.src_pools || [], sp);
    populatePoolSelect($("cr-dst-pool"), data.dst_pools || [], dp);
    renderImageRows();
  } catch (err) {
    flash("Lỗi tải image: " + err.message, "err");
  }
}

function populatePoolSelect(sel, pools, current) {
  const prev = current || sel.value;
  clearEl(sel);
  const optAll = document.createElement("option");
  optAll.value = "";
  optAll.textContent = "Tất cả (" + pools.join(", ") + ")";
  sel.appendChild(optAll);
  for (const p of pools) {
    const o = document.createElement("option");
    o.value = p;
    o.textContent = p;
    sel.appendChild(o);
  }
  if (prev && pools.includes(prev)) sel.value = prev;
}

function renderImageRows() {
  const tb = $("cr-rows");
  clearEl(tb);
  const filter = ($("cr-search").value || "").trim().toLowerCase();
  const dstList = S.images.dst || [];

  for (const img of S.images.src || []) {
    if (filter && !img.spec.toLowerCase().includes(filter)) continue;
    const tr = document.createElement("tr");

    // Checkbox
    const tdChk = document.createElement("td");
    const chk = document.createElement("input");
    chk.type = "checkbox";
    chk.checked = S.selected.has(img.spec);
    tdChk.appendChild(chk);

    // Source spec
    const tdSrc = document.createElement("td");
    tdSrc.className = "mono";
    tdSrc.textContent = img.spec;

    const tdSz = document.createElement("td");
    tdSz.textContent = fmtBytes(img.size);

    const tdUsed = document.createElement("td");
    tdUsed.textContent = fmtBytes(img.used_size);

    const tdWatch = document.createElement("td");
    const wp = document.createElement("span");
    wp.className = "pill " + (img.watcher_count > 0 ? "warn" : "ok");
    wp.textContent = img.watcher_count > 0 ? `${img.watcher_count} watcher (Online)` : "0 watcher";
    tdWatch.appendChild(wp);

    const tdFd = document.createElement("td");
    tdFd.textContent = img.fast_diff ? "Có" : "Không";

    // Dest selector
    const tdDst = document.createElement("td");
    const sel = document.createElement("select");
    const existingSel = S.selected.get(img.spec);
    let defaultDst = existingSel ? existingSel.dst : "";
    if (!defaultDst) {
      const samePool = dstList.find((d) => d.spec === img.spec);
      const sameName = dstList.find((d) => d.image === img.image);
      defaultDst = samePool ? samePool.spec : (sameName ? sameName.spec : (dstList[0] ? dstList[0].spec : ""));
    }
    if (!dstList.length) {
      const o = document.createElement("option");
      o.value = "";
      o.textContent = "(Không có image đích)";
      sel.appendChild(o);
    } else {
      for (const d of dstList) {
        const o = document.createElement("option");
        o.value = d.spec;
        o.textContent = `${d.spec} (${fmtBytes(d.size)})`;
        sel.appendChild(o);
      }
      if (defaultDst) sel.value = defaultDst;
    }
    tdDst.appendChild(sel);

    // Plan result cell
    const tdPlan = document.createElement("td");
    const pr = S.planRows.get(img.spec);
    if (pr) {
      tdPlan.appendChild(phasePill(pr.passed ? "OK" : "FAIL"));
      const list = document.createElement("div");
      list.className = "plan-list";
      for (const ch of pr.checks || []) {
        if (ch.level === "FAIL" || ch.level === "WARN") {
          const line = document.createElement("span");
          line.className = ch.level === "FAIL" ? "pill fail" : "pill warn";
          line.textContent = ch.message;
          list.appendChild(line);
        }
      }
      tdPlan.appendChild(list);
    } else {
      tdPlan.textContent = "-";
    }

    chk.addEventListener("change", () => {
      if (chk.checked) {
        S.selected.set(img.spec, { src: img.spec, dst: sel.value });
      } else {
        S.selected.delete(img.spec);
      }
      S.planRows.delete(img.spec);
      updateCreateControls();
    });
    sel.addEventListener("change", () => {
      if (S.selected.has(img.spec)) {
        S.selected.set(img.spec, { src: img.spec, dst: sel.value });
      }
      S.planRows.delete(img.spec);
      updateCreateControls();
    });

    tr.append(tdChk, tdSrc, tdSz, tdUsed, tdWatch, tdFd, tdDst, tdPlan);
    tb.appendChild(tr);
  }
  updateCreateControls();
}

function updateCreateControls() {
  const n = S.selected.size;
  $("cr-sel-summary").textContent = n ? `Đã chọn ${n} cặp image.` : "Chưa chọn image nào.";
  $("cr-plan-btn").disabled = n === 0;
  let allPlannedOk = n > 0;
  for (const [k] of S.selected) {
    const r = S.planRows.get(k);
    if (!r || !r.passed) { allPlannedOk = false; break; }
  }
  $("cr-start-btn").disabled = !allPlannedOk;
}

function currentOptions() {
  return {
    engine: $("cr-engine").value,
    max_passes: Number($("cr-max-passes").value || 5),
    delta_limit_mb: Number($("cr-delta-limit").value || 64),
    bwlimit_mbps: Number($("cr-bwlimit").value || 0),
    verify: $("cr-verify").value,
    allow_resize: $("cr-allow-resize").checked,
    keep_final_snap: $("cr-keep-snap").checked,
  };
}

$("cr-load").addEventListener("click", loadImages);
$("cr-search").addEventListener("input", renderImageRows);
$("cr-check-all").addEventListener("change", (e) => {
  const on = e.target.checked;
  if (!on) S.selected.clear();
  else {
    for (const img of S.images.src || []) {
      const same = (S.images.dst || []).find((d) => d.spec === img.spec) || (S.images.dst || []).find((d) => d.image === img.image);
      if (same) S.selected.set(img.spec, { src: img.spec, dst: same.spec });
    }
  }
  S.planRows.clear();
  renderImageRows();
});

$("cr-plan-btn").addEventListener("click", async () => {
  const pairs = Array.from(S.selected.values());
  if (!pairs.length) return;
  try {
    const res = await api("POST", "/api/plan", { pairs, options: currentOptions() });
    S.planRows.clear();
    for (const r of res.rows || []) {
      S.planRows.set(r.pair.src_spec, r);
    }
    renderImageRows();
    flash(res.all_passed ? "Plan đạt OK cho tất cả cặp đã chọn." : "Có cặp FAIL trong Plan, kiểm tra chi tiết.", res.all_passed ? "okm" : "err");
  } catch (err) {
    flash("Lỗi Plan: " + err.message, "err");
  }
});

$("cr-start-btn").addEventListener("click", async () => {
  const pairs = Array.from(S.selected.values());
  const action = $("cr-action").value;
  try {
    const res = await api("POST", "/api/jobs", { action, pairs, options: currentOptions() });
    if (res.jobs && res.jobs.length) {
      openMonitor(res.jobs[0].id);
    }
  } catch (err) {
    flash("Không thể bắt đầu: " + err.message, "err");
  }
});

/* ---- Monitor & SSE ---- */
function openMonitor(jobId) {
  S.currentJobId = jobId;
  S.logEntries = [];
  $("mon-log").textContent = "";
  route("monitor");
  connectSSE(jobId);
}

function connectSSE(jobId) {
  if (S.sse) { S.sse.close(); S.sse = null; }
  const es = new EventSource(`/api/jobs/${jobId}/stream`);
  S.sse = es;

  es.addEventListener("state", (e) => {
    const job = JSON.parse(e.data);
    renderJobState(job);
  });
  es.addEventListener("line", (e) => {
    const d = JSON.parse(e.data);
    S.logEntries.push({ kind: "line", t: d.t, text: d.text });
    renderLogs();
  });
  es.addEventListener("progress", (e) => {
    const d = JSON.parse(e.data);
    S.logEntries.push({ kind: "event", t: d.t, text: JSON.stringify(d.event) });
    renderLogs();
  });
  es.addEventListener("end", () => {
    es.close();
    S.sse = null;
    loadOverview();
  });
}

function renderJobState(job) {
  S.currentJob = job;
  S.currentPairKey = job.pair_key;
  $("mon-title").textContent = `${job.src} → ${job.dst}`;
  $("mon-sub").textContent = `Job ${job.id} · Hành động: ${job.action} · Operator: ${job.operator}`;
  $("mon-download-log").href = `/api/jobs/${job.id}/log`;

  const active = job.state === "RUNNING" || job.state === "QUEUED";
  $("mon-cancel-btn").classList.toggle("hidden", !active);
  $("mon-kill-btn").classList.toggle("hidden", !active);

  const stEl = $("mon-state");
  clearEl(stEl);
  stEl.appendChild(phasePill(job.state));
  $("mon-pass").textContent = String(job.pass_no || 0);
  $("mon-delta").textContent = fmtBytes(job.last_delta_bytes);
  $("mon-downtime").textContent = job.downtime !== null && job.downtime !== undefined ? job.downtime + "s" : "-";

  const pct = Number(job.pct || 0);
  $("mon-bar").style.width = pct + "%";
  $("mon-progress-meta").textContent = `${pct}% · ${fmtBytes(job.transferred_bytes)} / ${fmtBytes(job.total_bytes)} · ${job.mbps || 0} MB/s` + (job.eta_s ? ` · ETA ${job.eta_s}s` : "");

  // Phase stepper
  const ph = (job.phase || "").toLowerCase();
  const order = ["presync", "ready_cutover", "cutover", "done"];
  const idx = order.indexOf(ph === "sync" ? "ready_cutover" : ph);
  for (const el of $("mon-phases").querySelectorAll("span")) {
    const pIdx = order.indexOf(el.dataset.phase);
    el.classList.remove("active", "done");
    if (idx >= 0) {
      if (pIdx < idx || (ph === "done" && pIdx === idx)) el.classList.add("done");
      else if (pIdx === idx) el.classList.add("active");
    }
  }

  // Pass history table
  const tb = $("mon-passes");
  clearEl(tb);
  for (const p of job.passes || []) {
    const tr = document.createElement("tr");
    tr.innerHTML = `<td></td><td></td><td class="mono"></td><td></td><td></td><td></td><td></td>`;
    const tds = tr.children;
    tds[0].textContent = String(p.pass_no);
    tds[1].textContent = p.kind;
    tds[2].textContent = p.snap;
    tds[3].textContent = fmtBytes(p.delta_bytes);
    tds[4].textContent = fmtBytes(p.transferred_bytes);
    tds[5].textContent = p.seconds + "s";
    tds[6].textContent = p.mbps + " MB/s";
    tb.appendChild(tr);
  }

  // Cutover panel visibility
  const showCut = (ph === "ready_cutover") && !active && Boolean(job.pair_key);
  $("mon-cutover-card").classList.toggle("hidden", !showCut);
  if (showCut) refreshWatchers();
}

async function refreshWatchers() {
  if (!S.currentPairKey) return;
  try {
    const w = await api("GET", `/api/pairs/${S.currentPairKey}/watchers`, null, true);
    const pill = $("mon-watcher-pill");
    const cnt = w.src ? w.src.count : 0;
    S.demoWatcherActive = cnt > 0;
    pill.className = "pill " + (cnt === 0 ? "ok" : "warn");
    pill.textContent = cnt === 0 ? "0 watcher — Sẵn sàng Cutover" : `${cnt} watcher đang kết nối nguồn`;
    $("mon-demo-toggle-watcher").classList.toggle("hidden", !(S.session && S.session.demo));
    return w;
  } catch (_) {}
  return null;
}

$("mon-check-watcher").addEventListener("click", refreshWatchers);
$("mon-demo-toggle-watcher").addEventListener("click", async () => {
  if (!S.currentJob) return;
  try {
    await api("POST", "/api/demo/watchers", { spec: S.currentJob.src, active: !S.demoWatcherActive });
    await refreshWatchers();
    flash("Đã cập nhật trạng thái watcher mô phỏng.", "info");
  } catch (err) {
    flash(err.message, "err");
  }
});

$("mon-sync-delta").addEventListener("click", () => triggerPairSync(S.currentPairKey));
$("mon-cutover-open").addEventListener("click", () => openCutoverDialog({
  key: S.currentPairKey,
  src_pool: S.currentJob.src.split("/")[0],
  src_image: S.currentJob.src.split("/")[1],
  dst_pool: S.currentJob.dst.split("/")[0],
  dst_image: S.currentJob.dst.split("/")[1],
}));
$("mon-abort-open").addEventListener("click", () => openAbortDialog({
  key: S.currentPairKey,
  src_image: S.currentJob.src.split("/")[1],
}));

$("mon-cancel-btn").addEventListener("click", async () => {
  if (!S.currentJobId) return;
  await api("POST", `/api/jobs/${S.currentJobId}/cancel`, { force: false });
  flash("Đã gửi tín hiệu hủy job.", "info");
});
$("mon-kill-btn").addEventListener("click", async () => {
  if (!S.currentJobId) return;
  await api("POST", `/api/jobs/${S.currentJobId}/cancel`, { force: true });
  flash("Đã buộc dừng job (SIGKILL).", "info");
});

function renderLogs() {
  const mode = $("mon-log-filter").value;
  const q = ($("mon-log-search").value || "").trim().toLowerCase();
  const outLines = [];
  for (const e of S.logEntries) {
    if (mode === "events" && e.kind !== "event") continue;
    if (mode === "warn" && !/WARN|ERROR|FAIL/i.test(e.text)) continue;
    if (q && !e.text.toLowerCase().includes(q)) continue;
    outLines.push(`[${e.t}] ${e.kind === "event" ? "@@ " : ""}${e.text}`);
  }
  const pre = $("mon-log");
  pre.textContent = outLines.join("\n");
  if ($("mon-autoscroll").checked) pre.scrollTop = pre.scrollHeight;
}
$("mon-log-filter").addEventListener("change", renderLogs);
$("mon-log-search").addEventListener("input", renderLogs);

async function triggerPairSync(key) {
  try {
    const res = await api("POST", `/api/pairs/${key}/sync`, {});
    if (res.jobs && res.jobs.length) openMonitor(res.jobs[0].id);
  } catch (err) {
    flash("Lỗi Sync Delta: " + err.message, "err");
  }
}

/* ---- Cutover & Abort Dialogs ---- */
let dlgPair = null;

async function openCutoverDialog(pair) {
  dlgPair = pair;
  const srcName = pair.src_image;
  $("dlg-cut-expect").textContent = srcName;
  $("dlg-cut-confirm").value = "";
  $("dlg-cut-force").checked = false;
  $("dlg-cut-go").disabled = true;
  $("dlg-cut-info").textContent = `Cặp: ${pair.src_pool}/${srcName} → ${pair.dst_pool}/${pair.dst_image}`;
  $("dlg-cut-warn").classList.add("hidden");
  $("dlg-cut-force-wrap").classList.add("hidden");
  $("dlg-cutover").showModal();

  try {
    const w = await api("GET", `/api/pairs/${pair.key}/watchers`);
    if (w.src && w.src.count > 0) {
      $("dlg-cut-warn").textContent = `Cảnh báo: Image nguồn đang có ${w.src.count} watcher hoạt động! Hãy tắt VM nguồn trước hoặc bật tùy chọn force-online.`;
      $("dlg-cut-warn").classList.remove("hidden");
      $("dlg-cut-force-wrap").classList.remove("hidden");
    }
  } catch (_) {}
}

$("dlg-cut-confirm").addEventListener("input", () => {
  $("dlg-cut-go").disabled = $("dlg-cut-confirm").value.trim() !== $("dlg-cut-expect").textContent;
});
$("dlg-cut-cancel").addEventListener("click", () => $("dlg-cutover").close());
$("dlg-cut-go").addEventListener("click", async () => {
  if (!dlgPair) return;
  try {
    const res = await api("POST", `/api/pairs/${dlgPair.key}/cutover`, {
      confirm_name: $("dlg-cut-confirm").value.trim(),
      verify: $("dlg-cut-verify").value,
      bwlimit_mbps: Number($("dlg-cut-bw").value || 0),
      force_online: $("dlg-cut-force").checked,
    });
    $("dlg-cutover").close();
    if (res.jobs && res.jobs.length) openMonitor(res.jobs[0].id);
  } catch (err) {
    flash("Cutover lỗi: " + err.message, "err");
  }
});

function openAbortDialog(pair) {
  dlgPair = pair;
  $("dlg-ab-expect").textContent = pair.src_image;
  $("dlg-ab-confirm").value = "";
  $("dlg-ab-go").disabled = true;
  $("dlg-abort").showModal();
}
$("dlg-ab-confirm").addEventListener("input", () => {
  $("dlg-ab-go").disabled = $("dlg-ab-confirm").value.trim() !== $("dlg-ab-expect").textContent;
});
$("dlg-ab-cancel").addEventListener("click", () => $("dlg-abort").close());
$("dlg-ab-go").addEventListener("click", async () => {
  if (!dlgPair) return;
  try {
    const res = await api("POST", `/api/pairs/${dlgPair.key}/abort`, {
      confirm_name: $("dlg-ab-confirm").value.trim(),
    });
    $("dlg-abort").close();
    if (res.jobs && res.jobs.length) openMonitor(res.jobs[0].id);
  } catch (err) {
    flash("Abort lỗi: " + err.message, "err");
  }
});

/* ---- History ---- */
function renderJobRow(j, withOperator = false) {
  const tr = document.createElement("tr");
  const cells = [
    j.id,
    j.action,
    `${j.src} → ${j.dst}`,
  ];
  if (withOperator) cells.push(j.operator);
  for (const val of cells) {
    const td = document.createElement("td");
    if (val === j.id || val.includes("→")) td.className = "mono";
    td.textContent = val;
    tr.appendChild(td);
  }
  const tdSt = document.createElement("td");
  tdSt.appendChild(phasePill(j.state));
  tr.appendChild(tdSt);

  const tdPass = document.createElement("td");
  tdPass.textContent = String(j.pass_no || 0);
  tr.appendChild(tdPass);

  if (withOperator) {
    const tdD = document.createElement("td");
    tdD.textContent = fmtBytes(j.last_delta_bytes);
    tr.appendChild(tdD);
  }

  const tdDt = document.createElement("td");
  tdDt.textContent = j.downtime !== null && j.downtime !== undefined ? j.downtime + "s" : "-";
  tr.appendChild(tdDt);

  const tdTime = document.createElement("td");
  tdTime.className = "small";
  tdTime.textContent = j.t_start || j.t_create || "-";
  tr.appendChild(tdTime);

  const tdBtn = document.createElement("td");
  const btn = document.createElement("button");
  btn.className = "btn small";
  btn.textContent = "Xem";
  btn.onclick = () => openMonitor(j.id);
  tdBtn.appendChild(btn);
  tr.appendChild(tdBtn);
  return tr;
}

async function loadHistory() {
  try {
    const q = new URLSearchParams();
    if ($("hist-q").value.trim()) q.set("q", $("hist-q").value.trim());
    if ($("hist-state").value) q.set("state", $("hist-state").value);
    const data = await api("GET", "/api/jobs?" + q.toString());
    const tb = $("hist-rows");
    clearEl(tb);
    for (const j of data.jobs || []) {
      tb.appendChild(renderJobRow(j, true));
    }
  } catch (err) {
    flash("Lỗi tải lịch sử: " + err.message, "err");
  }
}
$("hist-reload").addEventListener("click", loadHistory);

boot();
