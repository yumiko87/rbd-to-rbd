"""Job/Batch manager running 'rbd-migrate' subprocesses and streaming live SSE progress."""
import json
import os
import secrets
import subprocess
import sys
import threading
import time

from rbdmig import config as rbd_config
from rbdmig import contract, doctor, engine, proc, state
from rbdmig.util import pair_key, parse_image_spec

from .common import JOB_ID_RE, Reject, scrub, scrub_obj, utc

MAX_MEM_ENTRIES = 5000


def _cli_base(conf_path):
    return [sys.executable, "-m", "rbdmig", "--conf", conf_path]


def _cli_env(conf_path):
    env = dict(os.environ)
    env["RBDMIG_CONF"] = conf_path
    repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    existing_pp = env.get("PYTHONPATH", "")
    if repo_root not in existing_pp.split(os.pathsep):
        env["PYTHONPATH"] = repo_root + (os.pathsep + existing_pp if existing_pp else "")
    return env


class Job:
    FIELDS = (
        "id", "batch", "action", "src", "dst", "pair_key", "operator", "state",
        "phase", "rc", "t_create", "t_start", "t_end", "downtime", "pass_no",
        "last_delta_bytes", "pct", "mbps", "transferred_bytes", "total_bytes",
        "eta_s", "passes", "options", "error",
    )

    def __init__(self, jid, batch, action, src, dst, key, operator, options):
        self.id = jid
        self.batch = batch
        self.action = action
        self.src = src
        self.dst = dst
        self.pair_key = key
        self.operator = operator
        self.state = "QUEUED"
        self.phase = "queued"
        self.rc = None
        self.t_create = utc()
        self.t_start = None
        self.t_end = None
        self.downtime = None
        self.pass_no = 0
        self.last_delta_bytes = 0
        self.pct = 0
        self.mbps = 0.0
        self.transferred_bytes = 0
        self.total_bytes = 0
        self.eta_s = 0
        self.passes = []
        self.options = dict(options or {})
        self.error = ""
        self.entries = []  # list of {"seq": int, "kind": "line"|"event", "t": utc, ...}
        self._seq = 0
        self.proc = None
        self.cancel_requested = False

    def to_dict(self):
        return {k: getattr(self, k) for k in self.FIELDS}

    @classmethod
    def from_dict(cls, data):
        obj = cls(
            data["id"],
            data.get("batch", ""),
            data.get("action", ""),
            data.get("src", ""),
            data.get("dst", ""),
            data.get("pair_key", ""),
            data.get("operator", ""),
            data.get("options", {}),
        )
        for k in cls.FIELDS:
            if k in data:
                setattr(obj, k, data[k])
        return obj


class JobManager:
    def __init__(self, conf_path, data_dir):
        self.conf_path = conf_path
        self.data_dir = data_dir
        self.jobs_dir = os.path.join(data_dir, "jobs")
        self.logs_dir = os.path.join(data_dir, "logs")
        os.makedirs(self.jobs_dir, mode=0o750, exist_ok=True)
        os.makedirs(self.logs_dir, mode=0o750, exist_ok=True)

        self.mu = threading.Lock()
        self.cond = threading.Condition(self.mu)
        self.jobs = {}       # id -> Job
        self.order = []      # newest first
        self.queue = []      # pending Job objects
        self.active_job = None
        self.stop_after_current = False
        self._load_existing()

        self._worker = threading.Thread(target=self._worker_loop, name="rbdui-worker", daemon=True)
        self._worker.start()

    def _load_existing(self):
        loaded = []
        for fn in os.listdir(self.jobs_dir):
            if not fn.endswith(".json"):
                continue
            p = os.path.join(self.jobs_dir, fn)
            try:
                with open(p, encoding="utf-8") as f:
                    data = json.load(f)
                job = Job.from_dict(data)
                if job.state in ("QUEUED", "RUNNING"):
                    job.state = "FAIL"
                    job.error = "interrupted by service restart"
                    job.t_end = job.t_end or utc()
                loaded.append(job)
            except (OSError, ValueError, KeyError):
                continue
        loaded.sort(key=lambda j: j.t_create or "", reverse=True)
        for j in loaded:
            self.jobs[j.id] = j
            self.order.append(j.id)

    def _save_job(self, job):
        p = os.path.join(self.jobs_dir, job.id + ".json")
        tmp = "%s.tmp.%d" % (p, os.getpid())
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(job.to_dict(), f, ensure_ascii=False, indent=2, sort_keys=True)
        os.replace(tmp, p)

    def _append_log_file(self, job, text):
        p = os.path.join(self.logs_dir, job.id + ".log")
        try:
            with open(p, "a", encoding="utf-8") as f:
                f.write(text + "\n")
        except OSError:
            pass

    def _push_entry(self, job, kind, payload):
        with self.mu:
            job._seq += 1
            entry = {"seq": job._seq, "kind": kind, "t": utc()}
            entry.update(payload)
            job.entries.append(entry)
            if len(job.entries) > MAX_MEM_ENTRIES:
                job.entries = job.entries[-MAX_MEM_ENTRIES:]
            if kind == "line":
                self._append_log_file(job, "[%s] %s" % (entry["t"], payload.get("text", "")))
            else:
                self._append_log_file(job, "[%s] @@ %s" % (entry["t"], json.dumps(payload.get("event", {}))))
            self.cond.notify_all()

    def load_cfg(self):
        return rbd_config.load(conf_override=self.conf_path)

    def run_doctor(self, write_check=False):
        cfg = self.load_cfg()
        # Capture human lines cleanly via subprocess JSON mode for isolation
        args = _cli_base(self.conf_path) + ["doctor", "--json"]
        if write_check:
            args.append("--write-check")
        res = proc.run(args, env=_cli_env(self.conf_path), capture=True, stderr=proc.CAPTURE, timeout=120)
        try:
            data = json.loads(res.stdout)
        except ValueError:
            # Fallback in-process if subprocess had issues
            data = doctor.run_doctor(cfg, write_check=write_check)
        return {"data": data, "stderr": scrub(res.stderr), "rc": res.rc}

    def list_images(self, side="both", src_pool=None, dst_pool=None):
        cfg = self.load_cfg()
        return engine.list_images(cfg, side=side, src_pool=src_pool, dst_pool=dst_pool, include_status=True)

    def plan_pairs(self, pairs, options):
        cfg = self.load_cfg()
        opts = engine.RunOpts.from_cfg(cfg, **options)
        rows = []
        for p in pairs:
            res = engine.plan_pair(cfg, p["src"], p["dst"], opts=opts, emit_lines=False)
            rows.append(res)
        return {"rows": rows, "all_passed": all(r["passed"] for r in rows)}

    def check_watchers(self, src_spec, dst_spec=None):
        cfg = self.load_cfg()
        return engine.check_watchers(cfg, src_spec, dst_spec)

    def get_overview(self):
        cfg = self.load_cfg()
        st = engine.status_all(cfg)
        with self.mu:
            jobs = [self.jobs[jid].to_dict() for jid in self.order[:20]]
            active = self.active_job.to_dict() if self.active_job else None
            queued = len(self.queue)
            all_jobs = [self.jobs[jid] for jid in self.order]
            counts = {
                "running": 1 if self.active_job else 0,
                "queued": queued,
                "ready_cutover": sum(1 for p in st["pairs"] if p.get("phase") == contract.PHASE_READY_CUTOVER),
                "done": sum(1 for p in st["pairs"] if p.get("phase") == contract.PHASE_DONE),
                "failed": sum(1 for p in st["pairs"] if p.get("phase") == contract.PHASE_FAILED),
                "jobs_ok": sum(1 for j in all_jobs if j.state == "OK"),
                "jobs_fail": sum(1 for j in all_jobs if j.state == "FAIL"),
            }
        return {
            "config": {
                "conf_path": cfg.conf_path,
                "src_pools": cfg.src_pools(),
                "dst_pools": cfg.dst_pools(),
                "engine": cfg.SYNC_ENGINE,
                "concurrency": int(cfg.CONCURRENCY),
                "whole_object": cfg.DIFF_WHOLE_OBJECT,
                "max_passes": int(cfg.MAX_PASSES),
                "delta_limit_mb": int(cfg.DELTA_LIMIT_MB),
                "bwlimit_mbps": int(cfg.BW_LIMIT_MBPS),
                "verify": cfg.VERIFY_MODE,
            },
            "counts": counts,
            "pairs": st["pairs"],
            "active_job": active,
            "recent_jobs": jobs,
            "lock_holder": st["lock_holder"],
        }

    def start_batch(self, action, pairs, options, operator):
        if action not in ("presync", "migrate", "sync", "cutover", "abort"):
            raise Reject(400, "unsupported action %r" % action)
        cfg = self.load_cfg()
        batch_id = secrets.token_hex(8)
        created = []
        with self.mu:
            self.stop_after_current = False
            for p in pairs:
                sp, si = parse_image_spec(p["src"], cfg.SRC_RBD_POOL)
                dp, di = parse_image_spec(p["dst"], cfg.DST_RBD_POOL)
                key = p.get("pair_key") or pair_key(sp, si, dp, di)
                jid = secrets.token_hex(8)
                job = Job(jid, batch_id, action, "%s/%s" % (sp, si), "%s/%s" % (dp, di), key, operator, options)
                self.jobs[jid] = job
                self.order.insert(0, jid)
                self.queue.append(job)
                self._save_job(job)
                created.append(job.to_dict())
            self.cond.notify_all()
        return {"batch": batch_id, "jobs": created}

    def start_pair_action(self, key, action, options, operator):
        cfg = self.load_cfg()
        st_dir = state.StateDir(key, cfg.STATE_ROOT)
        st = st_dir.read_state()
        if not st:
            raise Reject(404, "unknown migration pair %r" % key)
        pair = {
            "src": "%s/%s" % (st["src_pool"], st["src_image"]),
            "dst": "%s/%s" % (st["dst_pool"], st["dst_image"]),
            "pair_key": key,
        }
        return self.start_batch(action, [pair], options, operator)

    def _build_argv(self, job):
        base = _cli_base(self.conf_path)
        o = job.options or {}
        if job.action in ("presync", "migrate"):
            argv = base + [job.action, job.src, job.dst, "--progress-json"]
            if o.get("engine"):
                argv += ["--engine", o["engine"]]
            if o.get("concurrency") is not None:
                argv += ["--concurrency", str(o["concurrency"])]
            if o.get("whole_object"):
                argv += ["--whole-object", o["whole_object"]]
            if o.get("target_downtime_s") is not None:
                argv += ["--target-downtime", str(o["target_downtime_s"])]
            if o.get("max_passes") is not None:
                argv += ["--max-passes", str(o["max_passes"])]
            if o.get("delta_limit_mb") is not None:
                argv += ["--delta-limit", str(o["delta_limit_mb"])]
            if o.get("bwlimit_mbps") is not None:
                argv += ["--bwlimit", str(o["bwlimit_mbps"])]
            if o.get("allow_resize"):
                argv.append("--allow-resize")
            if o.get("verify"):
                argv += ["--verify", o["verify"]]
            if job.action == "migrate":
                if o.get("keep_final_snap"):
                    argv.append("--keep-final-snap")
                if o.get("force_online"):
                    argv.append("--force-online")
            return argv

        if job.action == "sync":
            argv = base + ["sync", job.pair_key, "--progress-json"]
            if o.get("bwlimit_mbps") is not None:
                argv += ["--bwlimit", str(o["bwlimit_mbps"])]
            return argv

        if job.action == "cutover":
            argv = base + ["cutover", job.pair_key, "--progress-json"]
            if o.get("verify"):
                argv += ["--verify", o["verify"]]
            if o.get("bwlimit_mbps") is not None:
                argv += ["--bwlimit", str(o["bwlimit_mbps"])]
            if o.get("keep_final_snap"):
                argv.append("--keep-final-snap")
            if o.get("force_online"):
                argv.append("--force-online")
            return argv

        if job.action == "abort":
            return base + ["abort", job.pair_key, "--json"]

        raise ValueError("unexpected action %r" % job.action)

    def _handle_progress_event(self, job, ev):
        name = ev.get("event")
        with self.mu:
            if name == "phase":
                job.phase = ev.get("name") or job.phase
            elif name == "pass_start":
                job.pass_no = ev.get("pass_no") or job.pass_no
                job.last_delta_bytes = ev.get("delta_bytes") or 0
                job.total_bytes = ev.get("delta_bytes") or 0
                job.transferred_bytes = 0
                job.pct = 0
            elif name == "copy":
                job.pct = ev.get("pct", job.pct)
                job.mbps = ev.get("mbps", job.mbps)
                job.transferred_bytes = ev.get("transferred_bytes", job.transferred_bytes)
                job.total_bytes = ev.get("total_bytes", job.total_bytes)
                job.eta_s = ev.get("eta_s", job.eta_s)
            elif name == "blocksync":
                job.pct = ev.get("pct", job.pct)
                job.pass_no = ev.get("pass_no", job.pass_no)
            elif name == "pass_done":
                job.passes.append(ev)
                job.last_delta_bytes = ev.get("delta_bytes", job.last_delta_bytes)
                job.mbps = ev.get("mbps", job.mbps)
                job.pct = 100
            elif name == "downtime":
                job.downtime = ev.get("total", job.downtime)
            elif name == "result":
                if ev.get("downtime") is not None:
                    job.downtime = ev["downtime"]
                if ev.get("last_delta_bytes") is not None:
                    job.last_delta_bytes = ev["last_delta_bytes"]
            self.cond.notify_all()
        self._push_entry(job, "event", {"event": scrub_obj(ev)})

    def _run_job(self, job):
        argv = self._build_argv(job)
        with self.mu:
            job.state = "RUNNING"
            job.phase = "starting"
            job.t_start = utc()
            self._save_job(job)
            self.cond.notify_all()

        p = subprocess.Popen(
            argv,
            env=_cli_env(self.conf_path),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            errors="replace",
            start_new_session=(sys.platform != "win32"),
        )
        with self.mu:
            job.proc = p

        def read_stderr():
            try:
                for line in p.stderr:
                    txt = scrub(line.rstrip("\r\n"))
                    if txt:
                        self._push_entry(job, "line", {"text": txt})
            except Exception:
                pass

        t_err = threading.Thread(target=read_stderr, daemon=True)
        t_err.start()

        try:
            for line in p.stdout:
                raw = line.rstrip("\r\n")
                if raw.startswith(contract.PROGRESS_PREFIX):
                    try:
                        ev = json.loads(raw[len(contract.PROGRESS_PREFIX):])
                        self._handle_progress_event(job, ev)
                        continue
                    except ValueError:
                        pass
                txt = scrub(raw)
                if txt:
                    self._push_entry(job, "line", {"text": txt})
        finally:
            t_err.join(timeout=5)
            rc = p.wait()
            for stream in (p.stdout, p.stderr):
                if stream is not None:
                    try:
                        stream.close()
                    except OSError:
                        pass

        with self.mu:
            job.proc = None
            job.rc = rc
            job.t_end = utc()
            if job.cancel_requested:
                job.state = "CANCELLED"
                job.phase = "cancelled"
            elif rc == 0:
                job.state = "OK"
                job.pct = 100
            else:
                job.state = "FAIL"
                if rc == contract.EXIT_WATCHER_ACTIVE:
                    job.error = "Source image still has active watchers (stop client/VM before cutover)"
                elif not job.error:
                    job.error = "Exited with code %d" % rc
            self._save_job(job)
            self.cond.notify_all()

    def _worker_loop(self):
        while True:
            with self.mu:
                while not self.queue:
                    self.cond.wait(timeout=1.0)
                if self.stop_after_current:
                    for qj in self.queue:
                        qj.state = "CANCELLED"
                        qj.t_end = utc()
                        self._save_job(qj)
                    self.queue.clear()
                    self.stop_after_current = False
                    self.cond.notify_all()
                    continue
                job = self.queue.pop(0)
                if job.cancel_requested:
                    job.state = "CANCELLED"
                    job.t_end = utc()
                    self._save_job(job)
                    self.cond.notify_all()
                    continue
                self.active_job = job

            try:
                self._run_job(job)
            except Exception as e:
                with self.mu:
                    job.state = "FAIL"
                    job.error = str(e)
                    job.t_end = utc()
                    self._save_job(job)
            finally:
                with self.mu:
                    self.active_job = None
                    self.cond.notify_all()

    def cancel_job(self, jid, force=False):
        with self.mu:
            job = self.jobs.get(jid)
            if not job:
                raise Reject(404, "unknown job %r" % jid)
            job.cancel_requested = True
            if job.state == "QUEUED":
                job.state = "CANCELLED"
                job.t_end = utc()
                self._save_job(job)
                self.cond.notify_all()
                return job.to_dict()
            p = job.proc
        if p is not None and p.poll() is None:
            if force:
                p.kill()
            else:
                proc.stop(p, grace=5)
        with self.mu:
            return job.to_dict()

    def list_jobs(self, q="", state_filter="", action="", offset=0, limit=50):
        q = (q or "").strip().lower()
        states = {s for s in (state_filter or "").split(",") if s}
        with self.mu:
            matched = []
            for jid in self.order:
                j = self.jobs[jid]
                if action and j.action != action:
                    continue
                if states and j.state not in states:
                    continue
                if q and not any(q in str(x or "").lower() for x in (j.id, j.batch, j.src, j.dst, j.pair_key, j.operator)):
                    continue
                matched.append(j.to_dict())
            total = len(matched)
            active = self.active_job.to_dict() if self.active_job else None
            return {"jobs": matched[offset:offset + limit], "total": total, "active": active}

    def get_job(self, jid):
        if not JOB_ID_RE.match(jid or ""):
            raise Reject(404, "invalid job id")
        with self.mu:
            j = self.jobs.get(jid)
            if not j:
                raise Reject(404, "job not found")
            return j.to_dict()

    def get_job_log(self, jid):
        self.get_job(jid)
        p = os.path.join(self.logs_dir, jid + ".log")
        if os.path.isfile(p):
            with open(p, encoding="utf-8", errors="replace") as f:
                return f.read()
        with self.mu:
            j = self.jobs[jid]
            lines = []
            for e in j.entries:
                if e["kind"] == "line":
                    lines.append("[%s] %s" % (e["t"], e.get("text", "")))
                else:
                    lines.append("[%s] @@ %s" % (e["t"], json.dumps(e.get("event", {}))))
            return "\n".join(lines) + ("\n" if lines else "")

    def stream_job(self, jid, from_seq=0):
        """Generator yielding (event_name, data_dict, event_id) for SSE."""
        job = None
        with self.mu:
            job = self.jobs.get(jid)
            if not job:
                raise Reject(404, "job not found")
            yield ("state", job.to_dict(), None)

        cursor = int(from_seq or 0)
        last_state_sent = None
        while True:
            batch = []
            done = False
            snap = None
            with self.mu:
                for e in job.entries:
                    if e["seq"] > cursor:
                        batch.append(e)
                        cursor = e["seq"]
                snap = job.to_dict()
                done = job.state in ("OK", "FAIL", "CANCELLED")
                if not batch and not done:
                    self.cond.wait(timeout=10.0)
                    for e in job.entries:
                        if e["seq"] > cursor:
                            batch.append(e)
                            cursor = e["seq"]
                    snap = job.to_dict()
                    done = job.state in ("OK", "FAIL", "CANCELLED")

            for e in batch:
                if e["kind"] == "line":
                    yield ("line", {"n": e["seq"], "t": e["t"], "text": e.get("text", "")}, e["seq"])
                else:
                    yield ("progress", {"n": e["seq"], "t": e["t"], "event": e.get("event", {})}, e["seq"])

            state_sig = (snap["state"], snap["phase"], snap["pct"], snap["pass_no"], snap["downtime"], len(snap["passes"]))
            if state_sig != last_state_sent:
                last_state_sent = state_sig
                yield ("state", snap, None)

            if done:
                yield ("end", {"rc": snap["rc"], "state": snap["state"]}, None)
                return
            if not batch:
                yield ("ping", None, None)
