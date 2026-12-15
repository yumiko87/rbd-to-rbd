"""Web UI HTTP + SSE server ('rbd-ui')."""
import argparse
import csv
import hmac
import io
import json
import os
import re
import secrets
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

from . import __version__, auth, demo, sim
from .common import (JOB_ID_RE, MAX_BODY, Audit, Reject, check_pair_key, check_pool, dumps, validate_options,
                     validate_pairs)
from .manager import JobManager

COOKIE = "rbdui_session"
STATIC = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/index.html": ("index.html", "text/html; charset=utf-8"),
    "/app.js": ("app.js", "text/javascript; charset=utf-8"),
    "/app.css": ("app.css", "text/css; charset=utf-8"),
}
CSP = ("default-src 'self'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self'; "
       "object-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'")

JOB_PATH = re.compile(r"^/api/jobs/([0-9a-f]{16})(/stream|/log|/cancel)?\Z")
PAIR_PATH = re.compile(r"^/api/pairs/([A-Za-z0-9][A-Za-z0-9._-]{0,200})/(sync|cutover|abort|watchers)\Z")
FAIL_WINDOW, FAIL_MAX, LOCK_FOR = 600, 5, 900
HASH_LOCK = threading.Lock()
CSV_COLS = ("id", "batch", "action", "src", "dst", "pair_key", "operator", "state", "phase",
            "pass_no", "last_delta_bytes", "downtime", "rc", "t_create", "t_start", "t_end")


class ApiError(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status
        self.message = message


class Session:
    def __init__(self, user, stamp=None):
        self.user = user
        self.secret = secrets.token_urlsafe(32)
        self.id = secrets.token_hex(8)
        self.created = self.last = time.time()
        self.doctor_ok = False
        self.stamp = stamp


class ServerState:
    def __init__(self, cfg, manager):
        self.cfg = cfg
        self.manager = manager
        self.mu = threading.Lock()
        self.session = None
        self.user_failures = {}
        self.user_locked = {}
        self.audit = Audit(os.path.join(cfg.data_dir, "audit.jsonl"))
        static_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")
        self.static = {}
        for path, (fname, ctype) in STATIC.items():
            with open(os.path.join(static_dir, fname), "rb") as f:
                self.static[path] = (f.read(), ctype)

    def current_session(self, secret, touch=True):
        if self.cfg.no_auth:
            with self.mu:
                if self.session is None:
                    self.session = Session("operator")
                return self.session
        with self.mu:
            s = self.session
            if s is None or not secret or not hmac.compare_digest(s.secret.encode(), secret.encode()):
                return None
            now = time.time()
            if now - s.created > self.cfg.session_max or now - s.last > self.cfg.idle:
                self.session = None
                return None
            if touch:
                s.last = now
            return s


class Handler(BaseHTTPRequestHandler):
    server_version = "rbdui"
    sys_version = ""
    timeout = 30

    def log_message(self, fmt, *args):
        sys.stderr.write("rbd-ui: %s\n" % (fmt % args))

    @property
    def st(self):
        return self.server.state

    @property
    def cfg(self):
        return self.server.state.cfg

    @property
    def mgr(self):
        return self.server.state.manager

    def _headers_common(self):
        self.send_header("Content-Security-Policy", CSP)
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("Cache-Control", "no-store")

    def _send_json(self, status, obj, cookie=None):
        body = (dumps(obj) + "\n").encode("utf-8")
        self.send_response(status)
        self._headers_common()
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        if cookie:
            self.send_header("Set-Cookie", cookie)
        self.end_headers()
        self.wfile.write(body)

    def _cookie(self):
        raw = self.headers.get("Cookie") or ""
        for part in raw.split(";"):
            k, _, v = part.strip().partition("=")
            if k == COOKIE:
                return v
        return ""

    def _host_ok(self):
        host = self.headers.get("Host") or ""
        return host in self.cfg.allowed_hosts

    def _csrf_ok(self):
        if self.headers.get("X-Requested-With") != "rbdui":
            return False
        origin = self.headers.get("Origin") or ""
        if origin not in self.cfg.allowed_origins:
            return False
        sfs = self.headers.get("Sec-Fetch-Site")
        return sfs in (None, "same-origin")

    def _read_body(self):
        ctype = (self.headers.get("Content-Type") or "").split(";")[0].strip().lower()
        if ctype != "application/json":
            raise ApiError(415, "Content-Type must be application/json")
        try:
            n = int(self.headers.get("Content-Length") or "-1")
        except ValueError:
            n = -1
        if n < 0:
            raise ApiError(411, "Content-Length required")
        if n > MAX_BODY:
            raise ApiError(413, "body exceeds 64 KB")
        raw = self.rfile.read(n) if n else b"{}"
        try:
            obj = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            raise ApiError(400, "body is not valid JSON")
        if not isinstance(obj, dict):
            raise ApiError(400, "body must be a JSON object")
        return obj

    def do_GET(self):
        self._dispatch("GET")

    def do_POST(self):
        self._dispatch("POST")

    def _dispatch(self, method):
        path = self.path.split("?", 1)[0]
        try:
            if not self._host_ok():
                raise ApiError(421, "invalid Host header")
            if method == "GET" and path in self.st.static:
                body, ctype = self.st.static[path]
                self.send_response(200)
                self._headers_common()
                self.send_header("Content-Type", ctype)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            if not path.startswith("/api/"):
                raise ApiError(404, "not found")
            if method == "POST":
                if not self._csrf_ok():
                    self.st.audit("csrf-rejected", path=path)
                    raise ApiError(403, "CSRF check failed (Origin / X-Requested-With)")
                body = self._read_body()
                if path == "/api/login":
                    return self._login(body)
            else:
                body = None

            bg = self.headers.get("X-Migui-Background") == "1"
            sess = self.st.current_session(self._cookie(), touch=not bg and not path.endswith("/stream"))
            if sess is None:
                raise ApiError(401, "log in first")

            if method == "GET":
                return self._handle_get(path, sess)
            return self._handle_post(path, sess, body)
        except ApiError as e:
            try:
                self._send_json(e.status, {"error": e.message})
            except OSError:
                pass
        except Reject as e:
            try:
                self._send_json(e.status, {"error": e.message})
            except OSError:
                pass
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _session_payload(self, sess):
        now = time.time()
        return {
            "session": sess.id,
            "user": sess.user,
            "no_auth": self.cfg.no_auth,
            "demo": bool(self.cfg.demo_env),
            "doctor_ok": sess.doctor_ok,
            "version": __version__,
            "expires_in": int(sess.created + self.cfg.session_max - now),
        }

    def _login(self, body):
        if self.cfg.no_auth:
            sess = self.st.current_session("")
            return self._send_json(200, self._session_payload(sess))
        name = body.get("username")
        pw = body.get("password")
        now = time.time()
        with self.st.mu:
            if isinstance(name, str) and now < self.st.user_locked.get(name, 0):
                raise ApiError(429, "account locked for %d s" % int(self.st.user_locked[name] - now))
        if not isinstance(name, str) or not isinstance(pw, str) or not auth.USER_RE.match(name) or len(pw) > auth.PW_MAX:
            raise ApiError(400, "invalid username or password format")
        try:
            users = auth.load_users(self.cfg.users_file)
        except auth.UsersFileError as e:
            raise ApiError(503, e.message)
        with HASH_LOCK:
            ok = auth.verify_password(users, name, pw)
        if not ok:
            with self.st.mu:
                fails = [t for t in self.st.user_failures.get(name, []) if now - t < FAIL_WINDOW] + [now]
                self.st.user_failures[name] = fails
                if len(fails) >= FAIL_MAX:
                    self.st.user_locked[name] = now + LOCK_FOR
                    self.st.user_failures[name] = []
            self.st.audit("login-failed", user=name)
            raise ApiError(401, "wrong username or password")

        with self.st.mu:
            self.st.user_failures.pop(name, None)
            sess = Session(name)
            self.st.session = sess
        self.st.audit("login", user=name, session=sess.id)
        cookie = "%s=%s; HttpOnly; SameSite=Strict; Path=/; Max-Age=%d" % (COOKIE, sess.secret, self.cfg.session_max)
        self._send_json(200, self._session_payload(sess), cookie=cookie)

    def _handle_get(self, path, sess):
        if path == "/api/session":
            return self._send_json(200, self._session_payload(sess))
        if path == "/api/overview":
            return self._send_json(200, self.mgr.get_overview())
        if path == "/api/images":
            qs = parse_qs(urlsplit(self.path).query)
            sp = check_pool(qs.get("src_pool", [None])[0])
            dp = check_pool(qs.get("dst_pool", [None])[0])
            return self._send_json(200, self.mgr.list_images(side="both", src_pool=sp, dst_pool=dp))
        if path in ("/api/jobs", "/api/jobs.csv"):
            qs = parse_qs(urlsplit(self.path).query)
            q = (qs.get("q") or [""])[0][:128]
            state_f = (qs.get("state") or [""])[0][:64]
            action = (qs.get("action") or [""])[0][:32]
            try:
                off = max(0, int((qs.get("offset") or ["0"])[0]))
                lim = min(500, max(1, int((qs.get("limit") or ["50"])[0])))
            except ValueError:
                raise ApiError(400, "offset/limit must be integers")
            data = self.mgr.list_jobs(q=q, state_filter=state_f, action=action, offset=off, limit=lim)
            if path == "/api/jobs.csv":
                return self._send_csv(data["jobs"])
            return self._send_json(200, data)

        pm = PAIR_PATH.match(path)
        if pm and pm.group(2) == "watchers":
            key = check_pair_key(pm.group(1))
            cfg = self.mgr.load_cfg()
            from rbdmig import state as rbd_state
            st = rbd_state.StateDir(key, cfg.STATE_ROOT).read_state()
            if not st:
                raise ApiError(404, "pair not found")
            w = self.mgr.check_watchers(
                "%s/%s" % (st["src_pool"], st["src_image"]),
                "%s/%s" % (st["dst_pool"], st["dst_image"]),
            )
            return self._send_json(200, w)

        jm = JOB_PATH.match(path)
        if jm and jm.group(2) != "/cancel":
            jid, sub = jm.group(1), jm.group(2)
            if sub is None:
                return self._send_json(200, {"job": self.mgr.get_job(jid)})
            if sub == "/log":
                txt = self.mgr.get_job_log(jid).encode("utf-8")
                self.send_response(200)
                self._headers_common()
                self.send_header("Content-Type", "text/plain; charset=utf-8")
                self.send_header("Content-Disposition", 'attachment; filename="rbdui-job-%s.log"' % jid)
                self.send_header("Content-Length", str(len(txt)))
                self.end_headers()
                self.wfile.write(txt)
                return
            if sub == "/stream":
                return self._send_sse(jid)

        raise ApiError(404, "not found")

    def _send_csv(self, jobs):
        buf = io.StringIO()
        w = csv.writer(buf)
        w.writerow(CSV_COLS)
        for j in jobs:
            row = []
            for c in CSV_COLS:
                v = "" if j.get(c) is None else str(j.get(c))
                if v[:1] in ("=", "+", "-", "@", "\t", "\r"):
                    v = "'" + v
                row.append(v)
            w.writerow(row)
        body = buf.getvalue().encode("utf-8")
        self.send_response(200)
        self._headers_common()
        self.send_header("Content-Type", "text/csv; charset=utf-8")
        self.send_header("Content-Disposition", 'attachment; filename="rbdui-jobs.csv"')
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_sse(self, jid):
        try:
            frm = int(self.headers.get("Last-Event-ID") or "0")
        except ValueError:
            frm = 0
        gen = self.mgr.stream_job(jid, from_seq=frm)
        first_ev, first_data, first_id = next(gen)
        self.send_response(200)
        self._headers_common()
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("X-Accel-Buffering", "no")
        self.end_headers()

        def emit(ev_name, data, eid):
            if ev_name == "ping":
                self.wfile.write(b": ping\n\n")
                self.wfile.flush()
                return
            msg = ""
            if eid is not None:
                msg += "id: %d\n" % eid
            msg += "event: %s\ndata: %s\n\n" % (ev_name, dumps(data))
            self.wfile.write(msg.encode("utf-8"))
            self.wfile.flush()

        emit(first_ev, first_data, first_id)
        for ev_name, data, eid in gen:
            emit(ev_name, data, eid)

    def _handle_post(self, path, sess, body):
        if path == "/api/logout":
            with self.st.mu:
                if self.st.session is sess:
                    self.st.session = None
            self.st.audit("logout", user=sess.user, session=sess.id)
            cookie = "%s=; HttpOnly; SameSite=Strict; Path=/; Max-Age=0" % COOKIE
            return self._send_json(200, {"ok": True}, cookie=cookie)

        if path == "/api/doctor":
            res = self.mgr.run_doctor(write_check=(body.get("write_check") is True))
            sess.doctor_ok = bool(res["data"].get("passed"))
            self.st.audit("doctor", user=sess.user, session=sess.id, rc=res["rc"], passed=sess.doctor_ok)
            return self._send_json(200, res)

        if path == "/api/plan":
            pairs = validate_pairs(body.get("pairs"))
            opts = validate_options(body.get("options"))
            res = self.mgr.plan_pairs(pairs, opts)
            self.st.audit("plan", user=sess.user, session=sess.id, pairs=pairs, passed=res["all_passed"])
            return self._send_json(200, res)

        if path == "/api/jobs":
            action = body.get("action")
            if action not in ("presync", "migrate"):
                raise ApiError(400, "action must be presync or migrate")
            pairs = validate_pairs(body.get("pairs"))
            opts = validate_options(body.get("options"))
            res = self.mgr.start_batch(action, pairs, opts, sess.user)
            self.st.audit("start-" + action, user=sess.user, session=sess.id, batch=res["batch"], pairs=pairs)
            return self._send_json(202, res)

        pm = PAIR_PATH.match(path)
        if pm:
            key = check_pair_key(pm.group(1))
            act = pm.group(2)
            if act == "watchers":
                raise ApiError(405, "use GET for watchers")
            opts = validate_options(body.get("options") if "options" in body else body)
            if act in ("cutover", "abort"):
                # Require confirmation string matching source image name or pair key
                confirm = body.get("confirm_name") or ""
                if not isinstance(confirm, str) or not confirm.strip():
                    raise ApiError(400, "confirm_name is required for %s" % act)
                cfg = self.mgr.load_cfg()
                from rbdmig import state as rbd_state
                st = rbd_state.StateDir(key, cfg.STATE_ROOT).read_state()
                if not st:
                    raise ApiError(404, "pair not found")
                allowed_confirms = {st["src_image"], "%s/%s" % (st["src_pool"], st["src_image"]), key}
                if confirm.strip() not in allowed_confirms:
                    raise ApiError(409, "confirmation name mismatch (expected %r)" % st["src_image"])
            res = self.mgr.start_pair_action(key, act, opts, sess.user)
            self.st.audit("pair-" + act, user=sess.user, session=sess.id, pair=key, batch=res["batch"])
            return self._send_json(202, res)

        jm = JOB_PATH.match(path)
        if jm and jm.group(2) == "/cancel":
            jid = jm.group(1)
            force = body.get("force") is True
            res = self.mgr.cancel_job(jid, force=force)
            self.st.audit("cancel-job", user=sess.user, session=sess.id, job=jid, force=force)
            return self._send_json(200, {"job": res})

        if path == "/api/demo/watchers":
            if not self.cfg.demo_env:
                raise ApiError(404, "demo mode is not active")
            spec = body.get("spec") or ""
            active = body.get("active") is True
            if "/" not in spec:
                raise ApiError(400, "expected pool/image")
            pool, img = spec.split("/", 1)
            watchers = [{"address": "10.10.1.99:0/9001", "client": 9001, "cookie": 1}] if active else []
            sim.set_watchers(self.cfg.demo_env["src_dir"], pool, img, watchers)
            return self._send_json(200, {"spec": spec, "watchers": watchers, "count": len(watchers)})

        raise ApiError(404, "not found")


class ServerConfig:
    def __init__(self, host, port, conf_path, data_dir, users_file, no_auth=False, demo_env=None):
        self.host = host
        self.port = port
        self.conf_path = conf_path
        self.data_dir = data_dir
        self.users_file = users_file
        self.no_auth = no_auth
        self.demo_env = demo_env
        self.session_max = 8 * 3600
        self.idle = 1800
        self.allowed_hosts = {
            "%s:%d" % (host, port),
            "127.0.0.1:%d" % port,
            "localhost:%d" % port,
        }
        self.allowed_origins = {
            "http://%s:%d" % (host, port),
            "http://127.0.0.1:%d" % port,
            "http://localhost:%d" % port,
        }


def make_server(cfg):
    mgr = JobManager(cfg.conf_path, cfg.data_dir)
    st = ServerState(cfg, mgr)
    srv = ThreadingHTTPServer((cfg.host, cfg.port), Handler)
    srv.daemon_threads = True
    srv.state = st
    # Update actual bound port if port=0 was passed in tests
    actual_port = srv.server_address[1]
    cfg.port = actual_port
    cfg.allowed_hosts = {
        "%s:%d" % (cfg.host, actual_port),
        "127.0.0.1:%d" % actual_port,
        "localhost:%d" % actual_port,
    }
    cfg.allowed_origins = {
        "http://%s:%d" % (cfg.host, actual_port),
        "http://127.0.0.1:%d" % actual_port,
        "http://localhost:%d" % actual_port,
    }
    return srv


def main(argv=None):
    p = argparse.ArgumentParser(prog="rbd-ui", description="Web UI for rbd-to-rbd migration")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8787)
    p.add_argument("--conf", default=os.environ.get("RBDMIG_CONF") or "/etc/rbd-mig/rbd-migrate.conf")
    p.add_argument("--data-dir", default="/var/lib/rbd-ui")
    p.add_argument("--users-file", default=auth.DEFAULT_USERS)
    p.add_argument("--no-auth", action="store_true", help="Disable login (only for local testing/demo)")
    p.add_argument("--demo", action="store_true", help="Start with an isolated 2-cluster Ceph simulation sandbox")
    args = p.parse_args(argv)

    demo_env = None
    conf_path = args.conf
    data_dir = args.data_dir
    if args.demo:
        demo_env = demo.setup_demo_env()
        conf_path = demo_env["conf_path"]
        data_dir = demo_env["data_dir"]
        sys.stderr.write("rbd-ui DEMO sandbox ready at %s\n" % demo_env["root"])

    cfg = ServerConfig(
        host=args.host,
        port=args.port,
        conf_path=conf_path,
        data_dir=data_dir,
        users_file=args.users_file,
        no_auth=args.no_auth,
        demo_env=demo_env,
    )
    srv = make_server(cfg)
    sys.stderr.write("rbd-ui listening on http://%s:%d/ (no_auth=%s, demo=%s)\n"
                     % (cfg.host, cfg.port, cfg.no_auth, bool(demo_env)))
    sys.stderr.flush()
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
