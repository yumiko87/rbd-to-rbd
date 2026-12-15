"""HTTP API, Auth, CSRF, SSE, and end-to-end Web UI tests for rbdui."""
import http.client
import json
import os
import threading
import time
import unittest

from rbdui import auth, passwd, sim, web
from tests.fake_ceph import FakeCephEnv


class TestWebUI(unittest.TestCase):
    def setUp(self):
        self.env = FakeCephEnv()
        self.users_file = os.path.join(self.env.root, "users.json")
        rc = passwd.main(["--users-file", self.users_file, "add", "operator", "--password", "StrongPass1234"])
        self.assertEqual(rc, 0)

        sim.create_image(
            self.env.src_dir, "volumes", "vm-ui-01", 4 * 1024 * 1024,
            initial_data=b"UI-INIT-PAYLOAD-" * 10000,
            watchers=[{"address": "10.0.1.50:0/777", "client": 777, "cookie": 1}],
        )
        sim.create_image(self.env.dst_dir, "volumes", "vm-ui-01", 4 * 1024 * 1024)

        cfg = web.ServerConfig(
            host="127.0.0.1",
            port=0,
            conf_path=self.env.conf_path,
            data_dir=self.env.data_dir,
            users_file=self.users_file,
            no_auth=False,
        )
        self.srv = web.make_server(cfg)
        self.port = cfg.port
        self.thread = threading.Thread(target=self.srv.serve_forever, daemon=True)
        self.thread.start()
        self.cookie = ""

    def tearDown(self):
        self.srv.shutdown()
        self.srv.server_close()
        self.env.cleanup()

    def _req(self, method, path, body=None, csrf=True, cookie=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=15)
        headers = {"Host": "127.0.0.1:%d" % self.port}
        if cookie if cookie is not None else self.cookie:
            headers["Cookie"] = cookie if cookie is not None else self.cookie
        if method == "POST" and csrf:
            headers["X-Requested-With"] = "rbdui"
            headers["Origin"] = "http://127.0.0.1:%d" % self.port
        raw = None
        if body is not None:
            headers["Content-Type"] = "application/json"
            raw = json.dumps(body).encode("utf-8")
        conn.request(method, path, body=raw, headers=headers)
        resp = conn.getresponse()
        data = resp.read()
        sc = resp.getheader("Set-Cookie")
        if sc:
            self.cookie = sc.split(";", 1)[0]
        conn.close()
        return resp.status, resp.headers, data

    def test_auth_and_csrf_guards(self):
        # Unauthenticated rejected
        st, _, _ = self._req("GET", "/api/session")
        self.assertEqual(st, 401)

        # Static HTML served with CSP
        st, hdrs, html = self._req("GET", "/")
        self.assertEqual(st, 200)
        self.assertIn("default-src 'self'", hdrs.get("Content-Security-Policy", ""))
        self.assertIn(b"rbd-to-rbd", html)

        # CSRF missing -> 403
        st, _, _ = self._req("POST", "/api/login", {"username": "operator", "password": "StrongPass1234"}, csrf=False)
        self.assertEqual(st, 403)

        # Wrong password -> 401
        st, _, _ = self._req("POST", "/api/login", {"username": "operator", "password": "WrongPassword123"})
        self.assertEqual(st, 401)

        # Valid login -> 200 + session cookie
        st, _, data = self._req("POST", "/api/login", {"username": "operator", "password": "StrongPass1234"})
        self.assertEqual(st, 200)
        self.assertEqual(json.loads(data)["user"], "operator")

    def test_full_ui_migration_flow(self):
        st, _, _ = self._req("POST", "/api/login", {"username": "operator", "password": "StrongPass1234"})
        self.assertEqual(st, 200)

        # Doctor
        st, _, data = self._req("POST", "/api/doctor", {"write_check": True})
        self.assertEqual(st, 200)
        self.assertTrue(json.loads(data)["data"]["passed"])

        # List images
        st, _, data = self._req("GET", "/api/images")
        self.assertEqual(st, 200)
        imgs = json.loads(data)
        self.assertEqual(len(imgs["src"]), 1)
        self.assertEqual(imgs["src"][0]["watcher_count"], 1)

        # Plan
        pairs = [{"src": "volumes/vm-ui-01", "dst": "volumes/vm-ui-01"}]
        st, _, data = self._req("POST", "/api/plan", {"pairs": pairs, "options": {"engine": "diff"}})
        self.assertEqual(st, 200)
        self.assertTrue(json.loads(data)["all_passed"])

        # Start Presync job
        st, _, data = self._req("POST", "/api/jobs", {
            "action": "presync",
            "pairs": pairs,
            "options": {"engine": "diff", "max_passes": 2, "delta_limit_mb": 1},
        })
        self.assertEqual(st, 202)
        job = json.loads(data)["jobs"][0]
        jid = job["id"]
        pair_key = job["pair_key"]

        # Stream SSE until job finishes
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=20)
        conn.request("GET", "/api/jobs/%s/stream" % jid, headers={
            "Host": "127.0.0.1:%d" % self.port,
            "Cookie": self.cookie,
        })
        resp = conn.getresponse()
        self.assertEqual(resp.status, 200)
        sse_text = resp.read().decode("utf-8", errors="replace")
        conn.close()
        self.assertIn("event: state", sse_text)
        self.assertIn("event: end", sse_text)

        st, _, jdata = self._req("GET", "/api/jobs/%s" % jid)
        self.assertEqual(st, 200)
        self.assertEqual(json.loads(jdata)["job"]["state"], "OK")

        # Write extra live data & stop watcher, then cutover via API
        sim.write_bytes(self.env.src_dir, "volumes", "vm-ui-01", 1024 * 1024, b"UI-CUTOVER-DELTA" * 1000)
        sim.set_watchers(self.env.src_dir, "volumes", "vm-ui-01", [])

        # Confirm mismatch -> 409
        st, _, _ = self._req("POST", "/api/pairs/%s/cutover" % pair_key, {"confirm_name": "wrong"})
        self.assertEqual(st, 409)

        # Confirm match -> 202
        st, _, data = self._req("POST", "/api/pairs/%s/cutover" % pair_key, {
            "confirm_name": "vm-ui-01",
            "verify": "diff",
        })
        self.assertEqual(st, 202)
        cut_jid = json.loads(data)["jobs"][0]["id"]

        for _ in range(50):
            st, _, jdata = self._req("GET", "/api/jobs/%s" % cut_jid)
            cur = json.loads(jdata)["job"]
            if cur["state"] in ("OK", "FAIL"):
                break
            time.sleep(0.1)
        self.assertEqual(cur["state"], "OK")
        self.assertIsNotNone(cur["downtime"])

        # Byte-for-byte equality
        self.assertEqual(
            sim.read_bytes(self.env.src_dir, "volumes", "vm-ui-01"),
            sim.read_bytes(self.env.dst_dir, "volumes", "vm-ui-01"),
        )

        # CSV export
        st, hdrs, csv_bytes = self._req("GET", "/api/jobs.csv")
        self.assertEqual(st, 200)
        self.assertIn(b"vm-ui-01", csv_bytes)


if __name__ == "__main__":
    unittest.main()
