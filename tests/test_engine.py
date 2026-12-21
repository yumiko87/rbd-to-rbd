"""Unit and end-to-end integration tests for rbdmig CLI and sync engines."""
import io
import json
import os
import sys
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest import mock

from rbdmig import cli, config, contract, directsync, doctor, engine, syncers
from rbdmig.ceph import CephCluster
from rbdui import sim
from tests.fake_ceph import FakeCephEnv


class TestEngineAndCLI(unittest.TestCase):
    def setUp(self):
        self.env = FakeCephEnv()

    def tearDown(self):
        self.env.cleanup()

    def test_doctor_and_write_check(self):
        cfg = config.load(conf_override=self.env.conf_path)
        buf = io.StringIO()
        with redirect_stdout(buf):
            res = doctor.run_doctor(cfg, write_check=True)
        self.assertTrue(res["passed"], res)
        self.assertEqual(res["counts"]["fail"], 0)
        self.assertIn("write-check passed", buf.getvalue())

    def test_plan_validations(self):
        size = 4 * 1024 * 1024
        sim.create_image(self.env.src_dir, "volumes", "vm1", size, initial_data=b"A" * 131072)
        sim.create_image(self.env.dst_dir, "volumes", "vm1", size)

        cfg = config.load(conf_override=self.env.conf_path)
        res = engine.plan_pair(cfg, "volumes/vm1", "volumes/vm1", emit_lines=False)
        self.assertTrue(res["passed"])

        # Smaller dest -> FAIL without allow_resize, PASS with allow_resize
        sim.create_image(self.env.dst_dir, "volumes", "vm1-small", 2 * 1024 * 1024)
        bad = engine.plan_pair(cfg, "volumes/vm1", "volumes/vm1-small", emit_lines=False)
        self.assertFalse(bad["passed"])
        ok_resize = engine.plan_pair(
            cfg, "volumes/vm1", "volumes/vm1-small",
            opts=engine.RunOpts.from_cfg(cfg, allow_resize=True),
            emit_lines=False,
        )
        self.assertTrue(ok_resize["passed"])

        # Active dest watcher -> FAIL
        sim.set_watchers(self.env.dst_dir, "volumes", "vm1", [{"address": "10.0.0.5:0/1"}])
        bad_w = engine.plan_pair(cfg, "volumes/vm1", "volumes/vm1", emit_lines=False)
        self.assertFalse(bad_w["passed"])
        sim.set_watchers(self.env.dst_dir, "volumes", "vm1", [])

        # Missing dest image -> FAIL
        bad_missing = engine.plan_pair(cfg, "volumes/vm1", "volumes/does-not-exist", emit_lines=False)
        self.assertFalse(bad_missing["passed"])

    def test_nearly_zero_downtime_lifecycle(self):
        size = 8 * 1024 * 1024
        init_payload = os.urandom(512 * 1024)
        sim.create_image(
            self.env.src_dir, "volumes", "db-prod", size,
            initial_data=init_payload,
            watchers=[{"address": "10.20.30.40:0/555", "client": 555, "cookie": 1}],
        )
        sim.create_image(self.env.dst_dir, "volumes", "db-prod", size)

        # Keep a user snapshot on source to ensure tool NEVER deletes user snapshots
        src_c = CephCluster.from_config(config.load(conf_override=self.env.conf_path), "src")
        src_c.snap_create("volumes", "db-prod", "user-manual-snap")

        # 1. Pre-sync online while watcher is active (0 downtime)
        rc = cli.main(["--conf", self.env.conf_path, "presync", "volumes/db-prod", "volumes/db-prod",
                       "--max-passes", "2", "--delta-limit", "1", "--progress-json"])
        self.assertEqual(rc, contract.EXIT_OK)

        cfg = config.load(conf_override=self.env.conf_path)
        st_all = engine.status_all(cfg)
        self.assertEqual(len(st_all["pairs"]), 1)
        pair_st = st_all["pairs"][0]
        self.assertEqual(pair_st["phase"], contract.PHASE_READY_CUTOVER)
        key = pair_st["key"]

        # 2. Simulate live writes on source while running, then run incremental sync
        sim.write_bytes(self.env.src_dir, "volumes", "db-prod", 2 * 1024 * 1024, b"LIVE-WRITE-1" * 1000)
        rc = cli.main(["--conf", self.env.conf_path, "sync", key, "--progress-json"])
        self.assertEqual(rc, contract.EXIT_OK)

        # Verify previous pass snapshot was pruned on source and user snapshot remains
        snaps = [s["name"] for s in src_c.snap_ls("volumes", "db-prod")]
        self.assertIn("user-manual-snap", snaps)
        tool_snaps = [s for s in snaps if s.startswith("mig-sync-")]
        self.assertEqual(len(tool_snaps), 1)  # only the latest baseline snap

        # 3. Cutover while watcher active MUST refuse with EXIT_WATCHER_ACTIVE (3)
        rc_refused = cli.main(["--conf", self.env.conf_path, "cutover", key])
        self.assertEqual(rc_refused, contract.EXIT_WATCHER_ACTIVE)

        # 4. Stop VM (clear watchers) + final write right before poweroff, then cutover
        sim.write_bytes(self.env.src_dir, "volumes", "db-prod", 4 * 1024 * 1024, b"FINAL-FLUSH-9" * 500)
        sim.set_watchers(self.env.src_dir, "volumes", "db-prod", [])

        rc_cut = cli.main(["--conf", self.env.conf_path, "cutover", key, "--progress-json"])
        self.assertEqual(rc_cut, contract.EXIT_OK)

        # 5. Verify byte-for-byte equality between source and destination!
        src_bytes = sim.read_bytes(self.env.src_dir, "volumes", "db-prod")
        dst_bytes = sim.read_bytes(self.env.dst_dir, "volumes", "db-prod")
        self.assertEqual(len(src_bytes), len(dst_bytes))
        self.assertEqual(src_bytes, dst_bytes)

        # Verify temporary snapshots cleaned up, user snapshot untouched
        snaps_after = [s["name"] for s in src_c.snap_ls("volumes", "db-prod")]
        self.assertEqual(snaps_after, ["user-manual-snap"])

        dst_c = CephCluster.from_config(cfg, "dst")
        self.assertEqual(dst_c.snap_ls("volumes", "db-prod"), [])

        final_st = engine.status_all(cfg)["pairs"][0]
        self.assertEqual(final_st["phase"], contract.PHASE_DONE)
        self.assertIsNotNone(final_st["downtime"])

    def test_abort_cleans_only_tool_snapshots(self):
        size = 4 * 1024 * 1024
        sim.create_image(self.env.src_dir, "volumes", "web-ab", size, initial_data=b"XYZ" * 50000)
        sim.create_image(self.env.dst_dir, "volumes", "web-ab", size)

        cfg = config.load(conf_override=self.env.conf_path)
        src_c = CephCluster.from_config(cfg, "src")
        src_c.snap_create("volumes", "web-ab", "keep-me")

        rc = cli.main(["--conf", self.env.conf_path, "presync", "volumes/web-ab", "volumes/web-ab", "--max-passes", "1"])
        self.assertEqual(rc, contract.EXIT_OK)

        key = engine.status_all(cfg)["pairs"][0]["key"]
        rc_ab = cli.main(["--conf", self.env.conf_path, "abort", key])
        self.assertEqual(rc_ab, contract.EXIT_OK)

        self.assertEqual([s["name"] for s in src_c.snap_ls("volumes", "web-ab")], ["keep-me"])
        self.assertEqual(engine.status_all(cfg)["pairs"], [])

    def test_cli_json_outputs(self):
        size = 2 * 1024 * 1024
        sim.create_image(self.env.src_dir, "volumes", "vm-j", size)
        sim.create_image(self.env.dst_dir, "volumes", "vm-j", size)

        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli.main(["--conf", self.env.conf_path, "list", "--json"])
        self.assertEqual(rc, contract.EXIT_OK)
        parsed = json.loads(buf.getvalue())
        self.assertEqual(len(parsed["src"]), 1)
        self.assertEqual(len(parsed["dst"]), 1)

    def test_quiesce_unquiesce_hooks_and_error_safety(self):
        size = 4 * 1024 * 1024
        sim.create_image(self.env.src_dir, "volumes", "vm-q", size, initial_data=b"Q" * 131072)
        sim.create_image(self.env.dst_dir, "volumes", "vm-q", size)

        trace_file = os.path.join(self.env.root, "hooks.log").replace("\\", "/")
        py_exe = sys.executable.replace("\\", "/")
        q_cmd = '"%s" -c "open(\'%s\',\'a\').write(\'Q\\n\')"' % (py_exe, trace_file)
        uq_cmd = '"%s" -c "open(\'%s\',\'a\').write(\'U\\n\')"' % (py_exe, trace_file)

        # Normal cutover: QUIESCE runs before final snapshot, UNQUIESCE right after
        rc = cli.main(["--conf", self.env.conf_path, "presync", "volumes/vm-q", "volumes/vm-q", "--max-passes", "1"])
        self.assertEqual(rc, contract.EXIT_OK)
        cfg = config.load(conf_override=self.env.conf_path)
        key = engine.status_all(cfg)["pairs"][0]["key"]
        rc_c = cli.main(["--conf", self.env.conf_path, "cutover", key,
                         "--quiesce-cmd", q_cmd, "--unquiesce-cmd", uq_cmd])
        self.assertEqual(rc_c, contract.EXIT_OK)
        with open(trace_file, encoding="utf-8") as f:
            self.assertEqual([x.strip() for x in f if x.strip()], ["Q", "U"])

        # Failure during snap_create: UNQUIESCE MUST STILL run!
        open(trace_file, "w", encoding="utf-8").close()
        sim.create_image(self.env.src_dir, "volumes", "vm-qf", size, initial_data=b"F" * 65536)
        sim.create_image(self.env.dst_dir, "volumes", "vm-qf", size)
        rc = cli.main(["--conf", self.env.conf_path, "presync", "volumes/vm-qf", "volumes/vm-qf", "--max-passes", "1"])
        self.assertEqual(rc, contract.EXIT_OK)
        key2 = [p["key"] for p in engine.status_all(cfg)["pairs"] if p["src_image"] == "vm-qf"][0]

        with mock.patch.object(CephCluster, "snap_create", side_effect=RuntimeError("simulated snap error")):
            with self.assertRaises(RuntimeError):
                opts = engine.RunOpts.from_cfg(cfg, quiesce_cmd=q_cmd, unquiesce_cmd=uq_cmd)
                engine.cutover_pair(cfg, key2, opts=opts)
        with open(trace_file, encoding="utf-8") as f:
            self.assertEqual([x.strip() for x in f if x.strip()], ["Q", "U"])

    def test_deferred_cleanup_excluded_from_downtime(self):
        size = 4 * 1024 * 1024
        sim.create_image(self.env.src_dir, "volumes", "vm-cln", size, initial_data=b"C" * 131072)
        sim.create_image(self.env.dst_dir, "volumes", "vm-cln", size)

        cfg = config.load(conf_override=self.env.conf_path)
        src_c = CephCluster.from_config(cfg, "src")
        src_c.snap_create("volumes", "vm-cln", "user-snap")

        order = []
        orig_prune = engine._prune_snaps_parallel

        def tracked_prune(items):
            import time
            order.append("prune")
            time.sleep(0.35)
            return orig_prune(items)

        orig_hook = engine._run_hook

        def tracked_hook(label, cmd):
            order.append(label)
            return orig_hook(label, cmd)

        self.env.write_conf(extra="POST_CUTOVER_CMD='%s -c \"pass\"'\n" % sys.executable.replace("\\", "/"))
        cfg = config.load(conf_override=self.env.conf_path)

        rc = cli.main(["--conf", self.env.conf_path, "presync", "volumes/vm-cln", "volumes/vm-cln", "--max-passes", "1"])
        self.assertEqual(rc, contract.EXIT_OK)
        key = engine.status_all(cfg)["pairs"][0]["key"]

        with mock.patch.object(engine, "_prune_snaps_parallel", side_effect=tracked_prune), \
             mock.patch.object(engine, "_run_hook", side_effect=tracked_hook):
            st = engine.cutover_pair(cfg, key)

        # POST_CUTOVER_CMD MUST run before deferred cleanup, and cleanup_seconds > downtime? or separately tracked
        self.assertEqual(order[0], "POST_CUTOVER_CMD")
        self.assertEqual(order[1], "prune")
        self.assertGreaterEqual(st["cleanup_seconds"], 0.3)
        self.assertEqual([s["name"] for s in src_c.snap_ls("volumes", "vm-cln")], ["user-snap"])

    def test_engine_auto_and_whole_object(self):
        size = 4 * 1024 * 1024
        payload = os.urandom(256 * 1024)
        sim.create_image(self.env.src_dir, "volumes", "vm-auto", size, initial_data=payload)
        sim.create_image(self.env.dst_dir, "volumes", "vm-auto", size)

        cfg = config.load(conf_override=self.env.conf_path)
        self.assertEqual(syncers.resolve_engine(cfg, "auto"), "diff")

        rc = cli.main([
            "--conf", self.env.conf_path, "migrate", "volumes/vm-auto", "volumes/vm-auto",
            "--engine", "auto", "--whole-object", "auto", "--max-passes", "2", "--delta-limit", "1",
        ])
        self.assertEqual(rc, contract.EXIT_OK)
        self.assertEqual(
            sim.read_bytes(self.env.src_dir, "volumes", "vm-auto"),
            sim.read_bytes(self.env.dst_dir, "volumes", "vm-auto"),
        )
        st = engine.status_all(cfg)["pairs"][0]
        self.assertEqual(st["engine"], "diff")
        self.assertEqual(st["phase"], contract.PHASE_DONE)

    def test_directsync_and_syncers_helpers(self):
        # split_extents slices large extents and preserves exists boundaries
        extents = [(0, 9 * 1024 * 1024, True), (9 * 1024 * 1024, 5 * 1024 * 1024, False)]
        tasks = directsync.split_extents(extents, chunk_size=4 * 1024 * 1024)
        self.assertEqual(tasks, [
            (0, 4 * 1024 * 1024, True),
            (4 * 1024 * 1024, 4 * 1024 * 1024, True),
            (8 * 1024 * 1024, 1 * 1024 * 1024, True),
            (9 * 1024 * 1024, 4 * 1024 * 1024, False),
            (13 * 1024 * 1024, 1 * 1024 * 1024, False),
        ])

        # RateLimiter enforces deterministic pacing using fake clock/sleeper
        now = [0.0]
        sleeps = []
        rl = directsync.RateLimiter(mbps=1, clock=lambda: now[0], sleeper=lambda d: sleeps.append(round(d, 3)))
        self.assertEqual(rl.consume(1024 * 1024), 0.0)
        self.assertAlmostEqual(rl.consume(1024 * 1024), 1.0, places=3)
        self.assertEqual(sleeps, [1.0])
        rl0 = directsync.RateLimiter(mbps=0)
        self.assertEqual(rl0.consume(10 * 1024 * 1024), 0.0)

        # whole_object policy
        self.assertFalse(syncers.should_use_whole_object("never", "base", True))
        self.assertTrue(syncers.should_use_whole_object("always", "delta", False))
        self.assertTrue(syncers.should_use_whole_object("auto", "base", True))
        self.assertFalse(syncers.should_use_whole_object("auto", "base", False))
        self.assertFalse(syncers.should_use_whole_object("auto", "delta", True))

    def test_adaptive_convergence_stall_detection(self):
        size = 8 * 1024 * 1024
        sim.create_image(self.env.src_dir, "volumes", "vm-stall", size, initial_data=b"S" * 1024)
        sim.create_image(self.env.dst_dir, "volumes", "vm-stall", size)

        cfg = config.load(conf_override=self.env.conf_path)
        calls = [0]
        # Pass 1 = 10 MiB, Pass 2 = 4 MiB, Pass 3 = 4 MiB (stalled >= 90% of pass 2)
        deltas = [10 * 1024 * 1024, 4 * 1024 * 1024, 4 * 1024 * 1024, 4 * 1024 * 1024, 4 * 1024 * 1024]

        def fake_run_one(cfg_, src, dst, st_dir, st_data, opts, pass_no, snap_name, kind, **kw):
            idx = calls[0]
            calls[0] += 1
            d = deltas[idx]
            return {
                "pass_no": pass_no,
                "kind": kind,
                "snap": snap_name,
                "from_snap": st_data.get("last_snap") if pass_no > 1 else None,
                "delta_bytes": d,
                "transferred_bytes": d,
                "seconds": 0.1,
                "mbps": 40.0,
                "at": "2026-12-21T00:00:00Z",
            }

        err_buf = io.StringIO()
        opts = engine.RunOpts.from_cfg(cfg, max_passes=5, delta_limit_mb=1)
        with mock.patch.object(engine, "_run_one_pass", side_effect=fake_run_one), \
             redirect_stderr(err_buf):
            st = engine.presync_pair(cfg, "volumes/vm-stall", "volumes/vm-stall", opts=opts)

        self.assertEqual(calls[0], 3)  # stopped early instead of running all 5 passes
        self.assertEqual(st["phase"], contract.PHASE_READY_CUTOVER)
        self.assertIn("not converging", err_buf.getvalue())


if __name__ == "__main__":
    unittest.main()
