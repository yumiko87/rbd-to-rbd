"""Unit and end-to-end integration tests for rbdmig CLI and sync engines."""
import io
import json
import os
import unittest
from contextlib import redirect_stdout

from rbdmig import cli, config, contract, doctor, engine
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


if __name__ == "__main__":
    unittest.main()
