"""Integration tests for CLI commands and pure-stdlib HTTP API."""

from __future__ import annotations

import io
import json
import threading
import unittest
from urllib.request import urlopen

from galv_knife_reduce import (
    GalvHTTPApplication,
    GalvanizingCoordinator,
    create_http_server,
)
from galv_knife_reduce.cli import run_cli
from galv_knife_reduce.strip_coil_intake import StripCoilIntakeService


class TestCliAndHttpApi(unittest.TestCase):
    def setUp(self) -> None:
        self.coord = GalvanizingCoordinator(":memory:")
        self.app = GalvHTTPApplication(self.coord)
        self.intake = StripCoilIntakeService()

    def tearDown(self) -> None:
        self.coord.close()

    def test_cli_demo_and_bench_and_fault_replay(self) -> None:
        demo_out = io.StringIO()
        self.assertEqual(run_cli(["demo"], stdout_stream=demo_out), 0)
        demo_payload = json.loads(demo_out.getvalue())
        self.assertTrue(demo_payload["parity_passed"])
        self.assertLessEqual(demo_payload["parity_max_delta"], 1e-12)

        bench_out = io.StringIO()
        self.assertEqual(run_cli(["bench", "--items", "96", "--batches", "4"], stdout_stream=bench_out), 0)
        bench_payload = json.loads(bench_out.getvalue())
        self.assertEqual(bench_payload["items_processed"], 96)

        replay_out = io.StringIO()
        self.assertEqual(run_cli(["fault-replay"], stdout_stream=replay_out), 0)
        replay_payload = json.loads(replay_out.getvalue())
        self.assertTrue(replay_payload["passed"])

    def test_http_healthz_routes_and_404(self) -> None:
        code, health = self.app.dispatch("GET", "/healthz")
        self.assertEqual(code, 200)
        self.assertEqual(health["status"], "ok")
        self.assertEqual(health["active_policy_version"], 1)

        code_r, routes = self.app.dispatch("GET", "/routes")
        self.assertEqual(code_r, 200)
        paths = {item["path"] for item in routes["routes"]}
        self.assertIn("/api/v1/galvanizing/coils", paths)
        self.assertIn("/api/v1/galvanizing/policy", paths)
        self.assertIn("/api/v1/galvanizing/audit", paths)
        self.assertIn("/api/v1/galvanizing/rollback", paths)

        code_404, err = self.app.dispatch("GET", "/api/v1/galvanizing/missing")
        self.assertEqual(code_404, 404)
        self.assertEqual(err["error"], "not_found")

    def test_http_submit_coils_idempotent_and_query_policy_audit(self) -> None:
        frames = self.intake.generate_synthetic_coil_frames(num_coils=4, zones_per_coil=4, frames_per_zone=2)
        wm = max(f.ts_ms for f in frames) + 10
        body = json.dumps(
            {
                "batch_id": "http-b-001",
                "shard_id": "shard-http",
                "watermark_ms": wm,
                "expected_version": 1,
                "frames": [f.to_dict() for f in frames],
            }
        ).encode("utf-8")

        c1, r1 = self.app.dispatch("POST", "/api/v1/galvanizing/coils", body)
        self.assertEqual(c1, 200)
        self.assertTrue(r1["applied"])
        self.assertFalse(r1["idempotent_replay"])

        c2, r2 = self.app.dispatch("POST", "/api/v1/galvanizing/coils", body)
        self.assertEqual(c2, 200)
        self.assertFalse(r2["applied"])
        self.assertTrue(r2["idempotent_replay"])

        cp, pol = self.app.dispatch("GET", "/api/v1/galvanizing/policy")
        self.assertEqual(cp, 200)
        self.assertEqual(pol["active_policy"]["version"], 1)
        self.assertGreater(pol["merged_state"]["total_active_count"], 0)

        ca, aud = self.app.dispatch("GET", "/api/v1/galvanizing/audit?limit=10")
        self.assertEqual(ca, 200)
        self.assertEqual(aud["active_shard_count"], 1)
        self.assertGreaterEqual(len(aud["audit_rows"]), 2)

    def test_http_publish_policy_conflict_and_rollback_isolation(self) -> None:
        pub_body = json.dumps(
            {
                "action": "publish",
                "expected_version": 1,
                "version": 2,
                "policy_name": "gi-z125-v2",
                "target_gsm": 125.0,
                "dross_z_threshold": 2.2,
            }
        ).encode("utf-8")
        c_pub, r_pub = self.app.dispatch("POST", "/api/v1/galvanizing/rollback", pub_body)
        self.assertEqual(c_pub, 200)
        self.assertEqual(r_pub["active_policy"]["version"], 2)

        # Submitting with stale expected_version=1 returns 409 Conflict
        stale_body = json.dumps(
            {"batch_id": "stale-http", "watermark_ms": 1_700_000_000_999, "expected_version": 1, "frames": []}
        ).encode("utf-8")
        c_conf, r_conf = self.app.dispatch("POST", "/api/v1/galvanizing/coils", stale_body)
        self.assertEqual(c_conf, 409)
        self.assertEqual(r_conf["error"], "version_conflict")

        # Roll back to v1 cleanly
        rb_body = json.dumps({"target_version": 1, "expected_version": 2, "reason": "canary-abort"}).encode("utf-8")
        c_rb, r_rb = self.app.dispatch("POST", "/api/v1/galvanizing/rollback", rb_body)
        self.assertEqual(c_rb, 200)
        self.assertEqual(r_rb["active_policy"]["version"], 1)
        self.assertEqual(r_rb["param_state"]["isolation_resets"], 2)

    def test_http_retract_shard_updates_merged_state(self) -> None:
        frames = self.intake.generate_synthetic_coil_frames(num_coils=2, zones_per_coil=3, frames_per_zone=2)
        wm = max(f.ts_ms for f in frames) + 10
        body = json.dumps(
            {
                "batch_id": "http-retract-1",
                "watermark_ms": wm,
                "frames": [f.to_dict() for f in frames],
            }
        ).encode("utf-8")
        self.assertEqual(self.app.dispatch("POST", "/api/v1/galvanizing/coils", body)[0], 200)

        ret_body = json.dumps({"batch_id": "http-retract-1", "reason": "edge-rework"}).encode("utf-8")
        c_ret, r_ret = self.app.dispatch("POST", "/api/v1/galvanizing/retract", ret_body)
        self.assertEqual(c_ret, 200)
        self.assertTrue(r_ret["retracted"])
        self.assertEqual(r_ret["remaining_active_count"], 0)

    def test_http_bad_json_returns_400(self) -> None:
        code, payload = self.app.dispatch("POST", "/api/v1/galvanizing/coils", b"{not-json")
        self.assertEqual(code, 400)
        self.assertEqual(payload["error"], "bad_request")

    def test_ephemeral_localhost_http_server_smoke(self) -> None:
        server = create_http_server(self.app, host="127.0.0.1", port=0)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
        thread.start()
        try:
            with urlopen(f"http://127.0.0.1:{port}/healthz", timeout=2.0) as resp:
                self.assertEqual(resp.status, 200)
                data = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(data["service"], "galv_knife_reduce")
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2.0)


if __name__ == "__main__":
    unittest.main()
