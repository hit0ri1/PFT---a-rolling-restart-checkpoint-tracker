from __future__ import annotations

import unittest
from pathlib import Path

from pft_rolling_restart_checkpoint_tracker.engine import CheckpointTracker, load_json


FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "replays"


class CheckpointTrackerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tracker = CheckpointTracker()

    def test_clean_rollout_continues(self) -> None:
        result = self.tracker.evaluate(load_json(FIXTURES / "clean-rollout.json"), run_id="test-001")
        self.assertEqual(result["verdict"], "continue_batch")
        self.assertEqual(result["reason_codes"], ["CURRENT_BATCH_HEALTHY"])

    def test_pause_for_quorum_risk(self) -> None:
        result = self.tracker.evaluate(load_json(FIXTURES / "pause-for-risk.json"), run_id="test-001")
        self.assertEqual(result["verdict"], "pause_rollout")
        self.assertIn("QUORUM_RISK", result["reason_codes"])

    def test_rollback_for_sync_loss(self) -> None:
        result = self.tracker.evaluate(load_json(FIXTURES / "rollback-trigger.json"), run_id="test-001")
        self.assertEqual(result["verdict"], "rollback_batch")
        self.assertEqual(result["reason_codes"], ["SYNC_LOSS"])


if __name__ == "__main__":
    unittest.main()
