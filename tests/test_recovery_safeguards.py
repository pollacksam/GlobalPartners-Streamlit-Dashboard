
import unittest

from datetime import datetime, timezone, timedelta
from unittest.mock import patch, Mock

import recovery_controller as rc


class RecoverySafeguardTests(unittest.TestCase):

    def setUp(self):
        self.logical_id = "wr_test_safeguards"
        self.request_id = "test_recovery_request"
        self.alias = "silver-order-items"
        self.job_run_id = "jr_test_recovery"

    def timestamp(self, seconds_ago=0):
        return (
            datetime.now(timezone.utc)
            - timedelta(seconds=seconds_ago)
        ).isoformat()

    # ========================================================
    # 1. RECOVERY LIMITS AND DEADLINES
    # ========================================================

    def test_01_single_recovery_attempt_limit(self):
        self.assertEqual(
            rc.MAX_RECOVERY_ATTEMPTS, 1
        )

    def test_02_job_timeout(self):
        self.assertEqual(
            rc.JOB_TIMEOUT_MINUTES, 30
        )

    def test_03_stage_deadlines(self):
        self.assertEqual(
            rc.BRONZE_DEADLINE_MINUTES, 80
        )

        self.assertEqual(
            rc.SILVER_DEADLINE_MINUTES, 160
        )

        self.assertEqual(
            rc.GOLD_DEADLINE_MINUTES, 240
        )

    def test_04_authorization_validity(self):
        self.assertEqual(
            rc.AUTHORIZATION_VALIDITY_SECONDS,
            1800,
        )

    def test_05_controller_lock_duration(self):
        self.assertEqual(
            rc.CONTROLLER_LOCK_SECONDS, 180
        )

    # ========================================================
    # 2. LAUNCH RECONCILIATION
    # ========================================================

    def test_06_ambiguous_launch_is_not_relaunched(self):
        state = {
            "status": "LAUNCHING",
            "updated_at_utc": self.timestamp(10),
            "recovery_request_id": self.request_id,
        }

        with patch.object(
            rc, "get_state", return_value=state
        ), patch.object(
            rc, "find_matching_job_runs",
            return_value=[]
        ), patch.object(
            rc, "glue"
        ) as glue_mock:

            result = rc.reconcile_launch(
                self.logical_id,
                self.alias,
                self.request_id,
            )

            self.assertIsNone(result)

            glue_mock.start_job_run.assert_not_called()

    def test_07_duplicate_matching_runs_are_rejected(self):
        state = {
            "status": "LAUNCHING",
            "updated_at_utc": self.timestamp(10),
            "recovery_request_id": self.request_id,
        }

        with patch.object(
            rc, "get_state", return_value=state
        ), patch.object(
            rc, "find_matching_job_runs",
            return_value=[
                {"Id": "jr_duplicate_1"},
                {"Id": "jr_duplicate_2"},
            ]
        ), patch.object(
            rc, "glue"
        ) as glue_mock:

            with self.assertRaises(
                (RuntimeError, ValueError)
            ):
                rc.reconcile_launch(
                    self.logical_id,
                    self.alias,
                    self.request_id,
                )

            glue_mock.start_job_run.assert_not_called()

    # ========================================================
    # 3. EXPIRED LAUNCH RESERVATIONS
    # ========================================================

    def test_08_stale_launch_reservation_fails(self):
        state = {
            "status": "LAUNCH_RESERVED",
            "updated_at_utc": self.timestamp(
                rc.LAUNCH_RECONCILIATION_SECONDS + 60
            ),
            "recovery_request_id": self.request_id,
        }

        with patch.object(
            rc, "get_state", return_value=state
        ), patch.object(
            rc, "transition_state",
            return_value={"status": "FAILED"}
        ) as transition, patch.object(
            rc, "glue"
        ) as glue_mock:

            rc.refresh_job_status(
                self.logical_id,
                self.alias,
                self.request_id,
            )

            transition.assert_called()

            self.assertIn(
                "FAILED",
                str(transition.call_args),
            )

            glue_mock.start_job_run.assert_not_called()

    # ========================================================
    # 4. AUTHORIZATION EXPIRATION
    # ========================================================

    def test_09_expired_authorization_cannot_bind(self):
        authorization = {
            "metadata_schema_version": 1,
            "logical_workflow_id": self.logical_id,
            "original_workflow_name": rc.WORKFLOW_NAME,
            "original_workflow_run_id": self.logical_id,
            "recovery_attempt": 1,
            "recovery_request_id": self.request_id,
            "job_name": rc.JOB_NAMES[self.alias],
            "issued_at_utc": self.timestamp(1800),
            "expires_at_utc": self.timestamp(60),
        }

        with patch.object(
            rc, "immutable_write"
        ) as write_mock:

            with self.assertRaises(
                (RuntimeError, ValueError)
            ):
                rc.bind_job_run(
                    self.logical_id,
                    self.alias,
                    authorization,
                    "a" * 64,
                    self.job_run_id,
                )

            write_mock.assert_not_called()

    # ========================================================
    # 5. DEADLINE ENFORCEMENT
    # ========================================================

    
    def test_10_overdue_recovery_is_terminated(self):
        plan = {
            "logical_workflow_id": self.logical_id,
            "recovery_request_id": self.request_id,
            "original_workflow_started_at_utc": (
                self.timestamp(
                    (rc.GOLD_DEADLINE_MINUTES + 10) * 60
                )
            ),
            "recovery_jobs": [
                "silver-order-items",
                "gold",
            ],
        }

        recovery_state = {
            "status": "RECOVERY_RUNNING",
            "recovery_request_id": self.request_id,
        }

        job_state = {
            "status": "RUNNING",
            "recovery_request_id": self.request_id,
            "job_run_id": self.job_run_id,
        }

        def mock_get_state(
            logical_id,
            record="STATE",
        ):
            self.assertEqual(
                logical_id,
                self.logical_id,
            )

            if record == "RECOVERY#1":
                return recovery_state

            if record.startswith("RECOVERY#1#JOB#"):
                return job_state

            raise AssertionError(
                f"Unexpected state lookup: {record}"
            )

        with patch.object(
            rc, "read_plan", return_value=plan
        ), patch.object(
            rc, "get_state",
            side_effect=mock_get_state
        ), patch.object(
            rc, "stop_recovery_job"
        ) as stop_mock, patch.object(
            rc, "fail_recovery",
            return_value={
                "status": "RECOVERY_FAILED"
            }
        ) as fail_mock:

            rc.enforce_recovery_deadlines(
                self.logical_id
            )

            for alias in plan["recovery_jobs"]:
                stop_mock.assert_any_call(
                    self.logical_id,
                    alias,
                    self.request_id,
                )

            fail_mock.assert_called_once()

    # ========================================================
    # 6. DEPENDENCY PROTECTION
    # ========================================================

    def test_11_gold_requires_both_silver_jobs(self):
        self.assertEqual(
            set(rc.DEPENDENCIES["gold"]),
            {
                "silver-order-items",
                "silver-order-item-options",
            },
        )

    def test_12_silver_requires_bronze(self):
        for alias in [
            "silver-order-items",
            "silver-order-item-options",
        ]:
            self.assertEqual(
                set(rc.DEPENDENCIES[alias]),
                {"bronze"},
            )


if __name__ == "__main__":
    unittest.main(verbosity=2)