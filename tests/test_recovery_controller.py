
import os
import unittest
from unittest.mock import patch, MagicMock

os.environ["AWS_ACCESS_KEY_ID"] = "testing"
os.environ["AWS_SECRET_ACCESS_KEY"] = "testing"
os.environ["AWS_DEFAULT_REGION"] = "us-east-1"
os.environ["AWS_EC2_METADATA_DISABLED"] = "true"

import recovery_controller as controller


class RecoveryControllerTests(unittest.TestCase):

    def test_recovery_attempt_limit(self):
        self.assertEqual(
            controller.MAX_RECOVERY_ATTEMPTS, 1
        )

    def test_dependency_order(self):
        self.assertEqual(
            controller.DEPENDENCIES["bronze"], []
        )

        self.assertEqual(
            controller.DEPENDENCIES["silver-order-items"],
            ["bronze"],
        )

        self.assertEqual(
            controller.DEPENDENCIES["silver-order-item-options"],
            ["bronze"],
        )

        self.assertEqual(
            set(controller.DEPENDENCIES["gold"]),
            {
                "silver-order-items",
                "silver-order-item-options",
            },
        )

    def test_invalid_workflow_identifier(self):
        with self.assertRaises(ValueError):
            controller.validate_identifier("../invalid")

    def test_immutable_metadata_write(self):
        with patch.object(controller, "s3") as mock_s3:
            controller.immutable_write(
                "test/authorization.json",
                {"test": True},
            )

            arguments = (
                mock_s3.put_object.call_args.kwargs
            )

            self.assertEqual(
                arguments["IfNoneMatch"], "*"
            )

    def test_missing_bronze_blocks_recovery(self):
        with patch.object(
            controller,
            "pin_assignment",
            side_effect=RuntimeError(
                "Missing Bronze assignment"
            ),
        ):
            with self.assertRaises(RuntimeError):
                controller.collect_pinned_inputs(
                    "wr_test",
                    "gold",
                )

    def test_inactive_recovery_blocks_launch(self):
        with patch.object(
            controller,
            "get_state",
            return_value=None,
        ), patch.object(
            controller, "glue"
        ) as mock_glue:

            with self.assertRaises(RuntimeError):
                controller.launch_recovery_job(
                    "wr_test",
                    "gold",
                    "request_test",
                )

            mock_glue.start_job_run.assert_not_called()

    def test_gold_waits_for_both_silver_jobs(self):
        logical_id = "wr_test"
        request_id = "request_test"

        pins = [{"key": "test", "sha256": "test"}]

        plan = {
            "logical_workflow_id": logical_id,
            "recovery_request_id": request_id,
            "bronze_pins": pins,
            "original_workflow_started_at_utc":
                controller.timestamp(),
            "recovery_jobs": [
                "silver-order-items",
                "gold",
            ],
        }

        with patch.object(
            controller,
            "get_state",
            return_value={
                "status": "RECOVERY_RUNNING",
                "recovery_request_id": request_id,
            },
        ), patch.object(
            controller,
            "read_plan",
            return_value=plan,
        ), patch.object(
            controller,
            "pin_assignment",
            return_value=pins,
        ), patch.object(
            controller,
            "refresh_job_status",
            side_effect=["RUNNING", "NOT_STARTED"],
        ), patch.object(
            controller,
            "launch_recovery_job",
        ) as mock_launch:

            controller.advance_recovery(logical_id)

            mock_launch.assert_not_called()


class RecoverySafeguardTests(unittest.TestCase):

    def test_lock_acquisition_is_conditional(self):
        with patch.object(
            controller, "table"
        ) as mock_table:

            owner = controller.acquire_controller_lock(
                "wr_test"
            )

            arguments = (
                mock_table.put_item.call_args.kwargs
            )

            self.assertEqual(
                arguments["Item"]["lock_owner"],
                owner,
            )

            self.assertIn(
                "attribute_not_exists(PK)",
                arguments["ConditionExpression"],
            )

    def test_concurrent_controller_is_rejected(self):
        error = controller.ClientError(
            {
                "Error": {
                    "Code":
                        "ConditionalCheckFailedException",
                    "Message": "Lock already held",
                }
            },
            "PutItem",
        )

        with patch.object(
            controller, "table"
        ) as mock_table:

            mock_table.put_item.side_effect = error

            with self.assertRaises(
                controller.ControllerLockUnavailable
            ):
                controller.acquire_controller_lock(
                    "wr_test"
                )

    def test_lock_release_requires_owner(self):
        with patch.object(
            controller, "table"
        ) as mock_table:

            controller.release_controller_lock(
                "wr_test",
                "owner_test",
            )

            arguments = (
                mock_table.delete_item.call_args.kwargs
            )

            self.assertEqual(
                arguments["ConditionExpression"],
                "lock_owner = :owner",
            )

            self.assertEqual(
                arguments["ExpressionAttributeValues"],
                {":owner": "owner_test"},
            )

    def test_lock_released_after_exception(self):
        with patch.object(
            controller,
            "acquire_controller_lock",
            return_value="owner_test",
        ), patch.object(
            controller,
            "release_controller_lock",
        ) as mock_release:

            with self.assertRaises(RuntimeError):
                with controller.controller_lock(
                    "wr_test"
                ):
                    raise RuntimeError(
                        "Simulated controller failure"
                    )

            mock_release.assert_called_once_with(
                "wr_test",
                "owner_test",
            )

    def test_monitor_without_active_recoveries(self):
        with patch.object(
            controller, "table"
        ) as mock_table:

            mock_table.scan.return_value = {
                "Items": []
            }

            result = (
                controller.monitor_active_recoveries(
                    None
                )
            )

            self.assertEqual(
                result["status"],
                "MONITOR_COMPLETE",
            )

            self.assertEqual(
                result["results"],
                [],
            )

if __name__ == "__main__":
    unittest.main(verbosity=2)