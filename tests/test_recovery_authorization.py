
import io
import json
import hashlib
import unittest

from copy import deepcopy
from datetime import datetime, timezone, timedelta
from unittest.mock import Mock, patch

import recovery_authorization as auth


class RecoveryAuthorizationTests(unittest.TestCase):

    def setUp(self):
        self.logical_id = "wr_test_workflow"
        self.job_run_id = "jr_test_recovery"
        self.request_id = "test_recovery_request"

        self.job_name = (
            "globalpartners-silver-order-items"
        )

        self.root = auth.recovery_root(
            self.logical_id, 1
        )

        self.authorization_key = (
            self.root
            + "silver-order-items-authorization.json"
        )

        self.binding_key = (
            self.root
            + "silver-order-items-binding.json"
        )

        self.bronze_key = (
            "recovery/run-metadata/workflows/"
            + self.logical_id
            + "/bronze-release.json"
        )

        self.manifest_key = (
            "bronze-versions/test-release/release.json"
        )

        self.args = {
            "JOB_NAME": self.job_name,
            "JOB_RUN_ID": self.job_run_id,
            "LOGICAL_WORKFLOW_ID": self.logical_id,
            "RECOVERY_MODE": "true",
            "ORIGINAL_WORKFLOW_NAME": auth.WORKFLOW_NAME,
            "ORIGINAL_WORKFLOW_RUN_ID": self.logical_id,
            "RECOVERY_ATTEMPT": "1",
            "RECOVERY_REQUEST_ID": self.request_id,
            "RECOVERY_AUTHORIZATION_PATH": (
                f"s3://{auth.BUCKET}/"
                f"{self.authorization_key}"
            ),
        }

        self.objects = {}

        self.objects[self.bronze_key] = self.encode({
            "logical_workflow_id": self.logical_id,
            "release_manifest_path": (
                f"s3://{auth.BUCKET}/"
                f"{self.manifest_key}"
            ),
        })

        self.objects[self.manifest_key] = self.encode({
            "release": "test-bronze-release"
        })

        self.identity = {
            "metadata_schema_version": 1,
            "logical_workflow_id": self.logical_id,
            "original_workflow_name": auth.WORKFLOW_NAME,
            "original_workflow_run_id": self.logical_id,
            "recovery_attempt": 1,
            "recovery_request_id": self.request_id,
            "job_name": self.job_name,
        }

        now = datetime.now(timezone.utc)

        self.authorization = {
            **self.identity,
            "issued_at_utc": (
                now - timedelta(seconds=5)
            ).isoformat(),
            "expires_at_utc": (
                now + timedelta(minutes=20)
            ).isoformat(),
            "pinned_inputs": [
                {
                    "key": key,
                    "sha256": self.digest(
                        self.objects[key]
                    ),
                }
                for key in [
                    self.bronze_key,
                    self.manifest_key,
                ]
            ],
        }

        self.refresh_authorization_and_binding()

        self.s3 = Mock()
        self.s3.get_object.side_effect = (
            self.mock_get_object
        )

    @staticmethod
    def encode(value):
        return json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")

    @staticmethod
    def digest(raw):
        return hashlib.sha256(raw).hexdigest()

    def refresh_authorization_and_binding(self):
        raw = self.encode(self.authorization)

        self.objects[self.authorization_key] = raw

        self.binding = {
            **self.identity,
            "job_run_id": self.job_run_id,
            "authorization_sha256": self.digest(raw),
        }

        self.objects[self.binding_key] = (
            self.encode(self.binding)
        )

    def mock_get_object(self, Bucket, Key, **kwargs):
        self.assertEqual(Bucket, auth.BUCKET)

        if Key not in self.objects:
            raise AssertionError(
                f"Unexpected S3 object request: {Key}"
            )

        return {
            "Body": io.BytesIO(self.objects[Key])
        }

    def authorize(self, args=None):
        return auth.authorize_recovery(
            self.s3,
            self.args if args is None else args,
            self.job_run_id,
        )

    # ========================================================
    # VALID RECOVERY
    # ========================================================

    def test_01_valid_recovery_is_accepted(self):
        result = self.authorize()

        self.assertEqual(
            result,
            (
                auth.WORKFLOW_NAME,
                self.logical_id,
                self.logical_id,
                True,
            ),
        )

    # ========================================================
    # IDENTITY AND BINDING SAFEGUARDS
    # ========================================================

    def test_02_incorrect_job_binding_is_rejected(self):
        self.binding["job_run_id"] = "jr_wrong_job"

        self.objects[self.binding_key] = (
            self.encode(self.binding)
        )

        with self.assertRaises(
            (ValueError, RuntimeError)
        ):
            self.authorize()

    def test_03_expired_authorization_is_rejected(self):
        now = datetime.now(timezone.utc)

        self.authorization["issued_at_utc"] = (
            now - timedelta(minutes=20)
        ).isoformat()

        self.authorization["expires_at_utc"] = (
            now - timedelta(minutes=1)
        ).isoformat()

        self.refresh_authorization_and_binding()

        with self.assertRaises(
            (ValueError, RuntimeError)
        ):
            self.authorize()

    def test_04_modified_authorization_is_rejected(self):
        modified = deepcopy(self.authorization)

        modified["unexpected_change"] = True

        # Change authorization without updating its binding.
        self.objects[self.authorization_key] = (
            self.encode(modified)
        )

        with self.assertRaises(
            (ValueError, RuntimeError)
        ):
            self.authorize()

    def test_05_modified_pinned_input_is_rejected(self):
        self.objects[self.bronze_key] = (
            self.encode({"modified": True})
        )

        with self.assertRaises(
            (ValueError, RuntimeError)
        ):
            self.authorize()

    def test_06_wrong_workflow_identity_is_rejected(self):
        args = deepcopy(self.args)

        args["LOGICAL_WORKFLOW_ID"] = (
            "wr_unauthorized_workflow"
        )

        with self.assertRaises(
            (ValueError, RuntimeError)
        ):
            self.authorize(args)

    def test_07_excess_recovery_attempt_is_rejected(self):
        args = deepcopy(self.args)
        args["RECOVERY_ATTEMPT"] = "2"

        with self.assertRaises(
            (ValueError, RuntimeError)
        ):
            self.authorize(args)

    def test_08_native_workflow_identity_is_rejected(self):
        args = deepcopy(self.args)

        args["WORKFLOW_NAME"] = auth.WORKFLOW_NAME
        args["WORKFLOW_RUN_ID"] = self.logical_id

        with self.assertRaises(
            (ValueError, RuntimeError)
        ):
            self.authorize(args)

    # ========================================================
    # ADDITIONAL FAIL-CLOSED SAFEGUARDS
    # ========================================================

    def test_09_wrong_job_run_argument_is_rejected(self):
        args = deepcopy(self.args)
        args["JOB_RUN_ID"] = "jr_wrong_argument"

        with self.assertRaises(
            (ValueError, RuntimeError)
        ):
            self.authorize(args)

    def test_10_missing_bronze_pin_is_rejected(self):
        self.authorization["pinned_inputs"] = [
            {
                "key": self.manifest_key,
                "sha256": self.digest(
                    self.objects[self.manifest_key]
                ),
            }
        ]

        self.refresh_authorization_and_binding()

        with self.assertRaises(
            (ValueError, RuntimeError)
        ):
            self.authorize()

    def test_11_unauthorized_explicit_identity_rejected(self):
        args = {
            "JOB_NAME": self.job_name,
            "JOB_RUN_ID": self.job_run_id,
            "LOGICAL_WORKFLOW_ID": self.logical_id,
        }

        original_resolver = Mock()

        with self.assertRaises(
            (ValueError, RuntimeError)
        ):
            auth.resolve_recovery_identity(
                self.s3,
                args,
                self.job_run_id,
                original_resolver,
            )

        original_resolver.assert_not_called()

    def test_12_normal_execution_is_preserved(self):
        args = {
            "JOB_NAME": self.job_name,
            "JOB_RUN_ID": self.job_run_id,
            "WORKFLOW_NAME": auth.WORKFLOW_NAME,
            "WORKFLOW_RUN_ID": self.logical_id,
        }

        expected = (
            auth.WORKFLOW_NAME,
            self.logical_id,
            self.logical_id,
            True,
        )

        original_resolver = Mock(
            return_value=expected
        )

        result = auth.resolve_recovery_identity(
            self.s3,
            args,
            self.job_run_id,
            original_resolver,
        )

        self.assertEqual(result, expected)

        original_resolver.assert_called_once_with(
            args,
            self.job_run_id,
        )

        self.s3.get_object.assert_not_called()


if __name__ == "__main__":
    unittest.main(verbosity=2)