# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import unittest
from unittest.mock import MagicMock, patch
from datetime import datetime
import os

from fastapi.testclient import TestClient
from app import app
from dependencies import get_spanner_client, get_workflow_client
import config

client = TestClient(app)


class TestMain(unittest.TestCase):

    def setUp(self):
        # Clear overrides before each test
        app.dependency_overrides.clear()

    def tearDown(self):
        # Clear overrides after each test
        app.dependency_overrides.clear()

    def test_embedding_ingestion_success(self):
        # Mock SpannerClient instance and its database
        mock_spanner_client = MagicMock()
        mock_database = MagicMock()
        mock_spanner_client.database = mock_database

        # Mock snapshot and execute_sql
        mock_snapshot = MagicMock()
        mock_database.snapshot.return_value.__enter__.return_value = mock_snapshot

        class MockField:
            def __init__(self, name):
                self.name = name

        class MockResults:
            def __init__(self, rows, field_names):
                self.rows = rows
                self.fields = [MockField(name) for name in field_names]

            def __iter__(self):
                return iter(self.rows)

        expected_timestamp = datetime(2026, 4, 20, 12, 0, 0)

        # Mock side effect for execute_sql
        # First call: get_latest_lock_timestamp
        # Second call: get_updated_nodes (for pre-deletion subject_ids)
        # Third call: get_updated_nodes (for embedding generation)
        # Fourth call: ML.PREDICT
        mock_snapshot.execute_sql.side_effect = [
            [(expected_timestamp,)],
            MockResults(
                rows=[
                    ("dc/1", "Node 1", ["Topic"]),
                    ("dc/2", None, ["Topic"]),
                    ("dc/3", "SV 1", ["StatisticalVariable"])
                ],
                field_names=["subject_id", "name", "types"]
            ),
            MockResults(
                rows=[
                    ("dc/1", "Node 1", ["Topic"]),
                    ("dc/2", None, ["Topic"]),
                    ("dc/3", "SV 1", ["StatisticalVariable"])
                ],
                field_names=["subject_id", "name", "types"]
            ),
            [
                ("dc/1", '{"title": "dc/1", "name": "Node 1"}', [0.1, 0.2], ["Topic"]),
                ("dc/3", '{"title": "dc/3", "name": "SV 1"}', [0.3, 0.4], ["StatisticalVariable"])
            ]
        ]

        # Mock transaction for generate_embeddings_partitioned
        transactions = []
        def run_in_transaction_side_effect(func):
            mock_transaction = MagicMock()
            mock_transaction.execute_update.return_value = 2
            transactions.append(mock_transaction)
            return func(mock_transaction)

        mock_database.run_in_transaction.side_effect = run_in_transaction_side_effect

        # Register dependency override
        app.dependency_overrides[get_spanner_client] = lambda: mock_spanner_client

        # Call the FastAPI endpoint
        response = client.post("/embeddings/ingest", json={"enableEmbeddings": True})

        # Assertions
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["status"], "OK")
        self.assertEqual(response.json()["affected_rows"], 2)

        # Assertions for snapshots and execute_sql calls
        self.assertEqual(mock_database.snapshot.call_count, 4)
        call_args_list = mock_snapshot.execute_sql.call_args_list
        self.assertEqual(len(call_args_list), 4)

        # Check first call (lock timestamp)
        self.assertIn("IngestionLock", call_args_list[0].args[0])

        # Check second call (updated nodes for deletion)
        args2, kwargs2 = call_args_list[1]
        self.assertIn("Node", args2[0])
        self.assertEqual(kwargs2["params"]["timestamp"], expected_timestamp)
        self.assertEqual(kwargs2["params"]["node_types"], ["StatisticalVariable", "Topic"])

        # Check third call (updated nodes for embedding generation)
        args3, kwargs3 = call_args_list[2]
        self.assertIn("Node", args3[0])
        self.assertEqual(kwargs3["params"]["timestamp"], expected_timestamp)
        self.assertEqual(kwargs3["params"]["node_types"], ["StatisticalVariable", "Topic"])

        # Check fourth call (ML.PREDICT)
        args4, kwargs4 = call_args_list[3]
        self.assertIn("ML.PREDICT", args4[0])
        self.assertEqual(kwargs4["params"]["task_type"], "RETRIEVAL_QUERY")

        # Assertions for transactions (1 for DELETE, 1 for INSERT OR UPDATE)
        self.assertEqual(mock_database.run_in_transaction.call_count, 2)
        self.assertEqual(len(transactions), 2)
        self.assertIn("DELETE FROM NodeEmbedding", transactions[0].execute_update.call_args[0][0])
        args_tx, kwargs_tx = transactions[1].execute_update.call_args
        self.assertIn("INSERT OR UPDATE INTO NodeEmbedding", args_tx[0])

        # Verify data passed to generate_embeddings_partitioned reached execute_update
        rows = kwargs_tx["params"]["rows"]
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0][0], "dc/1")
        self.assertEqual(rows[1][0], "dc/3")
        self.assertEqual(rows[0][2], [0.1, 0.2])


    def test_revert_single_import(self):
        mock_spanner_client = MagicMock()
        mock_spanner_client.get_import_latest_version.return_value = "gs://bucket/path/v2/*/*.mcf"
        mock_spanner_client.get_import_version_history.return_value = [
            "gs://bucket/path/v1/*/*.mcf"
        ]
        mock_spanner_client.revert_import_state.return_value = True
        app.dependency_overrides[get_spanner_client] = lambda: mock_spanner_client

        payload = {
            "importName": "foo:bar:imp1",
            "workflowId": "wf-123",
            "dryRun": False
        }
        response = client.post("/imports/revert", json=payload)
        self.assertEqual(response.status_code, 200)
        data = response.json()
        self.assertEqual(data["status"], "OK")
        self.assertEqual(data["message"], "Reverted foo:bar:imp1: gs://bucket/path/v2/*/*.mcf -> gs://bucket/path/v1/*/*.mcf")
        self.assertTrue(data["reverted"])
        self.assertEqual(len(data["revertedImports"]), 1)
        self.assertEqual(data["revertedImports"][0]["importName"], "foo:bar:imp1")
        self.assertEqual(data["revertedImports"][0]["failedVersion"], "gs://bucket/path/v2/*/*.mcf")
        self.assertEqual(data["revertedImports"][0]["restoredVersion"], "gs://bucket/path/v1/*/*.mcf")
        mock_spanner_client.get_import_latest_version.assert_called_once_with("imp1")
        mock_spanner_client.get_import_version_history.assert_called_once_with("imp1", limit=1, status="SUCCESS")
        mock_spanner_client.revert_import_state.assert_called_once_with(
            import_name="imp1",
            new_latest_version_path="gs://bucket/path/v1/*/*.mcf",
            previous_version="gs://bucket/path/v1/*/*.mcf",
            workflow_id="wf-123",
            comment="Reverted batch workflow (wf-123)"
        )

    def test_revert_single_import_without_workflow_id(self):
        mock_spanner_client = MagicMock()
        mock_spanner_client.get_import_latest_version.return_value = "gs://bucket/path/v2/*/*.mcf"
        mock_spanner_client.get_import_version_history.return_value = [
            "gs://bucket/path/v1/*/*.mcf"
        ]
        mock_spanner_client.revert_import_state.return_value = True
        app.dependency_overrides[get_spanner_client] = lambda: mock_spanner_client

        payload = {
            "importName": "foo:bar:imp1",
            "dryRun": False
        }
        response = client.post("/imports/revert", json=payload)
        self.assertEqual(response.status_code, 200)
        data = response.json()
        self.assertEqual(data["status"], "OK")
        self.assertEqual(data["message"], "Reverted foo:bar:imp1: gs://bucket/path/v2/*/*.mcf -> gs://bucket/path/v1/*/*.mcf")
        self.assertTrue(data["reverted"])
        self.assertEqual(data["revertedImports"][0]["failedVersion"], "gs://bucket/path/v2/*/*.mcf")
        self.assertEqual(data["revertedImports"][0]["restoredVersion"], "gs://bucket/path/v1/*/*.mcf")
        mock_spanner_client.get_import_latest_version.assert_called_once_with("imp1")
        mock_spanner_client.revert_import_state.assert_called_once_with(
            import_name="imp1",
            new_latest_version_path="gs://bucket/path/v1/*/*.mcf",
            previous_version="gs://bucket/path/v1/*/*.mcf",
            workflow_id=None,
            comment="Reverted import state"
        )

    def test_revert_multiple_imports(self):
        mock_spanner_client = MagicMock()
        mock_spanner_client.get_imports_for_workflow.return_value = ["imp1", "imp2"]
        mock_spanner_client.get_import_latest_version.side_effect = lambda name: (
            "gs://bucket/path/v2/*/*.mcf" if name == "imp1" else "gs://bucket/path/v3/*/*.mcf"
        )
        mock_spanner_client.get_import_version_history.side_effect = lambda name, **kwargs: [
            "gs://bucket/path/v1/*/*.mcf"
        ] if name == "imp1" else [
            "gs://bucket/path/v2/*/*.mcf"
        ]
        mock_spanner_client.revert_import_state.return_value = True
        app.dependency_overrides[get_spanner_client] = lambda: mock_spanner_client

        payload = {
            "workflowId": "wf-123",
            "dryRun": True
        }
        response = client.post("/imports/revert", json=payload)
        self.assertEqual(response.status_code, 200)
        data = response.json()
        self.assertEqual(data["status"], "OK")
        self.assertEqual(data["message"], "Reverted imp1: gs://bucket/path/v2/*/*.mcf -> gs://bucket/path/v1/*/*.mcf, imp2: gs://bucket/path/v3/*/*.mcf -> gs://bucket/path/v2/*/*.mcf")
        self.assertTrue(data["reverted"])
        self.assertEqual(len(data["revertedImports"]), 2)
        self.assertEqual(data["revertedImports"][0]["importName"], "imp1")
        self.assertEqual(data["revertedImports"][0]["failedVersion"], "gs://bucket/path/v2/*/*.mcf")
        self.assertEqual(data["revertedImports"][0]["restoredVersion"], "gs://bucket/path/v1/*/*.mcf")
        self.assertEqual(data["revertedImports"][1]["importName"], "imp2")
        self.assertEqual(data["revertedImports"][1]["failedVersion"], "gs://bucket/path/v3/*/*.mcf")
        self.assertEqual(data["revertedImports"][1]["restoredVersion"], "gs://bucket/path/v2/*/*.mcf")
        mock_spanner_client.get_imports_for_workflow.assert_called_once_with("wf-123")

    def test_revert_neither_import_name_nor_workflow_id(self):
        mock_spanner_client = MagicMock()
        app.dependency_overrides[get_spanner_client] = lambda: mock_spanner_client
        payload = {
            "dryRun": True
        }
        response = client.post("/imports/revert", json=payload)
        self.assertEqual(response.status_code, 400)
        data = response.json()
        self.assertEqual(data["detail"], "Either importName or workflowId must be provided.")


    @patch('routes.imports.import_utils.get_ingestion_metrics')
    def test_update_ingestion_status(self, mock_get_ingestion_metrics):
        mock_spanner_client = MagicMock()
        app.dependency_overrides[get_spanner_client] = lambda: mock_spanner_client

        mock_metrics = {
            'execution_time': 120,
            'node_count': 1000,
            'edge_count': 2000,
            'obs_count': 500,
            'ts_count': 300,
        }
        mock_get_ingestion_metrics.return_value = mock_metrics

        payload = {
            "importList": [{"importName": "import1"}],
            "workflowId": "wf-123",
            "status": "SUCCESS",
            "jobId": "job-456"
        }

        response = client.post("/imports/ingestion-status", json=payload)

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["status"], "OK")
        mock_spanner_client.update_ingestion_status.assert_called_once_with(
            [{"importName": "import1", "latestVersion": None}], "wf-123", "SUCCESS"
        )
        mock_get_ingestion_metrics.assert_called_once_with(
            config.PROJECT_ID, config.LOCATION, "job-456"
        )
        mock_spanner_client.update_import_version_history.assert_called_once_with(
            [{"importName": "import1", "latestVersion": None}], "wf-123", status="SUCCESS", metrics=mock_metrics
        )

    @patch('routes.imports.import_utils.get_ingestion_metrics')
    def test_update_ingestion_history_pending(self, mock_get_ingestion_metrics):
        mock_spanner_client = MagicMock()
        app.dependency_overrides[get_spanner_client] = lambda: mock_spanner_client

        payload = {
            "workflowId": "wf-123",
            "status": "PENDING",
            "stage": "dataflow",
            "importList": [{"importName": "import1"}]
        }

        response = client.post("/imports/ingestion-history", json=payload)

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["status"], "OK")
        mock_spanner_client.update_ingestion_history.assert_called_once_with(
            workflow_id="wf-123",
            status="PENDING",
            stage="dataflow",
            job_id=None,
            ingested_imports=["import1"],
            metrics=None
        )
        mock_get_ingestion_metrics.assert_not_called()

    @patch('routes.imports.import_utils.get_ingestion_metrics')
    def test_update_ingestion_history_success(self, mock_get_ingestion_metrics):
        mock_spanner_client = MagicMock()
        app.dependency_overrides[get_spanner_client] = lambda: mock_spanner_client

        mock_metrics = {
            'execution_time': 120,
            'node_count': 1000,
            'edge_count': 2000,
            'obs_count': 500,
            'ts_count': 300,
        }
        mock_get_ingestion_metrics.return_value = mock_metrics

        payload = {
            "workflowId": "wf-123",
            "status": "SUCCESS",
            "stage": "dataflow",
            "jobId": "job-456",
            "importList": [{"importName": "import1"}]
        }

        response = client.post("/imports/ingestion-history", json=payload)

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["status"], "OK")
        mock_get_ingestion_metrics.assert_called_once_with(
            config.PROJECT_ID, config.LOCATION, "job-456"
        )
        mock_spanner_client.update_ingestion_history.assert_called_once_with(
            workflow_id="wf-123",
            status="SUCCESS",
            stage="dataflow",
            job_id="job-456",
            ingested_imports=["import1"],
            metrics=mock_metrics
        )

    @patch('routes.imports.import_utils.get_ingestion_metrics')
    def test_update_ingestion_history_failure(self, mock_get_ingestion_metrics):
        mock_spanner_client = MagicMock()
        app.dependency_overrides[get_spanner_client] = lambda: mock_spanner_client

        mock_metrics = {
            'execution_time': 120,
            'node_count': 1000,
            'edge_count': 2000,
            'obs_count': 500,
            'ts_count': 300,
        }
        mock_get_ingestion_metrics.return_value = mock_metrics

        payload = {
            "workflowId": "wf-123",
            "status": "FAILURE",
            "stage": "dataflow",
            "jobId": "job-456",
            "importList": [{"importName": "import1"}]
        }

        response = client.post("/imports/ingestion-history", json=payload)

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["status"], "OK")
        mock_get_ingestion_metrics.assert_not_called()
        mock_spanner_client.update_ingestion_history.assert_called_once_with(
            workflow_id="wf-123",
            status="FAILURE",
            stage="dataflow",
            job_id="job-456",
            ingested_imports=["import1"],
            metrics=None
        )

    @patch('routes.imports.import_utils.get_ingestion_metrics')
    def test_update_ingestion_history_rollback(self, mock_get_ingestion_metrics):
        mock_spanner_client = MagicMock()
        app.dependency_overrides[get_spanner_client] = lambda: mock_spanner_client

        mock_metrics = {
            'execution_time': 120,
            'node_count': 1000,
            'edge_count': 2000,
            'obs_count': 500,
            'ts_count': 300,
        }
        mock_get_ingestion_metrics.return_value = mock_metrics

        payload = {
            "workflowId": "wf-123",
            "status": "ROLLBACK",
            "stage": "dataflow",
            "jobId": "job-456",
            "importList": [{"importName": "import1"}]
        }

        response = client.post("/imports/ingestion-history", json=payload)

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["status"], "OK")
        mock_get_ingestion_metrics.assert_called_once_with(
            config.PROJECT_ID, config.LOCATION, "job-456"
        )
        mock_spanner_client.update_ingestion_history.assert_called_once_with(
            workflow_id="wf-123",
            status="ROLLBACK",
            stage="dataflow",
            job_id="job-456",
            ingested_imports=["import1"],
            metrics=mock_metrics
        )

    @patch('config.PROJECT_ID', 'test-project')
    @patch('config.LOCATION', 'us-central1')
    def test_ingest_imports_submitted(self):
        mock_spanner_client = MagicMock()
        mock_spanner_client.get_import_info.return_value = [{
            "importName": "EurostatData",
            "latestVersion": "gs://bucket/path/*/*.mcf"
        }]
        mock_workflow_client = MagicMock()
        mock_execution = MagicMock()
        mock_execution.name = "projects/test-project/locations/us-central1/workflows/spanner-ingestion-workflow/executions/exec-123"
        mock_workflow_client.create_execution.return_value = mock_execution

        app.dependency_overrides[get_spanner_client] = lambda: mock_spanner_client
        app.dependency_overrides[get_workflow_client] = lambda: mock_workflow_client

        payload = {
            "importList": [{
                "importName": "EurostatData",
                "latestVersion": "gs://bucket/path/*/*.mcf",
            }]
        }
        response = client.post("/imports/ingest", json=payload)
        self.assertEqual(response.status_code, 200)
        data = response.json()
        self.assertEqual(data["status"], "SUBMITTED")
        self.assertEqual(data["executionName"], "projects/test-project/locations/us-central1/workflows/spanner-ingestion-workflow/executions/exec-123")
        self.assertEqual(len(data["importList"]), 1)
        self.assertEqual(data["importList"][0]["importName"], "EurostatData")
        mock_spanner_client.get_import_info.assert_called_once()
        mock_workflow_client.create_execution.assert_called_once()

    def test_ingest_imports_skipped(self):
        mock_spanner_client = MagicMock()
        mock_spanner_client.get_import_info.return_value = []
        mock_workflow_client = MagicMock()

        app.dependency_overrides[get_spanner_client] = lambda: mock_spanner_client
        app.dependency_overrides[get_workflow_client] = lambda: mock_workflow_client

        payload = {
            "importList": [{
                "importName": "EurostatData",
                "latestVersion": "gs://bucket/path/*/*.mcf",
            }]
        }
        response = client.post("/imports/ingest", json=payload)
        self.assertEqual(response.status_code, 200)
        data = response.json()
        self.assertEqual(data["status"], "SKIPPED")
        self.assertIsNone(data["executionName"])
        self.assertEqual(len(data["importList"]), 0)
        mock_spanner_client.get_import_info.assert_called_once()
        mock_workflow_client.create_execution.assert_not_called()



    @patch('routes.cache.redis.Redis')
    def test_clear_redis_cache_success(self, mock_redis_class):
        mock_redis_instance = MagicMock()
        mock_redis_class.return_value.__enter__.return_value = mock_redis_instance

        with patch.object(config, 'REDIS_HOST', '10.0.0.5'),              patch.object(config, 'REDIS_PORT', '6379'),              patch.object(config, 'REDIS_PASSWORD', 'test-pass'),              patch.object(config, 'REDIS_CA_CERT_PATH', '/path/to/cert.pem'):
            response = client.post('/cache/clear')
            self.assertEqual(response.status_code, 200)
            data = response.json()
            self.assertEqual(data['status'], 'SUCCESS')
            self.assertEqual(data['message'], 'Cache cleared')
            mock_redis_class.assert_called_once_with(
                host='10.0.0.5',
                port=6379,
                password='test-pass',
                ssl=True,
                ssl_ca_certs='/path/to/cert.pem',
            )
            mock_redis_instance.flushall.assert_called_once_with(asynchronous=True)

    def test_clear_redis_cache_skipped_when_no_host(self):
        with patch.object(config, 'REDIS_HOST', None):
            response = client.post('/cache/clear')
            self.assertEqual(response.status_code, 200)
            data = response.json()
            self.assertEqual(data['status'], 'SKIPPED')

    def test_get_import_version_success(self):
        mock_spanner_client = MagicMock()
        mock_spanner_client.get_import_version_record.return_value = {
            "version": "gs://bucket/path/v1/*/*.mcf",
            "workflowId": "wf-123",
            "updateTimestamp": "2026-10-08T10:00:00+00:00",
        }
        app.dependency_overrides[get_spanner_client] = lambda: mock_spanner_client

        response = client.get("/imports/version", params={"importName": "foo:bar:imp1"})
        self.assertEqual(response.status_code, 200)
        data = response.json()
        self.assertEqual(data["status"], "OK")
        self.assertEqual(data["importName"], "foo:bar:imp1")
        self.assertEqual(data["version"], "gs://bucket/path/v1/*/*.mcf")
        self.assertEqual(data["workflowId"], "wf-123")
        self.assertEqual(data["updateTimestamp"], "2026-10-08T10:00:00+00:00")
        mock_spanner_client.get_import_version_record.assert_called_once_with(
            "imp1", status="SUCCESS"
        )

    def test_get_import_version_not_found(self):
        mock_spanner_client = MagicMock()
        mock_spanner_client.get_import_version_record.return_value = None
        app.dependency_overrides[get_spanner_client] = lambda: mock_spanner_client

        response = client.get("/imports/version", params={"importName": "imp1"})
        self.assertEqual(response.status_code, 200)
        data = response.json()
        self.assertEqual(data["status"], "OK")
        self.assertEqual(data["importName"], "imp1")
        self.assertIsNone(data["version"])
        self.assertIsNone(data["workflowId"])
        self.assertIsNone(data["updateTimestamp"])

    def test_get_import_version_missing_import_name(self):
        mock_spanner_client = MagicMock()
        app.dependency_overrides[get_spanner_client] = lambda: mock_spanner_client

        response = client.get("/imports/version")
        self.assertEqual(response.status_code, 400)
        self.assertEqual(response.json()["detail"], "importName must be provided.")

    def test_get_lock_status_locked(self):
        mock_spanner_client = MagicMock()
        mock_spanner_client.get_lock_status.return_value = {
            "lockOwner": "wf-123",
            "locked": True,
            "acquiredTimestamp": "2026-10-08T10:00:00+00:00",
            "ageSeconds": 300.0,
        }
        app.dependency_overrides[get_spanner_client] = lambda: mock_spanner_client

        response = client.get("/database/lock/status")
        self.assertEqual(response.status_code, 200)
        data = response.json()
        self.assertEqual(data["status"], "OK")
        self.assertTrue(data["locked"])
        self.assertEqual(data["lockOwner"], "wf-123")
        self.assertEqual(data["acquiredTimestamp"], "2026-10-08T10:00:00+00:00")
        self.assertEqual(data["ageSeconds"], 300.0)
        self.assertEqual(data["alertLevel"], "OK")
        mock_spanner_client.get_lock_status.assert_called_once()

    def test_get_lock_status_unlocked(self):
        mock_spanner_client = MagicMock()
        mock_spanner_client.get_lock_status.return_value = {
            "lockOwner": None,
            "locked": False,
            "acquiredTimestamp": None,
            "ageSeconds": None,
        }
        app.dependency_overrides[get_spanner_client] = lambda: mock_spanner_client

        response = client.get("/database/lock/status")
        self.assertEqual(response.status_code, 200)
        data = response.json()
        self.assertEqual(data["status"], "OK")
        self.assertFalse(data["locked"])
        self.assertIsNone(data["lockOwner"])
        self.assertIsNone(data["acquiredTimestamp"])
        self.assertIsNone(data["ageSeconds"])
        self.assertEqual(data["alertLevel"], "OK")
        mock_spanner_client.get_lock_status.assert_called_once()

    def test_get_lock_status_alert_thresholds(self):
        mock_spanner_client = MagicMock()
        app.dependency_overrides[get_spanner_client] = lambda: mock_spanner_client

        with patch.object(config, 'SPANNER_RETENTION_SECONDS', 1000):
            # Under 50%
            mock_spanner_client.get_lock_status.return_value = {
                "locked": True,
                "lockOwner": "wf-1",
                "acquiredTimestamp": "2026-10-12T00:00:00Z",
                "ageSeconds": 400.0,
            }
            res = client.get("/database/lock/status")
            self.assertEqual(res.json()["alertLevel"], "OK")

            # >= 50%
            mock_spanner_client.get_lock_status.return_value["ageSeconds"] = 550.0
            with self.assertLogs(level="WARNING") as cm:
                res = client.get("/database/lock/status")
            self.assertEqual(res.json()["alertLevel"], "WARNING_50PCT")
            self.assertTrue(
                any("INGESTION_LOCK_HELD_50PCT_WARNING" in r.getMessage()
                    for r in cm.records))

            # >= 90%
            mock_spanner_client.get_lock_status.return_value["ageSeconds"] = 920.0
            with self.assertLogs(level="WARNING") as cm:
                res = client.get("/database/lock/status")
            self.assertEqual(res.json()["alertLevel"], "WARNING_90PCT")
            self.assertTrue(
                any("INGESTION_LOCK_HELD_90PCT_WARNING" in r.getMessage()
                    for r in cm.records))

            # >= 100%
            mock_spanner_client.get_lock_status.return_value["ageSeconds"] = 1050.0
            with self.assertLogs(level="ERROR") as cm:
                res = client.get("/database/lock/status")
            self.assertEqual(res.json()["alertLevel"], "CRITICAL_100PCT")
            self.assertTrue(
                any("INGESTION_LOCK_HELD_100PCT_CRITICAL" in r.getMessage()
                    for r in cm.records))

    def test_verify_schema_migration_ok(self):
        mock_spanner_client = MagicMock()
        mock_spanner_client.has_schema_migration.return_value = True
        app.dependency_overrides[get_spanner_client] = lambda: mock_spanner_client

        response = client.post(
            "/database/schema/verify",
            json={"requiredMigration": "2026-09-14T19:53:25Z"},
        )
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["status"], "OK")
        mock_spanner_client.has_schema_migration.assert_called_once_with(
            "2026-09-14T19:53:25Z"
        )

    def test_verify_schema_migration_missing_returns_412(self):
        mock_spanner_client = MagicMock()
        mock_spanner_client.has_schema_migration.return_value = False
        app.dependency_overrides[get_spanner_client] = lambda: mock_spanner_client

        response = client.post(
            "/database/schema/verify",
            json={"requiredMigration": "2026-09-14T19:53:25Z"},
        )
        self.assertEqual(response.status_code, 412)
        self.assertIn("2026-09-14T19:53:25Z", response.json()["detail"])
        self.assertIn("datacommons admin migrate-db", response.json()["detail"])

    def test_verify_schema_migration_empty_returns_400(self):
        mock_spanner_client = MagicMock()
        app.dependency_overrides[get_spanner_client] = lambda: mock_spanner_client

        response = client.post(
            "/database/schema/verify",
            json={"requiredMigration": "   "},
        )
        self.assertEqual(response.status_code, 400)
        mock_spanner_client.has_schema_migration.assert_not_called()

    def test_verify_schema_migration_db_error_returns_500(self):
        mock_spanner_client = MagicMock()
        mock_spanner_client.has_schema_migration.side_effect = RuntimeError(
            "Spanner unavailable"
        )
        app.dependency_overrides[get_spanner_client] = lambda: mock_spanner_client

        response = client.post(
            "/database/schema/verify",
            json={"requiredMigration": "2026-09-14T19:53:25Z"},
        )
        self.assertEqual(response.status_code, 500)
        self.assertIn("Spanner unavailable", response.json()["detail"])

if __name__ == '__main__':
    unittest.main()
