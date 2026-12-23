# Copyright 2025 Google LLC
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

import logging
import os
from enum import Enum
from google.cloud import spanner
from google.cloud.spanner_v1 import Transaction
from google.cloud.spanner_v1.param_types import STRING, TIMESTAMP, Array, INT64
from datetime import datetime, timezone

logging.getLogger().setLevel(logging.INFO)


class IngestionState(str, Enum):
    SUCCESS = "SUCCESS"
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    FAILURE = "FAILURE"
    RETRY = "RETRY"  # Deprecated: replaced by ROLLBACK
    ROLLBACK = "ROLLBACK"


class IngestionStage(str, Enum):
    DATAFLOW = "dataflow"
    AGGREGATION = "aggregation"
    POSTPROCESSING = "postprocessing"
    ROLLBACK = "rollback"


class SpannerClient:
    """
    Spanner client to handle tasks like acquiring/releasing lock 
    and getting/updating import statuses.
    """
    _LOCK_ID = "global_ingestion_lock"

    def __init__(self,
                 project_id: str,
                 instance_id: str,
                 database_id: str,
                 emulator_host: str = None):
        """Initializes a Spanner client and connects to a specific database."""
        client_options = {"api_endpoint": "spanner.googleapis.com"}
        credentials = None
        if emulator_host:
            if os.environ.get("ENVIRONMENT", "").lower() == "production":
                raise ValueError(
                    "CRITICAL: Emulator settings detected in production environment!"
                )
            from google.auth.credentials import AnonymousCredentials

            credentials = AnonymousCredentials()
            client_options["api_endpoint"] = emulator_host
        else:
            client_options["quota_project_id"] = project_id

        spanner_client = spanner.Client(
            project=project_id,
            credentials=credentials,
            client_options=client_options,
            disable_builtin_metrics=True,
        )
        instance = spanner_client.instance(instance_id)
        database = instance.database(database_id)
        logging.info(f"Successfully initialized database: {database.name}")
        self.database = database
        self.project_id = project_id

    def acquire_lock(self, workflow_id: str, force: bool = False) -> bool:
        """Attempts to acquire the global ingestion lock.

        The lock is acquired if it is free or already assigned to
        `workflow_id`. A lock held by another workflow is never treated as
        stale; release it or hand it over with `force`.

        Args:
            workflow_id: The ID of the workflow attempting to acquire the lock.
            force: If True, takes over the lock even if it is held by another
                workflow (e.g. to hand the lock to a rerun after a failure).

        Returns:
            True if the lock was acquired, False otherwise.
        """
        logging.info(
            f"Attempting to acquire lock for {workflow_id} (force={force})")

        def _acquire(transaction: Transaction) -> bool:
            sql = "SELECT LockOwner FROM IngestionLock WHERE LockID = @lockId"
            params = {"lockId": self._LOCK_ID}
            param_types = {"lockId": STRING}

            row_found = False
            results = transaction.execute_sql(sql, params, param_types)
            for row in results:
                row_found = True
                current_owner = row[0]

            lock_is_available = False
            if not row_found:
                lock_is_available = True
            elif current_owner is None:
                lock_is_available = True
            elif current_owner == workflow_id:
                # Lock was assigned to this workflow (e.g. manually during a
                # rerun after a failure).
                logging.info(
                    f"Lock already assigned to {workflow_id}. Acquiring.")
                lock_is_available = True
            elif force:
                logging.warning(
                    f"Force-acquiring lock held by {current_owner} for {workflow_id}."
                )
                lock_is_available = True

            if lock_is_available:
                if not row_found:
                    sql_statement = """
                        INSERT INTO IngestionLock (LockID, LockOwner, AcquiredTimestamp)
                        VALUES (@lockId, @workflowId, PENDING_COMMIT_TIMESTAMP())
                    """
                    log_msg = f"Lock successfully acquired by {workflow_id} (new row created)"
                else:
                    sql_statement = """
                        UPDATE IngestionLock
                        SET LockOwner = @workflowId, AcquiredTimestamp = PENDING_COMMIT_TIMESTAMP()
                        WHERE LockID = @lockId
                    """
                    log_msg = f"Lock successfully acquired by {workflow_id} (existing row updated)"

                transaction.execute_update(sql_statement,
                                           params={
                                               "workflowId": workflow_id,
                                               "lockId": self._LOCK_ID
                                           },
                                           param_types={
                                               "workflowId": STRING,
                                               "lockId": STRING
                                           })
                logging.info(log_msg)
                return True
            else:
                logging.info(f"Lock is currently held by {current_owner}")
                return False

        try:
            return self.database.run_in_transaction(_acquire)
        except Exception as e:
            logging.error(f'Error acquiring lock for {workflow_id}: {e}')
            raise

    def release_lock(self, workflow_id: str) -> bool:
        """Releases the global lock.

        Args:
            workflow_id: The ID of the workflow attempting to release the lock.

        Returns:
            True if the lock was released, False otherwise.
        """
        logging.info(f"Attempting to release lock for {workflow_id}")

        def _release(transaction: Transaction) -> None:
            sql = "SELECT LockOwner, AcquiredTimestamp FROM IngestionLock WHERE LockID = @lockId"
            params = {"lockId": self._LOCK_ID}
            param_types = {"lockId": STRING}

            current_owner = None
            results = transaction.execute_sql(sql, params, param_types)
            for row in results:
                current_owner = row[0]

            if current_owner == workflow_id:
                sql = """
                    UPDATE IngestionLock
                    SET LockOwner = NULL, AcquiredTimestamp = NULL
                    WHERE LockID = @lockId
                """
                transaction.execute_update(sql,
                                           params={"lockId": self._LOCK_ID},
                                           param_types={"lockId": STRING})
                logging.info(f"Lock successfully released by {workflow_id}")
                return True
            else:
                logging.info(f"Lock is currently held by {current_owner}")
                return False

        try:
            return self.database.run_in_transaction(_release)
        except Exception as e:
            logging.error(f'Error releasing lock for {workflow_id}: {e}')
            raise

    def get_lock_status(self) -> dict:
        """Returns the current global ingestion lock owner, timestamp, and age."""
        sql = "SELECT LockOwner, AcquiredTimestamp FROM IngestionLock WHERE LockID = @lockId"
        try:
            with self.database.snapshot() as snapshot:
                results = snapshot.execute_sql(
                    sql,
                    params={"lockId": self._LOCK_ID},
                    param_types={"lockId": STRING},
                )
                for row in results:
                    owner, acquired_at = row[0], row[1]
                    if not owner or not acquired_at:
                        continue

                    age_seconds = None
                    if isinstance(acquired_at, datetime):
                        age_seconds = max(0.0, (datetime.now(timezone.utc) - acquired_at).total_seconds())

                    iso_timestamp = (
                        acquired_at.isoformat()
                        if hasattr(acquired_at, "isoformat")
                        else str(acquired_at)
                    )
                    return {
                        "locked": True,
                        "lockOwner": owner,
                        "acquiredTimestamp": iso_timestamp,
                        "ageSeconds": age_seconds,
                    }
            return {
                "locked": False,
                "lockOwner": None,
                "acquiredTimestamp": None,
                "ageSeconds": None,
            }
        except Exception as e:
            logging.error(f"Error getting lock status: {e}")
            raise

    def get_import_info(self, import_list: list | None, force_ingestion: bool = False) -> list:
        """Get the details of imports to ingest.

        If import_list is empty, return info for ready imports (STAGING) from Spanner DB.
        Otherwise, import_list is a list of dicts (or ImportItem objects) containing 'importName'
        and optional 'latestVersion' (which contains the full GCS graph path).

        Args:
            import_list: A list of dicts or objects containing 'importName' and optional 'latestVersion'.
            force_ingestion: Optional bool flag to force ingestion for all imports in the list.

        Returns:
            A list of dictionaries, where each dictionary contains 'importName' and 'latestVersion' (full GCS graph path).
        """
        if not import_list:
            return []

        pending_imports = []

        for item in import_list:
            import_name = item.get("importName") if isinstance(item, dict) else getattr(item, "importName", None)
            provided_version = item.get("latestVersion") if isinstance(item, dict) else getattr(item, "latestVersion", None)

            if import_name and provided_version:
                pending_imports.append({
                    "importName": import_name,
                    "latestVersion": provided_version,
                })

        logging.info(f"Fetching import details. Provided directly: {len(pending_imports)}")

        if pending_imports and not force_ingestion:
            names = [item["importName"] for item in pending_imports]
            if names:
                sql = "SELECT ImportName, LatestVersion FROM ImportStatus WHERE State = 'SUCCESS' AND ImportName IN UNNEST(@importNames)"
                try:
                    with self.database.snapshot() as snapshot:
                        results = snapshot.execute_sql(sql, params={"importNames": names}, param_types={"importNames": Array(STRING)})
                        success_imports = {row[0]: row[1] for row in results}
                        filtered_imports = []
                        for item in pending_imports:
                            if (
                                item["importName"] in success_imports
                                and success_imports[item["importName"]] == item["latestVersion"]
                            ):
                                logging.info(
                                    f"Skipping import {item['importName']}: version '{item['latestVersion']}' is already SUCCESS in ImportStatus."
                                )
                            else:
                                filtered_imports.append(item)
                        pending_imports = filtered_imports
                except Exception as e:
                    logging.error(f'Error checking candidate imports in ImportStatus: {e}')
                    raise

        logging.info(f"Found {len(pending_imports)} import jobs.")
        return pending_imports

    def update_ingestion_status(self, imports: list, workflow_id: str,
                                status: str):
        """Updates the ImportStatus table.

        Args:
            imports: List of import names (str) or import objects/dicts with importName and optional latestVersion.
            workflow_id: The ID of the workflow.
            status: The status of the ingestion.
        """
        if not imports:
            return

        logging.info(f"Updating ingestion status for {imports}")

        def _update(transaction: Transaction):
            columns = [
                "ImportName", "State", "WorkflowId", "StatusUpdateTimestamp",
                "LatestVersion"
            ]
            values = [
                [
                    item['importName'].split(':')[-1],
                    status,
                    workflow_id,
                    spanner.COMMIT_TIMESTAMP,
                    item.get('latestVersion')
                ]
                for item in imports
            ]
            transaction.insert_or_update(
                table="ImportStatus",
                columns=columns,
                values=values
            )

        try:
            self.database.run_in_transaction(_update)
            logging.info(f"Marked {len(imports)} import jobs as {status}.")
        except Exception as e:
            logging.error(f'Error updating ImportStatus table: {e}')
            raise

    def _get_workflow_execution_time(self,
                                     transaction: Transaction,
                                     workflow_id: str) -> int | None:
        """Calculates workflow execution time in seconds from IngestionHistory.CreationTimestamp."""
        try:
            res = list(
                transaction.execute_sql(
                    "SELECT CreationTimestamp FROM IngestionHistory WHERE WorkflowExecutionID = @workflowId",
                    params={"workflowId": workflow_id},
                    param_types={"workflowId": STRING}))
            if res and res[0][0] is not None:
                creation_time = res[0][0]
                if isinstance(creation_time, datetime):
                    if creation_time.tzinfo is None:
                        creation_time = creation_time.replace(
                            tzinfo=timezone.utc)
                    return max(
                        0,
                        int((datetime.now(timezone.utc) -
                             creation_time).total_seconds()))
        except Exception as e:
            logging.warning(
                f"Could not calculate execution time from CreationTimestamp: {e}"
            )
        return None

    def update_ingestion_history(self,
                                 workflow_id: str,
                                 status: IngestionState,
                                 stage: IngestionStage | None = None,
                                 job_id: str | None = None,
                                 ingested_imports: list | None = None,
                                 metrics: dict | None = None):
        """Updates the IngestionHistory table.

        Args:
            workflow_id: The ID of the workflow.
            status: The status of the ingestion stage (PENDING, RUNNING, SUCCESS, FAILURE).
            stage: The stage of the ingestion (dataflow, postprocessing, etc.).
            job_id: The Dataflow job ID.
            ingested_imports: List of ingested import names.
            metrics: A dictionary containing metrics about the ingestion.
        """

        logging.info(
            f"Updating IngestionHistory table for workflow {workflow_id} with status {status}, stage {stage}"
        )

        def _update(transaction: Transaction):
            status_str = status.value if hasattr(status, 'value') else status
            columns = ["WorkflowExecutionID", "Status"]
            values = [workflow_id, status_str]

            if stage:
                stage_str = stage.value if hasattr(stage, 'value') else stage
                columns.append("Stage")
                values.append(stage_str)

            if status == IngestionState.PENDING:
                columns.append("CreationTimestamp")
                values.append(spanner.COMMIT_TIMESTAMP)

            # The statements below allow us to construct a partial update, only for the fields that are set.
            if status in (IngestionState.SUCCESS, IngestionState.FAILURE,
                          IngestionState.RETRY, IngestionState.ROLLBACK):
                columns.append("CompletionTimestamp")
                values.append(spanner.COMMIT_TIMESTAMP)
                columns.append("IngestionFailure")
                values.append(status in (IngestionState.FAILURE,
                                         IngestionState.RETRY,
                                         IngestionState.ROLLBACK))

                # Calculate workflow execution time from CreationTimestamp
                exec_time = self._get_workflow_execution_time(
                    transaction, workflow_id)
                if exec_time is not None:
                    columns.append("ExecutionTime")
                    values.append(exec_time)

            if job_id:
                columns.append("DataflowJobID")
                values.append(job_id)

            if ingested_imports:
                columns.append("IngestedImports")
                values.append(ingested_imports)

            if metrics:
                metric_map = {
                    'node_count': 'NodeCount',
                    'edge_count': 'EdgeCount',
                    'obs_count': 'ObservationCount',
                    'ts_count': 'TimeSeriesCount',
                }
                for key, column in metric_map.items():
                    if key in metrics:
                        columns.append(column)
                        values.append(metrics[key])

            transaction.insert_or_update(table="IngestionHistory",
                                         columns=columns,
                                         values=[values])

        try:
            self.database.run_in_transaction(_update)
            logging.info(
                f"Updated IngestionHistory table for workflow {workflow_id}")
        except Exception as e:
            logging.error(f'Error updating IngestionHistory table: {e}')
            raise

    def update_import_version_history(self,
                                      import_list_json: list,
                                      workflow_id: str,
                                      status: str | None = None,
                                      metrics: dict | None = None):
        """Updates the ImportVersionHistory table.

        Args:
            import_list_json: A list of dictionaries containing import details.
            workflow_id: The ID of the workflow.
            status: The status of the import execution.
            metrics: Optional dictionary containing execution metrics.
        """
        if not import_list_json:
            return

        logging.info(
            f"Updating ImportVersionHistory table for workflow {workflow_id}")

        m = metrics if metrics else {}
        import_metrics = m.get('import_metrics', {})

        def _insert(transaction: Transaction):
            columns = [
                "ImportName", "Version", "UpdateTimestamp",
                "WorkflowExecutionID", "Status", "ExecutionTime",
                "NodeCount", "EdgeCount", "ObservationCount",
                "TimeSeriesCount", "Comment"
            ]
            exec_time = self._get_workflow_execution_time(
                transaction, workflow_id)
            if exec_time is None:
                exec_time = m.get('execution_time')

            version_history_values = []
            for import_json in import_list_json:
                import_name = import_json.get('importName')
                if not import_name:
                    continue

                short_name = import_name.split(':')[-1]
                counts = import_metrics.get(short_name) or import_json

                version_history_values.append([
                    short_name, import_json.get('latestVersion'),
                    spanner.COMMIT_TIMESTAMP, workflow_id, status,
                    exec_time,
                    counts.get('node_count') or counts.get('nodeCount'),
                    counts.get('edge_count') or counts.get('edgeCount'),
                    counts.get('obs_count') or counts.get('obsCount'),
                    counts.get('ts_count') or counts.get('tsCount'),
                    "ingestion-workflow:" + workflow_id
                ])

            if version_history_values:
                transaction.insert(table="ImportVersionHistory",
                                   columns=columns,
                                   values=version_history_values)

        try:
            self.database.run_in_transaction(_insert)
            logging.info(
                f"Updated ImportVersionHistory table for workflow {workflow_id}"
            )
        except Exception as e:
            logging.error(f'Error updating ImportVersionHistory table: {e}')
            raise

    def check_failed_imports(self) -> bool:
        """Checks if there are any failed imports."""
        try:
            with self.database.snapshot() as snapshot:
                results = snapshot.execute_sql(
                    "SELECT 1 FROM ImportStatus WHERE State IN ('RETRY', 'ROLLBACK') LIMIT 1"
                )
                return any(results)
        except Exception as e:
            logging.error(f'Error checking for retry/rollback imports: {e}')
            return True

    def get_imports_for_workflow(self, workflow_id: str) -> list[str]:
        """Gets the list of ingested imports for a given workflow execution ID from IngestionHistory.

        Args:
            workflow_id: The workflow execution ID.

        Returns:
            A list of import names, or an empty list if not found.
        """
        try:
            with self.database.snapshot() as snapshot:
                sql = "SELECT IngestedImports FROM IngestionHistory WHERE WorkflowExecutionID = @workflowId"
                results = snapshot.execute_sql(
                    sql,
                    params={'workflowId': workflow_id},
                    param_types={'workflowId': STRING}
                )
                rows = list(results)
                if rows and rows[0][0]:
                    return list(rows[0][0])
        except Exception as e:
            logging.error(f"Error querying IngestionHistory for workflow '{workflow_id}': {e}")
        return []

    def get_import_version_history(self,
                                   import_name: str,
                                   limit: int = 10,
                                   status: str = "SUCCESS") -> list[str]:
        """Queries ImportVersionHistory for an import's version history."""
        short_name = import_name.split(':')[-1]

        def _query(transaction: Transaction):
            sql_history = """
                SELECT Version FROM ImportVersionHistory
                WHERE ImportName = @importName AND Status = @status
                ORDER BY UpdateTimestamp DESC
                LIMIT @limit
            """
            results = transaction.execute_sql(
                sql_history,
                params={
                    'importName': short_name,
                    'limit': limit,
                    'status': status
                },
                param_types={
                    'importName': STRING,
                    'limit': INT64,
                    'status': STRING
                })
            return [row[0] for row in results]

        try:
            return self.database.run_in_transaction(_query)
        except Exception as e:
            logging.error(f"Error fetching version history for import '{short_name}': {e}")
            return []

    def get_import_version_record(self,
                                  import_name: str,
                                  status: str = "SUCCESS") -> dict | None:
        """Queries ImportVersionHistory for the latest matching version record."""
        short_name = import_name.split(':')[-1]
        sql = """
            SELECT Version, WorkflowExecutionID, UpdateTimestamp
            FROM ImportVersionHistory
            WHERE ImportName = @importName AND Status = @status
            ORDER BY UpdateTimestamp DESC
            LIMIT 1
        """
        try:
            with self.database.snapshot() as snapshot:
                results = snapshot.execute_sql(
                    sql,
                    params={
                        'importName': short_name,
                        'status': status
                    },
                    param_types={
                        'importName': STRING,
                        'status': STRING
                    })
                for row in results:
                    version, workflow_id, update_ts = row[0], row[1], row[2]
                    return {
                        "version": version,
                        "workflowId": workflow_id,
                        "updateTimestamp": (
                            update_ts.isoformat()
                            if hasattr(update_ts, "isoformat")
                            else update_ts
                        ),
                    }
            return None
        except Exception as e:
            logging.error(
                f"Error fetching version record for import '{short_name}': {e}"
            )
            return None

    def get_import_latest_version(self, import_name: str) -> str | None:
        """Queries ImportStatus for an import's current LatestVersion path."""
        short_name = import_name.split(':')[-1]

        def _query(transaction: Transaction):
            sql = """
                SELECT LatestVersion FROM ImportStatus
                WHERE ImportName = @importName
            """
            results = transaction.execute_sql(
                sql,
                params={'importName': short_name},
                param_types={'importName': STRING})
            rows = list(results)
            return rows[0][0] if (rows and rows[0][0]) else None

        try:
            return self.database.run_in_transaction(_query)
        except Exception as e:
            logging.error(f"Error fetching latest version for import '{short_name}': {e}")
            return None

    def revert_import_state(self,
                            import_name: str,
                            new_latest_version_path: str,
                            previous_version: str,
                            workflow_id: str,
                            comment: str) -> bool:
        """Updates ImportStatus and inserts into ImportVersionHistory to revert import state to STAGING."""
        short_name = import_name.split(':')[-1]

        def _update_txn(transaction: Transaction):
            # 1. Update ImportStatus
            transaction.execute_update(
                """
                UPDATE ImportStatus
                SET LatestVersion = @version, State = 'STAGING', StatusUpdateTimestamp = PENDING_COMMIT_TIMESTAMP()
                WHERE ImportName = @importName
                """,
                params={
                    'version': new_latest_version_path,
                    'importName': short_name
                },
                param_types={
                    'version': STRING,
                    'importName': STRING
                })

            # 2. Add entry to ImportVersionHistory
            transaction.execute_update(
                """
                INSERT INTO ImportVersionHistory (ImportName, Version, UpdateTimestamp, WorkflowExecutionID, Status, Comment)
                VALUES (@importName, @version, PENDING_COMMIT_TIMESTAMP(), @workflowId, 'STAGING', @comment)
                """,
                params={
                    'importName': short_name,
                    'version': previous_version,
                    'workflowId': workflow_id,
                    'comment': comment
                },
                param_types={
                    'importName': STRING,
                    'version': STRING,
                    'workflowId': STRING,
                    'comment': STRING
                })
            return True

        try:
            return self.database.run_in_transaction(_update_txn)
        except Exception as e:
            logging.error(f"Error reverting import state for '{short_name}': {e}")
            return False

    def has_schema_migration(self, creation_timestamp: str) -> bool:
        """Returns True if SchemaMigrations exists and contains `creation_timestamp`."""
        with self.database.snapshot(multi_use=True) as snapshot:
            table_rows = list(
                snapshot.execute_sql(
                    "SELECT 1 FROM information_schema.tables "
                    "WHERE table_schema IN ('', 'public') "
                    "AND table_name = 'SchemaMigrations' LIMIT 1"
                )
            )
            if not table_rows:
                return False

            migration_rows = list(
                snapshot.execute_sql(
                    "SELECT 1 FROM SchemaMigrations "
                    "WHERE CreationTimestamp = @creationTimestamp LIMIT 1",
                    params={"creationTimestamp": creation_timestamp},
                    param_types={"creationTimestamp": STRING},
                )
            )
            return bool(migration_rows)


