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

"""Deletes aggregated data in Spanner using Partitioned DML."""

import concurrent.futures
import logging
from typing import List, Sequence
from google.cloud import spanner

from .common import (
    TOPIC_LIST_PROVENANCE,
    get_low_priority_request_options,
    get_provenance_name,
    get_provenance_prefix,
)

# Default timeout for partitioned DML streaming RPCs (12 hours = 43200 seconds),
# matching Cloud Run Job / Workflow execution limits.
DEFAULT_DELETION_TIMEOUT_SECONDS = 43200.0


def _sql_string_list(values: Sequence[str]) -> str:
    """Formats internal predicate names as a SQL list of string literals.

    E.g. ('linkedMember', 'linkedMemberOf') -> "'linkedMember', 'linkedMemberOf'".
    Only plain alphanumeric names are accepted, so the values can be inlined in
    the SQL safely (as the other predicate filters in this file are).
    """
    for value in values:
        if not value.isalnum():
            raise ValueError(f"Unexpected predicate name: {value!r}")
    return ", ".join(f"'{value}'" for value in values)


class AggregationDeleter:
    """Handles deletion of aggregated data in Spanner."""

    def __init__(
        self,
        project_id: str,
        instance_id: str,
        database_id: str,
        is_base_dc: bool = True,
        timeout: float = DEFAULT_DELETION_TIMEOUT_SECONDS,
    ):
        self.project_id = project_id
        self.instance_id = instance_id
        self.database_id = database_id
        self.is_base_dc = is_base_dc
        self.timeout = timeout
        self._spanner_database = None

    @property
    def spanner_database(self):
        """Lazily initializes and returns the Spanner Database client."""
        if self._spanner_database is None:
            spanner_client = spanner.Client(
                project=self.project_id,
                disable_builtin_metrics=True,
            )
            instance = spanner_client.instance(self.instance_id)
            database = instance.database(self.database_id)
            self._configure_streaming_timeout(database)
            self._spanner_database = database
            logging.info(
                f"Initialized Spanner client for deleter: {self._spanner_database.name}"
            )
        return self._spanner_database

    def _configure_streaming_timeout(self, database) -> None:
        """Applies self.timeout as the deadline for ExecuteStreamingSql RPCs.

        Partitioned DML runs as one ExecuteStreamingSql stream, but
        Database.execute_partitioned_dml() takes no timeout argument, so the
        generated client's 3600s default would cut every delete off at 1 hour.
        The library has no public setting for this, so override the default on
        this database's own client (which also covers the deleter's snapshot
        queries). Fails loudly rather than silently falling back to 1 hour;
        deleter_timeout_test.py pins this against the locked
        google-cloud-spanner and google-api-core versions.
        """
        deadline = float(self.timeout)
        try:
            transport = database.spanner_api.transport
            streaming_sql = transport._wrapped_methods[transport.execute_streaming_sql]
            # Read before writing: assigning to a renamed attribute would
            # silently do nothing.
            library_default = streaming_sql._timeout
            streaming_sql._timeout = deadline
        except (AttributeError, KeyError) as e:
            raise RuntimeError(
                "google-cloud-spanner/google-api-core internals changed: cannot set "
                "the ExecuteStreamingSql deadline used by Partitioned DML deletes."
            ) from e
        logging.info(
            f"Set Spanner ExecuteStreamingSql deadline to {deadline}s "
            f"(library default: {library_default}s)."
        )

    def delete_concurrent(
        self,
        delete_queries: List[tuple],
        params: dict,
        param_types: dict
    ) -> int:
        """Executes a list of partitioned DML delete queries from Spanner concurrently.
        
        Runs the provided deletions in parallel using a ThreadPoolExecutor.
        
        Args:
            delete_queries: List of tuples containing (table_name, sql_query, extra_desc).
            params: Dictionary of parameters for the queries.
            param_types: Dictionary of parameter types for the queries.

        Returns:
            The total number of rows deleted across all executed queries.
        """
        total_rows = 0
        def _execute_delete(table_name: str, sql: str, extra_desc: str) -> int:
            rows = self.spanner_database.execute_partitioned_dml(
                sql,
                params=params,
                param_types=param_types,
                request_options=get_low_priority_request_options(),
            )
            logging.info(f"Deleted {rows} rows from {table_name} table{extra_desc}.")
            return rows

        if not delete_queries:
            return 0
        try:
            with concurrent.futures.ThreadPoolExecutor(
                max_workers=len(delete_queries)
            ) as executor:
                futures = [
                    executor.submit(_execute_delete, table, sql, desc)
                    for table, sql, desc in delete_queries
                ]
                for future in concurrent.futures.as_completed(futures):
                    total_rows += future.result()  # Propagate any worker thread exceptions to main thread
            return total_rows
        except Exception as e:
            logging.error(f"Failed to execute partitioned DML for deletions: {e}")
            raise

    def delete_aggregated_data(self, imports_to_delete: List[str]) -> None:
        """Deletes aggregated data for the specified imports from Spanner concurrently.

        Uses Partitioned DML to execute deletions, which is safe for large volumes.
        Runs deletions for Edge and TimeSeries in parallel using ThreadPoolExecutor.

        Args:
            imports_to_delete: List of import names (without dc/base/ prefix) to delete.
        """
        if not imports_to_delete:
            return

        logging.info(
            f"Deleting existing aggregated data for imports: {imports_to_delete}"
        )

        provenance_names = [
            get_provenance_name(name, self.is_base_dc) for name in imports_to_delete
        ]

        params = {"provenances": provenance_names}
        param_types = {
            "provenances": spanner.param_types.Array(spanner.param_types.STRING)
        }

        delete_queries = [
            ("Edge", "DELETE FROM Edge WHERE provenance IN UNNEST(@provenances)", ""),
            (
                "TimeSeries",
                "DELETE FROM TimeSeries WHERE provenance IN UNNEST(@provenances)",
                " (and cascaded Observations)",
            ),
        ]

        self.delete_concurrent(delete_queries, params, param_types)

    def delete_provenance_summaries(self, imports_to_delete: List[str]) -> int:
        """Deletes ProvenanceSummary records from KeyValueStore for the specified imports.

        Uses Partitioned DML to execute deletions across the secondary index KeyValueStoreByProvenance.

        Args:
            imports_to_delete: List of import names to delete summaries for.

        Returns:
            Number of rows deleted.
        """
        if not imports_to_delete:
            return 0

        logging.info(
            f"Deleting KeyValueStore ProvenanceSummary records for imports: {imports_to_delete}"
        )

        provenance_names = [
            get_provenance_name(name, self.is_base_dc) for name in imports_to_delete
        ]

        delete_queries = [
            (
                "KeyValueStore",
                "DELETE FROM KeyValueStore "
                "WHERE type = 'ProvenanceSummary' AND provenance IN UNNEST(@provenances)",
                " (ProvenanceSummary records)",
            ),
        ]
        params = {"provenances": provenance_names}
        param_types = {
            "provenances": spanner.param_types.Array(spanner.param_types.STRING)
        }
        return self.delete_concurrent(delete_queries, params, param_types)

    def delete_stat_var_group_edges(self) -> int:
        """Deletes all generated StatVarGroup edges across all provenances in Spanner."""
        prefix = f"{get_provenance_prefix(self.is_base_dc)}generated/"
        sql = (
            "DELETE FROM Edge "
            "WHERE STARTS_WITH(provenance, @prefix) "
            "AND predicate IN ('memberOf', 'specializationOf', 'linkedMemberOf', 'typeOf', 'name')"
        )
        params = {"prefix": prefix}
        param_types = {"prefix": spanner.param_types.STRING}
        rows = self.spanner_database.execute_partitioned_dml(
            sql,
            params=params,
            param_types=param_types,
            request_options=get_low_priority_request_options(),
        )
        logging.info(f"Deleted {rows} StatVarGroup edges across all provenances.")
        return rows

    def delete_linked_edges(
        self,
        imports_to_delete: List[str],
        edge_predicates: Sequence[str],
        linked_edge_predicates: Sequence[str] = (),
    ) -> int:
        """Deletes generated linked edges with the given predicates for the specified imports.

        Rows must match both an import's generated provenance and one of the
        predicates, so each linked edge calculation type deletes only the rows it
        writes and leaves the other types' rows alone.

        Args:
            imports_to_delete: Import names (without the dc/base/ prefix).
            edge_predicates: Predicates to delete from the Edge table.
            linked_edge_predicates: Predicates to delete from the LinkedEdge table.

        Returns:
            Number of rows deleted.
        """
        if not imports_to_delete:
            return 0
        logging.info(
            f"Deleting generated linked edges for imports {imports_to_delete}: "
            f"Edge predicates {list(edge_predicates)}, "
            f"LinkedEdge predicates {list(linked_edge_predicates)}"
        )
        provenance_names = [
            get_provenance_name(f"generated/{name}", self.is_base_dc)
            for name in imports_to_delete
        ]
        delete_queries = []
        if edge_predicates:
            delete_queries.append(
                (
                    "Edge",
                    "DELETE FROM Edge WHERE provenance IN UNNEST(@provenances) "
                    f"AND predicate IN ({_sql_string_list(edge_predicates)})",
                    f" ({', '.join(edge_predicates)})",
                )
            )
        if linked_edge_predicates:
            delete_queries.append(
                (
                    "LinkedEdge",
                    "DELETE FROM LinkedEdge WHERE provenance IN UNNEST(@provenances) "
                    f"AND predicate IN ({_sql_string_list(linked_edge_predicates)})",
                    f" ({', '.join(linked_edge_predicates)})",
                )
            )
        params = {"provenances": provenance_names}
        param_types = {
            "provenances": spanner.param_types.Array(spanner.param_types.STRING)
        }
        return self.delete_concurrent(delete_queries, params, param_types)

    def delete_topic_list_edges(self) -> int:
        """Deletes generated topic and peer group list edges and their literal nodes from Spanner."""
        provenance_name = get_provenance_name(TOPIC_LIST_PROVENANCE, self.is_base_dc)

        # 1. Query literal node IDs referenced by topic list edges
        sql_fetch_nodes = (
            "SELECT DISTINCT object_id "
            "FROM Edge "
            "WHERE provenance = @provenance "
            "AND predicate IN ('relevantVariableList', 'memberList')"
        )
        params = {"provenance": provenance_name}
        param_types = {"provenance": spanner.param_types.STRING}

        with self.spanner_database.snapshot() as snapshot:
            results = snapshot.execute_sql(
                sql_fetch_nodes,
                params=params,
                param_types=param_types,
                request_options=get_low_priority_request_options(),
            )
            string_literal_node_ids = [row[0] for row in results]

        # 2. Delete the edges from Edge table
        sql_delete_edges = (
            "DELETE FROM Edge "
            "WHERE provenance = @provenance "
            "AND predicate IN ('relevantVariableList', 'memberList')"
        )
        edge_rows = self.spanner_database.execute_partitioned_dml(
            sql_delete_edges,
            params=params,
            param_types=param_types,
            request_options=get_low_priority_request_options(),
        )

        # 3. Delete the corresponding literal nodes from Node table
        if string_literal_node_ids:
            chunk_size = 5000
            for i in range(0, len(string_literal_node_ids), chunk_size):
                chunk = string_literal_node_ids[i : i + chunk_size]
                keyset = spanner.KeySet(keys=[[node_id] for node_id in chunk])

                def _delete_chunk(transaction, k=keyset):
                    transaction.delete("Node", k)

                self.spanner_database.run_in_transaction(
                    _delete_chunk,
                    commit_request_options=get_low_priority_request_options(),
                )

        logging.info(
            f"Deleted {edge_rows} topic and peer group list edges and {len(string_literal_node_ids)} literal nodes for provenance: {provenance_name}"
        )
        return edge_rows
