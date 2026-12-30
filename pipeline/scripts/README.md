# Pipeline Utility Scripts

This directory contains utility and operations scripts for the Data Commons import and ingestion pipeline.

---

## Available Scripts

| Script | Description |
| :--- | :--- |
| **[`run_ingestion.sh`](run_ingestion.sh)** | Triggers the Cloud Spanner ingestion workflow for an import (supports `--dry-run`, and `--dcp` for the Data Commons Platform workflow). |
| **[`manage_lock.sh`](manage_lock.sh)** | Queries, releases, or force-acquires the global Spanner ingestion lock. |
| **[`get_version.sh`](get_version.sh)** | Fetches the last `SUCCESS` version for a given import from Spanner. |

---

## `run_ingestion.sh`

Triggers the `spanner-ingestion-workflow` for an import through the `ingestion-helper` service (`POST /imports/ingest`). The import is sent with `forceIngestion: true`, so it is ingested even if that version already succeeded. The script does not update the import's version in Spanner.

With `--dcp`, it starts the Data Commons Platform (DCP) workflow, `main-dc-ingestion-workflow`, in `datcom-dcp-staging` or `datcom-dcp-prod`. Both workflows load into the same database and share the ingestion lock. You need `roles/workflows.invoker` on the DCP project.

### Syntax

```bash
./pipeline/scripts/run_ingestion.sh <env> <importName> <latestVersion> [--dry-run] [--dcp]
```

### Arguments

- **`env`** *(required)*: Target environment (`staging` or `prod`).
- **`importName`** *(required)*: The import name (e.g. `USFed_ConstantMaturityRates_Test` or `scripts/us_fed/treasury_constant_maturity_rates:USFed_ConstantMaturityRates_Test`). If a `:` prefix is present, only the part after `:` is sent.
- **`latestVersion`** *(required)*: Full GCS path (with wildcard) to the graph files to ingest (e.g. `'gs://datcom-prod-imports/scripts/us_fed/treasury_constant_maturity_rates/USFed_ConstantMaturityRates_Test/2025_12_17T02_30_27_233484_08_00/**/*.mcf*'`).
- **`--dry-run`** *(optional)*: The helper resolves the import list and returns it without starting the workflow (`status: SKIPPED`). With `--dcp`, the workflow starts, checks its input, and stops before it takes the lock or loads anything.
- **`--dcp`** *(optional)*: Start the DCP workflow instead of calling the helper.

### Example

```bash
./pipeline/scripts/run_ingestion.sh \
  staging \
  USFed_ConstantMaturityRates_Test \
  'gs://datcom-prod-imports/scripts/us_fed/treasury_constant_maturity_rates/USFed_ConstantMaturityRates_Test/2025_12_17T02_30_27_233484_08_00/**/*.mcf*' \
  --dry-run
```

On success without `--dry-run`, the response has `status: SUBMITTED` and the workflow `executionName`. With `--dcp`, the script prints the execution name and the command to check on it.

---

## `manage_lock.sh`

Queries or updates the global ingestion lock (`IngestionLock`) in Spanner. Every workflow that loads into the database uses this lock, whichever project it runs in. You need read access to the `datcom-store` databases for `status`, and write access for `release` and `acquire`.

### Syntax

```bash
./pipeline/scripts/manage_lock.sh status <env>
./pipeline/scripts/manage_lock.sh <release|acquire> <env> <workflowId>
```

### Arguments

- **`mode`** *(required)*:
  - `status`: Shows the current lock owner and when it got the lock.
  - `release`: Releases the lock held by `workflowId`. Fails if the lock is not held by that workflow.
  - `acquire`: Force-assigns the lock to `workflowId`, even if another workflow holds it.
- **`env`** *(required)*: Target environment (`staging` or `prod`).
- **`workflowId`** *(required for `release` / `acquire`)*: The Cloud Workflows execution ID.

### When to use

- Use `status` to check which workflow execution currently holds the lock.
- A cancelled or crashed workflow never reaches its release step, so it keeps the lock. Use `release` to free it.
- Waiting workflows poll for the lock in no particular order, so after a `release` any of them may grab it. To hand the lock to a specific execution (e.g. a rerun after a failure), use `acquire` with that execution's ID instead; it picks up the lock on its next poll.

> [!CAUTION]
> `acquire` takes the lock away from whichever workflow holds it, including a running one. Make sure the current owner is no longer running first.

### Examples

```bash
# Check which workflow currently holds the lock.
./pipeline/scripts/manage_lock.sh status staging

# Free the lock held by a cancelled execution.
./pipeline/scripts/manage_lock.sh release staging 12345678-1234-1234-1234-123456789abc

# Hand the lock to a waiting rerun execution.
./pipeline/scripts/manage_lock.sh acquire prod 12345678-1234-1234-1234-123456789abc
```

---

## `get_version.sh`

Fetches the last `SUCCESS` version for an import from Spanner. You need read access to the `datcom-store` databases.

### Syntax

```bash
./pipeline/scripts/get_version.sh <env> <importName>
```

### Arguments

- **`env`** *(required)*: Target environment (`staging` or `prod`).
- **`importName`** *(required)*: The import name (e.g. `USFed_ConstantMaturityRates_Test` or `scripts/us_fed/treasury_constant_maturity_rates:USFed_ConstantMaturityRates_Test`).

### Example

```bash
./pipeline/scripts/get_version.sh \
  staging \
  USFed_ConstantMaturityRates_Test
```
