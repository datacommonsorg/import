#!/bin/bash
#
# Queries or updates the global ingestion lock (IngestionLock) in Spanner.
#
# Every workflow that loads into the database uses this lock, whichever project
# it runs in. You need write access to the database to release or acquire it.
#
# Modes:
#   status   Shows the current lock owner and when it got the lock.
#   release  Releases the lock held by <workflowId>.
#   acquire  Force-assigns the lock to <workflowId>, even if another workflow
#            holds it. Use this to hand the lock to a rerun workflow (e.g.
#            after a previous workflow failed or was cancelled); the waiting
#            workflow picks it up on its next poll.
#
# Usage:
#   ./pipeline/scripts/manage_lock.sh status <env: staging|prod>
#   ./pipeline/scripts/manage_lock.sh <release|acquire> <env: staging|prod> <workflowId>
#
# Examples:
#   ./pipeline/scripts/manage_lock.sh status staging
#   ./pipeline/scripts/manage_lock.sh release staging 12345678-1234-1234-1234-123456789abc
#   ./pipeline/scripts/manage_lock.sh acquire prod 12345678-1234-1234-1234-123456789abc
#

set -e

MODE="$1"
# Lower-case for comparisons without bash 4 "${MODE,,}" (macOS ships bash 3.2).
MODE_LC="$(printf '%s' "$MODE" | LC_ALL=C tr '[:upper:]' '[:lower:]')"
ENV="$2"
# Lower-case for comparisons without bash 4 "${ENV,,}" (macOS ships bash 3.2).
ENV_LC="$(printf '%s' "$ENV" | LC_ALL=C tr '[:upper:]' '[:lower:]')"
WORKFLOW_ID="$3"

usage() {
  echo "Usage:"
  echo "  $0 status <env: staging|prod>"
  echo "  $0 <release|acquire> <env: staging|prod> <workflowId>"
  echo "Examples:"
  echo "  $0 status staging"
  echo "  $0 release staging 12345678-1234-1234-1234-123456789abc"
  exit 1
}

if [ -z "$MODE" ] || [ -z "$ENV" ]; then
  usage
fi

if [ "${MODE_LC}" != "status" ] && [ -z "$WORKFLOW_ID" ]; then
  usage
fi

# The ID goes into a SQL statement, so only allow the characters that IDs use.
if [ -n "$WORKFLOW_ID" ] && ! printf '%s' "$WORKFLOW_ID" | LC_ALL=C grep -Eqx '[A-Za-z0-9_-]+'; then
  echo "Invalid workflow ID: '${WORKFLOW_ID}'. Only letters, numbers, '-' and '_' are allowed."
  exit 1
fi

case "${ENV_LC}" in
  staging)
    SPANNER_INSTANCE="dc-graph-staging"
    ;;
  prod|production)
    SPANNER_INSTANCE="dc-graph-prod"
    ;;
  *)
    echo "Unknown environment: '${ENV}'. Supported environments: staging, prod"
    exit 1
    ;;
esac

LOCK_ID="global_ingestion_lock"

# Runs a SQL statement. Extra arguments are passed to gcloud.
run_sql() {
  local sql="$1"
  shift
  gcloud spanner databases execute-sql dc_graph \
    --project=datcom-store \
    --instance="${SPANNER_INSTANCE}" \
    --sql="${sql}" "$@"
}

# MAX makes this return one row even if the lock has never been used.
show_lock() {
  run_sql "SELECT IFNULL(MAX(LockOwner), '(lock is free)') AS LockOwner,
      MAX(AcquiredTimestamp) AS AcquiredTimestamp,
      TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(AcquiredTimestamp), MINUTE) AS MinutesHeld
    FROM IngestionLock WHERE LockID = '${LOCK_ID}'"
}

# The updates return the lock's row if they changed it, and nothing if they didn't.
case "${MODE_LC}" in
  status)
    show_lock
    exit 0
    ;;
  release)
    CHANGED="$(run_sql "UPDATE IngestionLock SET LockOwner = NULL, AcquiredTimestamp = NULL
      WHERE LockID = '${LOCK_ID}' AND LockOwner = '${WORKFLOW_ID}'
      THEN RETURN LockID" --format='value(rows[0][0])')"
    ;;
  acquire)
    CHANGED="$(run_sql "INSERT OR UPDATE INTO IngestionLock (LockID, LockOwner, AcquiredTimestamp)
      VALUES ('${LOCK_ID}', '${WORKFLOW_ID}', PENDING_COMMIT_TIMESTAMP())
      THEN RETURN LockID" --format='value(rows[0][0])')"
    ;;
  *)
    echo "Unknown mode: '${MODE}'. Supported modes: status, release, acquire"
    usage
    ;;
esac

if [ "${CHANGED}" != "${LOCK_ID}" ]; then
  echo "Error: Failed to ${MODE_LC} the lock. Workflow '${WORKFLOW_ID}' doesn't hold it in ${ENV}:"
  show_lock
  exit 1
fi
echo "Successfully completed lock ${MODE_LC} for workflow '${WORKFLOW_ID}' in ${ENV}."
