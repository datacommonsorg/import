#!/bin/bash
#
# Fetches the last SUCCESSFUL version for a specific import from Spanner
# (ImportVersionHistory). You need read access to the database.
#
# Usage:
#   ./pipeline/scripts/get_version.sh <env: staging|prod> <importName>
#
# Example:
#   ./pipeline/scripts/get_version.sh \
#     staging USFed_ConstantMaturityRates_Test

set -e

ENV="$(echo "$1" | xargs)"
# Lower-case for comparisons without bash 4 "${ENV,,}" (macOS ships bash 3.2).
ENV_LC="$(printf '%s' "$ENV" | LC_ALL=C tr '[:upper:]' '[:lower:]')"
IMPORT_NAME="$(echo "$2" | xargs)"

if [ -z "$ENV" ] || [ -z "$IMPORT_NAME" ]; then
  echo "Usage: $0 <env: staging|prod> <importName>"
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

# Clean import name if passed with script path prefix (e.g. scripts/foo:Bar -> Bar)
CLEAN_IMPORT_NAME="${IMPORT_NAME##*:}"

# The name goes into a SQL statement, so don't allow quotes or backslashes.
case "${CLEAN_IMPORT_NAME}" in
  *[\'\"\\]*)
    echo "Invalid import name: ${CLEAN_IMPORT_NAME}"
    exit 1
    ;;
esac

echo "Fetching last successful version for '${CLEAN_IMPORT_NAME}' in ${ENV}..."

RESULT="$(gcloud spanner databases execute-sql dc_graph \
  --project=datcom-store \
  --instance="${SPANNER_INSTANCE}" \
  --sql="SELECT Version, WorkflowExecutionID, UpdateTimestamp FROM ImportVersionHistory
    WHERE ImportName = '${CLEAN_IMPORT_NAME}' AND Status = 'SUCCESS'
    ORDER BY UpdateTimestamp DESC LIMIT 1")"

if [ -z "${RESULT}" ]; then
  echo "No successful version found."
else
  echo "${RESULT}"
fi
