#!/bin/bash
#
# Triggers the Spanner ingestion workflow for a specific import.
#
# Usage:
#   ./pipeline/scripts/run_ingestion.sh <env: staging|prod> <importName> <latestVersion: full GCS path with wildcard> [--dry-run] [--dcp]
#
# By default this goes through the ingestion-helper service (POST /imports/ingest).
# With --dcp, it starts the Data Commons Platform (DCP) workflow instead. Both load
# into the same database.
#
# With --dry-run, nothing is loaded. The helper resolves the import list but does
# not start the workflow. The DCP workflow starts, checks its input and stops.
#
# Example:
#   ./pipeline/scripts/run_ingestion.sh \
#     staging USFed_ConstantMaturityRates_Test \
#     'gs://datcom-prod-imports/scripts/us_fed/treasury_constant_maturity_rates/USFed_ConstantMaturityRates_Test/2025_12_17T02_30_27_233484_08_00/**/*.mcf*' \
#     --dry-run

set -e

ENV="$(echo "$1" | xargs)"
# Lower-case for comparisons without bash 4 "${ENV,,}" (macOS ships bash 3.2).
ENV_LC="$(printf '%s' "$ENV" | LC_ALL=C tr '[:upper:]' '[:lower:]')"
IMPORT_NAME="$(echo "$2" | xargs)"
LATEST_VERSION="$(echo "$3" | xargs)"
DRY_RUN=false
USE_DCP=false

if [ -z "$ENV" ] || [ -z "$IMPORT_NAME" ] || [ -z "$LATEST_VERSION" ]; then
  echo "Usage: $0 <env: staging|prod> <importName> <latestVersion: full GCS path with wildcard> [--dry-run] [--dcp]"
  exit 1
fi

shift 3
for OPTION in "$@"; do
  case "$OPTION" in
    --dry-run) DRY_RUN=true ;;
    --dcp) USE_DCP=true ;;
    *)
      echo "Unknown option: '$OPTION'"
      exit 1
      ;;
  esac
done

LOCATION="us-central1"
PROJECT_NUMBER="965988403328"
DCP_WORKFLOW="main-dc-ingestion-workflow"

case "${ENV_LC}" in
  staging)
    HELPER_SERVICE="ingestion-helper-service-staging"
    DCP_PROJECT="datcom-dcp-staging"
    ;;
  prod|production)
    HELPER_SERVICE="ingestion-helper-service"
    DCP_PROJECT="datcom-dcp-prod"
    ;;
  *)
    echo "Unknown environment: '${ENV}'. Supported environments: staging, prod"
    exit 1
    ;;
esac

HELPER_URL="https://${HELPER_SERVICE}-${PROJECT_NUMBER}.${LOCATION}.run.app"

# Clean import name if passed with script path prefix (e.g. scripts/foo:Bar -> Bar)
CLEAN_IMPORT_NAME="${IMPORT_NAME##*:}"

# Both values go into a JSON string, so don't allow quotes or backslashes.
case "${CLEAN_IMPORT_NAME}${LATEST_VERSION}" in
  *[\"\\]*)
    echo "The import name and version can't contain double quotes or backslashes."
    exit 1
    ;;
esac

if [ "${USE_DCP}" = true ]; then
  MODE="INGEST"
  if [ "${DRY_RUN}" = true ]; then
    MODE="DRY_RUN"
  fi
  DATA="{\"importList\":[{\"importName\":\"${CLEAN_IMPORT_NAME}\",\"latestVersion\":\"${LATEST_VERSION}\"}],\"forceIngestion\":true,\"mode\":\"${MODE}\"}"

  echo "Starting ${DCP_WORKFLOW} in ${DCP_PROJECT} with input: ${DATA}"
  EXECUTION="$(gcloud workflows execute "${DCP_WORKFLOW}" \
    --project="${DCP_PROJECT}" --location="${LOCATION}" --data="${DATA}" --format='value(name)')"
  echo "Started ${EXECUTION}"
  echo "To check on it, run:"
  echo "  gcloud workflows executions describe ${EXECUTION}"
  exit 0
fi

DATA="{\"importList\":[{\"importName\":\"${CLEAN_IMPORT_NAME}\",\"latestVersion\":\"${LATEST_VERSION}\"}],\"forceIngestion\":true,\"dryRun\":${DRY_RUN}}"

echo "Requesting ingestion in ${ENV} via ${HELPER_URL}/imports/ingest with payload: ${DATA}"

HTTP_RESPONSE=$(curl -sS -w "\n%{http_code}" -X POST "${HELPER_URL}/imports/ingest" \
  -H "Authorization: Bearer $(gcloud auth print-identity-token)" \
  -H "Content-Type: application/json" \
  -d "${DATA}" || true)

HTTP_BODY=$(echo "${HTTP_RESPONSE}" | sed '$d')
HTTP_STATUS=$(echo "${HTTP_RESPONSE}" | tail -n 1)

echo "Response (${HTTP_STATUS}):"
echo "${HTTP_BODY}"

if [ -z "${HTTP_STATUS}" ] || [ "${HTTP_STATUS}" -lt 200 ] || [ "${HTTP_STATUS}" -ge 300 ]; then
  echo "Error: Failed to request ingestion (HTTP ${HTTP_STATUS:-unknown})."
  exit 1
fi
