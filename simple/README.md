# Simple Stats Importer

This importer (also referred to as the "preprocessor") reads input CSV and MCF
files and writes the resulting graph out as sharded JSON-LD files. Those shards
are consumed by the Data Commons ingestion pipeline (the DCP ingestion workflow).

## Default usage

```shell
python3 -m stats.main --imports=<import>
```

Each import is a subdirectory of the input directory with its own
`config.json` (see [config.md](stats/config/config.md)). `--imports` is required: one
import, several comma-separated ones, or `ALL_IMPORTS` for every subdirectory
that has a `config.json`. By default it reads input files from the
`.data/input` folder and writes output to the `.data/output` folder.

## Other options

To see all parameters and overrides supported by the script:

```shell
python3 -m stats.main --help
```

## Output

All output is written under `--output_dir`, which can be a local path or a
`gs://` path:

* `jsonld/<import_name>_<timestamp>/<import_name>/`: the generated JSON-LD
  shards. Node shards are named `node-<index>-<uid>.jsonld` and observation
  shards are named `observation-<sanitized_input_file>-<index>.jsonld`.
* `preprocessor_reports/[<WORKFLOW_EXECUTION_ID>/]ingestion_report.json`: the
  run's status and a summary of each import folder, including the result of
  node-level validation (`validation`).
* `preprocessor_reports/[<WORKFLOW_EXECUTION_ID>/]validation_output.json`: the
  full node-level validation report (PROTOTYPE; see
  [VALIDATION.md](stats/validation/VALIDATION.md)).

To validate the input without writing JSON-LD, pass `--validate_only` (a dry
run, like `INGESTION_MODE=DRY_RUN`).

Under the ingestion workflow (`WORKFLOW_EXECUTION_ID` set and `TEMP_LOCATION`
a `gs://` path), the run's result, including any errors, is also written to
`$TEMP_LOCATION/datacommons/ingestion_records/<WORKFLOW_EXECUTION_ID>.json` for
the workflow. Elsewhere, a failed run logs its error and exits non-zero.

There is no database output. Each worker serializes its shards in memory and
writes them straight to the output directory as it imports (uploaded to GCS, or
written to the final path on local disk), with a few shards in flight at a time.
Nothing is staged in a local temporary directory.

## Environment variables

| Variable | Default | Description |
| --- | --- | --- |
| `LOG_LEVEL` | `INFO` | Python logging level. |
| `WORKFLOW_EXECUTION_ID` | *unset* | Set by the ingestion workflow. When set (and the output dir is on GCS), the run writes a handshake JSON file for the workflow. |
| `TEMP_LOCATION` | *unset* | GCS path the workflow handshake file is written under. |

## Checking a change for regressions

Before merging a change that may affect the output or performance, compare
it with `upstream/master` on a real dataset using the
[regression check tool](tools/regression/README.md):

```shell
python3 -m tools.regression --input_dir=//path/to/input -- --imports=<import>
```

It reports output differences (byte-level and semantic), wall and CPU time,
peak memory and log health, and exits non-zero on regressions.

## Container Build & CI/CD (`datacommons-data`)

This directory is packaged into the [gcr.io/datcom-ci/datacommons-data](https://console.cloud.google.com/artifacts/docker/datcom-ci/us/gcr.io/datacommons-data) container image using `simple/Dockerfile` and `simple/cloudbuild.yaml`.

### Automated CI/CD Builds

Cloud Build automatically runs `simple/cloudbuild.yaml` when commits are pushed to `master` that modify files under `simple/**` (excluding `simple/tests/**`, `simple/sample/**`, and `**.md`). Each automated build tags and pushes:

* `gcr.io/datcom-ci/datacommons-data:<7-char-import-sha>`
* `gcr.io/datcom-ci/datacommons-data:latest`

### Manual Dev Builds

To manually build and push a custom image tag to Artifact Registry via Cloud Build (without overwriting `:latest`):

```shell
./simple/scripts/push_image.sh <image-tag> [project-id]
```

If `project-id` is omitted, it defaults to `datcom-ci` (`gcr.io/datcom-ci/datacommons-data:<image-tag>`).

### Local Docker Build & Run

The container's `run.py` entrypoint requires `INPUT_DIR` and `OUTPUT_DIR`, and writes results under `$OUTPUT_DIR/datacommons/`. From the repo root:

```shell
# 1. Build the image locally.
docker build -t datacommons-data:local simple/

# 2a. Run it on a local data directory.
docker run --rm \
  -e INPUT_DIR=/data/input \
  -e OUTPUT_DIR=/data/output \
  -v /path/to/local/data:/data \
  datacommons-data:local

# 2b. Or run it on Google Cloud Storage (gs://) paths, mounting your
#     Application Default Credentials file for access.
docker run --rm \
  -e INPUT_DIR=gs://my-bucket/input \
  -e OUTPUT_DIR=gs://my-bucket/output \
  -e GOOGLE_APPLICATION_CREDENTIALS=/gcp/creds.json \
  -v "${HOME}/.config/gcloud/application_default_credentials.json:/gcp/creds.json:ro" \
  datacommons-data:local
```
