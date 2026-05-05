---
name: databricks-pipeline-genie
description: Use when creating, deploying, troubleshooting, or fixing SQL Server change-tracking ingestion pipelines on Databricks with this repo. Covers pipeline YAML config, DAB deployment, Delta/UC/Iceberg integration, and a troubleshooting playbook.
---

# Databricks Pipeline Genie

Concrete, Databricks-flavored helper for building, deploying, and fixing SQL Server change-tracking ingestion pipelines in this repo. The pipeline is built around three Databricks primitives: a **Volume** for landing Parquet, a **Lakeflow Declarative Pipeline (DLT)** for CDC into Delta, and a **DAB (Databricks Asset Bundle)** that wires the sync job and pipeline together. Use this skill when a user asks "how do I add a new pipeline?", "why is my sync failing?", "how do I enable Iceberg?", "how do I deploy this on Databricks?".

The data flow at a glance (see `docs/architecture.mmd`):

```
Azure SQL (CHANGETABLE)
   -> azsql_ct sync (scripts/sync.py)            # gateway task, writes Parquet
   -> /Volumes/.../ingest_pipeline/data/...      # Unity Catalog Volume
   -> Lakeflow DLT pipeline (lakeflow_pipeline/) # Auto Loader -> bronze -> silver
   -> {catalog}.{schema}.{table} (Delta + UniForm)
```

---

## 1. Creating a new pipeline

### 1a. Pipeline YAML config schema

A pipeline config is one YAML file per SQL Server connection, dropped into the (gitignored) `pipelines/` directory. The full schema is enforced by `azsql_ct/config.py` and `azsql_ct/_constants.py`. Top-level keys:

| Key | Type | Notes |
|-----|------|-------|
| `connection.server` | str (required) | SQL Server FQDN, e.g. `myserver.database.windows.net`. |
| `connection.sql_login` | str (required) | SQL login user. |
| `connection.password` | str (required) | Plain string, `${ENV_VAR}`, or `{{secrets/scope/key}}` (Databricks secrets). |
| `tags` | dict | Free-form tags. Propagated by `dab/generate_jobs.py` onto generated DAB pipeline + job resources. |
| `external_access` | bool | `true` enables Iceberg UniForm V3 on the silver tables (default `false`). |
| `parallelism` | int | Tables synced in parallel by `ChangeTracker` (default `1`). The example uses `12`. |
| `pipeline_id` | str | Identifier in the sync log. Defaults to YAML filename without extension. |
| `storage.ingest_pipeline` | str (required) | Single root path. `data/`, `watermarks/`, `output.yaml`, `incremental_output.yaml` all live under it. On Databricks set this to a Unity Catalog Volume path: `/Volumes/<catalog>/<schema>/<volume>/<name>`. |
| `storage.output_format` | `per_table` \| `unified` | `per_table` is native columns + CT metadata; `unified` is the bronze envelope schema **required by the DLT pipeline**. |
| `storage.parquet_compression` | `zstd` (default), `snappy`, `gzip`, `brotli`, `lz4`, `none` | Per-file compression. |
| `storage.parquet_compression_level` | int | Optional, ZSTD `1-22`. |
| `storage.row_group_size` | int | Default `500_000`. |
| `logging.sync_log_dir` | str | Volume path for run-level Parquet sync logs. Multiple pipelines can share it. |
| `databases.<db>.uc_catalog` | str | Unity Catalog catalog used for the silver tables (informational at sync time, consumed by the DLT pipeline). |
| `databases.<db>.schemas.<schema>.uc_schema` | str | Unity Catalog schema for silver tables. |
| `databases.<db>.schemas.<schema>.tables.<table>.mode` | `incremental` \| `full_incremental` (default) | `incremental` requires an existing watermark and raises if missing. |
| `databases.<db>.schemas.<schema>.tables.<table>.scd_type` | `1` (default, overwrite) \| `2` (history) | Drives the silver table's `create_auto_cdc_flow`. |
| `databases.<db>.schemas.<schema>.tables.<table>.soft_delete` | bool | When `true`, deletes are kept with an `_is_deleted` flag in the silver table instead of being physically removed. |

Authoritative validation: `_validate_table_map`, `_extract_uc_metadata`, `_normalize_table_map` in `azsql_ct/config.py`. Constants live in `azsql_ct/_constants.py` (`VALID_MODES`, `VALID_SCD_TYPES`, `VALID_OUTPUT_FORMATS`).

### 1b. Minimal working example

Adapted from `example_pipelines/example_pipeline_2.yaml` so it works out of the box with the DLT pipeline:

```yaml
# pipelines/finance_db.yaml
connection:
  server: myserver.database.windows.net
  sql_login: sync_user
  password: "{{secrets/sql-ingestion/myserver}}"

tags:
  team: data-engineering
  environment: dev

# Required: enable Iceberg UniForm on silver tables (set true to share with Snowflake/Trino).
external_access: false

# Tables synced in parallel inside the gateway task.
parallelism: 12

storage:
  # Always a UC Volume on Databricks. Sync writes Parquet, watermarks, and manifests under here.
  ingest_pipeline: /Volumes/finance/landing/ct/finance_db
  # 'unified' is REQUIRED to feed lakeflow_pipeline/ingestion_pipeline_materialized.py.
  output_format: unified

logging:
  sync_log_dir: /Volumes/finance/landing/ct/logs

databases:
  finance_db:
    uc_catalog: finance                 # silver tables: finance.finance_dbo.<table>
    schemas:
      dbo:
        uc_schema: finance_dbo
        tables:
          orders:
            mode: full_incremental
            scd_type: 1
            soft_delete: true           # keep deletes with _is_deleted = true
          customers:
            mode: full_incremental
            scd_type: 2                 # SCD2 history of every row change
```

Prereqs on the source side (run once, as the DB admin):

```sql
ALTER DATABASE [finance_db] SET CHANGE_TRACKING = ON
  (CHANGE_RETENTION = 2 DAYS, AUTO_CLEANUP = ON);
ALTER TABLE dbo.orders   ENABLE CHANGE_TRACKING;
ALTER TABLE dbo.customers ENABLE CHANGE_TRACKING;
GRANT VIEW CHANGE TRACKING ON SCHEMA::dbo TO [sync_user];
```

### 1c. Running locally

The CLI is defined in `azsql_ct/__main__.py` (entry: `ChangeTracker.from_config(...)`). Two equivalent invocations:

```bash
# Module form (set PYTHONPATH so the local package is found)
PYTHONPATH=$(pwd) python3.11 -m azsql_ct --config pipelines/finance_db.yaml -v

# CLI flags accepted by __main__.py: --config (required), --output-dir, --watermark-dir, --workers, --verbose/-v

# Or use the script wrapper that mirrors what the DAB job runs in production
PYTHONPATH=$(pwd) python3.11 scripts/sync.py pipelines/finance_db.yaml --debug
```

Connectivity smoke test before a full run:

```bash
PYTHONPATH=$(pwd) python3.11 scripts/connect.py
```

`{{secrets/...}}` references **only resolve inside a Databricks runtime** (they go through `dbutils.secrets.get`). Locally use `${ADMIN_PASSWORD}` env-var expansion instead. See `azsql_ct/config.py::resolve_secrets`.

### 1d. Deploying via DAB (Databricks Asset Bundles)

The DAB lives under `dab/`. `dab/generate_jobs.py` discovers every YAML in `pipelines/` and emits one DLT pipeline + one job per config:

```bash
# 1. Drop the YAML into pipelines/
cp example_pipelines/example_pipeline_1.yaml pipelines/finance_db.yaml
$EDITOR pipelines/finance_db.yaml

# 2. Generate DAB resources (idempotent; rerun whenever pipelines/ changes)
python dab/generate_jobs.py
# -> dab/resources/pipelines/sdp_finance_db.yml   (DLT pipeline resource)
# -> dab/resources/jobs/job_finance_db.yml        (job resource)

# 3. Validate, deploy, run
cd dab
databricks bundle validate -t dev
databricks bundle deploy -t dev \
  --var workspace_root=/Workspace/Repos/my-org/databricks-sql-server-ingest
databricks bundle run sql_server_ct_finance_db -t dev
```

What the generator emits (see `dab/generate_jobs.py`):

- **Pipeline resource**: serverless DLT, photon enabled, `channel: ${var.pipeline_channel}` (`PREVIEW` or `CURRENT`), `pipelines.enableTypeWidening: "true"`, libraries include `lakeflow_pipeline/ingestion_pipeline_materialized.py` and `metadata_helper.py`. When `external_access: true`, the generator also injects `spark.databricks.delta.uniform.iceberg.v3.enabled` and `spark.databricks.delta.dbiManagedIcebergTable.v3.enabled`.
- **Job resource**: a 4-task graph -- `gateway` (runs `scripts/sync.py <pipeline.yaml>`), `check_record_changed` (condition on `total_rows_changed > 0`), `schema_change_detected` (condition on `schema_changes_detected == true`), and `ingestion` (the DLT pipeline; only runs when `check_record_changed` is true). The gateway task uses a serverless `spark_python_task` environment with `mssql-python` listed under `dependencies`.

Targets are configured in `dab/databricks.yml`: `dev` (development mode) and `prod` (production mode). Each target overrides `workspace_root`, `catalog`, `manifest_file` (`output.yaml` for full or `incremental_output.yaml` to only refresh changed tables), `event_log_catalog`, `event_log_schema`.

### 1e. Outputs to expect after a successful run

- **Parquet under `storage.ingest_pipeline/data/<db>/<schema>/<table>/<YYYY-MM-DD>/`** with names like `<schema>_<table>_<ts>_part<N>.parquet`. With `output_format: unified` each row is a bronze envelope (`data` JSON, `table_id`, `cursor`, `extractionTimestamp`, `operation`, `schemaVersion`).
- **Watermarks under `storage.ingest_pipeline/watermarks/<db>/<schema>/<table>/`**: `watermarks.json` (current state), `sync_history.jsonl` (append-only audit), `schema.json` (column history).
- **`output.yaml`** (full manifest) and **`incremental_output.yaml`** (just changed tables this run) at the root of `storage.ingest_pipeline`. The DLT pipeline reads whichever is selected by the `manifest_file` Spark conf.
- **Sync log Parquet** under `logging.sync_log_dir/sync_date=<YYYY-MM-DD>/<pipeline_id>_<run_uuid>.parquet`. Schema in `azsql_ct/sync_log.py::SYNC_LOG_SCHEMA`.
- **Silver Delta tables** at `${var.catalog}.<uc_schema>.<table>`, with auto CDC applied and (if `external_access: true`) Iceberg UniForm v3 properties.

---

## 2. Databricks-native features used

### Delta Lake (silver tables)

- The DLT pipeline (`lakeflow_pipeline/ingestion_pipeline_materialized.py`) creates a temporary bronze Delta table (`landing_raw`) and per-table silver streaming Delta tables via `dp.create_auto_cdc_flow` (SCD Type 1 or 2 depending on the YAML).
- **Type widening** is enabled on every generated DLT pipeline (`pipelines.enableTypeWidening: "true"` in `dab/generate_jobs.py::_pipeline_resource`). This lets numeric widenings (e.g. `int -> bigint`) flow into silver without a full refresh. Unsupported type changes (e.g. `int -> nvarchar`) still need a refresh.
- **Schema evolution**: `azsql_ct` tracks columns in append-only fashion in `schema.json`; removed columns are retained as nulls; the DLT bronze envelope keeps row data as JSON so the Parquet schema is stable across source schema changes.

### Unity Catalog

- Sync output lands in a UC **Volume** (`storage.ingest_pipeline`).
- Silver tables register at `<uc_catalog>.<uc_schema>.<table>` -- pulled from the YAML metadata via `_extract_uc_metadata` and propagated through the manifest into the DLT pipeline.
- The DAB `dev`/`prod` targets in `dab/databricks.yml` set `catalog`, `event_log_catalog`, `event_log_schema` for permission scoping.
- Secrets via `{{secrets/<scope>/<key>}}` references that resolve through `dbutils.secrets.get`. See the `Databricks Secret Setup.ipynb` notebook in `helper_notebooks/`.

### Iceberg compatibility (UniForm V3) via `external_access`

Set once at the top of the YAML:

```yaml
external_access: true
```

When `true`, `dab/generate_jobs.py` adds two Spark configs to the DLT pipeline (`spark.databricks.delta.uniform.iceberg.v3.enabled`, `spark.databricks.delta.dbiManagedIcebergTable.v3.enabled`) and the pipeline code applies these table properties to each silver streaming table:

- `delta.columnMapping.mode = name`
- `delta.enableRowTracking = true`
- `delta.enableIcebergCompatV3 = true`
- `delta.universalFormat.enabledFormats = iceberg`

Use this when downstream consumers are Snowflake, Trino, Spark OSS, etc. Flipping the flag on an existing pipeline applies the properties on the next refresh -- **no data rewrite required**. Default is `false` (plain Delta). Background: commits `236786f` (conditional UniForm) and `538b78d` (initial Spark configs).

### DAB (Databricks Asset Bundles)

- One bundle, two targets (`dev`, `prod`) in `dab/databricks.yml`.
- 1:1 mapping of pipeline YAML to (DLT pipeline + job). `dab/generate_jobs.py` is the source of truth -- never hand-edit `dab/resources/pipelines/sdp_*.yml` or `dab/resources/jobs/job_*.yml`. Stale files for deleted YAMLs are removed automatically.
- Variables you typically override: `workspace_root`, `catalog`, `manifest_file`, `pipeline_channel`, `event_log_catalog`, `event_log_schema`.

### Lakeflow Declarative Pipelines

- The pipeline at `lakeflow_pipeline/ingestion_pipeline_materialized.py` uses `dp.table` (declarative pipelines API) for the bronze materialized table and `dp.create_auto_cdc_flow` for SCD Type 1/2 silver tables.
- Uses **Auto Loader** (`cloudFiles`) over the UC Volume Parquet directory.
- Reads pipeline configuration via the Spark conf `input_yaml` (set in DAB) and selects the manifest with `manifest_file` (also a Spark conf, falls back from `incremental_output.yaml` to `output.yaml` when the incremental manifest is empty or missing).

### Compute

- Both the DLT pipeline and the gateway sync task run **serverless** (`serverless: True` on the pipeline; `performance_target: PERFORMANCE_OPTIMIZED` and a serverless `environment` block on the job). The gateway task lists `mssql-python` as a dependency (`environment_version: "4"`); no system ODBC driver is needed because `mssql-python` ships with its own TDS layer.

---

## 3. Troubleshooting playbook

Each entry is **symptom -> likely cause -> fix**. References to source files are exact paths.

### Change Tracking not enabled on the database or table

- **Symptom**: `ValueError: Table '<db>.dbo.<table>' is not change-tracked in <db>. Tracked tables: [...]` from `azsql_ct/sync.py::sync_table`. Or `CHANGE_TRACKING_CURRENT_VERSION()` returns `NULL`.
- **Cause**: CT not enabled on the database or on each table; the engine queries `sys.change_tracking_tables` (see `azsql_ct/queries.py::list_tracked_tables` and `fetch_all_ct_metadata`).
- **Fix**: Run the `ALTER DATABASE ... SET CHANGE_TRACKING = ON` and `ALTER TABLE ... ENABLE CHANGE_TRACKING` statements from the README (Step 1) and grant `VIEW CHANGE TRACKING`. Re-run sync.

### Watermark older than `MIN_VALID_VERSION` (CT history aged out)

- **Symptom**: log line `Watermark (<n>) for <db>.<schema>.<table> is older than min valid version (<m>); falling back to full sync.` -- and the table runs a full reload.
- **Cause**: The job didn't run within `CHANGE_RETENTION` (default 2 days) so SQL Server cleaned up the change history. Logic is in `azsql_ct/sync.py::_sync_table_locked`.
- **Fix**: Either accept the full reload (it's automatic and safe) or extend `CHANGE_RETENTION` on the source DB. Inspect the watermark file at `<ingest_pipeline>/watermarks/<db>/<schema>/<table>/watermarks.json` to see the last `version`.

### Schema drift / type widening

- **Symptom**: silver streaming table fails to merge incoming rows after a source `int -> bigint` change, or the DLT update log warns about column type mismatches.
- **Cause**: Without type widening, Delta requires a full refresh when a Spark schema widens.
- **Fix**: Type widening is **already enabled** in `dab/generate_jobs.py` (`pipelines.enableTypeWidening: "true"`). For unsupported widenings (e.g. numeric -> string), do a full refresh: in the DLT UI click "Full Refresh", or `databricks pipelines start-update --pipeline-id <id> --full-refresh`. Inspect `azsql_ct/sync.py` schema-change logging which prints `Schema change detected ...` with added/removed/type-changed columns. Background: commit `0d29582` (enable type widening), `c76b275` (schema evolution refactor).

### Connection failures (firewall, credentials, driver)

- **Symptom**: `Failed to connect to <db>: ...` followed by an error result from `_run_sync_sequential`/`_run_sync_parallel`.
- **Cause + fix**:
  - **`ModuleNotFoundError: No module named 'mssql_python'`**: install with `python3.11 -m pip install mssql-python`. On Databricks the gateway task gets it via the DAB-declared dependency (see `_job_resource` in `dab/generate_jobs.py`).
  - **Login failed / firewall**: confirm the source DB allows the Databricks workspace/serverless egress IPs and that the SQL login has `VIEW CHANGE TRACKING` on the schema.
  - **Stale connection in pool** (`mssql-python` long-lived process): the pool in `azsql_ct/client.py::_ConnectionPool.acquire` health-checks with `SELECT 1` and reconnects on failure -- usually self-healing. If you see persistent failures, lower `parallelism` to reduce pool churn.
  - **`Illegal seek`**: this is a known mssql-python WSFS issue on Databricks. Already fixed in `azsql_ct/sync.py` by allocating a **fresh cursor for the data query** (commit `2a4faf1`) and via atomic write+rename for sync history (commit `0f952b5`). If you hit it again, run with `--debug` and confirm you're on the latest commit.

### Missing `soft_delete` column on a table when `soft_delete: true`

- **Symptom**: silver table updates but deleted rows disappear instead of being flagged with `_is_deleted = true`.
- **Cause**: `soft_delete` must be set per-table in the YAML; default is `False` (`DEFAULT_SOFT_DELETE` in `azsql_ct/_constants.py`). The DLT pipeline reads this from the manifest and configures `apply_as_deletes` for `create_auto_cdc_flow` accordingly.
- **Fix**: Add `soft_delete: true` to the table block in the YAML (see `example_pipelines/example_pipeline_1.yaml`). Regenerate the bundle (`python dab/generate_jobs.py`) and redeploy. The flag is propagated end-to-end through `output.yaml` / `incremental_output.yaml`.

### Iceberg / external_access misconfiguration

- **Symptom**: silver tables don't show Iceberg metadata; Snowflake/Trino can't read them via UniForm.
- **Causes**:
  - `external_access` was added to the YAML but `python dab/generate_jobs.py` was not re-run -- the Spark configs aren't on the DLT pipeline.
  - Pipeline `channel` is `CURRENT` but UniForm v3 requires `PREVIEW`.
  - Tables existed before `external_access` flipped to `true`; they need a DLT update to apply the new properties.
- **Fix**: After any YAML change, **always** rerun `python dab/generate_jobs.py` and `databricks bundle deploy`. Set `pipeline_channel: PREVIEW` (default in `dab/databricks.yml`). Trigger a normal pipeline update -- properties apply on next refresh, no data rewrite. Background: commits `236786f` and `1d93667`.

### Watermark / incremental state issues

- **Symptom**: incremental run errors with `RuntimeError: No watermark exists for <db>.<table> and mode is 'incremental'` (raised by `azsql_ct/sync.py::_sync_table_locked`).
- **Cause**: A user explicitly set `mode: incremental` for a brand-new table that has no prior watermark.
- **Fix**: Use `mode: full_incremental` (the default) -- it does the initial full load then switches to incremental automatically. Or run a manual seed: `python -m azsql_ct --config <pipeline.yaml>` once, then flip to `incremental`.
- **Forcing a full reload**: delete the table's `watermarks.json` (path: `<ingest_pipeline>/watermarks/<db>/<schema>/<table>/watermarks.json`) -- the next run will treat it as initial.

### Sync log read failures

- **Symptom**: queries against the sync log fail with "table not found" or partition discovery errors.
- **Cause**: The sync log writes a single Parquet file under `sync_date=<YYYY-MM-DD>/`, not a partitioned dataset. Reading with `pyarrow.dataset` directly at the parent dir used to fail. Fixed by reading the **single Parquet file** path (commit `40603bd`).
- **Fix**: When loading sync log into Spark, use `spark.read.format("parquet").load("<sync_log_dir>/sync_date=*/...parquet")` or read the directory as Delta-compatible Parquet with `recursiveFileLookup=true`. The schema is `azsql_ct/sync_log.py::SYNC_LOG_SCHEMA`.

### Parallel sync / connection pool exhaustion

- **Symptom**: random `Login failed` or `Connection reset` under `parallelism: 12+` in the gateway task.
- **Cause**: SQL Server side has hit a concurrent-connection limit, or the source has firewall throttling. The connection pool keys queues by database (`azsql_ct/client.py::_ConnectionPool._queue_for`) so a single big database opens up to `max_workers` connections.
- **Fix**: Lower `parallelism` in the YAML (start with 4-8). The gateway task and the change-check both use the same pool, so doubling `parallelism` does not double the connection ceiling. Watch the SQL Server `sys.dm_exec_sessions` to confirm.

### "Job skips the ingestion task"

- **Symptom**: the DAB-generated job runs `gateway` and stops without executing `ingestion`.
- **Cause**: This is **expected** when no rows changed. The `check_record_changed` task evaluates `tasks.gateway.values.total_rows_changed > 0` (see `dab/generate_jobs.py::_job_resource`); when zero, the conditional gates the DLT pipeline.
- **Fix**: None needed. `set_databricks_task_values` in `azsql_ct/client.py` sets `total_rows_changed` and `schema_changes_detected` task values that drive the conditional + alerting paths.

### Pre-commit secret scanner blocking commits

- **Symptom**: `git commit` fails when a YAML has `password: <plain-text>`.
- **Cause**: The `pipelines/` directory is gitignored precisely to avoid this, but a user might commit a file from another path.
- **Fix**: Use `{{secrets/scope/key}}` (Databricks runtime) or `${ENV_VAR}` (local). Never put plain passwords in committed YAML. Use `helper_notebooks/Databricks Secret Setup.ipynb` to provision the scope and put the secret. If the scanner still blocks a legitimate change, fix the offending value -- never commit with `--no-verify`.

### Pipeline doesn't pick up new tables

- **Symptom**: added a new table to the YAML, sync runs, but the silver table never appears in UC.
- **Cause**: The DLT pipeline reads `incremental_output.yaml` by default (`var.manifest_file`), which only lists tables that **had changes** in the most recent run. A brand-new table on a quiet source might not appear there.
- **Fix**: Either set `manifest_file: output.yaml` for the target in `dab/databricks.yml` (forces a full read of every synced table) or insert one row into the source table to trigger a CT change. The `dev` target in `dab/databricks.yml` already uses `output.yaml` for this reason.

---

## 4. Fixing issues / debugging

### Add or raise log verbosity

The Python package uses standard `logging`. Every module declares `logger = logging.getLogger(__name__)` (e.g. `azsql_ct/client.py`, `azsql_ct/sync.py`).

```bash
# Local: --debug on scripts/sync.py, or -v / --verbose on python -m azsql_ct
PYTHONPATH=$(pwd) python3.11 scripts/sync.py pipelines/finance_db.yaml --debug

# In a Databricks notebook
import logging
logging.basicConfig(level=logging.DEBUG)
logging.getLogger("azsql_ct").setLevel(logging.DEBUG)
```

Useful debug hotspots:

- `azsql_ct/sync.py::_sync_table_locked` -- prints query execution, schema change deltas, watermark save.
- `azsql_ct/client.py::_run_sync_parallel` -- prints `Parallel sync with max_workers=N` and per-DB skip decisions.
- `azsql_ct/sync.py` -- `_clean_temp_files` reports orphaned `.tmp` files from a previous crash.

### Run a single table for debugging

The CLI doesn't take a `--table` filter, but the SDK does. In a notebook or a one-off script:

```python
from azsql_ct import ChangeTracker

ct = ChangeTracker.from_config("pipelines/finance_db.yaml")
ct.tables = {"finance_db": {"dbo": {"orders": {"mode": "full_incremental", "scd_type": 1}}}}
results = ct.sync()
print(results)
```

This reuses the YAML's connection, storage, and Volume settings but only syncs one table.

### Inspect the sync_log Delta table

The sync log is Parquet, but you can register it as an external Delta-friendly read. Schema reference: `azsql_ct/sync_log.py::SYNC_LOG_SCHEMA`. Useful columns: `run_id`, `pipeline_id`, `table_fqn`, `actual_mode`, `rows_written`, `schema_changed`, `error_message`, `error_type`.

```sql
-- Most recent failures across pipelines
SELECT run_started_at, pipeline_id, table_fqn, error_type, error_message
FROM parquet.`/Volumes/finance/landing/ct/logs/`
WHERE table_status = 'error'
ORDER BY run_started_at DESC
LIMIT 50;

-- Per-table throughput last 24h
SELECT table_fqn, sum(rows_written) AS rows_24h, count(*) AS runs
FROM parquet.`/Volumes/finance/landing/ct/logs/`
WHERE run_started_at >= now() - INTERVAL 24 HOURS
GROUP BY table_fqn
ORDER BY rows_24h DESC;
```

### Inspect the output manifest

Two files at the root of `storage.ingest_pipeline`:

- **`output.yaml`** -- every successfully-synced table with file_type, UC catalog/schema, primary key, scd_type, soft_delete. Generated by `azsql_ct/output_manifest.py`.
- **`incremental_output.yaml`** -- only tables that had changes this run (`azsql_ct/incremental_output.py`). The DLT pipeline reads whichever the `manifest_file` Spark conf points to and falls back to `output.yaml` if incremental is empty.

Quick sanity checks:

```bash
# Show every table the DLT pipeline knows about
yq '.databases | .. | .tables? | keys?' /Volumes/.../ingest_pipeline/output.yaml

# Show which tables had changes in the last sync
yq '.databases | .. | .tables? | keys?' /Volumes/.../ingest_pipeline/incremental_output.yaml
```

### Inspect watermarks

```bash
cat /Volumes/.../ingest_pipeline/watermarks/finance_db/dbo/orders/watermarks.json
# {"orders": {"version": 1234, "since_version": 1200, "rows_synced": 87, "mode": "incremental", ...}}

# Append-only audit log
tail /Volumes/.../ingest_pipeline/watermarks/finance_db/dbo/orders/sync_history.jsonl
```

To force a re-bootstrap of one table, delete its `watermarks.json` and rerun -- the next sync goes back to a full load (mode is `full_incremental`).

### Reading the architecture diagram

Source: `docs/architecture.mmd` (Mermaid). Rendered PNG at `docs/architecture.png`. Five swimlanes: SQL Server (CT enabled) -> Databricks Job (`gateway` -> `check_record_changed` -> `ingestion`) -> UC Volume (Parquet, watermarks, manifest) -> DLT pipeline (`landing_raw` bronze -> per-table views -> silver streaming Delta) -> Unity Catalog `{catalog}.{schema}.{table}`. Use it as the mental model whenever you debug "where did my data go?".

### Helper notebooks

Living under `helper_notebooks/`:

- `Databricks Secret Setup.ipynb` -- walks through `databricks secrets create-scope` and `put-secret` for the `{{secrets/...}}` references.
- `Logging Setup.ipynb` -- enables verbose Python logging inside a Databricks notebook session.
- `Repair Table Generator.ipynb` -- generates `REPAIR TABLE SYNC METADATA` statements from the pipeline YAML (commit `20cb8c6`). Useful when reattaching DLT to migrated/cloned silver tables.
- `Unified Data Model.ipynb` -- explains the unified bronze envelope schema produced by `UnifiedParquetWriter`.

### Re-deploying after edits

```bash
# After ANY change to pipelines/*.yaml:
python dab/generate_jobs.py            # regenerate dab/resources/{pipelines,jobs}/*.yml
cd dab
databricks bundle validate -t dev
databricks bundle deploy -t dev --var workspace_root=/Workspace/Repos/.../databricks-sql-server-ingest
databricks bundle run sql_server_ct_<base_name> -t dev
```

Forgetting to rerun `generate_jobs.py` is the most common reason a YAML change "doesn't take effect" -- the deployed bundle stays on the previous generated resources.
