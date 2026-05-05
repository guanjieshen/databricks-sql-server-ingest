---
name: contributing
description: Use when modifying this repo — covers dev setup, architecture, testing, where to add code, and commit/PR conventions for databricks-sql-server-ingest.
---

# Contributing to databricks-sql-server-ingest

This repo ingests SQL Server change-tracking data into Databricks Delta tables. It has two halves:

1. **`azsql_ct/`** — a Python package that connects to SQL Server, reads Change Tracking deltas, and writes Parquet files to a Databricks Volume.
2. **`lakeflow_pipeline/`** — a Databricks Lakeflow DLT pipeline that reads those Parquet files and materializes them as Delta tables in Unity Catalog.

A Databricks Asset Bundle in `dab/` wires them together: a job runs the sync, then triggers the DLT pipeline only if rows changed.

Read `README.md` and `docs/architecture.mmd` for the full picture before making non-trivial changes.

## Dev setup

- **Python**: 3.10+ required (3.11 recommended). The `mssql-python` driver has no wheel for earlier versions.
- **Dependencies**: `requirements.txt` (runtime) and `requirements-dev.txt` (adds `pytest`).

```bash
python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements-dev.txt
```

Runtime dependencies are intentionally tiny: `mssql-python`, `pyarrow`, `pyyaml`. Don't add new dependencies casually — they have to work on Databricks serverless too.

### Running the sync locally

The package looks for credentials in env vars or `.env` (loaded by `azsql_ct.connection.load_dotenv`). Configs live under `pipelines/` (gitignored — they hold credentials); start from `example_pipelines/example_pipeline_1.yaml`.

```bash
# As a module (preferred for development)
PYTHONPATH=$(pwd) python3.11 -m azsql_ct --config pipelines/my_server.yaml

# Via the wrapper script
PYTHONPATH=$(pwd) python3.11 scripts/sync.py pipelines/my_server.yaml

# Quick connectivity check (uses pipelines/pipeline_1.yaml by default)
PYTHONPATH=$(pwd) python3.11 scripts/connect.py
```

`PYTHONPATH=$(pwd)` ensures the local `azsql_ct/` is imported, not a stale `pip install`ed copy. If you see `ChangeTracker has no attribute 'from_config'`, that's the cause.

## Architecture tour

The mermaid source is `docs/architecture.mmd` (rendered to `docs/architecture.png`). Source flow:

```
Azure SQL ──CHANGETABLE──▶ azsql_ct sync ──Parquet──▶ Volume ──Auto Loader──▶ Bronze ──auto CDC──▶ Silver Delta
```

### `azsql_ct/` modules

| Module | Role |
|--------|------|
| `client.py` | **Main entry point.** `ChangeTracker` is the orchestrator. `ChangeTracker.from_config()` (`client.py:374`) loads YAML and builds the tracker; `ChangeTracker.sync()` (`client.py:558`) dispatches per-table syncs in parallel. Also contains `_ConnectionPool` (`client.py:122`) that reuses one connection per database, and `set_databricks_task_values` for Databricks Job task-value plumbing. |
| `sync.py` | **Per-table sync engine.** `sync_table()` runs the actual SQL → write loop for one table. Picks the mode (`full`/`incremental`/`full_incremental`), falls back to `full` when the watermark is older than `CHANGE_TRACKING_MIN_VALID_VERSION`, takes a per-table `_TableLock` (POSIX `fcntl.flock`) so two processes can't sync the same table at once, and emits the result dict consumed by `client.py`. |
| `queries.py` | All SQL string builders: full-table SELECT, incremental SELECT joining `CHANGETABLE`, version checks (`current_version`, `min_valid_version_for_table`), PK and column metadata, `list_tracked_tables`. Batched fetchers (`fetch_all_ct_metadata`, `fetch_all_primary_keys`) reduce per-database round trips. |
| `writer.py` | `OutputWriter` interface, `ParquetWriter` (native columns + CT metadata), `UnifiedParquetWriter` (bronze envelope: `table_id`, `cursor`, `data` JSON, `schemaVersion`). Writes go through a `.tmp` file then rename for atomicity. Helpers: `_compute_schema_version`, `_make_uoid`. |
| `connection.py` | `AzureSQLConnection` wrapper around `mssql-python`. Resolves config in order: explicit args > env > `.env`. Has `connect()`, `reconnect()`, `close()`, `test_connectivity()` and context-manager support. |
| `config.py` | YAML/JSON loading (`_load_config_file`), `${VAR}` env expansion (`expand_env`), Databricks `{{secrets/scope/key}}` resolution (`resolve_secrets`), table-map normalization (`_normalize_table_map`, `_extract_uc_metadata`), validation (`_validate_table_map`). |
| `watermark.py` | Per-table sync state. `watermarks.json` (current state) + `sync_history.jsonl` (append-only audit log). Atomic writes via `_atomic_write`. |
| `schema.py` | Append-only column history in `schema.json`. Adds new columns, never deletes; updates types in place but preserves `previous_type`. Used by `sync.py` to detect schema changes and by the DLT pipeline to drive `from_json` parsing. |
| `output_manifest.py` | Manages `output.yaml` — the cumulative manifest of every synced table with file paths and UC names. `merge_add` is additive (existing entries are never overwritten). |
| `incremental_output.py` | Writes `incremental_output.yaml` (just the tables that had `rows_written > 0` this run) — created fresh each sync. Used by the DLT pipeline to skip work when nothing changed. |
| `sync_log.py` | Optional shared sync log (Parquet under `logging.sync_log_dir`). Multiple pipelines can write concurrently — each run appends one Parquet file with no locking. |
| `queries.py` (CT-specific) | See above; this is the only place SQL strings live — keep it that way. |
| `_constants.py` | Enums and defaults: `VALID_MODES`, `VALID_SCD_TYPES`, `VALID_OUTPUT_FORMATS`, batch and row-group sizes. |
| `__main__.py` | CLI shim for `python -m azsql_ct --config ...`. |

### Output layout

```
{ingest_pipeline}/
├── data/{database}/{schema}/{table}/{YYYY-MM-DD}/{schema}_{table}_{ts}_part{N}.parquet
├── watermarks/{database}/{schema}/{table}/
│   ├── watermarks.json       # latest sync state
│   ├── sync_history.jsonl    # append-only audit
│   └── schema.json           # column history
├── output.yaml               # cumulative table manifest
└── incremental_output.yaml   # tables with rows_written > 0 this run
```

### Other top-level dirs

- `lakeflow_pipeline/` — DLT pipeline code. `ingestion_pipeline_materialized.py` reads `output.yaml` + `schema.json`, builds a temporary `landing_raw` bronze table via Auto Loader, then a per-table view + silver streaming table with `create_auto_cdc_flow` (SCD 1/2). `metadata_helper.py` parses the manifest and returns `(table_configs, data_path, external_access)`.
- `dab/` — Databricks Asset Bundle. `databricks.yml` defines targets/variables; `generate_jobs.py` reads each `pipelines/*.yaml` and emits `dab/resources/pipelines/sdp_<name>.yml` and `dab/resources/jobs/job_<name>.yml`. **Don't hand-edit generated YAML** — it gets clobbered.
- `scripts/` — runnable entry points: `sync.py`, `connect.py`, `parse_output.py`.
- `helper_notebooks/` — Databricks notebooks for one-off setup tasks (secret scope creation, repair-table generation, etc.).
- `example_pipelines/` — committed templates. `pipelines/` (real configs with credentials) is gitignored.

## Testing

```bash
pytest                                         # full suite (no DB)
pytest -v
pytest tests/test_parallel.py                  # specific file
pytest tests/test_parallel.py::TestParallelSync::test_parallel_syncs_all_tables
pytest -m integration -v                       # live DB; needs TEST_USER/TEST_PASSWORD
```

### Conventions

- Every module has a matching `tests/test_<module>.py`. New modules need new test files.
- Tests **must not require a real database**. The `mssql_python` import is stubbed in `tests/conftest.py`, so `import azsql_ct.connection` works without the driver installed. Don't undo that.
- Standard mocking pattern (see `tests/test_parallel.py`):

  ```python
  @patch("azsql_ct.client.sync_table")
  @patch("azsql_ct.client.AzureSQLConnection")
  def test_something(self, MockAz, mock_sync):
      mock_conn = MagicMock()
      MockAz.return_value.connect.return_value = mock_conn
      mock_sync.return_value = {"ok": True}
      ...
  ```

  Patch `azsql_ct.client.AzureSQLConnection` and `azsql_ct.client.sync_table` rather than touching the underlying SQL or driver.
- For SQL-driven tests, use the `fake_cursor` and `mock_conn` fixtures from `conftest.py`. `FakeCursor` lets you script per-`execute()` results and descriptions.
- Live DB tests are marked `@pytest.mark.integration` and skipped by default.

## Adding a feature — typical flow

1. **Branch from `main`.** Use a short descriptive name like `feature/<thing>` or `feat/<thing>` (see git log).
2. **Decide where the code goes.** The module map above is the source of truth:
   - New SQL → `azsql_ct/queries.py`.
   - New schema-evolution logic → `azsql_ct/schema.py`.
   - New sync mode or behavior toggle → wire it through `azsql_ct/sync.py` (per-table) and surface it on `ChangeTracker.sync()` / `from_config` in `azsql_ct/client.py`. Add the mode/value to `_constants.py`.
   - New writer/output format → subclass `OutputWriter` in `writer.py`, add it to `VALID_OUTPUT_FORMATS`, and have `client.py` instantiate it based on config.
   - New config field → parse it in `config.py`, validate it in `_validate_table_map` (or sibling), expose it on `ChangeTracker`.
   - DLT pipeline change → `lakeflow_pipeline/ingestion_pipeline_materialized.py` (and `metadata_helper.py` if the manifest contract changes).
   - New DAB job/pipeline behavior → `dab/generate_jobs.py`. Re-run `python dab/generate_jobs.py` after changes.
3. **Update tests.** Add or extend the matching `tests/test_<module>.py`. Follow existing class-based grouping (`class TestParallelSync:` etc.).
4. **Update docs.** Touch root `README.md`, `azsql_ct/README.md`, or per-dir READMEs as appropriate. The README has a config reference table — keep it accurate when adding/renaming config keys.
5. **Run `pytest` locally.**

### A few invariants to preserve

- `output.yaml` and `schema.json` are read by the DLT pipeline. Manifest schema changes need coordinated updates in `output_manifest.py`, `incremental_output.py`, and `lakeflow_pipeline/metadata_helper.py`. There are tests (`test_metadata_helper_uoid.py`) asserting UOID parity between writer and helper — keep them green.
- Atomic writes via `.tmp` + rename. Don't replace with direct writes.
- The `_TableLock` in `sync.py` uses POSIX `fcntl.flock`. If you change locking, keep it process-safe.
- `azsql_ct/__init__.py` is the public re-export surface. Add new top-level exports to `__all__` deliberately, not by accident.

## Pipelines and the DAB

- A `pipelines/<name>.yaml` config defines: connection, `storage.ingest_pipeline` path, `parallelism`, `external_access`, optional `tags`, and a nested `databases.<db>.schemas.<schema>.tables.<table>` map with `mode`/`scd_type`/`soft_delete`.
- After adding/removing a config in `pipelines/`, **regenerate** the bundle:

  ```bash
  python dab/generate_jobs.py            # writes dab/resources/{pipelines,jobs}/...
  python dab/generate_jobs.py --dry-run  # preview without writing
  ```

  The generator removes stale resources whose pipeline config no longer exists. Pass `--no-clean` to disable.
- DAB targets and variables live in `dab/databricks.yml`. The `dev` target uses `mode: development` and `manifest_file: output.yaml`; `prod` uses `incremental_output.yaml`. Each target overrides `workspace_root`, `catalog`, and event log catalog/schema.
- Validate / deploy:

  ```bash
  cd dab
  databricks bundle validate -t dev
  databricks bundle deploy -t dev --var workspace_root=/Workspace/Repos/<org>/databricks-sql-server-ingest
  ```

- The generated job has the shape: `gateway` (runs `scripts/sync.py`) → `check_record_changed` → `ingestion` (DLT pipeline). The branch only fires the DLT task when `total_rows_changed > 0` (set by `set_databricks_task_values` in `client.py`).

## Commit and PR conventions

Run `git log --oneline -20` for live examples. The pattern is:

- **Sentence-case, verb-first message.** Start with `Add`, `Update`, `Fix`, `Enable`, `Make`, `Document`, `Delete`. **No** Conventional-Commits prefix (no `feat:`, `fix:`, etc.).
- Subject ≤ ~80 chars; describe *what* the commit does. A second line for context is fine but not common in this repo.
- Examples from history:
  - `Add sync log module for observability`
  - `Fix sync_log tests to read single Parquet file instead of partitioned directory`
  - `Make Iceberg UniForm table properties conditional on external_access flag`
  - `Update default parallelism to 12 in example pipeline config`
- Branch names: `feature/<slug>`, `feat/<slug>`, or a short descriptive slug.
- PRs target `main`. The owner uses the standard GitHub merge flow (the merge commits in history come from `gh`).

## Common gotchas

- **`PYTHONPATH` for local runs.** Always `PYTHONPATH=$(pwd)` so the local `azsql_ct/` shadows any installed copy. Otherwise `from_config` and other recent additions will appear missing.
- **Don't hand-edit `dab/resources/`.** The files under `pipelines/` and `jobs/` are generated by `dab/generate_jobs.py`. Edit the pipeline YAML and regenerate.
- **`pipelines/` is gitignored.** Configs there contain credentials. Use `example_pipelines/` for templates that should be committed; reference `${ADMIN_PASSWORD}` env vars or `{{secrets/<scope>/<key>}}` Databricks secrets, never plaintext.
- **Pre-commit secret scanner.** Treat any `.env`, `pipelines/*.yaml`, or generated artifact with care. Don't `git add -A` blindly — stage specific files. If a hook fails, **fix the issue and create a new commit**; don't `--amend` and don't `--no-verify`.
- **Tests must run without `mssql-python`.** `tests/conftest.py` injects a stub module. If you need driver-specific behavior, mock it; don't import driver internals at test collection time.
- **Don't put SQL outside `queries.py`.** Keeps the surface auditable and testable.
- **Watermark fallback is silent-but-logged.** When a watermark is older than `min_valid_version_for_table`, `sync.py` warns and downgrades to `full`. Don't surprise this — preserve the log line and the `actual_mode` reporting in result dicts.
- **Manifest contract.** `output.yaml` is cumulative (additive), `incremental_output.yaml` is per-run. Both are consumed downstream by `lakeflow_pipeline/metadata_helper.py` — keep their schemas in sync.
- **Python ≥ 3.10.** The codebase uses `from __future__ import annotations` and PEP 604 unions in places; `mssql-python` enforces 3.10+ at install time.

## Quick reference

```bash
# Setup
python3.11 -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt

# Run
PYTHONPATH=$(pwd) python3.11 -m azsql_ct --config pipelines/my.yaml [-v]
PYTHONPATH=$(pwd) python3.11 scripts/sync.py pipelines/my.yaml [--debug]

# Test
pytest
pytest tests/test_parallel.py -v

# DAB
python dab/generate_jobs.py
cd dab && databricks bundle validate -t dev
databricks bundle deploy -t dev --var workspace_root=/Workspace/Repos/<org>/databricks-sql-server-ingest
```
