# Design: Three-Stage, Config-Driven, Auditable MLflow Model Migration

| | |
|---|---|
| **Title** | Three-Stage Migration — Job-Provisioned, Secret-Referenced, CSV-Driven, Parallel, Audit-Complete |
| **Status** | Draft for review (consolidated v6) |
| **Date** | 2026-10-13 |
| **Repo** | `sunnysingh-db/mlflow-model-migration` @ `34d0566` |
| **Companion** | `design/index.html` (visual current-state vs future-state + component flow) |

---

## 1. Motivation

The current framework migrates registered models, versions, experiments, runs, metric history and
artifacts between Databricks workspaces/registries. Review surfaced the following limitations, which
this design addresses as a coherent set of changes:

1. **Config is hand-edited** in the notebook (Python variables). No file-driven source→target definitions.
2. **Catalog selection** (`INCLUDE_CATALOGS` / `EXCLUDE_CATALOGS` / `EXCLUDE_SCHEMAS`) works only for UC
   bulk scan and must be hand-added to the config cell.
3. **No inventory/migration/validation separation** — discovery and migration run in one pass, with no
   sign-off checkpoint and no independent validation.
4. **Auditing is incomplete** — source-side params/metrics/artifacts are written as `0`; verification is
   count-only; per-version detail, `migrated_by`, timestamps/duration and full logs are not persisted.
5. **No batch identity** — the tracking table is keyed on `(source_host, model_name)` and UPSERTs in
   place, so runs/batches cannot be distinguished or diffed.
6. **No model-level parallelism in the notebook path** — the direct-mode loop migrates models one at a
   time; parallelism must be controllable from widgets.
7. **No provisioning** — operators must hand-build Databricks Jobs.

## 2. Goals / Non-Goals

**Goals**
- G1. **Three explicit stages** — Inventory → Migration → Validation — each independently runnable, tied by a shared `batch_id`.
- G2. **Config-driven** scope→target mappings via `mappings.csv` (credential-free, git-safe).
- G3. **Credentials as secret references in widgets** (scope + key names only; resolved via `dbutils.secrets.get()`).
- G4. **Widget-driven parallelism** for model-level concurrency.
- G5. **Batch tracking + append-only history** for distinguishing and diffing batches.
- G6. **Audit-complete** — source parity populated, per-version detail, who/when/duration, persisted logs, dropped-field logging.
- G7. **A wrapper notebook** that provisions the Databricks Jobs for the three stages (idempotent).
- G8. **Non-blocking** — item failures recorded, never fail the batch/job.

**Non-Goals (future work — §12):** Feature Store migration, serving endpoints, permissions/ACLs &
ownership, dataset/notebook lineage & `mlflow.*` tags, standalone-experiment discovery, experiment-basename collision fix.

## 3. Locked Decisions

| Topic | Decision |
|-------|----------|
| **Job provisioning** | Wrapper notebook `00_setup_jobs` creates/updates the three stage Jobs via SDK (idempotent). |
| **Credential input** | Widgets accept **only secret-scope references** (scope + key names). No raw PAT/OAuth values. Resolved via `dbutils.secrets.get()`. |
| **`batch_id` handoff** | Operator **copies `batch_id` from Inventory output** into Migration/Validation job params. No auto-lookup. |
| **Failure severity** | **Non-blocking** — item failures recorded in audit tables; batch/job always completes. |
| **Checksum validation** | `validate_checksums` widget toggle (`true`/`false`). |
| **Source credentials** | One source workspace per batch (secret refs via widgets). Multiple sources ⇒ multiple batches. |
| **Model parallelism** | Widget-driven (`model_workers`, `download_workers`, `register_workers`, `batch_size`). |

---

## 4. Architecture (with provisioning)

```
          ┌───────────────────────────────┐
          │ WRAPPER NOTEBOOK  00_setup_jobs │  ← run once
          │ (SDK: jobs.create / reset)      │
          └───────────────┬────────────────┘
                creates/updates 3 Databricks Jobs
        ┌──────────────────┼───────────────────┐
        ▼                   ▼                    ▼
 ┌────────────┐     ┌────────────┐      ┌─────────────┐
 │ JOB: Inventory│  │ JOB: Migration│   │ JOB: Validation│
 │ stage=inventory│ │ stage=migration│  │ stage=validation│
 └──────┬───────┘   └──────┬───────┘    └──────┬────────┘
        └─────── all point to the SAME dispatcher notebook ───────┘
                         migration_runner  (stage widget → run_stage)
                              │
               WIDGETS/job params (secret refs + options + parallelism + batch_id)
               mappings.csv (scope→target, no secrets)
                              ▼
         Stage logic → _tracking / _version_audit / _batch_history / _run_log
```

- The wrapper builds the jobs so operators never hand-configure them.
- All three jobs run the **same dispatcher notebook** (`migration_runner`); the wrapper fixes each job's `stage` parameter and pre-fills shared defaults.
- Default topology = **three independent jobs** (preserves the Inventory sign-off gate and manual `batch_id` handoff). An optional **chained multi-task job** is available for non-gated automation.

## 5. Components / Project Structure

```
notebooks/
  00_setup_jobs            ← NEW wrapper: provisions the 3 jobs (run first)
  migration_runner         ← NEW dispatcher: widgets → run_stage(inventory|migration|validation)
workspace_registry_migrator/
  job_provisioner.py       ← NEW: build JobSettings + create/reset via SDK (idempotent)
  config_loader.py         ← NEW: widgets→secrets resolution + mappings.csv parsing
  framework_v2.py          ← enriched discovery, validate_batch, batch_id, non-blocking items
  reporting.py             ← wire inventory/migration reports + audit-table writers
  rest_client.py           ← unchanged (thread-safe REST + artifact download)
config/
  mappings.csv             ← scope→target rows (credential-free, git-safe)
```

---

## 6. Configuration Model

### 6.1 Wrapper widgets (`00_setup_jobs`) — job provisioning

| Widget | Example | Purpose |
|--------|---------|---------|
| `job_name_prefix` | `mlflow-migration` | Base name → `…-inventory/-migration/-validation` |
| `runner_notebook_path` | `/Workspace/.../migration_runner` | Dispatcher notebook the jobs run |
| `compute_mode` | `serverless` / `new_cluster` / `existing_cluster` | Execution compute |
| `existing_cluster_id` | `0712-…` | If `existing_cluster` |
| `node_type_id` / `spark_version` / `num_workers` | … | If `new_cluster` |
| `run_as` | *(blank = caller)* / `<sp-app-id>` | Job run-as identity |
| `create_chained_job` | `false` | Also create the optional single chained job |

Baked-in stage defaults (become job parameters; all credential-free): `auth_mode`, `source_host`,
`secret_scope`, `token_secret_key` / `client_id_secret_key` / `client_secret_secret_key`,
`mappings_csv_path`, `tracking_table_prefix`, options and parallelism defaults.

### 6.2 Dispatcher widgets (`migration_runner`) — credentials are **secret references only**

`stage`, `batch_id`, `migration_submode`, `auth_mode`, `source_host`, `secret_scope`,
`token_secret_key`, `client_id_secret_key`, `client_secret_secret_key`, `mappings_csv_path`,
`tracking_table_prefix`, options (`include_artifacts`, `create_dummy_versions`, `include_deleted`,
`validate_checksums`), parallelism (`batch_size`, `model_workers`, `download_workers`, `register_workers`).

Resolution (runtime, in memory only):

```python
if auth_mode == "pat":
    source_token = dbutils.secrets.get(secret_scope, token_secret_key)
elif auth_mode == "service_principal":
    sp_client_id     = dbutils.secrets.get(secret_scope, client_id_secret_key)
    sp_client_secret = dbutils.secrets.get(secret_scope, client_secret_secret_key)
```

> **Security:** widgets and `mappings.csv` carry references, never values. Secrets stay in the encrypted
> secret store; `dbutils.secrets.get()` output is auto-redacted. Nothing credential-bearing is committed
> to git or written to audit tables.

### 6.3 `mappings.csv` (credential-free, git-safe)

```csv
mapping_id,source_registry,source_selector,include_catalogs,exclude_catalogs,exclude_schemas,target_registry,uc_target_catalog,uc_target_schema,model_name_prefix,enabled
m1,uc,CATALOG:ml_prod,,,ml_prod.sandbox,uc,ml_prod_new,ml,,true
m2,uc,SCHEMA:ml_stage.models,,,,uc,ml_stage_new,models,,true
m3,uc,MODEL:ml_prod.fraud.detector,,,,uc,ml_prod_new,fraud,,true
m4,workspace,ALL,,,,uc,legacy,imported,from_ws_,true
```

`source_selector`: `ALL` | `CATALOG:<cat>` | `SCHEMA:<cat>.<sch>` | `MODEL:<name>`.
Include/exclude lists are `;`-separated → existing engine options.

---

## 7. Stages

### 7.1 Stage 1 — Inventory
Discover + enrich source (params/metrics/artifacts counts, flavors, requirements, python_version,
owners, stages, readiness) via `generate_inventory_report()`. Generate `batch_id`. **No target writes.**
Writes `_tracking (PENDING)`, `_batch_history (inventory)`, `_run_log`. **Output: `batch_id`** for handoff.

### 7.2 Stage 2 — Migration
Gate: requires inventory for `batch_id`. **Parallel across models** via the engine's batched pipeline
(`batch_size` / `model_workers` / `download_workers` / `register_workers`); versions within a model stay
sequential (numbering preserved); Spark tracking writes stay main-thread. Non-blocking. Submodes
`direct`/`export`/`import`. Writes `_tracking (COMPLETED…)`, `_version_audit (migration)`,
`_batch_history (migration)`, `_run_log` (incl. dropped-field warnings).

### 7.3 Stage 3 — Validation
Gate: requires migration for `batch_id`. Parallel parity checks: version count, ordering (via
`source_model_version` tag), params/metrics/artifacts match, tags, stage/alias, and — only if
`validate_checksums=true` — artifact checksums. Non-blocking (`FAIL`/`MISMATCH` recorded, never fails
job). Writes `_version_audit (validation)`, `_batch_history (validation)`, `_run_log`.

---

## 8. Failure-Handling Principle

- **Item-level failures never fail the batch or the Databricks job.** Each model/version is isolated;
  failures captured in `_version_audit.failure_reason` + `_tracking.migration_comments`, surfaced in the summary.
- **Only configuration/gate errors fail fast** — bad widgets, missing inventory for a batch, unresolvable
  secret reference, missing UC target.
- Rerunning a stage with the same `batch_id` is idempotent/resumable.

## 9. Batch & Lineage

- `batch_id` (UUID) created in Inventory; carried into Migration/Validation via job params (manual copy).
- `migration_run_id` = Databricks job run id per stage execution.
- `migrated_by` = current principal; `config_hash` = hash of `mappings.csv` + option/parallelism widgets.

Diff two batches:

```sql
SELECT a.source_model_name, a.source_version, a.validation_status AS prev, b.validation_status AS curr
FROM {prefix}_version_audit a
JOIN {prefix}_version_audit b USING (source_host, source_model_name, source_version)
WHERE a.stage='validation' AND b.stage='validation'
  AND a.batch_id=:b1 AND b.batch_id=:b2 AND a.validation_status<>b.validation_status;
```

---

## 10. Audit Data Model (4 Delta tables)

**(1) `{prefix}_tracking`** — model grain, **UPSERT** (resume). Existing columns + `batch_id`,
`migration_run_id`, `migrated_by`, `discovery_started_at`, `migration_started_at`, `migration_ended_at`,
`duration_seconds`; source `params/metrics/artifacts/flavors/requirements/python_version` **now populated**.

**(2) `{prefix}_version_audit`** — version grain, **append-only**, written by Migration & Validation (via `stage`):

```sql
CREATE TABLE IF NOT EXISTS {prefix}_version_audit (
  batch_id STRING, migration_run_id STRING, stage STRING,       -- migration|validation
  source_host STRING, source_model_name STRING, target_model_name STRING,
  source_version STRING, target_version STRING,
  status STRING,                 -- migration: MIGRATED|PLACEHOLDER|FAILED|SKIPPED
  validation_status STRING,      -- validation: PASS|FAIL|MISMATCH
  source_params INT, target_params INT, params_match BOOLEAN,
  source_metrics INT, target_metrics INT, metrics_match BOOLEAN,
  source_artifacts INT, target_artifacts INT, artifacts_match BOOLEAN,
  order_ok BOOLEAN, tags_ok BOOLEAN, stage_or_alias STRING,
  artifact_checksum_ok BOOLEAN,  -- NULL when validate_checksums=false
  source_run_id STRING, target_run_id STRING,
  failure_reason STRING, audited_at TIMESTAMP
) USING DELTA;
```

**(3) `{prefix}_batch_history`** — stage grain, append-only:

```sql
CREATE TABLE IF NOT EXISTS {prefix}_batch_history (
  batch_id STRING, migration_run_id STRING, stage STRING,       -- inventory|migration|validation
  migrated_by STRING, migration_submode STRING, source_host STRING, mappings_count INT,
  model_workers INT, download_workers INT, register_workers INT, batch_size INT,
  models_total INT, models_completed INT, models_partial INT, models_failed INT,
  versions_total INT, versions_migrated INT, versions_placeholder INT,
  versions_validated INT, versions_mismatch INT,
  experiments_migrated INT, runs_migrated INT,
  started_at TIMESTAMP, ended_at TIMESTAMP, duration_seconds DOUBLE,
  config_hash STRING, status STRING                             -- always completes (non-blocking)
) USING DELTA;
```

**(4) `{prefix}_run_log`** — append-only logs per `(batch_id, stage)`, incl. dropped-field warnings.
**No credential values ever written.**

---

## 11. Wrapper Provisioning (sketch)

```python
from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs

w = WorkspaceClient()

def create_or_update(name, stage):
    task = jobs.Task(
        task_key=stage,
        notebook_task=jobs.NotebookTask(
            notebook_path=runner_notebook_path,
            base_parameters={**stage_defaults, "stage": stage},
        ),
        **compute_binding,  # serverless → none; else job_cluster / existing_cluster_id
    )
    settings = jobs.JobSettings(
        name=name, tasks=[task],
        parameters=[jobs.JobParameterDefinition(name=k, default=v) for k, v in stage_defaults.items()],
        run_as=jobs.JobRunAs(service_principal_name=run_as) if run_as else None,
        max_concurrent_runs=1,
    )
    existing = list(w.jobs.list(name=name))
    if existing:
        w.jobs.reset(job_id=existing[0].job_id, new_settings=settings)
        return existing[0].job_id
    return w.jobs.create(**settings.__dict__).job_id

for stage in ("inventory", "migration", "validation"):
    jid = create_or_update(f"{job_name_prefix}-{stage}", stage)
    print(f"{stage}: {w.config.host}/jobs/{jid}")
```

---

## 12. Code Changes

| File | Change |
|------|--------|
| `notebooks/00_setup_jobs` *(new)* | Wrapper — provisions 3 jobs (+ optional chained), idempotent, prints job IDs/URLs. |
| `notebooks/migration_runner` *(new)* | Dispatcher — widgets → `run_stage(...)`. |
| `job_provisioner.py` *(new)* | Build `JobSettings`/`Task` per stage; `create_or_update()`; compute binding; run-as + ACLs. |
| `config_loader.py` *(new)* | Resolve secret refs via `dbutils.secrets.get()`; parse/validate `mappings.csv`; expand selectors; gate checks. |
| `framework_v2.py` | `persist_discovery_tracking(... batch_id, migrated_by)` + enrichment; thread `batch_id`/timestamps; `validate_batch(batch_id, validate_checksums)`; item-level try/except; main-thread tracking. |
| `reporting.py` | Wire in `generate_inventory_report` (Stage 1) + `generate_migration_report` (Stages 2/3); add `write_version_audit`, `write_batch_history`; schema-evolution MERGE for `_tracking`. |
| Notebook | Widget declarations (secret refs + options + parallelism) → `run_stage(...)`. |

---

## 13. End-to-End Flow

```
0. Run 00_setup_jobs → creates mlflow-migration-{inventory,migration,validation} jobs
1. Run Inventory job → outputs batch_id=ABC; review _tracking/readiness → sign off
2. Run Migration job "with parameters" batch_id=ABC (parallel, non-blocking) → resumable
3. Run Validation job "with parameters" batch_id=ABC, validate_checksums=true|false
4. Review _version_audit / _batch_history; remediate → re-run Migration then Validation
```

## 14. Backward Compatibility

Legacy `execute_migration()` + current tracking table keep working; new columns additive (schema
evolution). Wrapper/jobs path is opt-in. Re-running the wrapper updates jobs in place (no duplicates).

## 15. Testing Plan

- `job_provisioner`: create vs update idempotency (mock SDK), serverless vs cluster binding, run-as, parameter wiring, optional chained job.
- `config_loader`: secret resolution (missing scope/key fails fast), selector grammar, stage/batch gating.
- Integration (same-workspace + prefix): wrapper → inventory → migration (parallel; injected per-model failure does **not** fail job) → validation (both `validate_checksums` values); assert audit tables, resume.
- Security: no credential value in job params, widgets' persisted state, `_run_log`, or audit tables.
- Concurrency: versions within a model stay ordered under parallel models; Spark tracking writes safe.
- Diff: two batches' validation deltas.

## 16. Out of Scope / Future

Feature Store deps, standalone experiments/runs not linked to a model, permissions/ACLs & ownership,
serving endpoints, dataset/notebook lineage & `mlflow.*` tags, experiment-basename collision fix.

---

## 17. Implementation Status (delivered)

All v6 components are implemented and unit-tested (91 passing tests, `pytest`).

| Component | File | Status |
|-----------|------|--------|
| Secret-ref credential resolution, `mappings.csv` parsing, selector grammar, `config_hash` | `workspace_registry_migrator/config_loader.py` | ✅ done |
| 4-table audit model (DDL, pure row builders, Spark writers, stage gating) | `workspace_registry_migrator/audit.py` | ✅ done |
| Jobs provisioning (pure builders, SDK conversion, idempotent `create_or_update`) | `workspace_registry_migrator/job_provisioner.py` | ✅ done |
| Three stages (`run_inventory`/`run_migration`/`run_validation`/`run_stage`), non-blocking item loop, widget-driven parallelism, parity helpers | `workspace_registry_migrator/stages.py` | ✅ done |
| Additive lineage columns (`batch_id`/`migration_run_id`/`migrated_by`) + source param/metric population wiring | `workspace_registry_migrator/reporting.py` | ✅ done |
| Wrapper provisioner notebook | `notebooks/00_setup_jobs.py` | ✅ done |
| Dispatcher notebook | `notebooks/migration_runner.py` | ✅ done |
| Sample config | `config/mappings.csv` | ✅ done |
| Test suite | `tests/` (`test_config_loader`, `test_audit`, `test_job_provisioner`, `test_stages`) | ✅ 91 passing |

**Design choices made during implementation (reasonable defaults):**
- New modules are **standard-library-importable**; all Spark / MLflow / Databricks-SDK
  imports are deferred to call time so the pure logic is unit-testable anywhere and the
  `WorkspaceClient`/`SparkSession`/`dbutils.secrets.get` are **injected** (fakes in tests).
- Model-level parallelism is achieved by driving the engine's existing batched
  download→register pipeline over the **full** discovery bundle in one call
  (`_migrate_models(bundle, exp_map)`), replacing the one-model-at-a-time notebook loop.
- Non-blocking is enforced by `stages.run_items_nonblocking` (mapping grain) layered on
  top of the engine's per-model try/except (model grain); only config/gate errors fail fast.
- Credential safety is defended in depth: widgets/CSV hold references only,
  `job_provisioner.assert_no_credentials` rejects raw-value keys from job params, and
  `ResolvedCredentials.redacted()` masks values for any diagnostics.
