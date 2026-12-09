# Databricks notebook source
# MAGIC %md
# MAGIC # Migration Runner (Dispatcher)
# MAGIC
# MAGIC One notebook, three stages. The `stage` widget (set by each provisioned job)
# MAGIC routes to Inventory, Migration, or Validation.
# MAGIC
# MAGIC **Credentials are secret references only.** The widgets below carry a secret
# MAGIC *scope* and *key names*; the raw PAT / OAuth values are resolved at run time via
# MAGIC `dbutils.secrets.get()` and never written to widgets, the CSV, logs, or audit tables.
# MAGIC
# MAGIC **Handoff:** run the Inventory job first, copy the printed `batch_id`, then launch
# MAGIC Migration and Validation "with parameters" setting `batch_id` to that value.

# COMMAND ----------

# MAGIC %md ### Widgets

# COMMAND ----------

dbutils.widgets.dropdown("stage", "inventory", ["inventory", "migration", "validation"], "Stage")  # noqa: F821
dbutils.widgets.text("batch_id", "", "batch_id (copy from Inventory for migration/validation)")  # noqa: F821
dbutils.widgets.dropdown("migration_submode", "direct", ["direct", "export", "import"], "Migration submode")  # noqa: F821

# ---- Credentials: SECRET REFERENCES ONLY (no raw values) ----
dbutils.widgets.dropdown("auth_mode", "pat", ["pat", "service_principal"], "auth_mode")  # noqa: F821
dbutils.widgets.text("source_host", "", "source_host")  # noqa: F821
dbutils.widgets.text("secret_scope", "", "secret_scope")  # noqa: F821
dbutils.widgets.text("token_secret_key", "", "PAT secret key (auth_mode=pat)")  # noqa: F821
dbutils.widgets.text("client_id_secret_key", "", "SP client-id secret key")  # noqa: F821
dbutils.widgets.text("client_secret_secret_key", "", "SP client-secret secret key")  # noqa: F821

# ---- Config + audit ----
dbutils.widgets.text("mappings_csv_path", "/Workspace/Repos/mlflow-model-migration/config/mappings.csv", "mappings.csv path")  # noqa: F821
dbutils.widgets.text("tracking_table_prefix", "main.mlflow_migration.registry", "Audit table prefix")  # noqa: F821
dbutils.widgets.text("project_root", "/Workspace/Repos/mlflow-model-migration", "Project root")  # noqa: F821

# ---- Options ----
dbutils.widgets.dropdown("include_artifacts", "true", ["true", "false"], "include_artifacts")  # noqa: F821
dbutils.widgets.dropdown("create_dummy_versions", "true", ["true", "false"], "create_dummy_versions")  # noqa: F821
dbutils.widgets.dropdown("include_deleted", "false", ["true", "false"], "include_deleted")  # noqa: F821
dbutils.widgets.dropdown("validate_checksums", "false", ["true", "false"], "validate_checksums")  # noqa: F821

# ---- Parallelism (model-level concurrency comes from these) ----
dbutils.widgets.text("batch_size", "10", "batch_size")  # noqa: F821
dbutils.widgets.text("model_workers", "5", "model_workers")  # noqa: F821
dbutils.widgets.text("download_workers", "20", "download_workers")  # noqa: F821
dbutils.widgets.text("register_workers", "5", "register_workers")  # noqa: F821

# COMMAND ----------

# MAGIC %md ### Make the package importable + collect widget values

# COMMAND ----------

import sys

PROJECT_ROOT = dbutils.widgets.get("project_root")  # noqa: F821
if PROJECT_ROOT and PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from workspace_registry_migrator import stages  # noqa: E402

# Collect every widget value. The credential widgets hold ONLY secret references.
_WIDGET_NAMES = [
    "stage", "batch_id", "migration_submode",
    "auth_mode", "source_host", "secret_scope",
    "token_secret_key", "client_id_secret_key", "client_secret_secret_key",
    "mappings_csv_path", "tracking_table_prefix",
    "include_artifacts", "create_dummy_versions", "include_deleted", "validate_checksums",
    "batch_size", "model_workers", "download_workers", "register_workers",
]
widgets = {name: dbutils.widgets.get(name) for name in _WIDGET_NAMES}  # noqa: F821

# COMMAND ----------

# MAGIC %md ### Run the selected stage
# MAGIC
# MAGIC Non-blocking: individual model/version failures are recorded in the audit tables
# MAGIC and never fail the batch or the job. Only config/gate errors fail fast.

# COMMAND ----------


def _ws_reader(path: str) -> str:
    """Read mappings.csv via FUSE, falling back to the Workspace API."""
    try:
        with open(path, "r", encoding="utf-8") as handle:
            return handle.read()
    except Exception:
        from databricks.sdk import WorkspaceClient

        ws = WorkspaceClient()
        return ws.workspace.download(path.removeprefix("/Workspace")).read().decode("utf-8")


result = stages.run_stage(
    widgets["stage"],
    widgets,
    spark=spark,  # noqa: F821
    dbutils=dbutils,  # noqa: F821  (secret_getter = dbutils.secrets.get)
    reader=_ws_reader,
)

print("\nStage result:")
for key, value in result.items():
    print(f"  {key}: {value}")

# Surface the batch_id to downstream jobs / the Jobs UI.
dbutils.jobs.taskValues.set(key="batch_id", value=str(result.get("batch_id", "")))  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ### Review audit tables
# MAGIC
# MAGIC ```sql
# MAGIC SELECT * FROM {prefix}_batch_history ORDER BY started_at DESC;
# MAGIC SELECT * FROM {prefix}_version_audit WHERE batch_id = ':batch_id';
# MAGIC SELECT * FROM {prefix}_tracking      WHERE batch_id = ':batch_id';
# MAGIC SELECT * FROM {prefix}_run_log        WHERE batch_id = ':batch_id' AND level <> 'INFO';
# MAGIC ```
