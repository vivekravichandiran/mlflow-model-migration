# Databricks notebook source
# MAGIC %md
# MAGIC # 00 — Setup Jobs (Wrapper / Provisioner)
# MAGIC
# MAGIC Run this notebook **once** (and again whenever defaults change). It creates or
# MAGIC idempotently updates the three stage jobs — all of which run the same dispatcher
# MAGIC notebook (`migration_runner`) with a fixed `stage` parameter:
# MAGIC
# MAGIC * `<prefix>-inventory`
# MAGIC * `<prefix>-migration`
# MAGIC * `<prefix>-validation`
# MAGIC
# MAGIC **Credentials are never entered here.** The jobs carry only *secret references*
# MAGIC (scope + key names); the actual PAT / OAuth values are resolved at run time via
# MAGIC `dbutils.secrets.get()` inside `migration_runner`.

# COMMAND ----------

# MAGIC %md ### Widgets — provisioning configuration (no credentials)

# COMMAND ----------

dbutils.widgets.text("project_root", "/Workspace/Repos/mlflow-model-migration", "Project root (contains the package)")  # noqa: F821
dbutils.widgets.text("job_name_prefix", "mlflow-migration", "Job name prefix")  # noqa: F821
dbutils.widgets.text("runner_notebook_path", "/Workspace/Repos/mlflow-model-migration/notebooks/migration_runner", "Dispatcher notebook path")  # noqa: F821
dbutils.widgets.dropdown("compute_mode", "serverless", ["serverless", "new_cluster", "existing_cluster"], "Compute mode")  # noqa: F821
dbutils.widgets.text("existing_cluster_id", "", "Existing cluster id (existing_cluster)")  # noqa: F821
dbutils.widgets.text("node_type_id", "", "Node type id (new_cluster)")  # noqa: F821
dbutils.widgets.text("spark_version", "", "Spark version (new_cluster)")  # noqa: F821
dbutils.widgets.text("num_workers", "2", "Num workers (new_cluster)")  # noqa: F821
dbutils.widgets.text("run_as", "", "Run-as service principal app id (blank = caller)")  # noqa: F821
dbutils.widgets.dropdown("create_chained_job", "false", ["false", "true"], "Also create chained job")  # noqa: F821

# ---- Baked-in stage defaults (become job parameters; all credential-free) ----
dbutils.widgets.dropdown("auth_mode", "pat", ["pat", "service_principal"], "Default auth_mode")  # noqa: F821
dbutils.widgets.text("source_host", "", "Default source_host")  # noqa: F821
dbutils.widgets.text("secret_scope", "", "Default secret scope")  # noqa: F821
dbutils.widgets.text("token_secret_key", "", "Default PAT secret key")  # noqa: F821
dbutils.widgets.text("client_id_secret_key", "", "Default SP client-id secret key")  # noqa: F821
dbutils.widgets.text("client_secret_secret_key", "", "Default SP client-secret secret key")  # noqa: F821
dbutils.widgets.text("mappings_csv_path", "/Workspace/Repos/mlflow-model-migration/config/mappings.csv", "mappings.csv path")  # noqa: F821
dbutils.widgets.text("tracking_table_prefix", "main.mlflow_migration.registry", "Audit table prefix")  # noqa: F821
dbutils.widgets.dropdown("include_artifacts", "true", ["true", "false"], "include_artifacts")  # noqa: F821
dbutils.widgets.dropdown("create_dummy_versions", "true", ["true", "false"], "create_dummy_versions")  # noqa: F821
dbutils.widgets.dropdown("include_deleted", "false", ["true", "false"], "include_deleted")  # noqa: F821
dbutils.widgets.dropdown("validate_checksums", "false", ["true", "false"], "validate_checksums")  # noqa: F821
dbutils.widgets.text("batch_size", "10", "batch_size")  # noqa: F821
dbutils.widgets.text("model_workers", "5", "model_workers")  # noqa: F821
dbutils.widgets.text("download_workers", "20", "download_workers")  # noqa: F821
dbutils.widgets.text("register_workers", "5", "register_workers")  # noqa: F821

# COMMAND ----------

# MAGIC %md ### Make the package importable

# COMMAND ----------

import sys  # noqa: E402

PROJECT_ROOT = dbutils.widgets.get("project_root")  # noqa: F821
if PROJECT_ROOT and PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from workspace_registry_migrator import job_provisioner  # noqa: E402

# COMMAND ----------

# MAGIC %md ### Build credential-free stage defaults + compute binding

# COMMAND ----------

W = lambda name: dbutils.widgets.get(name)  # noqa: E731, F821

# These become job parameters. NOTE: only secret *references* — no raw values.
stage_defaults = {
    "auth_mode": W("auth_mode"),
    "source_host": W("source_host"),
    "secret_scope": W("secret_scope"),
    "token_secret_key": W("token_secret_key"),
    "client_id_secret_key": W("client_id_secret_key"),
    "client_secret_secret_key": W("client_secret_secret_key"),
    "mappings_csv_path": W("mappings_csv_path"),
    "tracking_table_prefix": W("tracking_table_prefix"),
    "batch_id": "",  # filled in per-run for migration/validation (manual handoff)
    "migration_submode": "direct",
    "include_artifacts": W("include_artifacts"),
    "create_dummy_versions": W("create_dummy_versions"),
    "include_deleted": W("include_deleted"),
    "validate_checksums": W("validate_checksums"),
    "batch_size": W("batch_size"),
    "model_workers": W("model_workers"),
    "download_workers": W("download_workers"),
    "register_workers": W("register_workers"),
}

# Safety: refuse to provision if any raw credential key slipped in.
job_provisioner.assert_no_credentials(stage_defaults)

compute_binding = job_provisioner.build_compute_binding(
    W("compute_mode"),
    existing_cluster_id=W("existing_cluster_id"),
    node_type_id=W("node_type_id"),
    spark_version=W("spark_version"),
    num_workers=int(W("num_workers") or "0"),
)

# COMMAND ----------

# MAGIC %md ### Provision (create or idempotently update) the jobs

# COMMAND ----------

from databricks.sdk import WorkspaceClient  # noqa: E402

w = WorkspaceClient()
results = job_provisioner.provision_jobs(
    w,
    job_name_prefix=W("job_name_prefix"),
    runner_notebook_path=W("runner_notebook_path"),
    stage_defaults=stage_defaults,
    compute_binding=compute_binding,
    run_as=W("run_as"),
    create_chained_job=(W("create_chained_job") == "true"),
)

host = w.config.host.rstrip("/")
for r in results:
    print(f"  [{r['action']:>7}] {r['name']:<32} -> {host}/jobs/{r['job_id']}")

print("\nDone. Run the *inventory* job first, copy its batch_id, then run migration & validation.")
