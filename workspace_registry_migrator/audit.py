"""Audit data model for the three-stage migration.

Four Delta tables (see ``DESIGN.md`` section 10):

* ``{prefix}_tracking``       — model grain, UPSERT (handled in ``reporting.py``).
* ``{prefix}_version_audit``  — version grain, append-only (migration + validation).
* ``{prefix}_batch_history``  — stage grain, append-only.
* ``{prefix}_run_log``        — append-only logs per ``(batch_id, stage)``.

The *row builders* in this module are pure and dependency-free so they can be
unit-tested without Spark. The *writers* take an injected ``spark`` session and
defer all Spark types to call time. **No credential value is ever written.**
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Optional


# ---------------------------------------------------------------------------
# Identifiers / time
# ---------------------------------------------------------------------------

def new_batch_id() -> str:
    """Generate a fresh batch id (UUID4 hex-dashed)."""
    return str(uuid.uuid4())


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


# ---------------------------------------------------------------------------
# Table names
# ---------------------------------------------------------------------------

def tracking_table(prefix: str) -> str:
    return f"{prefix}_tracking"


def version_audit_table(prefix: str) -> str:
    return f"{prefix}_version_audit"


def batch_history_table(prefix: str) -> str:
    return f"{prefix}_batch_history"


def run_log_table(prefix: str) -> str:
    return f"{prefix}_run_log"


# ---------------------------------------------------------------------------
# DDL
# ---------------------------------------------------------------------------

def version_audit_ddl(prefix: str) -> str:
    return f"""
CREATE TABLE IF NOT EXISTS {version_audit_table(prefix)} (
  batch_id STRING, migration_run_id STRING, stage STRING,
  source_host STRING, source_model_name STRING, target_model_name STRING,
  source_version STRING, target_version STRING,
  status STRING,
  validation_status STRING,
  source_params INT, target_params INT, params_match BOOLEAN,
  source_metrics INT, target_metrics INT, metrics_match BOOLEAN,
  source_artifacts INT, target_artifacts INT, artifacts_match BOOLEAN,
  order_ok BOOLEAN, tags_ok BOOLEAN, stage_or_alias STRING,
  artifact_checksum_ok BOOLEAN,
  source_run_id STRING, target_run_id STRING,
  failure_reason STRING, audited_at TIMESTAMP
) USING DELTA
""".strip()


def batch_history_ddl(prefix: str) -> str:
    return f"""
CREATE TABLE IF NOT EXISTS {batch_history_table(prefix)} (
  batch_id STRING, migration_run_id STRING, stage STRING,
  migrated_by STRING, migration_submode STRING, source_host STRING, mappings_count INT,
  model_workers INT, download_workers INT, register_workers INT, batch_size INT,
  models_total INT, models_completed INT, models_partial INT, models_failed INT,
  versions_total INT, versions_migrated INT, versions_placeholder INT,
  versions_validated INT, versions_mismatch INT,
  experiments_migrated INT, runs_migrated INT,
  started_at TIMESTAMP, ended_at TIMESTAMP, duration_seconds DOUBLE,
  config_hash STRING, status STRING
) USING DELTA
""".strip()


def run_log_ddl(prefix: str) -> str:
    return f"""
CREATE TABLE IF NOT EXISTS {run_log_table(prefix)} (
  batch_id STRING, migration_run_id STRING, stage STRING,
  level STRING, message STRING, model_name STRING, source_version STRING,
  logged_at TIMESTAMP
) USING DELTA
""".strip()


# Explicit Spark DDL strings for createDataFrame (keeps types stable / null-safe).
_VERSION_AUDIT_SCHEMA = (
    "batch_id string, migration_run_id string, stage string, "
    "source_host string, source_model_name string, target_model_name string, "
    "source_version string, target_version string, status string, validation_status string, "
    "source_params int, target_params int, params_match boolean, "
    "source_metrics int, target_metrics int, metrics_match boolean, "
    "source_artifacts int, target_artifacts int, artifacts_match boolean, "
    "order_ok boolean, tags_ok boolean, stage_or_alias string, artifact_checksum_ok boolean, "
    "source_run_id string, target_run_id string, failure_reason string, audited_at timestamp"
)

_BATCH_HISTORY_SCHEMA = (
    "batch_id string, migration_run_id string, stage string, migrated_by string, "
    "migration_submode string, source_host string, mappings_count int, "
    "model_workers int, download_workers int, register_workers int, batch_size int, "
    "models_total int, models_completed int, models_partial int, models_failed int, "
    "versions_total int, versions_migrated int, versions_placeholder int, "
    "versions_validated int, versions_mismatch int, experiments_migrated int, runs_migrated int, "
    "started_at timestamp, ended_at timestamp, duration_seconds double, "
    "config_hash string, status string"
)

_RUN_LOG_SCHEMA = (
    "batch_id string, migration_run_id string, stage string, level string, "
    "message string, model_name string, source_version string, logged_at timestamp"
)


# ---------------------------------------------------------------------------
# Pure row builders
# ---------------------------------------------------------------------------

def build_version_audit_row(
    *,
    batch_id: str,
    migration_run_id: str,
    stage: str,
    source_host: str,
    source_model_name: str,
    target_model_name: str,
    source_version: Optional[str] = None,
    target_version: Optional[str] = None,
    status: Optional[str] = None,
    validation_status: Optional[str] = None,
    source_params: Optional[int] = None,
    target_params: Optional[int] = None,
    params_match: Optional[bool] = None,
    source_metrics: Optional[int] = None,
    target_metrics: Optional[int] = None,
    metrics_match: Optional[bool] = None,
    source_artifacts: Optional[int] = None,
    target_artifacts: Optional[int] = None,
    artifacts_match: Optional[bool] = None,
    order_ok: Optional[bool] = None,
    tags_ok: Optional[bool] = None,
    stage_or_alias: Optional[str] = None,
    artifact_checksum_ok: Optional[bool] = None,
    source_run_id: Optional[str] = None,
    target_run_id: Optional[str] = None,
    failure_reason: Optional[str] = None,
    audited_at: Optional[datetime] = None,
) -> dict[str, Any]:
    """Build one ``_version_audit`` row (ordered to match the schema)."""
    return {
        "batch_id": batch_id,
        "migration_run_id": migration_run_id,
        "stage": stage,
        "source_host": source_host,
        "source_model_name": source_model_name,
        "target_model_name": target_model_name,
        "source_version": None if source_version is None else str(source_version),
        "target_version": None if target_version is None else str(target_version),
        "status": status,
        "validation_status": validation_status,
        "source_params": source_params,
        "target_params": target_params,
        "params_match": params_match,
        "source_metrics": source_metrics,
        "target_metrics": target_metrics,
        "metrics_match": metrics_match,
        "source_artifacts": source_artifacts,
        "target_artifacts": target_artifacts,
        "artifacts_match": artifacts_match,
        "order_ok": order_ok,
        "tags_ok": tags_ok,
        "stage_or_alias": stage_or_alias,
        "artifact_checksum_ok": artifact_checksum_ok,
        "source_run_id": source_run_id,
        "target_run_id": target_run_id,
        "failure_reason": failure_reason,
        "audited_at": audited_at or utcnow(),
    }


def build_batch_history_row(
    *,
    batch_id: str,
    migration_run_id: str,
    stage: str,
    migrated_by: str,
    migration_submode: Optional[str] = None,
    source_host: str = "",
    mappings_count: int = 0,
    model_workers: int = 0,
    download_workers: int = 0,
    register_workers: int = 0,
    batch_size: int = 0,
    models_total: int = 0,
    models_completed: int = 0,
    models_partial: int = 0,
    models_failed: int = 0,
    versions_total: int = 0,
    versions_migrated: int = 0,
    versions_placeholder: int = 0,
    versions_validated: int = 0,
    versions_mismatch: int = 0,
    experiments_migrated: int = 0,
    runs_migrated: int = 0,
    started_at: Optional[datetime] = None,
    ended_at: Optional[datetime] = None,
    duration_seconds: float = 0.0,
    config_hash: str = "",
    status: str = "COMPLETED",
) -> dict[str, Any]:
    """Build one ``_batch_history`` row."""
    return {
        "batch_id": batch_id,
        "migration_run_id": migration_run_id,
        "stage": stage,
        "migrated_by": migrated_by,
        "migration_submode": migration_submode,
        "source_host": source_host,
        "mappings_count": mappings_count,
        "model_workers": model_workers,
        "download_workers": download_workers,
        "register_workers": register_workers,
        "batch_size": batch_size,
        "models_total": models_total,
        "models_completed": models_completed,
        "models_partial": models_partial,
        "models_failed": models_failed,
        "versions_total": versions_total,
        "versions_migrated": versions_migrated,
        "versions_placeholder": versions_placeholder,
        "versions_validated": versions_validated,
        "versions_mismatch": versions_mismatch,
        "experiments_migrated": experiments_migrated,
        "runs_migrated": runs_migrated,
        "started_at": started_at,
        "ended_at": ended_at or utcnow(),
        "duration_seconds": float(duration_seconds),
        "config_hash": config_hash,
        "status": status,
    }


def build_run_log_row(
    *,
    batch_id: str,
    migration_run_id: str,
    stage: str,
    level: str,
    message: str,
    model_name: Optional[str] = None,
    source_version: Optional[str] = None,
    logged_at: Optional[datetime] = None,
) -> dict[str, Any]:
    """Build one ``_run_log`` row. ``message`` must never contain secrets."""
    return {
        "batch_id": batch_id,
        "migration_run_id": migration_run_id,
        "stage": stage,
        "level": level,
        "message": message,
        "model_name": model_name,
        "source_version": None if source_version is None else str(source_version),
        "logged_at": logged_at or utcnow(),
    }


# ---------------------------------------------------------------------------
# Spark writers (spark injected; Delta append-only)
# ---------------------------------------------------------------------------

def ensure_audit_tables(spark: Any, prefix: str) -> None:
    """Create the append-only audit tables if they do not exist."""
    spark.sql(version_audit_ddl(prefix))
    spark.sql(batch_history_ddl(prefix))
    spark.sql(run_log_ddl(prefix))


def _append(spark: Any, table: str, rows: list[dict[str, Any]], schema: str) -> int:
    if not rows:
        return 0
    sdf = spark.createDataFrame(rows, schema=schema)
    sdf.write.format("delta").mode("append").saveAsTable(table)
    return len(rows)


def write_version_audit(spark: Any, prefix: str, rows: list[dict[str, Any]]) -> int:
    """Append ``_version_audit`` rows. Returns the number written."""
    return _append(spark, version_audit_table(prefix), rows, _VERSION_AUDIT_SCHEMA)


def write_batch_history(spark: Any, prefix: str, row: dict[str, Any]) -> int:
    """Append a single ``_batch_history`` row."""
    return _append(spark, batch_history_table(prefix), [row], _BATCH_HISTORY_SCHEMA)


def write_run_log(spark: Any, prefix: str, rows: list[dict[str, Any]]) -> int:
    """Append ``_run_log`` rows."""
    return _append(spark, run_log_table(prefix), rows, _RUN_LOG_SCHEMA)


# ---------------------------------------------------------------------------
# Gating — stage ordering enforced via batch_history presence
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class GateError(Exception):
    """Raised when a stage's prerequisite batch/stage is missing (fail-fast)."""

    message: str

    def __str__(self) -> str:  # pragma: no cover - trivial
        return self.message


def stage_completed(spark: Any, prefix: str, batch_id: str, stage: str) -> bool:
    """Return True if ``stage`` has a ``_batch_history`` record for ``batch_id``."""
    escaped_batch = batch_id.replace("'", "''")
    escaped_stage = stage.replace("'", "''")
    row = spark.sql(
        f"SELECT COUNT(*) AS c FROM {batch_history_table(prefix)} "
        f"WHERE batch_id = '{escaped_batch}' AND stage = '{escaped_stage}'"
    ).first()
    count = row["c"] if row is not None else 0
    return bool(count and count > 0)


def require_stage(spark: Any, prefix: str, batch_id: str, required_stage: str) -> None:
    """Fail fast unless ``required_stage`` completed for ``batch_id``."""
    if not stage_completed(spark, prefix, batch_id, required_stage):
        raise GateError(
            f"Gate failed: stage {required_stage!r} has no record for "
            f"batch_id {batch_id!r} in {batch_history_table(prefix)}. "
            f"Run the {required_stage} stage first."
        )
