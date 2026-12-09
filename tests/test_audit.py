"""Unit tests for the audit data model (row builders, writers, gating)."""

from __future__ import annotations

import pytest

from workspace_registry_migrator import audit


def test_new_batch_id_unique():
    ids = {audit.new_batch_id() for _ in range(100)}
    assert len(ids) == 100


def test_table_name_helpers():
    assert audit.tracking_table("p") == "p_tracking"
    assert audit.version_audit_table("p") == "p_version_audit"
    assert audit.batch_history_table("p") == "p_batch_history"
    assert audit.run_log_table("p") == "p_run_log"


def test_ddl_contains_table_and_columns():
    ddl = audit.version_audit_ddl("p")
    assert "p_version_audit" in ddl
    assert "validation_status" in ddl
    assert "artifact_checksum_ok" in ddl
    assert "USING DELTA" in audit.batch_history_ddl("p")


def test_build_version_audit_row_shape():
    row = audit.build_version_audit_row(
        batch_id="b", migration_run_id="r", stage="migration",
        source_host="h", source_model_name="m", target_model_name="tm",
        source_version=3, target_version=3, status="MIGRATED",
    )
    # source_version coerced to string
    assert row["source_version"] == "3"
    assert row["stage"] == "migration"
    assert row["status"] == "MIGRATED"
    assert row["audited_at"] is not None
    # field set matches the Spark schema order exactly
    expected_keys = [p.split()[0] for p in audit._VERSION_AUDIT_SCHEMA.split(", ")]
    assert list(row.keys()) == expected_keys


def test_build_batch_history_row_shape():
    row = audit.build_batch_history_row(
        batch_id="b", migration_run_id="r", stage="inventory", migrated_by="me",
        models_total=5, versions_total=20,
    )
    assert row["models_total"] == 5
    assert row["status"] == "COMPLETED"
    expected_keys = [p.split()[0] for p in audit._BATCH_HISTORY_SCHEMA.split(", ")]
    assert list(row.keys()) == expected_keys


def test_build_run_log_row_no_secret_fields():
    row = audit.build_run_log_row(
        batch_id="b", migration_run_id="r", stage="migration",
        level="ERROR", message="boom", model_name="m", source_version=2,
    )
    expected_keys = [p.split()[0] for p in audit._RUN_LOG_SCHEMA.split(", ")]
    assert list(row.keys()) == expected_keys
    assert "token" not in row and "secret" not in row


def test_ensure_audit_tables_runs_three_ddls(fake_spark):
    audit.ensure_audit_tables(fake_spark, "p")
    create_statements = [q for q in fake_spark.sql_calls if "CREATE TABLE" in q]
    assert len(create_statements) == 3


def test_write_version_audit_appends(fake_spark):
    rows = [
        audit.build_version_audit_row(
            batch_id="b", migration_run_id="r", stage="migration",
            source_host="h", source_model_name="m", target_model_name="tm",
            source_version=1,
        )
    ]
    n = audit.write_version_audit(fake_spark, "p", rows)
    assert n == 1
    assert fake_spark.appended["p_version_audit"] == rows


def test_write_version_audit_empty_noop(fake_spark):
    assert audit.write_version_audit(fake_spark, "p", []) == 0
    assert "p_version_audit" not in fake_spark.appended


def test_write_batch_history_appends(fake_spark):
    row = audit.build_batch_history_row(
        batch_id="b", migration_run_id="r", stage="migration", migrated_by="me"
    )
    assert audit.write_batch_history(fake_spark, "p", row) == 1
    assert fake_spark.appended["p_batch_history"] == [row]


# ---------------------------------------------------------------------------
# Gating
# ---------------------------------------------------------------------------

def test_require_stage_passes_when_present(fake_spark):
    # fake_spark default gate_count=1 => present
    audit.require_stage(fake_spark, "p", "batch-1", "inventory")  # no raise


def test_require_stage_fails_when_missing():
    from tests.conftest import FakeSpark

    spark = FakeSpark(gate_count=0)
    with pytest.raises(audit.GateError, match="Gate failed"):
        audit.require_stage(spark, "p", "batch-1", "inventory")


def test_stage_completed_boolean():
    from tests.conftest import FakeSpark

    assert audit.stage_completed(FakeSpark(gate_count=2), "p", "b", "inventory") is True
    assert audit.stage_completed(FakeSpark(gate_count=0), "p", "b", "inventory") is False
