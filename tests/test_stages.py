"""Unit tests for stages (pure helpers + non-blocking orchestration)."""

from __future__ import annotations

import pytest

import workspace_registry_migrator as pkg
from workspace_registry_migrator import audit, stages


# ---------------------------------------------------------------------------
# Widget parsing
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "value,expected",
    [("true", True), ("TRUE", True), ("1", True), ("yes", True),
     ("false", False), ("0", False), ("no", False), ("", False)],
)
def test_parse_bool_widget(value, expected):
    assert stages.parse_bool_widget(value) is expected


def test_parse_bool_widget_default_on_garbage():
    assert stages.parse_bool_widget("maybe", default=True) is True


@pytest.mark.parametrize(
    "value,default,expected",
    [("8", 10, 8), ("", 10, 10), ("abc", 7, 7), ("-3", 5, 1), ("9999", 5, 256)],
)
def test_parse_int_widget(value, default, expected):
    assert stages.parse_int_widget(value, default, maximum=256) == expected


def test_parse_stage_options():
    opts = stages.parse_stage_options({
        "include_artifacts": "true",
        "create_dummy_versions": "false",
        "validate_checksums": "true",
        "batch_size": "20",
        "model_workers": "8",
        "download_workers": "30",
        "register_workers": "4",
        "migration_submode": "direct",
    })
    assert opts.include_artifacts is True
    assert opts.create_dummy_versions is False
    assert opts.validate_checksums is True
    assert opts.batch_size == 20
    assert opts.model_workers == 8
    assert opts.migration_submode == "direct"


def test_parse_stage_options_bad_submode():
    with pytest.raises(ValueError, match="migration_submode"):
        stages.parse_stage_options({"migration_submode": "teleport"})


# ---------------------------------------------------------------------------
# Pure classification helpers
# ---------------------------------------------------------------------------

def test_stage_or_alias():
    mapping = stages.DEFAULT_STAGE_ALIAS
    assert stages.stage_or_alias("Production", mapping) == "Champion"
    assert stages.stage_or_alias("Staging", mapping) == "Challenger"
    assert stages.stage_or_alias("Archived", mapping) == "Archived"
    assert stages.stage_or_alias("None", mapping) == ""
    assert stages.stage_or_alias(None, mapping) == ""


@pytest.mark.parametrize(
    "has_target,is_placeholder,failed,expected",
    [
        (True, False, False, "MIGRATED"),
        (False, True, False, "PLACEHOLDER"),
        (False, False, True, "FAILED"),
        (False, False, False, "SKIPPED"),
        (True, False, True, "FAILED"),  # failed dominates
    ],
)
def test_migration_version_status(has_target, is_placeholder, failed, expected):
    assert stages.migration_version_status(
        has_target=has_target, is_placeholder=is_placeholder, failed=failed
    ) == expected


def test_validation_status_pass():
    checks = {
        "target_present": True, "params_match": True, "metrics_match": True,
        "artifacts_match": True, "order_ok": True, "tags_ok": True,
    }
    assert stages.validation_status(checks, validate_checksums=False) == "PASS"


def test_validation_status_fail_when_target_missing():
    assert stages.validation_status({"target_present": False}, validate_checksums=False) == "FAIL"


def test_validation_status_mismatch():
    checks = {"target_present": True, "params_match": False, "metrics_match": True}
    assert stages.validation_status(checks, validate_checksums=False) == "MISMATCH"


def test_validation_status_checksum_only_when_enabled():
    checks = {
        "target_present": True, "params_match": True, "metrics_match": True,
        "artifacts_match": True, "order_ok": True, "tags_ok": True,
        "artifact_checksum_ok": False,
    }
    # ignored when disabled
    assert stages.validation_status(checks, validate_checksums=False) == "PASS"
    # honoured when enabled
    assert stages.validation_status(checks, validate_checksums=True) == "MISMATCH"


# ---------------------------------------------------------------------------
# Non-blocking item runner
# ---------------------------------------------------------------------------

def test_run_items_nonblocking_isolates_failures():
    seen_errors = []

    def fn(x):
        if x == 2:
            raise RuntimeError("boom")
        return x * 10

    results, errors = stages.run_items_nonblocking(
        [1, 2, 3], fn, on_error=lambda item, exc: seen_errors.append((item, str(exc)))
    )
    assert results == [10, 30]  # 2 skipped, others still processed
    assert len(errors) == 1
    assert errors[0][0] == 2
    assert seen_errors == [(2, "boom")]


def test_run_items_nonblocking_error_handler_cannot_escalate():
    def fn(x):
        raise ValueError("x")

    def bad_handler(item, exc):
        raise RuntimeError("handler blew up")

    # Must not raise despite the handler raising.
    results, errors = stages.run_items_nonblocking([1], fn, on_error=bad_handler)
    assert results == []
    assert len(errors) == 1


def test_resolve_stage():
    assert stages.resolve_stage("INVENTORY") == "inventory"
    with pytest.raises(ValueError, match="stage must be one of"):
        stages.resolve_stage("deploy")


# ---------------------------------------------------------------------------
# Orchestration: gating + non-blocking at the mapping level
# ---------------------------------------------------------------------------

class _FakeBundle:
    registered_models: list = []
    model_versions_by_name: dict = {}


class _FakeCreds:
    def normalized_host(self):
        return "https://source"


class _FakeMigrator:
    def __init__(self):
        self._skipped_versions = []
        self.source_credentials = _FakeCreds()
        self._target_host = "https://target"

    def discover(self):
        return _FakeBundle()

    def _migrate_experiments(self, bundle):
        return {}

    def _migrate_models(self, bundle, exp_map):
        return {"models": 0, "versions": 0, "runs": 0}


def _migration_widgets():
    return {
        "batch_id": "batch-xyz",
        "migration_submode": "direct",
        "auth_mode": "pat",
        "source_host": "https://source",
        "secret_scope": "mig",
        "token_secret_key": "k",
        "mappings_csv_path": "/x/mappings.csv",
        "tracking_table_prefix": "main.mig.reg",
        "include_artifacts": "true",
        "create_dummy_versions": "true",
        "include_deleted": "false",
        "validate_checksums": "false",
        "batch_size": "10",
        "model_workers": "5",
        "download_workers": "20",
        "register_workers": "5",
    }


def test_run_migration_gate_fails_without_inventory(monkeypatch, sample_mappings_csv):
    from tests.conftest import FakeSpark

    spark = FakeSpark(gate_count=0)  # no inventory for batch
    with pytest.raises(audit.GateError):
        stages.run_migration(
            _migration_widgets(),
            spark=spark,
            secret_getter=lambda s, k: "tok",
            reader=lambda p: sample_mappings_csv,
            migration_run_id="run-1",
            migrated_by="me",
        )


def test_run_migration_nonblocking_mapping_failure(monkeypatch, fake_spark, sample_mappings_csv):
    """One mapping raising must NOT fail the batch; it is recorded instead."""
    calls = {"n": 0}

    def fake_build_migrator(**kwargs):
        calls["n"] += 1
        # Fail the second enabled mapping (m2 -> ml_stage_new).
        if kwargs.get("uc_target_catalog") == "ml_stage_new":
            raise RuntimeError("simulated source outage")
        return _FakeMigrator()

    monkeypatch.setattr(pkg, "build_migrator", fake_build_migrator)

    result = stages.run_migration(
        _migration_widgets(),
        spark=fake_spark,  # gate_count=1 => inventory present
        secret_getter=lambda s, k: "tok",
        reader=lambda p: sample_mappings_csv,
        migration_run_id="run-1",
        migrated_by="me",
    )

    # Batch completed despite one mapping failing.
    assert result["batch_id"] == "batch-xyz"
    assert result["mapping_errors"] == 1
    assert calls["n"] == 2  # both enabled mappings attempted

    # batch_history recorded with COMPLETED_WITH_ERRORS.
    history = fake_spark.appended["main.mig.reg_batch_history"]
    assert len(history) == 1
    assert history[0]["status"] == "COMPLETED_WITH_ERRORS"
    assert history[0]["stage"] == "migration"

    # The failure was logged (no secret material).
    logs = fake_spark.appended["main.mig.reg_run_log"]
    assert any("simulated source outage" in row["message"] for row in logs)
    assert all("tok" not in row["message"] for row in logs)


def test_run_stage_dispatch_invalid(fake_spark):
    with pytest.raises(ValueError, match="stage must be one of"):
        stages.run_stage("nope", {}, spark=fake_spark)
