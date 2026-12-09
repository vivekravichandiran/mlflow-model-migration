"""Unit tests for job_provisioner (builders, compute binding, idempotency)."""

from __future__ import annotations

import pytest

from workspace_registry_migrator import job_provisioner as jp


STAGE_DEFAULTS = {
    "auth_mode": "pat",
    "source_host": "https://host",
    "secret_scope": "mig",
    "token_secret_key": "k",
    "mappings_csv_path": "/x/mappings.csv",
    "tracking_table_prefix": "main.mig.reg",
    "batch_id": "",
    "batch_size": 10,
}


# ---------------------------------------------------------------------------
# Credential safety
# ---------------------------------------------------------------------------

def test_assert_no_credentials_passes_for_references():
    jp.assert_no_credentials(STAGE_DEFAULTS)  # no raise


@pytest.mark.parametrize("bad_key", ["source_token", "sp_client_secret", "password", "token"])
def test_assert_no_credentials_rejects_raw_values(bad_key):
    with pytest.raises(ValueError, match="raw credential"):
        jp.assert_no_credentials({**STAGE_DEFAULTS, bad_key: "oops"})


def test_build_stage_parameters_sets_stage_and_stringifies():
    params = jp.build_stage_parameters(STAGE_DEFAULTS, "migration")
    assert params["stage"] == "migration"
    assert params["batch_size"] == "10"  # stringified
    assert params["token_secret_key"] == "k"


# ---------------------------------------------------------------------------
# Compute binding
# ---------------------------------------------------------------------------

def test_compute_binding_serverless_is_empty():
    assert jp.build_compute_binding("serverless") == {}


def test_compute_binding_existing_cluster():
    binding = jp.build_compute_binding("existing_cluster", existing_cluster_id="0712-x")
    assert binding == {"existing_cluster_id": "0712-x"}


def test_compute_binding_existing_cluster_requires_id():
    with pytest.raises(ValueError, match="existing_cluster_id"):
        jp.build_compute_binding("existing_cluster")


def test_compute_binding_new_cluster():
    binding = jp.build_compute_binding(
        "new_cluster", node_type_id="n1", spark_version="14.3", num_workers=3
    )
    assert binding["new_cluster"]["num_workers"] == 3
    assert binding["new_cluster"]["node_type_id"] == "n1"


def test_compute_binding_new_cluster_requires_fields():
    with pytest.raises(ValueError, match="spark_version and node_type_id"):
        jp.build_compute_binding("new_cluster")


def test_compute_binding_invalid_mode():
    with pytest.raises(ValueError, match="compute_mode"):
        jp.build_compute_binding("gpu")


# ---------------------------------------------------------------------------
# Task / settings builders
# ---------------------------------------------------------------------------

def test_build_task_dict_embeds_params_and_binding():
    task = jp.build_task_dict(
        "inventory", "/nb/runner", STAGE_DEFAULTS, {"existing_cluster_id": "c1"}
    )
    assert task["task_key"] == "inventory"
    assert task["notebook_task"]["notebook_path"] == "/nb/runner"
    assert task["notebook_task"]["base_parameters"]["stage"] == "inventory"
    assert task["existing_cluster_id"] == "c1"


def test_build_job_settings_dict_parameters_are_credential_free():
    settings = jp.build_job_settings_dict(
        name="mig-inventory",
        tasks=[jp.build_task_dict("inventory", "/nb", STAGE_DEFAULTS, {})],
        stage_defaults=STAGE_DEFAULTS,
    )
    assert settings["name"] == "mig-inventory"
    param_names = {p["name"] for p in settings["parameters"]}
    assert "token_secret_key" in param_names  # reference allowed
    assert "source_token" not in param_names  # raw value never present


def test_build_all_stage_jobs_three_jobs():
    jobs = jp.build_all_stage_jobs(
        job_name_prefix="mig",
        runner_notebook_path="/nb",
        stage_defaults=STAGE_DEFAULTS,
        compute_binding={},
    )
    assert set(jobs) == set(jp.STAGES)
    assert jobs["migration"]["name"] == "mig-migration"
    assert jobs["migration"]["tasks"][0]["notebook_task"]["base_parameters"]["stage"] == "migration"


def test_build_chained_job_has_dependencies():
    chained = jp.build_chained_job(
        job_name_prefix="mig",
        runner_notebook_path="/nb",
        stage_defaults=STAGE_DEFAULTS,
        compute_binding={},
    )
    tasks = chained["tasks"]
    assert len(tasks) == 3
    assert "depends_on" not in tasks[0]
    assert tasks[1]["depends_on"] == [{"task_key": "inventory"}]
    assert tasks[2]["depends_on"] == [{"task_key": "migration"}]


# ---------------------------------------------------------------------------
# SDK conversion + idempotent create/update
# ---------------------------------------------------------------------------

def _sdk_settings(name="mig-inventory"):
    plain = jp.build_job_settings_dict(
        name=name,
        tasks=[jp.build_task_dict("inventory", "/nb", STAGE_DEFAULTS, {})],
        stage_defaults=STAGE_DEFAULTS,
    )
    return jp.to_sdk_job_settings(plain)


def test_to_sdk_job_settings_builds_real_objects():
    settings = _sdk_settings()
    assert settings.name == "mig-inventory"
    assert settings.tasks[0].task_key == "inventory"
    assert settings.tasks[0].notebook_task.notebook_path == "/nb"
    assert any(p.name == "stage" or p.name == "batch_id" for p in settings.parameters)


def test_create_or_update_creates_when_absent(fake_client):
    result = jp.create_or_update(fake_client, _sdk_settings("mig-inventory"))
    assert result["action"] == "created"
    assert result["name"] == "mig-inventory"
    assert len(fake_client.jobs.created) == 1
    assert fake_client.jobs.reset_calls == []


def test_create_or_update_updates_when_present(fake_client):
    first = jp.create_or_update(fake_client, _sdk_settings("mig-inventory"))
    second = jp.create_or_update(fake_client, _sdk_settings("mig-inventory"))
    assert second["action"] == "updated"
    assert second["job_id"] == first["job_id"]  # same job, no duplicate
    assert len(fake_client.jobs.created) == 1
    assert len(fake_client.jobs.reset_calls) == 1


def test_provision_jobs_idempotent_second_run(fake_client):
    kwargs = dict(
        job_name_prefix="mig",
        runner_notebook_path="/nb",
        stage_defaults=STAGE_DEFAULTS,
        compute_binding={},
    )
    first = jp.provision_jobs(fake_client, **kwargs)
    assert [r["action"] for r in first] == ["created", "created", "created"]
    second = jp.provision_jobs(fake_client, **kwargs)
    assert [r["action"] for r in second] == ["updated", "updated", "updated"]
    # Still only 3 distinct jobs.
    assert len(fake_client.jobs.by_name) == 3


def test_provision_jobs_with_chained(fake_client):
    results = jp.provision_jobs(
        fake_client,
        job_name_prefix="mig",
        runner_notebook_path="/nb",
        stage_defaults=STAGE_DEFAULTS,
        compute_binding={},
        create_chained_job=True,
    )
    assert len(results) == 4
    assert results[-1]["name"] == "mig-chained"
