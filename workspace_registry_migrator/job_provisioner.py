"""Databricks Jobs provisioning for the three migration stages.

The wrapper notebook ``00_setup_jobs`` calls into this module to create (or
idempotently update) the three stage jobs — all of which run the **same**
dispatcher notebook (``migration_runner``) with a fixed ``stage`` parameter.

Design goals (see ``DESIGN.md`` sections 5, 6.1 and 11):

* Pure builders return plain dicts so they are unit-testable without the SDK.
* ``to_sdk_job_settings`` constructs real SDK objects at call time.
* ``create_or_update`` is idempotent: it resets an existing job of the same name
  instead of creating a duplicate.
* Only credential-free references are ever placed into job parameters.
"""

from __future__ import annotations

from typing import Any, Optional


STAGES = ("inventory", "migration", "validation")

COMPUTE_SERVERLESS = "serverless"
COMPUTE_NEW_CLUSTER = "new_cluster"
COMPUTE_EXISTING_CLUSTER = "existing_cluster"
VALID_COMPUTE_MODES = (COMPUTE_SERVERLESS, COMPUTE_NEW_CLUSTER, COMPUTE_EXISTING_CLUSTER)

#: Widget keys that must never appear in job parameters (they would carry raw
#: secret values). Only *reference* keys (``*_secret_key``) are allowed through.
_FORBIDDEN_PARAM_KEYS = (
    "source_token",
    "sp_client_id",
    "sp_client_secret",
    "token",
    "client_secret",
    "password",
)


# ---------------------------------------------------------------------------
# Pure builders
# ---------------------------------------------------------------------------

def assert_no_credentials(stage_defaults: dict[str, Any]) -> None:
    """Fail fast if any raw-credential-looking key is present in job params."""
    bad = [k for k in stage_defaults if k.lower() in _FORBIDDEN_PARAM_KEYS]
    if bad:
        raise ValueError(
            f"Refusing to place raw credential keys into job parameters: {bad}. "
            f"Only secret references (scope + *_secret_key) are allowed."
        )


def build_stage_parameters(stage_defaults: dict[str, Any], stage: str) -> dict[str, str]:
    """Return the per-stage base parameters (defaults + fixed ``stage``)."""
    assert_no_credentials(stage_defaults)
    params = {k: ("" if v is None else str(v)) for k, v in stage_defaults.items()}
    params["stage"] = stage
    return params


def build_compute_binding(
    compute_mode: str,
    *,
    existing_cluster_id: str = "",
    node_type_id: str = "",
    spark_version: str = "",
    num_workers: int = 0,
) -> dict[str, Any]:
    """Return task-level compute binding kwargs for the chosen compute mode.

    * ``serverless``        -> ``{}`` (job runs on serverless notebook compute).
    * ``existing_cluster``  -> ``{"existing_cluster_id": ...}``.
    * ``new_cluster``       -> ``{"new_cluster": {...}}``.
    """
    mode = (compute_mode or "").strip().lower()
    if mode not in VALID_COMPUTE_MODES:
        raise ValueError(
            f"compute_mode must be one of {VALID_COMPUTE_MODES}, got {compute_mode!r}"
        )

    if mode == COMPUTE_SERVERLESS:
        return {}

    if mode == COMPUTE_EXISTING_CLUSTER:
        if not existing_cluster_id:
            raise ValueError("existing_cluster_id is required for existing_cluster mode")
        return {"existing_cluster_id": existing_cluster_id}

    # new_cluster
    if not spark_version or not node_type_id:
        raise ValueError(
            "spark_version and node_type_id are required for new_cluster mode"
        )
    return {
        "new_cluster": {
            "spark_version": spark_version,
            "node_type_id": node_type_id,
            "num_workers": int(num_workers),
        }
    }


def build_task_dict(
    stage: str,
    runner_notebook_path: str,
    stage_defaults: dict[str, Any],
    compute_binding: dict[str, Any],
    *,
    task_key: Optional[str] = None,
    depends_on: Optional[list[str]] = None,
) -> dict[str, Any]:
    """Build a plain dict describing a single notebook task for ``stage``."""
    if not runner_notebook_path:
        raise ValueError("runner_notebook_path is required")
    task: dict[str, Any] = {
        "task_key": task_key or stage,
        "notebook_task": {
            "notebook_path": runner_notebook_path,
            "base_parameters": build_stage_parameters(stage_defaults, stage),
        },
    }
    task.update(compute_binding)
    if depends_on:
        task["depends_on"] = [{"task_key": key} for key in depends_on]
    return task


def build_job_settings_dict(
    *,
    name: str,
    tasks: list[dict[str, Any]],
    stage_defaults: dict[str, Any],
    run_as: str = "",
    max_concurrent_runs: int = 1,
) -> dict[str, Any]:
    """Build a plain dict of job settings (credential-free job parameters)."""
    assert_no_credentials(stage_defaults)
    if not name:
        raise ValueError("job name is required")
    settings: dict[str, Any] = {
        "name": name,
        "tasks": tasks,
        "parameters": [
            {"name": k, "default": ("" if v is None else str(v))}
            for k, v in stage_defaults.items()
        ],
        "max_concurrent_runs": int(max_concurrent_runs),
    }
    if run_as:
        settings["run_as"] = {"service_principal_name": run_as}
    return settings


def build_all_stage_jobs(
    *,
    job_name_prefix: str,
    runner_notebook_path: str,
    stage_defaults: dict[str, Any],
    compute_binding: dict[str, Any],
    run_as: str = "",
) -> dict[str, dict[str, Any]]:
    """Build one plain job-settings dict per stage (keyed by stage name)."""
    out: dict[str, dict[str, Any]] = {}
    for stage in STAGES:
        task = build_task_dict(stage, runner_notebook_path, stage_defaults, compute_binding)
        out[stage] = build_job_settings_dict(
            name=f"{job_name_prefix}-{stage}",
            tasks=[task],
            stage_defaults=stage_defaults,
            run_as=run_as,
        )
    return out


def build_chained_job(
    *,
    job_name_prefix: str,
    runner_notebook_path: str,
    stage_defaults: dict[str, Any],
    compute_binding: dict[str, Any],
    run_as: str = "",
) -> dict[str, Any]:
    """Build an optional single multi-task job chaining the three stages.

    NOTE: chaining removes the manual ``batch_id`` handoff gate, so it is only
    appropriate for non-gated automation.
    """
    tasks = []
    previous: Optional[str] = None
    for stage in STAGES:
        tasks.append(
            build_task_dict(
                stage,
                runner_notebook_path,
                stage_defaults,
                compute_binding,
                depends_on=[previous] if previous else None,
            )
        )
        previous = stage
    return build_job_settings_dict(
        name=f"{job_name_prefix}-chained",
        tasks=tasks,
        stage_defaults=stage_defaults,
        run_as=run_as,
    )


# ---------------------------------------------------------------------------
# SDK conversion (deferred imports)
# ---------------------------------------------------------------------------

def to_sdk_job_settings(settings_dict: dict[str, Any]) -> Any:
    """Convert a plain job-settings dict into a ``jobs.JobSettings`` SDK object."""
    from databricks.sdk.service import jobs

    def _task(t: dict[str, Any]):
        nb = t["notebook_task"]
        kwargs: dict[str, Any] = {
            "task_key": t["task_key"],
            "notebook_task": jobs.NotebookTask(
                notebook_path=nb["notebook_path"],
                base_parameters=nb.get("base_parameters", {}),
            ),
        }
        if "existing_cluster_id" in t:
            kwargs["existing_cluster_id"] = t["existing_cluster_id"]
        if "new_cluster" in t:
            from databricks.sdk.service import compute

            nc = t["new_cluster"]
            kwargs["new_cluster"] = compute.ClusterSpec(
                spark_version=nc["spark_version"],
                node_type_id=nc["node_type_id"],
                num_workers=nc.get("num_workers", 0),
            )
        if t.get("depends_on"):
            kwargs["depends_on"] = [
                jobs.TaskDependency(task_key=d["task_key"]) for d in t["depends_on"]
            ]
        return jobs.Task(**kwargs)

    run_as = None
    if settings_dict.get("run_as"):
        run_as = jobs.JobRunAs(
            service_principal_name=settings_dict["run_as"].get("service_principal_name")
        )

    return jobs.JobSettings(
        name=settings_dict["name"],
        tasks=[_task(t) for t in settings_dict["tasks"]],
        parameters=[
            jobs.JobParameterDefinition(name=p["name"], default=p["default"])
            for p in settings_dict.get("parameters", [])
        ],
        max_concurrent_runs=settings_dict.get("max_concurrent_runs", 1),
        run_as=run_as,
    )


# ---------------------------------------------------------------------------
# Idempotent create / update
# ---------------------------------------------------------------------------

def create_or_update(client: Any, settings: Any) -> dict[str, Any]:
    """Create ``settings`` as a new job, or reset the existing job of that name.

    Parameters
    ----------
    client:
        A ``WorkspaceClient`` (or a stand-in exposing ``jobs.list``,
        ``jobs.reset`` and ``jobs.create``).
    settings:
        A ``jobs.JobSettings`` object (see :func:`to_sdk_job_settings`).

    Returns
    -------
    dict
        ``{"job_id": <int>, "action": "created"|"updated", "name": <str>}``.
    """
    name = settings.name
    existing = [j for j in client.jobs.list(name=name)]
    if existing:
        job_id = existing[0].job_id
        client.jobs.reset(job_id=job_id, new_settings=settings)
        return {"job_id": job_id, "action": "updated", "name": name}

    create_kwargs = {
        "name": settings.name,
        "tasks": settings.tasks,
        "parameters": settings.parameters,
        "max_concurrent_runs": settings.max_concurrent_runs,
    }
    if getattr(settings, "run_as", None) is not None:
        create_kwargs["run_as"] = settings.run_as
    created = client.jobs.create(**create_kwargs)
    return {"job_id": created.job_id, "action": "created", "name": name}


def provision_jobs(
    client: Any,
    *,
    job_name_prefix: str,
    runner_notebook_path: str,
    stage_defaults: dict[str, Any],
    compute_binding: dict[str, Any],
    run_as: str = "",
    create_chained_job: bool = False,
) -> list[dict[str, Any]]:
    """Provision all three stage jobs (and optionally the chained job)."""
    plain_jobs = build_all_stage_jobs(
        job_name_prefix=job_name_prefix,
        runner_notebook_path=runner_notebook_path,
        stage_defaults=stage_defaults,
        compute_binding=compute_binding,
        run_as=run_as,
    )
    results: list[dict[str, Any]] = []
    for stage in STAGES:
        results.append(create_or_update(client, to_sdk_job_settings(plain_jobs[stage])))

    if create_chained_job:
        chained = build_chained_job(
            job_name_prefix=job_name_prefix,
            runner_notebook_path=runner_notebook_path,
            stage_defaults=stage_defaults,
            compute_binding=compute_binding,
            run_as=run_as,
        )
        results.append(create_or_update(client, to_sdk_job_settings(chained)))
    return results
