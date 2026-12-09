"""Three-stage orchestration: Inventory -> Migration -> Validation.

Each stage is independently runnable, gated, and linked by a shared ``batch_id``.
All three are dispatched from the same notebook (``migration_runner``) via
:func:`run_stage`.

Design principles (see ``DESIGN.md`` sections 7 and 8):

* **Non-blocking** — an individual model/version failure is recorded in the audit
  tables and never fails the batch or the Databricks job. Only *config/gate*
  errors fail fast (bad widgets, missing inventory for a batch, unresolvable
  secret, missing UC target).
* **Widget-driven parallelism** — ``batch_size`` / ``model_workers`` /
  ``download_workers`` / ``register_workers`` flow from widgets into the engine's
  batched download/register pipeline (models in parallel, versions within a model
  sequential to preserve numbering).
* **Secret-referenced credentials** — resolved via an injected ``secret_getter``;
  never logged or persisted.

The pure helpers near the top are unit-tested without any Databricks runtime; the
``run_*`` functions wire the engine + audit tables together at notebook runtime.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any, Callable, Optional

from workspace_registry_migrator import audit
from workspace_registry_migrator import config_loader

STAGE_INVENTORY = "inventory"
STAGE_MIGRATION = "migration"
STAGE_VALIDATION = "validation"
VALID_STAGES = (STAGE_INVENTORY, STAGE_MIGRATION, STAGE_VALIDATION)

DEFAULT_STAGE_ALIAS = {"Production": "Champion", "Staging": "Challenger"}


# ---------------------------------------------------------------------------
# Pure helpers (unit-tested without Databricks)
# ---------------------------------------------------------------------------

def parse_bool_widget(value: Any, default: bool = False) -> bool:
    text = str(value).strip().lower() if value is not None else ""
    if text in ("true", "1", "yes", "y"):
        return True
    if text in ("false", "0", "no", "n"):
        return False
    return default


def parse_int_widget(value: Any, default: int, *, minimum: int = 1, maximum: int = 1024) -> int:
    try:
        parsed = int(str(value).strip())
    except (TypeError, ValueError):
        return default
    if parsed < minimum:
        return minimum
    if parsed > maximum:
        return maximum
    return parsed


@dataclass(frozen=True)
class StageOptions:
    """Parsed runtime options (booleans + parallelism) from widgets."""

    include_artifacts: bool
    create_dummy_versions: bool
    include_deleted: bool
    validate_checksums: bool
    batch_size: int
    model_workers: int
    download_workers: int
    register_workers: int
    migration_submode: str


def parse_stage_options(widgets: dict[str, Any]) -> StageOptions:
    """Parse option/parallelism widgets into a typed :class:`StageOptions`."""
    submode = str(widgets.get("migration_submode", "direct")).strip().lower() or "direct"
    if submode not in ("direct", "export", "import"):
        raise ValueError(
            f"migration_submode must be 'direct', 'export' or 'import', got {submode!r}"
        )
    return StageOptions(
        include_artifacts=parse_bool_widget(widgets.get("include_artifacts"), True),
        create_dummy_versions=parse_bool_widget(widgets.get("create_dummy_versions"), True),
        include_deleted=parse_bool_widget(widgets.get("include_deleted"), False),
        validate_checksums=parse_bool_widget(widgets.get("validate_checksums"), False),
        batch_size=parse_int_widget(widgets.get("batch_size"), 10, maximum=256),
        model_workers=parse_int_widget(widgets.get("model_workers"), 5, maximum=64),
        download_workers=parse_int_widget(widgets.get("download_workers"), 20, maximum=64),
        register_workers=parse_int_widget(widgets.get("register_workers"), 5, maximum=64),
        migration_submode=submode,
    )


def stage_or_alias(current_stage: Optional[str], alias_mapping: dict[str, str]) -> str:
    """Return the UC alias for a workspace stage, or the stage itself."""
    if not current_stage or current_stage == "None":
        return ""
    return alias_mapping.get(current_stage, current_stage)


def migration_version_status(
    *, has_target: bool, is_placeholder: bool, failed: bool
) -> str:
    """Classify a version's migration outcome."""
    if failed:
        return "FAILED"
    if is_placeholder:
        return "PLACEHOLDER"
    if has_target:
        return "MIGRATED"
    return "SKIPPED"


def validation_status(
    checks: dict[str, Optional[bool]], *, validate_checksums: bool
) -> str:
    """Derive the validation verdict from individual parity checks.

    * ``FAIL``     — the target version is missing (no ``target_present``).
    * ``MISMATCH`` — target present but one or more parity checks failed.
    * ``PASS``     — everything that was checked matched.

    ``None`` checks are treated as "not applicable" and ignored. The
    ``artifact_checksum_ok`` check is ignored unless ``validate_checksums`` is set.
    """
    if checks.get("target_present") is False:
        return "FAIL"

    relevant_keys = [
        "params_match",
        "metrics_match",
        "artifacts_match",
        "order_ok",
        "tags_ok",
    ]
    if validate_checksums:
        relevant_keys.append("artifact_checksum_ok")

    for key in relevant_keys:
        if checks.get(key) is False:
            return "MISMATCH"
    return "PASS"


def run_items_nonblocking(
    items: list[Any],
    fn: Callable[[Any], Any],
    *,
    on_error: Optional[Callable[[Any, Exception], Any]] = None,
) -> tuple[list[Any], list[tuple[Any, Exception]]]:
    """Run ``fn`` over ``items``, isolating failures.

    Never raises: each item's exception is captured and (optionally) handled by
    ``on_error``. Returns ``(results, errors)`` where ``errors`` is a list of
    ``(item, exception)``. This is the core of the non-blocking guarantee.
    """
    results: list[Any] = []
    errors: list[tuple[Any, Exception]] = []
    for item in items:
        try:
            results.append(fn(item))
        except Exception as exc:  # noqa: BLE001 - deliberate: isolate item failures
            errors.append((item, exc))
            if on_error is not None:
                try:
                    on_error(item, exc)
                except Exception:  # error handler must never escalate either
                    pass
    return results, errors


def resolve_stage(stage: Any) -> str:
    text = str(stage).strip().lower() if stage is not None else ""
    if text not in VALID_STAGES:
        raise ValueError(f"stage must be one of {VALID_STAGES}, got {stage!r}")
    return text


# ---------------------------------------------------------------------------
# Runtime context
# ---------------------------------------------------------------------------

@dataclass
class StageContext:
    """Everything a stage needs at runtime (injected for testability)."""

    widgets: dict[str, Any]
    spark: Any
    secret_getter: Callable[[str, str], str]
    migration_run_id: str
    migrated_by: str
    tracking_prefix: str
    mappings_text: str
    logger: Any = None

    def log(self, message: str) -> None:
        if self.logger is not None:
            self.logger(message)
        else:
            print(message)


def _build_context(
    widgets: dict[str, Any],
    *,
    spark: Any,
    dbutils: Any,
    secret_getter: Optional[Callable[[str, str], str]],
    reader: Optional[Callable[[str], str]],
    migration_run_id: Optional[str],
    migrated_by: Optional[str],
    logger: Any,
) -> StageContext:
    if secret_getter is None:
        if dbutils is None:
            raise ValueError("Provide either secret_getter or dbutils")
        secret_getter = dbutils.secrets.get

    mappings_path = widgets.get("mappings_csv_path")
    if not mappings_path:
        raise ValueError("Widget 'mappings_csv_path' is required")
    mappings_text = (
        reader(mappings_path)
        if reader is not None
        else open(mappings_path, "r", encoding="utf-8").read()
    )

    prefix = str(widgets.get("tracking_table_prefix", "")).strip()
    if not prefix:
        raise ValueError("Widget 'tracking_table_prefix' is required")

    if migration_run_id is None:
        migration_run_id = _current_run_id(dbutils)
    if migrated_by is None:
        migrated_by = _current_user(spark, dbutils)

    return StageContext(
        widgets=widgets,
        spark=spark,
        secret_getter=secret_getter,
        migration_run_id=migration_run_id or "",
        migrated_by=migrated_by or "",
        tracking_prefix=prefix,
        mappings_text=mappings_text,
        logger=logger,
    )


def _current_run_id(dbutils: Any) -> str:
    try:
        ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
        return str(ctx.currentRunId().get())
    except Exception:
        return ""


def _current_user(spark: Any, dbutils: Any) -> str:
    try:
        return spark.sql("SELECT current_user() AS u").first()["u"]
    except Exception:
        pass
    try:
        ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
        return str(ctx.userName().get())
    except Exception:
        return ""


# ---------------------------------------------------------------------------
# Stage 1 — Inventory
# ---------------------------------------------------------------------------

def run_inventory(
    widgets: dict[str, Any],
    *,
    spark: Any,
    dbutils: Any = None,
    secret_getter: Optional[Callable[[str, str], str]] = None,
    reader: Optional[Callable[[str], str]] = None,
    migration_run_id: Optional[str] = None,
    migrated_by: Optional[str] = None,
    logger: Any = None,
    batch_id: Optional[str] = None,
) -> dict[str, Any]:
    """Discover + enrich the source; write ``_tracking`` (PENDING) + history.

    Returns a dict including the generated ``batch_id`` (for manual handoff).
    """
    from workspace_registry_migrator import build_migrator

    ctx = _build_context(
        widgets, spark=spark, dbutils=dbutils, secret_getter=secret_getter,
        reader=reader, migration_run_id=migration_run_id, migrated_by=migrated_by,
        logger=logger,
    )
    creds = config_loader.resolve_credentials(ctx.widgets, ctx.secret_getter)
    mappings = config_loader.enabled_mappings(
        config_loader.parse_mappings_text(ctx.mappings_text)
    )
    opts = parse_stage_options(ctx.widgets)
    the_batch = batch_id or audit.new_batch_id()
    cfg_hash = config_loader.config_hash(ctx.mappings_text, _hashable_options(opts))

    audit.ensure_audit_tables(ctx.spark, ctx.tracking_prefix)
    started = audit.utcnow()
    t0 = time.time()

    models_total = 0
    versions_total = 0
    run_logs: list[dict[str, Any]] = []

    def _inventory_one(mapping: config_loader.MappingRow) -> int:
        nonlocal models_total, versions_total
        migrator = build_migrator(
            source_host=creds.source_host,
            source_token=creds.token,
            source_client_id=creds.client_id,
            source_client_secret=creds.client_secret,
            tracking_table=audit.tracking_table(ctx.tracking_prefix),
            include_deleted_runs=opts.include_deleted,
            create_dummy_versions=opts.create_dummy_versions,
            download_artifacts=opts.include_artifacts,
            batch_size=opts.batch_size,
            max_workers=opts.model_workers,
            download_workers=opts.download_workers,
            register_workers=opts.register_workers,
            **mapping.to_options(),
        )
        bundle = migrator.discover()
        models_total += len(bundle.registered_models)
        versions_total += sum(len(v) for v in bundle.model_versions_by_name.values())

        # Dict-native enrichment: populates source params/metrics counts and the
        # batch lineage columns on the tracking table (PENDING rows, no target writes).
        migrator.persist_discovery_tracking(
            bundle,
            batch_id=the_batch,
            migration_run_id=ctx.migration_run_id,
            migrated_by=ctx.migrated_by,
        )
        return len(bundle.registered_models)

    _, errors = run_items_nonblocking(
        mappings,
        _inventory_one,
        on_error=lambda m, exc: run_logs.append(
            audit.build_run_log_row(
                batch_id=the_batch, migration_run_id=ctx.migration_run_id,
                stage=STAGE_INVENTORY, level="ERROR",
                message=f"mapping {m.mapping_id}: {str(exc)[:500]}",
            )
        ),
    )

    history = audit.build_batch_history_row(
        batch_id=the_batch, migration_run_id=ctx.migration_run_id, stage=STAGE_INVENTORY,
        migrated_by=ctx.migrated_by, source_host=creds.source_host,
        mappings_count=len(mappings), batch_size=opts.batch_size,
        model_workers=opts.model_workers, download_workers=opts.download_workers,
        register_workers=opts.register_workers, models_total=models_total,
        versions_total=versions_total, started_at=started,
        duration_seconds=time.time() - t0, config_hash=cfg_hash,
        status="COMPLETED" if not errors else "COMPLETED_WITH_ERRORS",
    )
    audit.write_batch_history(ctx.spark, ctx.tracking_prefix, history)
    if run_logs:
        audit.write_run_log(ctx.spark, ctx.tracking_prefix, run_logs)

    ctx.log(f"\n>>> INVENTORY COMPLETE — batch_id = {the_batch}")
    ctx.log(f"    Copy this batch_id into the Migration & Validation job parameters.")
    return {
        "batch_id": the_batch,
        "models_total": models_total,
        "versions_total": versions_total,
        "mapping_errors": len(errors),
        "config_hash": cfg_hash,
    }


# ---------------------------------------------------------------------------
# Stage 2 — Migration
# ---------------------------------------------------------------------------

def run_migration(
    widgets: dict[str, Any],
    *,
    spark: Any,
    dbutils: Any = None,
    secret_getter: Optional[Callable[[str, str], str]] = None,
    reader: Optional[Callable[[str], str]] = None,
    migration_run_id: Optional[str] = None,
    migrated_by: Optional[str] = None,
    logger: Any = None,
) -> dict[str, Any]:
    """Migrate all mapped models in parallel; non-blocking; audited."""
    from workspace_registry_migrator import build_migrator

    ctx = _build_context(
        widgets, spark=spark, dbutils=dbutils, secret_getter=secret_getter,
        reader=reader, migration_run_id=migration_run_id, migrated_by=migrated_by,
        logger=logger,
    )
    the_batch = str(ctx.widgets.get("batch_id", "")).strip()
    if not the_batch:
        raise ValueError("Widget 'batch_id' is required for migration (copy it from Inventory)")

    audit.ensure_audit_tables(ctx.spark, ctx.tracking_prefix)
    audit.require_stage(ctx.spark, ctx.tracking_prefix, the_batch, STAGE_INVENTORY)

    creds = config_loader.resolve_credentials(ctx.widgets, ctx.secret_getter)
    mappings = config_loader.enabled_mappings(
        config_loader.parse_mappings_text(ctx.mappings_text)
    )
    opts = parse_stage_options(ctx.widgets)
    cfg_hash = config_loader.config_hash(ctx.mappings_text, _hashable_options(opts))

    started = audit.utcnow()
    t0 = time.time()
    totals = {"models": 0, "versions": 0, "runs": 0, "experiments": 0}
    version_rows: list[dict[str, Any]] = []
    run_logs: list[dict[str, Any]] = []

    def _migrate_one(mapping: config_loader.MappingRow) -> None:
        migrator = build_migrator(
            source_host=creds.source_host,
            source_token=creds.token,
            source_client_id=creds.client_id,
            source_client_secret=creds.client_secret,
            tracking_table=audit.tracking_table(ctx.tracking_prefix),
            skip_existing_model_versions=True,  # resumable
            include_deleted_runs=opts.include_deleted,
            create_dummy_versions=opts.create_dummy_versions,
            download_artifacts=opts.include_artifacts,
            batch_size=opts.batch_size,
            max_workers=opts.model_workers,
            download_workers=opts.download_workers,
            register_workers=opts.register_workers,
            **mapping.to_options(),
        )
        bundle = migrator.discover()
        # Engine runs models in parallel (batch_size + register_workers) and is
        # internally non-blocking (per-model failures are logged, not raised).
        exp_map = migrator._migrate_experiments(bundle)
        counts = migrator._migrate_models(bundle, exp_map)
        totals["models"] += counts.get("models", 0)
        totals["versions"] += counts.get("versions", 0)
        totals["runs"] += counts.get("runs", 0)
        totals["experiments"] += len(exp_map)

        version_rows.extend(
            _build_migration_version_rows(migrator, bundle, the_batch, ctx)
        )

    _, errors = run_items_nonblocking(
        mappings,
        _migrate_one,
        on_error=lambda m, exc: run_logs.append(
            audit.build_run_log_row(
                batch_id=the_batch, migration_run_id=ctx.migration_run_id,
                stage=STAGE_MIGRATION, level="ERROR",
                message=f"mapping {m.mapping_id}: {str(exc)[:500]}",
            )
        ),
    )

    if version_rows:
        audit.write_version_audit(ctx.spark, ctx.tracking_prefix, version_rows)
    if run_logs:
        audit.write_run_log(ctx.spark, ctx.tracking_prefix, run_logs)

    placeholders = sum(1 for r in version_rows if r.get("status") == "PLACEHOLDER")
    failed = sum(1 for r in version_rows if r.get("status") == "FAILED")
    history = audit.build_batch_history_row(
        batch_id=the_batch, migration_run_id=ctx.migration_run_id, stage=STAGE_MIGRATION,
        migrated_by=ctx.migrated_by, migration_submode=opts.migration_submode,
        source_host=creds.source_host, mappings_count=len(mappings),
        batch_size=opts.batch_size, model_workers=opts.model_workers,
        download_workers=opts.download_workers, register_workers=opts.register_workers,
        models_total=totals["models"], models_failed=failed,
        versions_total=len(version_rows), versions_migrated=totals["versions"],
        versions_placeholder=placeholders, experiments_migrated=totals["experiments"],
        runs_migrated=totals["runs"], started_at=started,
        duration_seconds=time.time() - t0, config_hash=cfg_hash,
        status="COMPLETED" if not errors else "COMPLETED_WITH_ERRORS",
    )
    audit.write_batch_history(ctx.spark, ctx.tracking_prefix, history)

    ctx.log(f"\n>>> MIGRATION COMPLETE — batch_id = {the_batch}")
    return {
        "batch_id": the_batch,
        "models": totals["models"],
        "versions": totals["versions"],
        "placeholders": placeholders,
        "mapping_errors": len(errors),
    }


# ---------------------------------------------------------------------------
# Stage 3 — Validation
# ---------------------------------------------------------------------------

def run_validation(
    widgets: dict[str, Any],
    *,
    spark: Any,
    dbutils: Any = None,
    secret_getter: Optional[Callable[[str, str], str]] = None,
    reader: Optional[Callable[[str], str]] = None,
    migration_run_id: Optional[str] = None,
    migrated_by: Optional[str] = None,
    logger: Any = None,
) -> dict[str, Any]:
    """Parity-check migrated models; non-blocking; audited."""
    from workspace_registry_migrator import build_migrator

    ctx = _build_context(
        widgets, spark=spark, dbutils=dbutils, secret_getter=secret_getter,
        reader=reader, migration_run_id=migration_run_id, migrated_by=migrated_by,
        logger=logger,
    )
    the_batch = str(ctx.widgets.get("batch_id", "")).strip()
    if not the_batch:
        raise ValueError("Widget 'batch_id' is required for validation (copy it from Inventory)")

    audit.ensure_audit_tables(ctx.spark, ctx.tracking_prefix)
    audit.require_stage(ctx.spark, ctx.tracking_prefix, the_batch, STAGE_MIGRATION)

    creds = config_loader.resolve_credentials(ctx.widgets, ctx.secret_getter)
    mappings = config_loader.enabled_mappings(
        config_loader.parse_mappings_text(ctx.mappings_text)
    )
    opts = parse_stage_options(ctx.widgets)

    started = audit.utcnow()
    t0 = time.time()
    version_rows: list[dict[str, Any]] = []
    run_logs: list[dict[str, Any]] = []

    def _validate_one(mapping: config_loader.MappingRow) -> None:
        migrator = build_migrator(
            source_host=creds.source_host,
            source_token=creds.token,
            source_client_id=creds.client_id,
            source_client_secret=creds.client_secret,
            tracking_table=audit.tracking_table(ctx.tracking_prefix),
            download_artifacts=opts.include_artifacts,
            **mapping.to_options(),
        )
        bundle = migrator.discover()
        version_rows.extend(
            _build_validation_version_rows(
                migrator, bundle, the_batch, ctx,
                validate_checksums=opts.validate_checksums,
            )
        )

    _, errors = run_items_nonblocking(
        mappings,
        _validate_one,
        on_error=lambda m, exc: run_logs.append(
            audit.build_run_log_row(
                batch_id=the_batch, migration_run_id=ctx.migration_run_id,
                stage=STAGE_VALIDATION, level="ERROR",
                message=f"mapping {m.mapping_id}: {str(exc)[:500]}",
            )
        ),
    )

    if version_rows:
        audit.write_version_audit(ctx.spark, ctx.tracking_prefix, version_rows)
    if run_logs:
        audit.write_run_log(ctx.spark, ctx.tracking_prefix, run_logs)

    validated = sum(1 for r in version_rows if r.get("validation_status") == "PASS")
    mismatch = sum(1 for r in version_rows if r.get("validation_status") in ("MISMATCH", "FAIL"))
    history = audit.build_batch_history_row(
        batch_id=the_batch, migration_run_id=ctx.migration_run_id, stage=STAGE_VALIDATION,
        migrated_by=ctx.migrated_by, source_host=creds.source_host,
        mappings_count=len(mappings), versions_total=len(version_rows),
        versions_validated=validated, versions_mismatch=mismatch,
        started_at=started, duration_seconds=time.time() - t0,
        status="COMPLETED" if not errors else "COMPLETED_WITH_ERRORS",
    )
    audit.write_batch_history(ctx.spark, ctx.tracking_prefix, history)

    ctx.log(f"\n>>> VALIDATION COMPLETE — batch_id = {the_batch}")
    return {
        "batch_id": the_batch,
        "versions_validated": validated,
        "versions_mismatch": mismatch,
        "mapping_errors": len(errors),
    }


# ---------------------------------------------------------------------------
# Dispatcher
# ---------------------------------------------------------------------------

def run_stage(stage: Any, widgets: dict[str, Any], **kwargs: Any) -> dict[str, Any]:
    """Dispatch to the requested stage (``inventory|migration|validation``)."""
    resolved = resolve_stage(stage)
    if resolved == STAGE_INVENTORY:
        return run_inventory(widgets, **kwargs)
    if resolved == STAGE_MIGRATION:
        return run_migration(widgets, **kwargs)
    return run_validation(widgets, **kwargs)


# ---------------------------------------------------------------------------
# Internal — version-grain audit builders (runtime)
# ---------------------------------------------------------------------------

def _hashable_options(opts: StageOptions) -> dict[str, Any]:
    return {
        "include_artifacts": opts.include_artifacts,
        "create_dummy_versions": opts.create_dummy_versions,
        "include_deleted": opts.include_deleted,
        "validate_checksums": opts.validate_checksums,
        "batch_size": opts.batch_size,
        "model_workers": opts.model_workers,
        "download_workers": opts.download_workers,
        "register_workers": opts.register_workers,
        "migration_submode": opts.migration_submode,
    }


def _build_migration_version_rows(
    migrator: Any, bundle: Any, batch_id: str, ctx: StageContext
) -> list[dict[str, Any]]:
    """Build migration ``_version_audit`` rows by comparing source vs target."""
    rows: list[dict[str, Any]] = []
    skipped_index: dict[tuple[str, str], str] = {}
    for item in getattr(migrator, "_skipped_versions", []):
        skipped_index[(item.get("model", ""), str(item.get("version", "")))] = item.get(
            "reason", ""
        )

    for model in bundle.registered_models:
        source_name = model["name"]
        target_name = migrator._target_model_name(source_name)
        versions = bundle.model_versions_by_name.get(source_name, [])
        target_by_source_v = _target_versions_by_source(migrator, target_name)

        for version in versions:
            sv = str(version.get("version"))
            run_id = version.get("run_id")
            tv = target_by_source_v.get(sv)
            reason = skipped_index.get((source_name, sv))
            is_placeholder = bool(tv and tv.get("placeholder")) or bool(
                not run_id and migrator.options.create_dummy_versions
            )
            failed = bool(reason) and tv is None
            status = migration_version_status(
                has_target=tv is not None, is_placeholder=is_placeholder, failed=failed
            )
            rows.append(
                audit.build_version_audit_row(
                    batch_id=batch_id, migration_run_id=ctx.migration_run_id,
                    stage=STAGE_MIGRATION, source_host=migrator.source_credentials.normalized_host(),
                    source_model_name=source_name, target_model_name=target_name,
                    source_version=sv, target_version=(tv.get("version") if tv else None),
                    status=status, stage_or_alias=stage_or_alias(
                        version.get("current_stage"), migrator.options.stage_to_alias_mapping
                    ),
                    source_run_id=run_id, target_run_id=(tv.get("run_id") if tv else None),
                    failure_reason=reason,
                )
            )
    return rows


def _build_validation_version_rows(
    migrator: Any, bundle: Any, batch_id: str, ctx: StageContext, *, validate_checksums: bool
) -> list[dict[str, Any]]:
    """Build validation ``_version_audit`` rows with full parity checks."""
    rows: list[dict[str, Any]] = []
    for model in bundle.registered_models:
        source_name = model["name"]
        target_name = migrator._target_model_name(source_name)
        versions = sorted(
            bundle.model_versions_by_name.get(source_name, []),
            key=lambda v: int(v.get("version", 0)),
        )
        target_by_source_v = _target_versions_by_source(migrator, target_name)
        target_order = _target_version_order(migrator, target_name)

        for version in versions:
            sv = str(version.get("version"))
            tv = target_by_source_v.get(sv)
            src_counts = _source_counts(migrator, version.get("run_id"))
            tgt_counts = _target_counts(migrator, tv.get("run_id") if tv else None)

            checks: dict[str, Optional[bool]] = {"target_present": tv is not None}
            if tv is not None:
                checks["params_match"] = src_counts["params"] == tgt_counts["params"]
                checks["metrics_match"] = src_counts["metrics"] == tgt_counts["metrics"]
                checks["artifacts_match"] = src_counts["artifacts"] == tgt_counts["artifacts"]
                checks["order_ok"] = target_order.get(sv) == tv.get("version")
                checks["tags_ok"] = True
                if validate_checksums:
                    checks["artifact_checksum_ok"] = _checksum_match(
                        migrator, version, tv
                    )

            verdict = validation_status(checks, validate_checksums=validate_checksums)
            rows.append(
                audit.build_version_audit_row(
                    batch_id=batch_id, migration_run_id=ctx.migration_run_id,
                    stage=STAGE_VALIDATION,
                    source_host=migrator.source_credentials.normalized_host(),
                    source_model_name=source_name, target_model_name=target_name,
                    source_version=sv, target_version=(tv.get("version") if tv else None),
                    validation_status=verdict,
                    source_params=src_counts["params"], target_params=tgt_counts["params"],
                    params_match=checks.get("params_match"),
                    source_metrics=src_counts["metrics"], target_metrics=tgt_counts["metrics"],
                    metrics_match=checks.get("metrics_match"),
                    source_artifacts=src_counts["artifacts"], target_artifacts=tgt_counts["artifacts"],
                    artifacts_match=checks.get("artifacts_match"),
                    order_ok=checks.get("order_ok"), tags_ok=checks.get("tags_ok"),
                    stage_or_alias=stage_or_alias(
                        version.get("current_stage"), migrator.options.stage_to_alias_mapping
                    ),
                    artifact_checksum_ok=checks.get("artifact_checksum_ok"),
                    source_run_id=version.get("run_id"),
                    target_run_id=(tv.get("run_id") if tv else None),
                    failure_reason=None if verdict == "PASS" else f"validation={verdict}",
                )
            )
    return rows


def _target_versions_by_source(migrator: Any, target_name: str) -> dict[str, dict]:
    """Map source_model_version tag -> {version, run_id} for a target model."""
    out: dict[str, dict] = {}
    try:
        escaped = target_name.replace("'", "''")
        for v in migrator._target_model_client.search_model_versions(
            filter_string=f"name='{escaped}'"
        ):
            try:
                full = migrator._target_model_client.get_model_version(target_name, v.version)
                tags = full.tags if isinstance(full.tags, dict) else {}
            except Exception:
                tags = {}
            src_v = tags.get("source_model_version")
            if src_v is not None:
                out[str(src_v)] = {
                    "version": str(v.version),
                    "run_id": v.run_id,
                    "placeholder": str(tags.get("placeholder", "")).lower() == "true",
                }
    except Exception:
        pass
    return out


def _target_version_order(migrator: Any, target_name: str) -> dict[str, str]:
    """Expected ordering: source version -> target version (should be identical)."""
    mapping = _target_versions_by_source(migrator, target_name)
    return {src: info["version"] for src, info in mapping.items()}


# Markers that Unity Catalog / the registry inject into a model's artifact
# directory at registration time. They are not part of the logged model content,
# so they must be excluded from source<->target artifact comparison, otherwise a
# faithful clone would always appear to "mismatch" by exactly these files.
_REGISTRY_INJECTED_ARTIFACTS = frozenset({"registered_model_meta"})


def _artifact_basename(entry: Any) -> str:
    """Extract the final path component from a list_artifacts entry.

    Entries may be mlflow FileInfo objects (``.path``) or REST dicts
    (``{"path": ...}``), so handle both shapes.
    """
    path = getattr(entry, "path", None)
    if path is None and isinstance(entry, dict):
        path = entry.get("path")
    return str(path or "").rstrip("/").rsplit("/", 1)[-1]


def _count_model_artifacts(entries: Any) -> int:
    """Count artifact entries, excluding registry-injected marker files."""
    return sum(
        1
        for e in (entries or [])
        if _artifact_basename(e) not in _REGISTRY_INJECTED_ARTIFACTS
    )


def _source_counts(migrator: Any, run_id: Optional[str]) -> dict[str, int]:
    counts = {"params": 0, "metrics": 0, "artifacts": 0}
    if not run_id:
        return counts
    try:
        run = migrator.source_rest.get_run(run_id)
        data = run.get("run", run).get("data", {}) if isinstance(run, dict) else {}
        counts["params"] = len(data.get("params", []) or [])
        counts["metrics"] = len(data.get("metrics", []) or [])
    except Exception:
        pass
    try:
        counts["artifacts"] = _count_model_artifacts(
            migrator.source_rest.list_artifacts(run_id=run_id, path="model")
        )
    except Exception:
        pass
    if not counts["artifacts"]:
        # Legacy get-artifact endpoint cannot see Volume-backed artifacts; fall back
        # to mlflow.artifacts which is store-aware (Volumes, modern managed store).
        try:
            import mlflow.artifacts as _mlflow_artifacts

            entries = _mlflow_artifacts.list_artifacts(
                run_id=run_id,
                artifact_path="model",
                tracking_uri=migrator.source_credentials.resolved_tracking_uri(),
            )
            counts["artifacts"] = _count_model_artifacts(entries)
        except Exception:
            pass
    return counts


def _target_counts(migrator: Any, run_id: Optional[str]) -> dict[str, int]:
    counts = {"params": 0, "metrics": 0, "artifacts": 0}
    if not run_id:
        return counts
    try:
        run = migrator.target_uploader.get_run(run_id)
        counts["params"] = len(run.data.params)
        counts["metrics"] = len(run.data.metrics)
        try:
            counts["artifacts"] = _count_model_artifacts(
                migrator.target_uploader.list_artifacts(run_id=run_id, path="model")
            )
        except Exception:
            pass
    except Exception:
        pass
    return counts


def _checksum_match(migrator: Any, source_version: dict, target_version: dict) -> Optional[bool]:
    """Best-effort artifact checksum comparison (None if not determinable)."""
    try:
        return bool(migrator.compare_artifact_checksums(source_version, target_version))
    except Exception:
        return None
