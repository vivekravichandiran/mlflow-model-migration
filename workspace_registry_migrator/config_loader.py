"""Configuration loading for the three-stage migration.

This module is intentionally dependency-free (standard library only) and keeps
all Databricks/Spark imports deferred to call time so it can be imported and
unit-tested anywhere.

Responsibilities
----------------
1. Resolve credentials from *secret references* carried by widgets. Widgets and
   ``mappings.csv`` only ever carry secret *scope + key names*; the actual PAT /
   OAuth values are fetched at runtime via an injected ``secret_getter`` (in a
   notebook this is ``dbutils.secrets.get``). No credential value is ever read
   from a widget, the CSV, logs, or audit tables.
2. Parse and validate ``mappings.csv`` (scope -> target rows, credential-free).
3. Expand the ``source_selector`` grammar into engine options.
4. Compute a ``config_hash`` for lineage.

See ``DESIGN.md`` sections 6 and 7.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
from dataclasses import dataclass, field
from typing import Any, Callable, Optional


# ---------------------------------------------------------------------------
# Secret-referenced credentials
# ---------------------------------------------------------------------------

#: Auth modes accepted by the dispatcher widgets.
AUTH_PAT = "pat"
AUTH_SERVICE_PRINCIPAL = "service_principal"
VALID_AUTH_MODES = (AUTH_PAT, AUTH_SERVICE_PRINCIPAL)

#: Widget keys that are references (safe to log) vs. the resolved secret values
#: (never logged / never persisted).
CREDENTIAL_REFERENCE_WIDGETS = (
    "auth_mode",
    "source_host",
    "secret_scope",
    "token_secret_key",
    "client_id_secret_key",
    "client_secret_secret_key",
)


@dataclass(frozen=True)
class ResolvedCredentials:
    """Credentials resolved from secret references, held in memory only.

    Instances of this class carry *actual* secret values and must never be
    serialized, logged, or written to any table. Use :meth:`redacted` for any
    diagnostic output.
    """

    auth_mode: str
    source_host: str
    token: Optional[str] = None
    client_id: Optional[str] = None
    client_secret: Optional[str] = None

    def auth_type(self) -> str:
        if self.auth_mode == AUTH_PAT:
            return "pat"
        if self.auth_mode == AUTH_SERVICE_PRINCIPAL:
            return "oauth-m2m"
        raise ValueError(f"Unknown auth_mode: {self.auth_mode!r}")

    def redacted(self) -> dict[str, str]:
        """Return a log-safe view with every secret masked."""
        return {
            "auth_mode": self.auth_mode,
            "source_host": self.source_host,
            "token": "***" if self.token else "",
            "client_id": "***" if self.client_id else "",
            "client_secret": "***" if self.client_secret else "",
        }


def _require(value: Optional[str], widget: str) -> str:
    if value is None or str(value).strip() == "":
        raise ValueError(f"Widget {widget!r} is required but was empty")
    return str(value).strip()


def resolve_credentials(
    widgets: dict[str, Any],
    secret_getter: Callable[[str, str], str],
) -> ResolvedCredentials:
    """Resolve source-workspace credentials from secret references.

    Parameters
    ----------
    widgets:
        Widget values. Must include ``auth_mode``, ``source_host``,
        ``secret_scope`` and the relevant secret *key* names. No raw credential
        values are read from ``widgets``.
    secret_getter:
        Callable ``(scope, key) -> value``. In a Databricks notebook pass
        ``dbutils.secrets.get``. The returned values stay in memory only.

    Raises
    ------
    ValueError
        If the auth mode is unknown, a required widget is blank, or a referenced
        secret cannot be resolved (fail-fast — a config error, not an item error).
    """
    auth_mode = _require(widgets.get("auth_mode"), "auth_mode").lower()
    if auth_mode not in VALID_AUTH_MODES:
        raise ValueError(
            f"auth_mode must be one of {VALID_AUTH_MODES}, got {auth_mode!r}"
        )
    source_host = _require(widgets.get("source_host"), "source_host").rstrip("/")
    secret_scope = _require(widgets.get("secret_scope"), "secret_scope")

    def _fetch(key_widget: str) -> str:
        key = _require(widgets.get(key_widget), key_widget)
        try:
            value = secret_getter(secret_scope, key)
        except Exception as exc:  # unresolvable reference => fail fast
            raise ValueError(
                f"Could not resolve secret {secret_scope!r}/{key!r} "
                f"(referenced by widget {key_widget!r}): {exc}"
            ) from exc
        if value is None or str(value) == "":
            raise ValueError(
                f"Secret {secret_scope!r}/{key!r} resolved to an empty value"
            )
        return str(value)

    if auth_mode == AUTH_PAT:
        token = _fetch("token_secret_key")
        return ResolvedCredentials(
            auth_mode=auth_mode, source_host=source_host, token=token
        )

    client_id = _fetch("client_id_secret_key")
    client_secret = _fetch("client_secret_secret_key")
    return ResolvedCredentials(
        auth_mode=auth_mode,
        source_host=source_host,
        client_id=client_id,
        client_secret=client_secret,
    )


# ---------------------------------------------------------------------------
# mappings.csv — scope -> target rows (credential-free)
# ---------------------------------------------------------------------------

SELECTOR_ALL = "ALL"
SELECTOR_CATALOG = "CATALOG"
SELECTOR_SCHEMA = "SCHEMA"
SELECTOR_MODEL = "MODEL"

VALID_REGISTRIES = ("uc", "workspace")

REQUIRED_COLUMNS = (
    "source_registry",
    "source_selector",
    "exclude_catalogs",
    "exclude_schemas",
    "target_registry",
    "model_name_prefix",
)


@dataclass(frozen=True)
class ParsedSelector:
    """A parsed ``source_selector`` cell."""

    kind: str  # one of SELECTOR_ALL / SELECTOR_CATALOG / SELECTOR_SCHEMA / SELECTOR_MODEL
    catalog: Optional[str] = None
    schema: Optional[str] = None
    model: Optional[str] = None
    raw: str = ""


def parse_selector(raw: str) -> ParsedSelector:
    """Parse the ``source_selector`` grammar.

    Grammar: ``ALL | CATALOG:<cat> | SCHEMA:<cat>.<sch> | MODEL:<name>``.
    """
    text = (raw or "").strip()
    if text == "" or text.upper() == SELECTOR_ALL:
        return ParsedSelector(kind=SELECTOR_ALL, raw=text)

    if ":" not in text:
        raise ValueError(
            f"Invalid source_selector {raw!r}: expected "
            f"'ALL', 'CATALOG:<cat>', 'SCHEMA:<cat>.<sch>' or 'MODEL:<name>'"
        )

    prefix, _, remainder = text.partition(":")
    prefix = prefix.strip().upper()
    remainder = remainder.strip()
    if remainder == "":
        raise ValueError(f"Invalid source_selector {raw!r}: missing value after '{prefix}:'")

    if prefix == SELECTOR_CATALOG:
        return ParsedSelector(kind=SELECTOR_CATALOG, catalog=remainder, raw=text)
    if prefix == SELECTOR_SCHEMA:
        parts = remainder.split(".")
        if len(parts) != 2 or not all(parts):
            raise ValueError(
                f"Invalid SCHEMA selector {raw!r}: expected 'SCHEMA:<catalog>.<schema>'"
            )
        return ParsedSelector(
            kind=SELECTOR_SCHEMA, catalog=parts[0], schema=parts[1], raw=text
        )
    if prefix == SELECTOR_MODEL:
        return ParsedSelector(kind=SELECTOR_MODEL, model=remainder, raw=text)

    raise ValueError(
        f"Unknown selector prefix {prefix!r} in {raw!r}: "
        f"expected CATALOG, SCHEMA or MODEL"
    )


def _split_list(value: Optional[str]) -> list[str]:
    """Split a ``;``-separated cell into a clean list."""
    if not value:
        return []
    return [item.strip() for item in str(value).split(";") if item.strip()]


def _parse_bool(value: Optional[str], *, field_name: str, mapping_id: str) -> bool:
    text = (value or "").strip().lower()
    if text in ("true", "1", "yes", "y"):
        return True
    if text in ("false", "0", "no", "n", ""):
        return False
    raise ValueError(
        f"mapping {mapping_id!r}: {field_name} must be true/false, got {value!r}"
    )


def _parse_enabled(value: Optional[str], *, mapping_id: str) -> bool:
    """Parse the optional ``enabled`` column, defaulting to ON.

    The ``enabled`` column is optional: when it is omitted entirely or left blank
    the mapping is active (default on). An explicit false value (``false/0/no/n``)
    still disables the row, so the enable/disable feature is preserved in code.
    """
    if value is None or str(value).strip() == "":
        return True
    return _parse_bool(value, field_name="enabled", mapping_id=mapping_id)


@dataclass(frozen=True)
class MappingRow:
    """A validated row from ``mappings.csv``."""

    mapping_id: str
    source_registry: str
    selector: ParsedSelector
    include_catalogs: list[str]
    exclude_catalogs: list[str]
    exclude_schemas: list[str]
    target_registry: str
    uc_target_catalog: str
    uc_target_schema: str
    model_name_prefix: str
    enabled: bool
    raw: dict[str, str] = field(default_factory=dict)

    def to_options(self) -> dict[str, Any]:
        """Translate this mapping into engine ``MigrationOptions`` overrides.

        The selector refines ``include_catalogs`` (CATALOG) or seeds
        ``extra_model_names`` (MODEL / SCHEMA) so the existing engine scope logic
        can be reused without modification.
        """
        include_catalogs = list(self.include_catalogs)
        exclude_schemas = list(self.exclude_schemas)
        extra_model_names: list[str] = []

        if self.selector.kind == SELECTOR_CATALOG and self.selector.catalog:
            if self.selector.catalog not in include_catalogs:
                include_catalogs.append(self.selector.catalog)
        elif self.selector.kind == SELECTOR_SCHEMA and self.selector.catalog:
            if self.selector.catalog not in include_catalogs:
                include_catalogs.append(self.selector.catalog)
            # keep only the requested schema by excluding nothing here; the
            # schema name is surfaced via selector_schema for stage filtering.
        elif self.selector.kind == SELECTOR_MODEL and self.selector.model:
            extra_model_names.append(self.selector.model)

        return {
            "source_registry": self.source_registry,
            "target_registry": self.target_registry,
            "uc_target_catalog": self.uc_target_catalog,
            "uc_target_schema": self.uc_target_schema,
            "model_name_prefix": self.model_name_prefix,
            "include_catalogs": include_catalogs,
            "exclude_catalogs": list(self.exclude_catalogs),
            "exclude_schemas": exclude_schemas,
            "extra_model_names": extra_model_names,
            "include_uc_models": self.source_registry == "uc",
        }


def parse_mappings_text(text: str) -> list[MappingRow]:
    """Parse ``mappings.csv`` contents into validated :class:`MappingRow` rows."""
    reader = csv.DictReader(io.StringIO(text))
    if reader.fieldnames is None:
        raise ValueError("mappings.csv is empty (no header row)")

    header = [h.strip() for h in reader.fieldnames]
    missing = [c for c in REQUIRED_COLUMNS if c not in header]
    if missing:
        raise ValueError(
            f"mappings.csv missing required column(s): {', '.join(missing)}"
        )

    rows: list[MappingRow] = []
    seen_ids: set[str] = set()
    for line_no, raw_row in enumerate(reader, start=2):
        clean = {k.strip(): (v.strip() if isinstance(v, str) else v) for k, v in raw_row.items()}
        # mapping_id is optional: the column may be omitted entirely or left
        # blank. When absent we auto-generate a stable, unique id from the CSV
        # line number (``row_<N>``) so error messages and audit lineage still
        # have a handle to reference. Explicit ids are honoured and must be
        # unique; auto-generated ids never collide (line numbers are unique),
        # but we guard against an explicit id shadowing a generated one.
        mapping_id = (clean.get("mapping_id") or "").strip()
        if mapping_id == "":
            mapping_id = f"row_{line_no}"
            if mapping_id in seen_ids:
                mapping_id = f"{mapping_id}_auto"
        elif mapping_id in seen_ids:
            raise ValueError(f"mappings.csv: duplicate mapping_id {mapping_id!r}")
        seen_ids.add(mapping_id)

        source_registry = clean.get("source_registry", "").strip().lower()
        if source_registry not in VALID_REGISTRIES:
            raise ValueError(
                f"mapping {mapping_id!r}: source_registry must be one of "
                f"{VALID_REGISTRIES}, got {source_registry!r}"
            )
        target_registry = clean.get("target_registry", "").strip().lower()
        if target_registry not in VALID_REGISTRIES:
            raise ValueError(
                f"mapping {mapping_id!r}: target_registry must be one of "
                f"{VALID_REGISTRIES}, got {target_registry!r}"
            )

        selector = parse_selector(clean.get("source_selector", ""))

        # uc_target_catalog / uc_target_schema are optional. When left blank (or
        # the columns are omitted entirely) the engine mirrors the source
        # catalog.schema for each model (UC->UC). They act purely as an optional
        # override to redirect models to a different catalog/schema.
        uc_target_catalog = clean.get("uc_target_catalog", "").strip()
        uc_target_schema = clean.get("uc_target_schema", "").strip()

        rows.append(
            MappingRow(
                mapping_id=mapping_id,
                source_registry=source_registry,
                selector=selector,
                # include_catalogs is an optional, deprecated column. The catalog
                # scope normally comes from the selector (CATALOG:/SCHEMA:), which
                # is merged into the whitelist in to_options(). If the column is
                # absent, clean.get(...) is None -> _split_list -> [] (no-op).
                include_catalogs=_split_list(clean.get("include_catalogs")),
                exclude_catalogs=_split_list(clean.get("exclude_catalogs")),
                exclude_schemas=_split_list(clean.get("exclude_schemas")),
                target_registry=target_registry,
                uc_target_catalog=uc_target_catalog,
                uc_target_schema=uc_target_schema,
                model_name_prefix=clean.get("model_name_prefix", "").strip(),
                # enabled is optional and defaults to ON. When the column is
                # omitted entirely or left blank the row is active; the feature is
                # preserved so an explicit false/0/no/n still disables a row.
                enabled=_parse_enabled(clean.get("enabled"), mapping_id=mapping_id),
                raw=clean,
            )
        )

    if not rows:
        raise ValueError("mappings.csv contains a header but no data rows")
    return rows


def load_mappings(
    csv_path: Optional[str] = None,
    *,
    text: Optional[str] = None,
    reader: Optional[Callable[[str], str]] = None,
) -> list[MappingRow]:
    """Load and validate ``mappings.csv``.

    Parameters
    ----------
    csv_path:
        Path to the CSV. Read via ``reader`` if provided, else ``open()``.
    text:
        Raw CSV contents (takes precedence over ``csv_path``; handy for tests).
    reader:
        Optional ``path -> str`` function. In a notebook you can pass a reader
        backed by the Databricks workspace API or DBFS.
    """
    if text is None:
        if csv_path is None:
            raise ValueError("Provide either csv_path or text")
        if reader is not None:
            text = reader(csv_path)
        else:
            with open(csv_path, "r", encoding="utf-8") as handle:
                text = handle.read()
    return parse_mappings_text(text)


def enabled_mappings(rows: list[MappingRow]) -> list[MappingRow]:
    """Return only the enabled mappings."""
    return [row for row in rows if row.enabled]


# ---------------------------------------------------------------------------
# Lineage
# ---------------------------------------------------------------------------

def config_hash(mappings_text: str, options: dict[str, Any]) -> str:
    """Compute a stable short hash over the config (mappings + option widgets).

    Credential references are *not* part of the options passed here, so the hash
    never depends on secret material.
    """
    normalized_options = json.dumps(options, sort_keys=True, default=str)
    digest = hashlib.sha256()
    digest.update(mappings_text.encode("utf-8"))
    digest.update(b"\x00")
    digest.update(normalized_options.encode("utf-8"))
    return digest.hexdigest()[:16]
