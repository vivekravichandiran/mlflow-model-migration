"""Unit tests for config_loader (secret resolution, mappings parsing, selectors)."""

from __future__ import annotations

import pytest

from workspace_registry_migrator import config_loader as cl


# ---------------------------------------------------------------------------
# resolve_credentials
# ---------------------------------------------------------------------------

def _secret_store(values):
    def getter(scope, key):
        return values[(scope, key)]
    return getter


def test_resolve_pat_credentials():
    widgets = {
        "auth_mode": "pat",
        "source_host": "https://adb-123.1.azuredatabricks.net/",
        "secret_scope": "mig",
        "token_secret_key": "src_pat",
    }
    getter = _secret_store({("mig", "src_pat"): "dapiXXXX"})
    creds = cl.resolve_credentials(widgets, getter)
    assert creds.auth_mode == "pat"
    assert creds.token == "dapiXXXX"
    assert creds.source_host == "https://adb-123.1.azuredatabricks.net"  # trailing slash stripped
    assert creds.auth_type() == "pat"


def test_resolve_service_principal_credentials():
    widgets = {
        "auth_mode": "service_principal",
        "source_host": "https://host",
        "secret_scope": "mig",
        "client_id_secret_key": "cid",
        "client_secret_secret_key": "csec",
    }
    getter = _secret_store({("mig", "cid"): "id-1", ("mig", "csec"): "secret-1"})
    creds = cl.resolve_credentials(widgets, getter)
    assert creds.client_id == "id-1"
    assert creds.client_secret == "secret-1"
    assert creds.token is None
    assert creds.auth_type() == "oauth-m2m"


def test_resolve_credentials_redacted_never_leaks_values():
    widgets = {
        "auth_mode": "pat",
        "source_host": "https://host",
        "secret_scope": "mig",
        "token_secret_key": "k",
    }
    creds = cl.resolve_credentials(widgets, _secret_store({("mig", "k"): "TOPSECRET"}))
    redacted = creds.redacted()
    assert "TOPSECRET" not in str(redacted)
    assert redacted["token"] == "***"


def test_resolve_credentials_unknown_mode_fails_fast():
    with pytest.raises(ValueError, match="auth_mode"):
        cl.resolve_credentials(
            {"auth_mode": "basic", "source_host": "h", "secret_scope": "s"},
            _secret_store({}),
        )


def test_resolve_credentials_missing_scope_fails_fast():
    with pytest.raises(ValueError, match="secret_scope"):
        cl.resolve_credentials(
            {"auth_mode": "pat", "source_host": "h", "token_secret_key": "k"},
            _secret_store({}),
        )


def test_resolve_credentials_unresolvable_secret_fails_fast():
    def boom(scope, key):
        raise RuntimeError("no such secret")

    with pytest.raises(ValueError, match="Could not resolve secret"):
        cl.resolve_credentials(
            {
                "auth_mode": "pat",
                "source_host": "h",
                "secret_scope": "s",
                "token_secret_key": "k",
            },
            boom,
        )


def test_resolve_credentials_empty_secret_value_fails_fast():
    with pytest.raises(ValueError, match="empty value"):
        cl.resolve_credentials(
            {
                "auth_mode": "pat",
                "source_host": "h",
                "secret_scope": "s",
                "token_secret_key": "k",
            },
            _secret_store({("s", "k"): ""}),
        )


# ---------------------------------------------------------------------------
# parse_selector
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "raw,kind,catalog,schema,model",
    [
        ("ALL", cl.SELECTOR_ALL, None, None, None),
        ("", cl.SELECTOR_ALL, None, None, None),
        ("CATALOG:ml_prod", cl.SELECTOR_CATALOG, "ml_prod", None, None),
        ("SCHEMA:ml_prod.models", cl.SELECTOR_SCHEMA, "ml_prod", "models", None),
        ("MODEL:ml_prod.fraud.detector", cl.SELECTOR_MODEL, None, None, "ml_prod.fraud.detector"),
    ],
)
def test_parse_selector_valid(raw, kind, catalog, schema, model):
    sel = cl.parse_selector(raw)
    assert sel.kind == kind
    assert sel.catalog == catalog
    assert sel.schema == schema
    assert sel.model == model


@pytest.mark.parametrize("raw", ["FOO:bar", "SCHEMA:onlycatalog", "CATALOG:", "nope"])
def test_parse_selector_invalid(raw):
    with pytest.raises(ValueError):
        cl.parse_selector(raw)


# ---------------------------------------------------------------------------
# parse_mappings_text
# ---------------------------------------------------------------------------

def test_parse_mappings_valid(sample_mappings_csv):
    rows = cl.parse_mappings_text(sample_mappings_csv)
    assert [r.mapping_id for r in rows] == ["m1", "m2", "m3"]
    assert cl.enabled_mappings(rows) == rows[:2]  # m3 disabled
    assert rows[0].exclude_schemas == ["ml_prod.sandbox"]
    assert rows[0].selector.kind == cl.SELECTOR_CATALOG


def test_mapping_to_options_catalog_selector(sample_mappings_csv):
    rows = cl.parse_mappings_text(sample_mappings_csv)
    opts = rows[0].to_options()
    assert "ml_prod" in opts["include_catalogs"]
    assert opts["target_registry"] == "uc"
    assert opts["uc_target_catalog"] == "ml_prod_new"
    assert opts["include_uc_models"] is True


def test_mapping_to_options_model_selector(sample_mappings_csv):
    rows = cl.parse_mappings_text(sample_mappings_csv)
    opts = rows[2].to_options()  # MODEL selector
    assert opts["extra_model_names"] == ["ml_prod.fraud.detector"]


def test_parse_mappings_missing_column():
    bad = "mapping_id,source_registry\nm1,uc\n"
    with pytest.raises(ValueError, match="missing required column"):
        cl.parse_mappings_text(bad)


def test_parse_mappings_mapping_id_column_optional():
    # mapping_id column omitted entirely -> ids auto-generated as row_<line_no>
    csv_text = (
        "source_registry,source_selector,include_catalogs,exclude_catalogs,"
        "exclude_schemas,target_registry,uc_target_catalog,uc_target_schema,"
        "model_name_prefix,enabled\n"
        "uc,CATALOG:ml_prod,,,,uc,ml_prod_new,ml,,true\n"
        "uc,SCHEMA:ml_stage.models,,,,uc,ml_stage_new,models,,true\n"
    )
    rows = cl.parse_mappings_text(csv_text)
    assert [r.mapping_id for r in rows] == ["row_2", "row_3"]
    assert rows[0].selector.kind == cl.SELECTOR_CATALOG


def test_parse_mappings_mapping_id_blank_autogenerated():
    # mapping_id column present but cells blank -> auto-generated
    csv_text = (
        "mapping_id,source_registry,source_selector,include_catalogs,exclude_catalogs,"
        "exclude_schemas,target_registry,uc_target_catalog,uc_target_schema,"
        "model_name_prefix,enabled\n"
        ",uc,CATALOG:ml_prod,,,,uc,ml_prod_new,ml,,true\n"
    )
    rows = cl.parse_mappings_text(csv_text)
    assert [r.mapping_id for r in rows] == ["row_2"]


def test_parse_mappings_include_catalogs_column_optional():
    # include_catalogs column omitted entirely -> parsing works, and the CATALOG
    # selector still seeds the catalog whitelist via to_options().
    csv_text = (
        "source_registry,source_selector,exclude_catalogs,exclude_schemas,"
        "target_registry,uc_target_catalog,uc_target_schema,model_name_prefix,enabled\n"
        "uc,CATALOG:ml_prod,,ml_prod.sandbox,uc,ml_prod_new,ml,,true\n"
    )
    rows = cl.parse_mappings_text(csv_text)
    assert len(rows) == 1
    assert rows[0].include_catalogs == []  # no column -> empty base
    opts = rows[0].to_options()
    assert "ml_prod" in opts["include_catalogs"]  # selector still scopes it
    assert rows[0].exclude_schemas == ["ml_prod.sandbox"]


def test_parse_mappings_mixed_explicit_and_blank_ids():
    # explicit ids honoured; blank rows get auto ids; no collisions
    csv_text = (
        "mapping_id,source_registry,source_selector,include_catalogs,exclude_catalogs,"
        "exclude_schemas,target_registry,uc_target_catalog,uc_target_schema,"
        "model_name_prefix,enabled\n"
        "custom,uc,CATALOG:ml_prod,,,,uc,ml_prod_new,ml,,true\n"
        ",uc,SCHEMA:ml_stage.models,,,,uc,ml_stage_new,models,,true\n"
    )
    rows = cl.parse_mappings_text(csv_text)
    assert [r.mapping_id for r in rows] == ["custom", "row_3"]


def test_parse_mappings_bad_registry(sample_mappings_csv):
    bad = sample_mappings_csv.replace("m1,uc,", "m1,oracle,")
    with pytest.raises(ValueError, match="source_registry"):
        cl.parse_mappings_text(bad)


def test_parse_mappings_duplicate_id(sample_mappings_csv):
    dup = sample_mappings_csv + "m1,uc,ALL,,,,uc,c,s,,true\n"
    with pytest.raises(ValueError, match="duplicate mapping_id"):
        cl.parse_mappings_text(dup)


def test_parse_mappings_uc_target_optional_blank_values():
    # Blank uc_target_catalog/schema is now allowed (optional). UC->UC mirrors the
    # source catalog.schema in the engine; config parsing must not fail.
    header = (
        "mapping_id,source_registry,source_selector,include_catalogs,exclude_catalogs,"
        "exclude_schemas,target_registry,uc_target_catalog,uc_target_schema,"
        "model_name_prefix,enabled\n"
    )
    row = "m1,uc,SCHEMA:ml_prod.models,,,,uc,,,,true\n"
    rows = cl.parse_mappings_text(header + row)
    assert rows[0].uc_target_catalog == ""
    assert rows[0].uc_target_schema == ""
    opts = rows[0].to_options()
    assert opts["uc_target_catalog"] == ""  # engine mirrors source at runtime
    assert opts["uc_target_schema"] == ""


def test_parse_mappings_enabled_defaults_on_when_column_absent():
    # enabled column omitted entirely -> every row is active by default.
    csv_text = (
        "source_registry,source_selector,exclude_catalogs,exclude_schemas,"
        "target_registry,uc_target_catalog,uc_target_schema,model_name_prefix\n"
        "uc,CATALOG:ml_prod,,,uc,ml_prod_new,ml,\n"
        "uc,SCHEMA:ml_stage.models,,,uc,ml_stage_new,models,\n"
    )
    rows = cl.parse_mappings_text(csv_text)
    assert all(r.enabled for r in rows)
    assert cl.enabled_mappings(rows) == rows


def test_parse_mappings_enabled_blank_defaults_on():
    # enabled column present but blank -> defaults to on.
    csv_text = (
        "source_registry,source_selector,exclude_catalogs,exclude_schemas,"
        "target_registry,uc_target_catalog,uc_target_schema,model_name_prefix,enabled\n"
        "uc,CATALOG:ml_prod,,,uc,ml_prod_new,ml,,\n"
    )
    rows = cl.parse_mappings_text(csv_text)
    assert rows[0].enabled is True


def test_parse_mappings_enabled_explicit_false_still_disables():
    # the enable/disable feature is preserved: explicit false disables the row.
    csv_text = (
        "source_registry,source_selector,exclude_catalogs,exclude_schemas,"
        "target_registry,uc_target_catalog,uc_target_schema,model_name_prefix,enabled\n"
        "uc,CATALOG:ml_prod,,,uc,ml_prod_new,ml,,false\n"
    )
    rows = cl.parse_mappings_text(csv_text)
    assert rows[0].enabled is False
    assert cl.enabled_mappings(rows) == []


def test_parse_mappings_uc_target_columns_optional():
    # uc_target_catalog/uc_target_schema columns omitted entirely -> still parses.
    csv_text = (
        "source_registry,source_selector,exclude_catalogs,exclude_schemas,"
        "target_registry,model_name_prefix,enabled\n"
        "uc,SCHEMA:ml_prod.models,,,uc,,true\n"
    )
    rows = cl.parse_mappings_text(csv_text)
    assert rows[0].uc_target_catalog == ""
    assert rows[0].uc_target_schema == ""


def test_parse_mappings_empty_raises():
    with pytest.raises(ValueError):
        cl.parse_mappings_text("")


# ---------------------------------------------------------------------------
# config_hash
# ---------------------------------------------------------------------------

def test_config_hash_stable_and_sensitive():
    h1 = cl.config_hash("a,b\n1,2\n", {"x": 1, "y": 2})
    h2 = cl.config_hash("a,b\n1,2\n", {"y": 2, "x": 1})  # order-independent
    h3 = cl.config_hash("a,b\n1,3\n", {"x": 1, "y": 2})  # different csv
    assert h1 == h2
    assert h1 != h3
    assert len(h1) == 16
