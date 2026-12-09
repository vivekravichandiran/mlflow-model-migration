"""Shared test fixtures and lightweight fakes.

These fakes let us unit-test the Spark/SDK-facing code paths without a live
Databricks runtime. They record calls so tests can assert behaviour.
"""

from __future__ import annotations

from typing import Any

import pytest


# ---------------------------------------------------------------------------
# Fake Spark
# ---------------------------------------------------------------------------

class FakeWriter:
    def __init__(self, df: "FakeDataFrame") -> None:
        self._df = df
        self._format = None
        self._mode = None

    def format(self, fmt: str) -> "FakeWriter":
        self._format = fmt
        return self

    def mode(self, mode: str) -> "FakeWriter":
        self._mode = mode
        return self

    def saveAsTable(self, table: str) -> None:
        self._df.spark.appended.setdefault(table, []).extend(self._df.rows)


class FakeDataFrame:
    def __init__(self, spark: "FakeSpark", rows: list[dict], query: str = "") -> None:
        self.spark = spark
        self.rows = rows
        self.query = query

    def first(self):
        return self.rows[0] if self.rows else None

    def collect(self):
        return list(self.rows)

    def withColumn(self, *_args, **_kwargs) -> "FakeDataFrame":
        return self

    def createOrReplaceTempView(self, _name: str) -> None:
        pass

    @property
    def write(self) -> FakeWriter:
        return FakeWriter(self)


class FakeSpark:
    """Minimal stand-in for a SparkSession.

    * ``sql`` records every statement. For gate ``COUNT(*)`` queries it returns a
      configurable count (default 1 => "stage completed").
    * ``createDataFrame`` wraps rows so ``.write...saveAsTable`` appends to
      ``appended[table]``.
    """

    def __init__(self, gate_count: int = 1) -> None:
        self.sql_calls: list[str] = []
        self.appended: dict[str, list[dict]] = {}
        self.gate_count = gate_count

    def sql(self, query: str) -> FakeDataFrame:
        self.sql_calls.append(query)
        if "COUNT(*)" in query:
            return FakeDataFrame(self, [{"c": self.gate_count}], query)
        if "current_user()" in query:
            return FakeDataFrame(self, [{"u": "tester@example.com"}], query)
        return FakeDataFrame(self, [], query)

    def createDataFrame(self, rows, schema=None) -> FakeDataFrame:
        # Accept list[dict] (audit writers). Pandas DataFrames are not used here.
        return FakeDataFrame(self, list(rows), "")


# ---------------------------------------------------------------------------
# Fake Jobs SDK client
# ---------------------------------------------------------------------------

class _Created:
    def __init__(self, job_id: int) -> None:
        self.job_id = job_id


class _Existing:
    def __init__(self, job_id: int) -> None:
        self.job_id = job_id


class FakeJobsAPI:
    def __init__(self) -> None:
        self.by_name: dict[str, int] = {}
        self.created: list[Any] = []
        self.reset_calls: list[tuple[int, Any]] = []
        self._next_id = 1000

    def list(self, name: str | None = None):
        if name in self.by_name:
            return [_Existing(self.by_name[name])]
        return []

    def create(self, **kwargs):
        name = kwargs["name"]
        job_id = self._next_id
        self._next_id += 1
        self.by_name[name] = job_id
        self.created.append(kwargs)
        return _Created(job_id)

    def reset(self, job_id: int, new_settings: Any):
        self.reset_calls.append((job_id, new_settings))


class FakeWorkspaceClient:
    def __init__(self) -> None:
        self.jobs = FakeJobsAPI()


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture
def fake_spark() -> FakeSpark:
    return FakeSpark()


@pytest.fixture
def fake_client() -> FakeWorkspaceClient:
    return FakeWorkspaceClient()


@pytest.fixture
def sample_mappings_csv() -> str:
    return (
        "mapping_id,source_registry,source_selector,include_catalogs,exclude_catalogs,"
        "exclude_schemas,target_registry,uc_target_catalog,uc_target_schema,"
        "model_name_prefix,enabled\n"
        "m1,uc,CATALOG:ml_prod,,,ml_prod.sandbox,uc,ml_prod_new,ml,,true\n"
        "m2,uc,SCHEMA:ml_stage.models,,,,uc,ml_stage_new,models,,true\n"
        "m3,uc,MODEL:ml_prod.fraud.detector,,,,uc,ml_prod_new,fraud,,false\n"
    )
