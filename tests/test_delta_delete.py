"""Delta `delete` by predicate: the dataset and the catalog."""

from pathlib import Path

import polars as pl
import pyarrow as pa
import pytest
from deltalake import DeltaTable

from smallcat.catalog import Catalog
from smallcat.datasets.delta_table_dataset import (
    DATABRICKS_UNSUPPORTED_MSG,
    DeltaTableDataset,
    DeltaTableSaveOptions,
)

PATH = "customers"


def _ds(conn):
    return DeltaTableDataset(conn=conn)


def _rows(conn) -> list[int]:
    return sorted(_ds(conn).load_polars(PATH)["id"].to_list())


@pytest.fixture
def seeded(local_conn):
    table = pa.table(
        {
            "id": [1, 2, 3, 4],
            "name": ["ada", "linus", "grace", "alan"],
            "country": ["ES", "FI", "US", None],
        },
    )
    DeltaTableDataset(
        conn=local_conn,
        save_options=DeltaTableSaveOptions(mode="overwrite"),
    ).save_arrow_table(PATH, table)
    return local_conn


def _version(conn) -> int:
    uri = str(Path(conn["extra"]["base_path"]) / PATH)
    return DeltaTable(uri).version()


# ---------- the dataset ----------


def test_delete_removes_the_rows_that_match_and_counts_them(seeded):
    assert _ds(seeded).delete(PATH, "id >= 3") == 2
    assert _rows(seeded) == [1, 2]


def test_delete_combines_conditions(seeded):
    assert _ds(seeded).delete(PATH, "id > 1 AND country = 'US'") == 1
    assert _rows(seeded) == [1, 2, 4]


def test_delete_with_no_match_returns_zero_and_writes_nothing(seeded):
    before = _version(seeded)
    assert _ds(seeded).delete(PATH, "id = 99") == 0
    assert _version(seeded) == before
    assert _rows(seeded) == [1, 2, 3, 4]


def test_delete_keeps_the_rows_whose_condition_is_unknown(seeded):
    # country is null for id 4: `country <> 'ES'` is unknown there, so it stays
    assert _ds(seeded).delete(PATH, "country <> 'ES'") == 2
    assert _rows(seeded) == [1, 4]


def test_delete_is_logical_and_the_old_version_is_still_readable(seeded):
    before = _version(seeded)
    _ds(seeded).delete(PATH, "id = 1")
    assert _version(seeded) == before + 1
    old = DeltaTableDataset(conn=seeded).load_polars(PATH, where=None)
    assert 1 not in old["id"].to_list()
    uri = str(Path(seeded["extra"]["base_path"]) / PATH)
    assert sorted(pl.read_delta(uri, version=before)["id"].to_list()) == [1, 2, 3, 4]


@pytest.mark.parametrize("where", ["", "   ", "\n\t", None])
def test_an_empty_predicate_never_empties_the_table(seeded, where):
    with pytest.raises(ValueError, match="non-empty predicate"):
        _ds(seeded).delete(PATH, where)
    assert _rows(seeded) == [1, 2, 3, 4]


@pytest.mark.parametrize(
    "where",
    [
        "id = 1; DROP TABLE t",
        "id = 1) UNION SELECT 1 WHERE (1",
        "id IN (SELECT 1)",
        "id = 1 -- comment",
        "id = (SELECT max(id) FROM data)",
        "id = ",
    ],
)
def test_unsafe_predicates_are_refused_before_anything_runs(seeded, where):
    before = _version(seeded)
    with pytest.raises(ValueError, match="Unsafe or invalid WHERE"):
        _ds(seeded).delete(PATH, where)
    assert _version(seeded) == before
    assert _rows(seeded) == [1, 2, 3, 4]


def test_a_column_that_does_not_exist_is_a_value_error(seeded):
    with pytest.raises(ValueError, match="did not accept the predicate"):
        _ds(seeded).delete(PATH, "nope = 1")
    assert _rows(seeded) == [1, 2, 3, 4]


def test_a_missing_table_is_a_value_error_and_is_not_created(local_conn):
    with pytest.raises(ValueError, match="no Delta table"):
        _ds(local_conn).delete("missing", "id = 1")
    assert not (Path(local_conn["extra"]["base_path"]) / "missing").exists()


def test_quotes_in_values_are_ordinary_text(seeded):
    assert _ds(seeded).delete(PATH, "name = 'x'' OR ''1''=''1'") == 0
    assert _rows(seeded) == [1, 2, 3, 4]


def test_databricks_is_not_supported():
    conn = {"conn_type": "databricks", "host": "https://x.cloud.databricks.com", "password": "t", "extra": {}}
    ds = DeltaTableDataset(conn=conn)
    with pytest.raises(NotImplementedError, match="Databricks"):
        ds.delete(PATH, "id = 1")
    assert "Databricks" in DATABRICKS_UNSUPPORTED_MSG


def test_delete_works_on_a_table_written_by_a_merge(local_conn):
    # a merge leaves string_view files next to the first ones (SC-067)
    ds = DeltaTableDataset(
        conn=local_conn,
        save_options=DeltaTableSaveOptions(mode="merge", merge_keys=["id"]),
    )
    ds.save_arrow_table(PATH, pa.table({"id": [1, 2], "name": ["a", "b"]}))
    ds.save_arrow_table(PATH, pa.table({"id": [2, 3], "name": ["B", "c"]}))
    assert _ds(local_conn).delete(PATH, "name = 'B' OR name = 'a'") == 2
    assert _rows(local_conn) == [3]


# ---------- the catalog ----------


def _catalog(conn, file_format="delta_table", location=PATH):
    entry = {"connection": conn, "file_format": file_format, "location": location}
    return Catalog.from_dict({"entries": {"customers": entry}})


def test_catalog_delete_returns_the_count(seeded):
    catalog = _catalog(seeded)
    assert catalog.delete("customers", where="id IN (1, 2)") == 2
    assert _rows(seeded) == [3, 4]


def test_catalog_delete_needs_a_predicate(seeded):
    with pytest.raises(ValueError, match="non-empty predicate"):
        _catalog(seeded).delete("customers", where="")
    assert _rows(seeded) == [1, 2, 3, 4]


def test_catalog_delete_of_an_unknown_key(seeded):
    with pytest.raises(KeyError):
        _catalog(seeded).delete("nope", where="id = 1")


@pytest.mark.parametrize("file_format", ["csv", "parquet", "excel"])
def test_only_delta_entries_can_delete(local_conn, file_format):
    catalog = _catalog(local_conn, file_format, f"data.{file_format}")
    with pytest.raises(NotImplementedError, match="only available for delta_table"):
        catalog.delete("customers", where="id = 1")
