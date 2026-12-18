# ruff: noqa: D103, INP001, T201
"""Writing data with a catalog, from the connection to every write mode.

Run it with ``python docs/examples/writing_catalog.py``. It writes its connections
file, its catalog and its data under a temporary directory.
"""

import tempfile
from pathlib import Path

import polars as pl

from smallcat import Connections
from smallcat.catalog import Catalog

workdir = Path(tempfile.mkdtemp(prefix="smallcat-writing-"))


def title(text: str) -> None:
    print(f"\n=== {text}")


def rows(df: pl.DataFrame) -> list[tuple]:
    """The rows sorted by id, to keep the output short."""
    return df.sort("id").rows()


def people(*items: tuple[int, str, str]) -> pl.DataFrame:
    return pl.DataFrame(items, schema=["id", "name", "city"], orient="row")


# 1. Load the connection -------------------------------------------------------
(workdir / "connections.yaml").write_text(
    f"""
connections:
  lake:
    conn_type: fs
    extra:
      base_path: {(workdir / "lake").as_posix()}
""",
)
connections = Connections.from_yaml(workdir / "connections.yaml")

# 2. The catalog ---------------------------------------------------------------
# In a catalog the write mode is part of the entry: one entry, one way of
# writing. Several entries can point at the same location with different modes.
(workdir / "catalog.yaml").write_text(
    """
entries:
  people_csv:
    file_format: csv
    connection: lake
    location: people.csv
    load_options: {header: true}
    save_options: {header: true}
  people_replace:
    file_format: delta_table
    connection: lake
    location: people
    save_options: {mode: overwrite}
  people_append:
    file_format: delta_table
    connection: lake
    location: people
    save_options: {mode: append}
  people_once:
    file_format: delta_table
    connection: lake
    location: people
    save_options: {mode: ignore}
  countries_seed:
    file_format: delta_table
    connection: lake
    location: countries
    save_options: {mode: ignore}
  people_upsert:
    file_format: delta_table
    connection: lake
    location: people
    save_options: {mode: merge, merge_keys: [id]}
  people_upsert_city:
    file_format: delta_table
    connection: lake
    location: people
    save_options:
      mode: merge
      merge_keys: [id]
      update_columns: [city]
""",
)
catalog = Catalog.from_yaml(workdir / "catalog.yaml", connections=connections)

title("catalog: a file is always replaced")
catalog.save_polars("people_csv", people((1, "ada", "Madrid")))
catalog.save_polars("people_csv", people((2, "linus", "Helsinki")))
print("people_csv     ", rows(catalog.load_polars("people_csv")))

title("catalog: Delta modes, one after the other")
catalog.save_polars(
    "people_replace",
    people((1, "ada", "Madrid"), (2, "linus", "Oslo")),
)
print("overwrite      ", rows(catalog.load_polars("people_replace")))
catalog.save_polars("people_append", people((3, "grace", "Boston")))
print("append         ", rows(catalog.load_polars("people_append")))
catalog.save_polars("people_once", people((9, "nobody", "Nowhere")))
print("ignore         ", rows(catalog.load_polars("people_once")))
catalog.save_polars(
    "people_upsert",
    people((2, "linus", "Helsinki"), (4, "alan", "London")),
)
print("merge          ", rows(catalog.load_polars("people_upsert")))
catalog.save_polars("people_upsert_city", people((1, "IGNORED", "Seville")))
print("merge (city)   ", rows(catalog.load_polars("people_upsert_city")))

title("catalog: ignore, a load that is safe to run twice")
seed = pl.DataFrame({"code": ["ES", "FI"], "name": ["Spain", "Finland"]})
catalog.save_polars("countries_seed", seed)  # the table does not exist: created
print("first run      ", catalog.load_polars("countries_seed").height, "rows")
catalog.save_polars("countries_seed", seed.head(1))  # it exists: nothing happens
print("second run     ", catalog.load_polars("countries_seed").height, "rows")

title("catalog: update rows by a predicate")
people_table = catalog.get_dataset("people_replace")
metrics = people_table.update("people", "city = 'London'", {"city": "Bristol"})  # type: ignore[attr-defined]
print("rows updated   ", metrics["num_updated_rows"])
print("after update   ", rows(catalog.load_polars("people_replace")))

title("catalog: delete rows by a predicate")
print("rows deleted   ", catalog.delete("people_replace", where="city = 'Bristol'"))
print("after delete   ", rows(catalog.load_polars("people_replace")))
print("no match       ", catalog.delete("people_replace", where="id = 99"), "rows")
try:  # a delete never empties the table by leaving the condition out
    catalog.delete("people_replace", where="")
except ValueError as e:
    print("no condition   ", type(e).__name__, "-", e)

title("catalog: what is refused")
try:  # duplicated keys in the data: it would be ambiguous which row wins
    catalog.save_polars("people_upsert", people((7, "a", "x"), (7, "b", "y")))
except ValueError as e:
    print("duplicate keys ", type(e).__name__, "-", str(e).splitlines()[0][:60])
try:  # a merge entry without keys is refused when the catalog is loaded
    Catalog.from_dict(
        {
            "entries": {
                "bad": {
                    "file_format": "delta_table",
                    "connection": "lake",
                    "location": "people",
                    "save_options": {"mode": "merge"},
                },
            },
        },
        connections=connections,
    )
except ValueError as e:
    print("merge, no keys ", type(e).__name__)
