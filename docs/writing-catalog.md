# Writing with a catalog

Save a DataFrame through a catalog entry. The mode lives in the entry
(`save_options.mode`), so one entry means one way of writing, and the data is
**not** validated against a model. It is the counterpart of
[Querying a catalog](querying-catalog.md). To write through a model instead, see
[Writing with a model](writing-models.md).

## The modes

| Mode | Effect on existing data | Formats |
|------|-------------------------|---------|
| `overwrite` | Replaces the whole dataset with what you write. | every format |
| `append` | Adds the rows. | `delta_table` |
| `ignore` | Writes only if the table does not exist; otherwise does nothing (see [`ignore`](#ignore-a-load-that-is-safe-to-run-twice)). | `delta_table` |
| `merge` | Inserts the rows whose key is new and updates the ones whose key exists. Never deletes. | `delta_table` |
| *update* | Sets columns on the rows a predicate selects. Not a save mode: a separate method on the dataset. | `delta_table` |
| *delete* | Removes the rows a predicate selects. Not a save mode: [`Catalog.delete`](#deleting-rows-by-a-predicate). | `delta_table` |

CSV, Excel and single-file Parquet can only be **replaced**. To add or merge
rows, use a Delta table.

## One entry per way of writing

Several entries may point at the same location with different modes:

```yaml
entries:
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
      update_columns: [city]     # on a match, only the city changes
```

```python
catalog = Catalog.from_yaml("catalog.yaml", connections=connections)
catalog.save_polars("people_append", df)
```

## What each mode does

A file is always replaced; the second write leaves one row:

```text
people_csv      [(2, 'linus', 'Helsinki')]
```

On a Delta table, starting from nothing and applying the modes in turn:

```text
overwrite       [(1, 'ada', 'Madrid'), (2, 'linus', 'Oslo')]
append          [(1, 'ada', 'Madrid'), (2, 'linus', 'Oslo'), (3, 'grace', 'Boston')]
ignore          [(1, 'ada', 'Madrid'), (2, 'linus', 'Oslo'), (3, 'grace', 'Boston')]
merge           [(1, 'ada', 'Madrid'), (2, 'linus', 'Helsinki'), (3, 'grace', 'Boston'), (4, 'alan', 'London')]
merge (city)    [(1, 'ada', 'Seville'), (2, 'linus', 'Helsinki'), (3, 'grace', 'Boston'), (4, 'alan', 'London')]
```

* `append` added 3. `ignore` found the table and **did nothing**.
* `merge` updated id 2 (Oslo to Helsinki) and inserted id 4.
* `merge (city)` matched id 1 and changed only the city: the name sent
  (`IGNORED`) was left out because of `update_columns`.

## `ignore`: a load that is safe to run twice

`ignore` writes only if the table **does not exist**. If it does, the save does
nothing, and it does not fail. It is for data that must be loaded once and never
overwritten: seed data, reference tables, the first load of a table that a
`merge` keeps up to date afterwards.

```yaml
entries:
  countries_seed:
    file_format: delta_table
    connection: lake
    location: countries
    save_options: {mode: ignore}
```

```python
catalog.save_polars("countries_seed", seed)           # no table yet: created
catalog.save_polars("countries_seed", seed.head(1))   # it exists: nothing happens
```

```text
first run       2 rows
second run      2 rows
```

The second call carried different data and it was **dropped silently**. That is
the point, and the risk: `ignore` never tells you it skipped the write, and it
does not compare the data, so a changed source is not picked up. To refresh the
rows, use `merge`; to replace them, `overwrite`.

| If the table... | `overwrite` | `append` | `ignore` | `merge` |
|-----------------|-------------|----------|----------|---------|
| does not exist | creates it | creates it | creates it | creates it |
| exists | replaces it | adds rows | **does nothing** | updates and inserts by key |

`ignore` is a catalog mode only: a model has no `ignore`, and `merge` already
gives a load that can be repeated without duplicates.

## Updating rows by a predicate

`update` sets columns to constant values on the rows a predicate selects. It lives
on the Delta dataset, which the catalog gives you with `get_dataset`:

```python
table = catalog.get_dataset("people_replace")
metrics = table.update("people", "city = 'London'", {"city": "Bristol"})
metrics["num_updated_rows"]    # 1
```

```text
rows updated    1
after update    [(1, 'ada', 'Seville'), (2, 'linus', 'Helsinki'), (3, 'grace', 'Boston'), (4, 'alan', 'Bristol')]
```

The predicate is SQL, checked like a `where` (no subqueries) and **required**:
there is no way to update every row by leaving it out. Values are Python values
(`str`, `bool`, `int`, `float`, `date`, `datetime` or `None`), written as escaped
literals, never pasted into the SQL. Naming a column the table does not have is an
error.

## Deleting rows by a predicate

`Catalog.delete(key, where=...)` removes the rows a predicate selects from a Delta
table and returns how many it removed:

```python
catalog.delete("people_replace", where="city = 'Bristol'")    # 1
catalog.delete("people_replace", where="id = 99")             # 0: nothing matched
catalog.delete("people_replace", where="")                    # ValueError
```

```text
rows deleted    1
after delete    [(1, 'ada', 'Seville'), (2, 'linus', 'Helsinki'), (3, 'grace', 'Boston')]
no match        0 rows
no condition    ValueError - delete requires a non-empty predicate
```

* The predicate is **required**: there is no way to empty the table by leaving it
  out. It is checked like a `where` (one expression, no subqueries, no `;`).
* It runs in delta-rs (DataFusion), not in DuckDB. Plain comparisons, `AND`/`OR`,
  `IN`, `LIKE`, `IS NULL` and `DATE '...'` literals behave the same; DuckDB-only
  spellings (`LIKE ... ESCAPE '!'`, `TIMESTAMP '...'` literals) are refused with
  a `ValueError`. A column the table does not have is a `ValueError` too.
* Only `delta_table` entries delete: any other entry raises
  `NotImplementedError`, as does a Databricks connection.
* The delete is **logical**. It commits a new version of the table, and the rows it
  removed stay in the storage, and can be read again with time travel
  (`load_options: {version: ...}`), until a `VACUUM` removes them. smallcat does
  not run `VACUUM` yet ([#12](https://github.com/NRGConsulting/smallcat/issues/12)).
* When no row matches, nothing is written and no version is created.

## What is refused

```text
duplicate keys  ValueError - the data has several rows with the same merge_keys ['id']: d
merge, no keys  ValidationError
```

* Repeated (or null) keys in the data fail **before writing**: smallcat does not
  guess which row should win.
* A `merge` entry without `merge_keys`, or `merge_keys` / `update_columns` without
  `mode: merge`, fails when the catalog is **loaded**, not on the first save.

## Which one to use

| You want to | Use |
|-------------|-----|
| Replace a dataset with fresh data | `overwrite` |
| Add new rows, never touching old ones | `append` (Delta) |
| Load once, never overwrite a table that exists | `ignore` (Delta) |
| Keep a table in step with a source, by key | `merge` (Delta) |
| Change a column on some rows, whatever the data | `update` (Delta, on the dataset) |
| Delete rows | Not available yet: [#32](https://github.com/NRGConsulting/smallcat/issues/32) |

## The script

```python
--8<-- "docs/examples/writing_catalog.py"
```
