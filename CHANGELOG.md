# Changelog

All notable changes to `smallcat-chonk` are listed here. The version is taken
from the git tag (`vX.Y.Z`).

## 0.6.9 - 2026-12-18

### Added

- `where(...).delete()` (and `exclude(...)`) deletes the rows a query selects from
  a Delta table and returns how many it deleted:
  `Customer.objects.where(country="ES", id__lt=10).delete()`. It takes SQL and
  lookups, and every lookup operator deletes the rows it reads. There is no
  delete without a condition: `Customer.objects.delete()` does not exist, a query
  with neither `where()` nor `exclude()` raises `ModelQueryError`, and `filter()`
  (Polars) or `select()` before `delete()` raise it too.
- `instance.delete()` deletes the row with the instance's keys (`Meta.merge_keys`,
  or `delete(merge_keys=[...])`) and returns the number of rows deleted. A key that
  is `None` is refused.
- `ModelWriteMode.DELETE`, and `DEFAULT_WRITE_MODES`, the modes a model allows
  when `Meta.allowed_write_modes` is not set (`append`, `overwrite` and `merge`).
  A model asks for the delete explicitly:
  `allowed_write_modes = (*DEFAULT_WRITE_MODES, ModelWriteMode.DELETE)`. A model
  that does not, or a read-only one, raises `ModelWriteNotAllowedError`; a
  registration can take `delete` away but not add it. Only Delta tables delete
  (`ModelUnsupportedWriteModeError` otherwise).
- `Catalog.delete(key, where=...)` and `DeltaTableDataset.delete(path, where)`
  delete the rows a SQL predicate selects from a Delta table. The predicate is
  required and cannot be empty, and goes through the same check as a `where`.
  Entries that are not Delta tables raise `NotImplementedError`.
- The delete is logical: it commits a new table version, and the rows stay in
  the storage, and readable with time travel, until a `VACUUM` (not run by
  smallcat yet). When no row matches, nothing is written.

### Changed

- `delete` is a reserved name on models, like `save` and `objects`: a field called
  `delete` raises `ModelDefinitionError` when the model is defined.
- A model's default `allowed_write_modes` is now `DEFAULT_WRITE_MODES` instead of
  "every mode". Nothing changes for existing models, since none could delete.

## 0.6.8 - 2026-12-01

### Added

- `exclude()` on `Model.objects` and on queries: the opposite of `where()`. It
  drops the rows that match an SQL predicate and/or lookups
  (`Order.objects.exclude(status="closed", id__lt=3)`), with the same checks as
  `where()`. It can be repeated and combined with `where()` in any order. A row
  whose predicate is `NULL` is not dropped.
- `first()` and `last()` return one row, as a one-row DataFrame or, with
  `as_models=True`, as a model instance, or `None` if no row matches. Without
  `order_by()` they follow the order in which the data is stored, which Delta
  tables and globs do not guarantee.
- `count()` returns the number of rows that match. It only checks the schema:
  the data is not validated.
- `order_by(*fields)` sorts the result of `all()`, `as_models()`, `lazy()`,
  `first()` and `last()`. Prefix a field with `-` for descending order, as in
  Django. Nulls go last in ascending order and first in descending order. Fields
  are checked against the model, and a field left out of `select()` can still be
  used to sort. `count()` ignores the order.
- The querying guide (`docs/querying-models.md`) and the runnable example
  (`docs/examples/querying_models.py`) cover the new methods.

## 0.6.7 - 2026-11-26

### Fixed

- Reading a Delta table with a `where` on a text column no longer fails with
  `Function 'equal' has no kernel matching input types (string, string_view)`.
  This happened when the table's Parquet files hold `string_view` columns (for
  example, files written by Polars with a recent Arrow compatibility level) and
  affected `Model.objects.where(...)` and `load_polars(where=...)`. When
  pyarrow cannot evaluate the pushed-down filter, smallcat now reads the data
  cast to the table schema and lets DuckDB filter it, without pushdown.

## 0.6.6 - 2026-11-25

### Added

- A model instance saves itself with `instance.save()`. By default it merges the
  row by `Meta.merge_keys` (inserted if its key is new, updated otherwise), so
  `Customer(id=1, name="Ana").save()` needs no `objects.save(..., mode="merge")`.
  It also takes `mode=` and `merge_keys=`. Only Delta tables can merge: on CSV,
  Parquet or Excel the default raises `ModelUnsupportedWriteModeError` and
  nothing is written; ask for `mode="overwrite"` to replace the file with that
  row. Every column is written, so a field left at its default overwrites the
  stored value. Each call is one write: to save many rows use
  `Model.objects.save([...], mode=...)`.

### Changed

- `save` is now a reserved name on models: a field called `save` raises
  `ModelDefinitionError` when the model is defined.
- Docstrings corrected across the library: missing `Raises` sections added, S3
  listed among the Delta backends, and the descriptions of `base_uri`, the GCS
  secret and the CSV, Excel and Parquet options fixed.

## 0.6.5 - 2026-11-24

### Added

- A model stores a `NaN` as `None` in the fields that admit `None` (`T | None`),
  so the empty cells that pandas hands over (an Excel sheet with blanks, for
  instance) need no validator of your own. A field that does not admit `None`
  keeps its `NaN`, which is a valid `float`. Set `nan_as_none = False` on a
  model to keep the `NaN` in its nullable fields too; subclasses inherit it.
  DataFrames are not affected, and `all(as_models=True)` builds instances, so
  there a `NaN` becomes `None`.

## 0.6.4 - 2026-11-24

### Added

- `Model.objects.create_table()` creates the model's dataset, empty and with the
  model's schema, if it does not exist yet: a Delta table, or a CSV, Parquet or
  Excel file. It returns `True` if it created it and `False` if it already
  existed. A model that allows no write mode is not created: a `UserWarning` is
  emitted and it returns `False`. Datasets and catalog entries gain `exists()`
  and `create_empty()`. An empty CSV or Excel file has no types, so those models
  need `validation_mode = "coerce"` to be read.

## 0.6.3 - 2026-11-23

### Added

- A model can declare its own manager with methods of its own, such as
  `get_by_id`: subclass `ModelManager` and assign it to `objects`
  (`objects = CustomerManager()`). `ModelManager["Customer"]` types the results
  as `list[Customer]` (`list[Model]` without it) and must name the model that
  declares the manager. `objects` is now a reserved name: anything that is not a
  `ModelManager` raises `ModelDefinitionError`.
- `ManagerDescriptor` and `UnsupportedFieldTypeError` are exported from
  `smallcat.models`; `Catalog` and the connection errors from `smallcat`; the
  `*LoadOptions` and `*SaveOptions` classes from `smallcat.datasets`. IDE
  auto-import now finds them.

## 0.6.2 - 2026-11-23

### Added

- `all(as_models=True)` on `Model.objects` and on every query
  (`where(...)`, `filter(...)`, `select(...)`) returns a list of model
  instances instead of a DataFrame. `as_models` is keyword-only and `False` by
  default, so existing code is unchanged. It still raises `ModelQueryError`
  when combined with `select()`, since instances need every required field.
  `as_models()` stays as a shortcut for `all(as_models=True)`.

### Changed

- `Model.objects` is now typed, so IDEs and type checkers complete its methods
  and infer the result: `Customer.objects.where(id=1)` is a
  `ModelQuery[Customer]`, `all()` is a `pl.DataFrame` and
  `all(as_models=True)` is a `list[Customer]`.

## 0.6.1 - 2026-11-19

### Added

- Model fields can be annotated with an `Enum` (`StrEnum`, `IntEnum` or an
  `Enum` whose values are all `str` or all `int`). They are stored as their
  values and read back as members.
