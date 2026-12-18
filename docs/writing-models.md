# Writing with a model

Save a DataFrame or a list of model instances through `Model.objects.save`. The
mode is chosen on every call (there is no default; the `instance.save()`
shortcut, [below](#saving-one-instance), is the exception) and the data is validated
against the model before anything is written. It is the counterpart of
[Querying models](querying-models.md). To write through a catalog entry
instead, see [Writing with a catalog](writing-catalog.md).

## The modes

| Mode | Effect on existing data | Formats |
|------|-------------------------|---------|
| `overwrite` | Replaces the whole dataset with what you write. | every format |
| `append` | Adds the rows. | `delta_table` |
| `merge` | Inserts the rows whose key is new and updates the ones whose key exists. Never deletes. | `delta_table` |
| *update* | Sets columns on the rows a predicate selects. Not a save mode, and not on `objects` yet ([#36](https://github.com/NRGConsulting/smallcat/issues/36)). | `delta_table` |
| *delete* | Removes the rows a `where()`/`exclude()` query selects. Not a save mode: [`where(...).delete()`](#deleting-rows). Not allowed by default. | `delta_table` |

CSV, Excel and single-file Parquet can only be **replaced**. To add or merge
rows, use a Delta table. A model has no `ignore`: `merge` already gives a load
that can be repeated without duplicates.

## Saving

Declare the keys once in `Meta`, or pass them in the call (the call wins):

```python
class Customer(Model):
    id: int
    name: str
    city: str

    class Meta:
        location = "customers"
        file_format = ModelFileFormat.DELTA_TABLE
        merge_keys = ["id"]

registry.register(Customer, connection="lake")

Customer.objects.save(df, mode="overwrite")
Customer.objects.save(df, mode=ModelWriteMode.APPEND)
Customer.objects.save([Customer(id=2, ...), Customer(id=4, ...)], mode="merge")
Customer.objects.save(df, mode="merge", merge_keys=["name"])
```

```text
overwrite       [(1, 'ada', 'Madrid'), (2, 'linus', 'Oslo')]
append          [(1, 'ada', 'Madrid'), (2, 'linus', 'Oslo'), (3, 'grace', 'Boston')]
merge           [(1, 'ada', 'Madrid'), (2, 'linus', 'Helsinki'), (3, 'grace', 'Boston'), (4, 'alan', 'London')]
merge by name   [(1, 'ada', 'Madrid'), (2, 'linus', 'Helsinki'), (4, 'alan', 'London'), (9, 'grace', 'Austin')]
```

The last line matched on `name`, so `grace` was **updated** (her id changed from 3
to 9) instead of inserted again.

## Saving one instance

An instance can save itself:

```python
Customer(id=1, name="ada").save()                        # merge by Meta.merge_keys
Customer(id=1, name="ada").save(merge_keys=["name"])     # keys of the call
Customer(id=1, name="ada").save(mode="overwrite")        # explicit: replaces the dataset
```

`instance.save()` is `type(instance).objects.save(instance, mode="merge")`: the
row is inserted if its key is new and updates the stored row otherwise. It is
the only place where the mode has a default, and it is `merge`.

* Only Delta tables can merge. On CSV, Parquet or Excel the default mode raises
  `ModelUnsupportedWriteModeError` and nothing is written; to replace the file
  with that one row, ask for `mode="overwrite"` explicitly.
* A model with no `Meta.merge_keys` (and no `merge_keys=`) raises
  `ModelQueryError`.
* Every column is written: a field left at its default overwrites the stored
  value.
* Each call is one write (one Delta commit). To save many rows use
  `Customer.objects.save([...], mode=...)`.
* `save` is a reserved name: a model cannot have a field called `save`.

## Updating rows

There is no `update` on `objects` yet ([#36](https://github.com/NRGConsulting/smallcat/issues/36)). Use the Delta dataset of the model's entry;
its path is the model's `Meta.location`:

```python
table = registry.entry_for(Customer).build_dataset()
table.update("customers", "city = 'London'", {"city": "Bristol"})
```

```text
rows updated    1
after update    [(1, 'ada', 'Madrid'), (2, 'linus', 'Helsinki'), (4, 'alan', 'Bristol'), (9, 'grace', 'Austin')]
```

This writes straight to the table, **without validating against the model**.

## Deleting rows

`delete()` removes the rows a query selects and returns how many. It is a method
of the query, so it needs a `where()` and/or an `exclude()` first:

```python
Customer.objects.where(city="Bristol").delete()                 # 1
Customer.objects.where(sql="id > 5 OR city = 'Oslo'").delete()  # SQL works too
Customer.objects.where(city="Oslo").exclude(id=2).delete()      # where + exclude
Customer.objects.where(name__startswith="l").delete()           # any lookup
Customer(id=9, name="x", city="x").delete()                     # one row, by its keys
```

```text
allowed         ['append', 'delete', 'merge', 'overwrite']
delete          1 row
after delete    [(1, 'ada', 'Madrid'), (2, 'linus', 'Helsinki'), (9, 'grace', 'Austin')]
instance        1 row
after instance  [(1, 'ada', 'Madrid'), (2, 'linus', 'Helsinki')]
lookups         1 row
none match      0 rows
left            [(1, 'ada', 'Madrid')]
```

**A model has to ask for `delete`.** It destroys data, so it is not in the modes
a model allows by default (`DEFAULT_WRITE_MODES`: `append`, `overwrite` and
`merge`). Add it in `Meta`:

```python
from smallcat import DEFAULT_WRITE_MODES, ModelWriteMode

class Customer(Model):
    ...
    class Meta:
        location = "customers"
        file_format = ModelFileFormat.DELTA_TABLE
        merge_keys = ["id"]
        allowed_write_modes = (*DEFAULT_WRITE_MODES, ModelWriteMode.DELETE)
```

A model that does not ask for it raises `ModelWriteNotAllowedError`
(`Archive does not allow 'delete' (allowed: ['append', 'merge', 'overwrite'])`),
and so does a read-only one. As with the other modes, a registration can take
`delete` away (`allowed_write_modes=["merge"]`) but never add it.

* **There is no delete without a condition.** `Customer.objects.delete()` does not
  exist, and a query with neither `where()` nor `exclude()` raises
  `ModelQueryError`. Emptying a table is not offered.
* **`where()` and `exclude()`**, with SQL and lookups, as when reading. With
  only `exclude()` it deletes every row the query would read, that is **all but
  the excluded**: say it with care.
* **`filter()` (Polars) and `select()` cannot delete**: Polars expressions
  cannot be turned into a safe delete predicate. They raise `ModelQueryError`;
  write the condition with `where()`. `order_by()` is ignored.
* **Only Delta tables.** On CSV, Excel or Parquet it raises
  `ModelUnsupportedWriteModeError`.
* **`instance.delete()`** removes the row with the instance's keys, by
  `Meta.merge_keys` or `delete(merge_keys=[...])`; the other fields are not
  compared. It returns 1, or 0 if there was no such row. A key that is `None`
  is refused. `delete` is a reserved name: a field cannot be called `delete`.
* The condition is what decides: **nothing is validated against the model**,
  and no row is read.
* **The SQL goes to delta-rs.** Lookups are rendered for it, so every operator
  deletes the rows it reads. Hand-written SQL is sent as written: DuckDB-only
  spellings (`LIKE ... ESCAPE '!'`, `TIMESTAMP '...'` literals) are refused with
  a `ValueError`.
* **The delete is logical.** It commits a new version of the table: the rows
  stay in the storage, and can be read with time travel, until a `VACUUM`
  ([#12](https://github.com/NRGConsulting/smallcat/issues/12)).

```text
no condition    objects has no delete: True
polars filter   ModelQueryError
not asked for   ModelWriteNotAllowedError
```

## Files can only be replaced

```text
overwrite       [(2, 'linus', 'Oslo')]
```

## What is refused, before anything is written

```text
no mode         TypeError
append a file   ModelUnsupportedWriteModeError
merge a file    ModelUnsupportedWriteModeError
keys, no merge  ModelQueryError
key not a field ModelQueryError
wrong columns   ModelSchemaValidationError
```

| Case | Why |
|------|-----|
| no mode | `mode` is required: it decides what happens to the existing data. |
| append / merge a file | Only Delta tables can. |
| keys, no merge | `merge_keys` only applies to `mode="merge"`; it is not ignored. |
| key not a field | The keys must be fields of the model. |
| wrong columns | The data does not match the model ([Validation](models.md#validation)). |

## A registration can take modes away

```python
registry.register(Customer, connection="lake", allowed_write_modes=["merge"], replace=True)
Customer.objects.save(df, mode="overwrite")
```

```text
overwrite       ModelWriteNotAllowedError - Customer does not allow 'overwrite' (allowed: ['merge'])
still the same  [(1, 'ada', 'Madrid'), (2, 'linus', 'Helsinki'), (4, 'alan', 'Bristol'), (9, 'grace', 'Austin')]
```

A registration can only **restrict** what the model's `Meta` allows, never widen
it. Use it to give a production job `merge` only, so it cannot replace the table.

## Which one to use

| You want to | Use |
|-------------|-----|
| Replace a dataset with fresh data | `overwrite` |
| Add new rows, never touching old ones | `append` (Delta) |
| Keep a table in step with a source, by key | `merge` (Delta) |
| Change a column on some rows, whatever the data | `update` on the model's Delta dataset ([#36](https://github.com/NRGConsulting/smallcat/issues/36) tracks exposing it) |
| Delete rows | `where(...).delete()` (Delta; the model must allow `delete`) |

## The script

```python
--8<-- "docs/examples/writing_models.py"
```
