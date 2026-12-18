"""Models: `instance.delete()` removes the row with the instance's keys."""

import polars as pl
import pytest

from smallcat import Connections
from smallcat.models import (
    DEFAULT_WRITE_MODES,
    Model,
    ModelDefinitionError,
    ModelQueryError,
    ModelRegistry,
    ModelUnsupportedWriteModeError,
    ModelWriteMode,
    ModelWriteNotAllowedError,
    use_registry,
)


class Customer(Model):
    id: int
    name: str
    email: str | None = None

    class Meta:
        location = "silver/customers"
        file_format = "delta_table"
        merge_keys = ["id"]
        allowed_write_modes = (*DEFAULT_WRITE_MODES, ModelWriteMode.DELETE)


class Composite(Model):
    region: str
    code: int
    label: str

    class Meta:
        location = "silver/composite"
        file_format = "delta_table"
        merge_keys = ["region", "code"]
        allowed_write_modes = [ModelWriteMode.OVERWRITE, ModelWriteMode.DELETE]


class NoKeys(Model):
    id: int

    class Meta:
        location = "silver/no_keys"
        file_format = "delta_table"
        allowed_write_modes = (*DEFAULT_WRITE_MODES, ModelWriteMode.DELETE)


class Locked(Model):
    id: int

    class Meta:
        location = "silver/locked"
        file_format = "delta_table"
        merge_keys = ["id"]


class ParquetCustomer(Model):
    id: int

    class Meta:
        location = "customers.parquet"
        file_format = "parquet"
        allowed_write_modes = ["overwrite", "delete"]


@pytest.fixture
def registry(tmp_path):
    reg = ModelRegistry()
    reg.load_connections(
        Connections.from_dict(
            {
                "connections": {
                    "local": {"conn_type": "fs", "extra": {"base_path": str(tmp_path)}},
                },
            },
        ),
    )
    for model in (Customer, Composite, NoKeys, Locked, ParquetCustomer):
        reg.register(model, connection="local")
    with use_registry(reg):
        Customer.objects.save(
            pl.DataFrame({"id": [1, 2, 3], "name": ["a", "b", "c"], "email": ["x", None, "z"]}),
            mode="overwrite",
        )
        Locked.objects.save(pl.DataFrame({"id": [1, 2]}), mode="overwrite")
        NoKeys.objects.save(pl.DataFrame({"id": [1, 2]}), mode="overwrite")
        Composite.objects.save(
            pl.DataFrame(
                {"region": ["eu", "eu", "us"], "code": [1, 2, 1], "label": ["a", "b", "c"]},
            ),
            mode="overwrite",
        )
        yield reg


def _ids() -> list[int]:
    return sorted(Customer.objects.all()["id"].to_list())


def test_delete_removes_the_row_with_the_keys_of_meta(registry):
    assert Customer(id=2, name="b").delete() == 1
    assert _ids() == [1, 3]


def test_only_the_keys_are_compared(registry):
    # the name and email differ from what is stored: the key `id` is enough
    assert Customer(id=3, name="other", email="elsewhere").delete() == 1
    assert _ids() == [1, 2]


def test_a_row_that_is_not_stored_deletes_nothing(registry):
    assert Customer(id=99, name="ghost").delete() == 0
    assert _ids() == [1, 2, 3]


def test_deleting_twice_is_not_an_error(registry):
    customer = Customer(id=1, name="a")
    assert customer.delete() == 1
    assert customer.delete() == 0


def test_the_keys_of_the_call_take_precedence(registry):
    assert Customer(id=999, name="c").delete(merge_keys=["name"]) == 1
    assert _ids() == [1, 2]


def test_composite_keys_need_all_of_them(registry):
    assert Composite(region="eu", code=1, label="?").delete() == 1
    left = Composite.objects.all().sort("region", "code")
    assert left.rows() == [("eu", 2, "b"), ("us", 1, "c")]


def test_an_instance_loaded_from_the_table_can_delete_itself(registry):
    row = Customer.objects.where(id=2).all(as_models=True)[0]
    assert row.delete() == 1
    assert _ids() == [1, 3]


def test_a_model_without_keys_cannot_delete_an_instance(registry):
    with pytest.raises(ModelQueryError, match="no merge keys"):
        NoKeys(id=1).delete()
    assert NoKeys.objects.count() == 2
    assert NoKeys(id=1).delete(merge_keys=["id"]) == 1


def test_a_key_that_is_not_a_field_is_refused(registry):
    with pytest.raises(ModelQueryError, match="are not fields"):
        Customer(id=1, name="a").delete(merge_keys=["nope"])
    assert _ids() == [1, 2, 3]


def test_repeated_keys_and_a_string_are_refused(registry):
    with pytest.raises(ModelQueryError, match="repeated"):
        Customer(id=1, name="a").delete(merge_keys=["id", "id"])
    with pytest.raises(ModelQueryError, match="not a string"):
        Customer(id=1, name="a").delete(merge_keys="id")  # type: ignore[arg-type]


def test_a_none_key_never_matches_every_null_row(registry):
    # email is null for id 2: deleting by `email=None` would take it, and any other
    with pytest.raises(ModelQueryError, match="is None"):
        Customer(id=5, name="n").delete(merge_keys=["email"])
    assert _ids() == [1, 2, 3]


def test_a_model_that_does_not_allow_delete_cannot_delete_an_instance(registry):
    with pytest.raises(ModelWriteNotAllowedError, match="does not allow 'delete'"):
        Locked(id=1).delete()
    assert Locked.objects.count() == 2


def test_only_delta_tables_can_delete_an_instance(registry):
    with pytest.raises(ModelUnsupportedWriteModeError, match="only Delta tables"):
        ParquetCustomer(id=1).delete()


def test_delete_is_a_reserved_name():
    with pytest.raises(ModelDefinitionError, match="'delete' is a reserved name"):

        class Bad(Model):
            id: int
            delete: bool = False

            class Meta:
                location = "bad"
                file_format = "delta_table"
