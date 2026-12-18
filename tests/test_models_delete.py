"""Models: `ModelWriteMode.DELETE` and `where(...).delete()`."""

from datetime import date, datetime
from typing import Literal

import polars as pl
import pytest

from smallcat import Connections
from smallcat.models import (
    DEFAULT_WRITE_MODES,
    Model,
    ModelQueryError,
    ModelRegistry,
    ModelUnsupportedWriteModeError,
    ModelWriteMode,
    ModelWriteNotAllowedError,
    use_registry,
)

DELETE = ModelWriteMode.DELETE


class Order(Model):
    id: int
    customer: str
    note: str | None = None
    amount: float
    paid: bool
    status: Literal["new", "paid", "shipped"]
    placed_on: date
    placed_at: datetime

    class Meta:
        location = "silver/orders"
        file_format = "delta_table"
        merge_keys = ["id"]
        allowed_write_modes = (*DEFAULT_WRITE_MODES, ModelWriteMode.DELETE)


class Locked(Model):
    """Writes, but does not ask for `delete`: the default."""

    id: int

    class Meta:
        location = "silver/locked"
        file_format = "delta_table"


class ParquetOrder(Model):
    id: int

    class Meta:
        location = "orders.parquet"
        file_format = "parquet"
        allowed_write_modes = ["overwrite", "delete"]


class ReadOnly(Model):
    id: int

    class Meta:
        location = "silver/read_only"
        file_format = "delta_table"
        allowed_write_modes = []


ROWS = [
    # id, customer, note, amount, paid, status, placed_on, placed_at
    (1, "ada", None, 10.5, True, "new", date(2025, 1, 1), datetime(2025, 1, 1, 9)),
    (2, "linus", "50% off", 20.0, False, "paid", date(2025, 2, 1), datetime(2025, 1, 1, 15)),
    (3, "grace", "a_b", 30.0, True, "shipped", date(2025, 3, 1), datetime(2025, 2, 1, 9)),
    (4, "ada", "wow!", 40.0, False, "new", date(2025, 4, 1), datetime(2025, 3, 1, 9)),
    (5, "alan", r"back\slash", 50.0, True, "paid", date(2025, 5, 1), datetime(2025, 4, 1, 9)),
    (6, "o'neil", "x", 60.0, False, "shipped", date(2025, 6, 1), datetime(2025, 5, 1, 9)),
]
ALL_IDS = [1, 2, 3, 4, 5, 6]


@pytest.fixture
def registry(tmp_path):
    reg = ModelRegistry()
    reg.load_connections(
        Connections.from_dict(
            {
                "connections": {
                    "local": {
                        "conn_type": "fs",
                        "extra": {"base_path": str(tmp_path)},
                    },
                },
            },
        ),
    )
    for model in (Order, Locked, ParquetOrder, ReadOnly):
        reg.register(model, connection="local")
    with use_registry(reg):
        yield reg


@pytest.fixture
def orders(registry):
    frame = pl.DataFrame(ROWS, schema=list(Order.model_fields), orient="row")
    Order.objects.save(frame, mode="overwrite")
    Locked.objects.save(pl.DataFrame({"id": [1, 2, 3]}), mode="overwrite")
    return registry


def _ids() -> list[int]:
    return sorted(Order.objects.all()["id"].to_list())


# ---------- what it does ----------


def test_delete_with_lookups_returns_the_count(orders):
    assert Order.objects.where(id__gte=5).delete() == 2
    assert _ids() == [1, 2, 3, 4]


def test_delete_with_sql(orders):
    assert Order.objects.where("amount > 35 AND NOT paid").delete() == 2
    assert _ids() == [1, 2, 3, 5]


def test_delete_with_sql_and_lookups_together(orders):
    assert Order.objects.where(sql="id = 1 OR id = 6", paid=True).delete() == 1
    assert _ids() == [2, 3, 4, 5, 6]


def test_delete_with_where_and_exclude(orders):
    assert Order.objects.where(amount__gt=15).exclude(status="paid").delete() == 3
    assert _ids() == [1, 2, 5]


def test_delete_with_only_exclude_removes_everything_else(orders):
    assert Order.objects.exclude(customer="ada").delete() == 4
    assert _ids() == [1, 4]


def test_exclude_does_not_drop_the_rows_whose_condition_is_unknown(orders):
    # `note` is null for id 1, so `note = 'x'` is unknown there: exclude() does
    # not drop it from the query, and the query is what gets deleted
    assert Order.objects.exclude(note="x").delete() == 5
    assert _ids() == [6]


def test_a_second_exclude_drops_its_own_rows(orders):
    assert Order.objects.exclude(id=1).exclude(id=2).delete() == 4
    assert _ids() == [1, 2]


def test_no_match_deletes_nothing(orders):
    assert Order.objects.where(id=99).delete() == 0
    assert _ids() == ALL_IDS


def test_order_by_is_ignored(orders):
    assert Order.objects.where(id__lt=3).order_by("-amount").delete() == 2
    assert _ids() == [3, 4, 5, 6]


def test_the_next_read_sees_the_delete(orders):
    assert Order.objects.count() == 6
    Order.objects.where(paid=True).delete()
    assert Order.objects.count() == 3
    assert Order.objects.where(paid=True).first() is None


def test_a_query_can_be_reused(orders):
    query = Order.objects.where(id__lte=2)
    assert query.count() == 2
    assert query.delete() == 2
    assert query.delete() == 0


def test_the_other_models_are_untouched(orders):
    Order.objects.where(id__gte=1).delete()
    assert sorted(Locked.objects.all()["id"].to_list()) == [1, 2, 3]


# ---------- there is no delete without a condition ----------


def test_the_manager_has_no_delete():
    assert not hasattr(Order.objects, "delete")


def test_a_query_without_a_condition_cannot_delete(orders):
    from smallcat.models.query import ModelQuery

    with pytest.raises(ModelQueryError, match="needs where\\(\\) or exclude\\(\\)"):
        ModelQuery(Order).delete()
    with pytest.raises(ModelQueryError, match="needs where\\(\\) or exclude\\(\\)"):
        ModelQuery(Order).order_by("id").delete()
    assert _ids() == ALL_IDS


def test_polars_filters_cannot_delete(orders):
    with pytest.raises(ModelQueryError, match="Polars expressions"):
        Order.objects.filter(pl.col("id") > 1).delete()
    assert _ids() == ALL_IDS


def test_select_cannot_delete(orders):
    with pytest.raises(ModelQueryError, match="select"):
        Order.objects.where(id=1).select("id").delete()
    assert _ids() == ALL_IDS


def test_unsafe_sql_is_refused_and_nothing_is_deleted(orders):
    for sql in ("id = 1; DROP TABLE t", "id IN (SELECT 1)", "id = "):
        with pytest.raises(ValueError, match="Unsafe or invalid WHERE"):
            Order.objects.where(sql).delete()
    assert _ids() == ALL_IDS


def test_values_are_data_not_sql(orders):
    assert Order.objects.where(customer="x' OR '1'='1").delete() == 0
    assert _ids() == ALL_IDS


def test_a_column_the_table_does_not_have_is_a_value_error(orders):
    with pytest.raises(ValueError, match="did not accept the predicate"):
        Order.objects.where("nope = 1").delete()
    assert _ids() == ALL_IDS


# ---------- permissions ----------


def test_delete_is_not_in_the_default_modes():
    assert DELETE not in DEFAULT_WRITE_MODES
    assert isinstance(DEFAULT_WRITE_MODES, tuple)
    assert Locked.__smallcat_meta__.allowed_write_modes == frozenset(DEFAULT_WRITE_MODES)


def test_a_model_that_does_not_ask_for_delete_cannot_delete(orders):
    with pytest.raises(ModelWriteNotAllowedError, match="does not allow 'delete'"):
        Locked.objects.where(id=1).delete()
    assert sorted(Locked.objects.all()["id"].to_list()) == [1, 2, 3]


def test_the_error_lists_what_the_model_does_allow(orders):
    with pytest.raises(ModelWriteNotAllowedError) as info:
        Locked.objects.where(id=1).delete()
    assert "allowed: ['append', 'merge', 'overwrite']" in str(info.value)


def test_a_read_only_model_cannot_delete(registry):
    with pytest.raises(ModelWriteNotAllowedError, match="read-only"):
        ReadOnly.objects.where(id=1).delete()


def test_a_registration_can_take_delete_away(orders):
    orders.register(
        Order,
        connection="local",
        allowed_write_modes=["merge"],
        replace=True,
    )
    with pytest.raises(ModelWriteNotAllowedError, match="does not allow 'delete'"):
        Order.objects.where(id=1).delete()
    assert _ids() == ALL_IDS


def test_a_registration_cannot_add_delete(orders):
    from smallcat.models import ModelRegistrationError

    with pytest.raises(ModelRegistrationError, match="can only restrict"):
        orders.register(
            Locked,
            connection="local",
            allowed_write_modes=["delete"],
            replace=True,
        )


def test_only_delta_tables_can_delete(registry):
    with pytest.raises(ModelUnsupportedWriteModeError, match="only Delta tables"):
        ParquetOrder.objects.where(id=1).delete()


def test_delete_can_be_the_only_mode_given_as_a_string():
    class Only(Model):
        id: int

        class Meta:
            location = "only"
            file_format = "delta_table"
            allowed_write_modes = ["delete"]

    assert Only.__smallcat_meta__.allowed_write_modes == frozenset({DELETE})


def test_a_custom_manager_can_wrap_the_delete(registry):
    from smallcat.models import ModelManager

    class OrderManager(ModelManager["Cancellable"]):
        def cancel(self, id: int) -> int:
            return self.where(id=id).delete()

    class Cancellable(Model):
        id: int
        objects = OrderManager()

        class Meta:
            location = "silver/cancellable"
            file_format = "delta_table"
            allowed_write_modes = (*DEFAULT_WRITE_MODES, DELETE)

    registry.register(Cancellable, connection="local")
    Cancellable.objects.save(pl.DataFrame({"id": [1, 2]}), mode="overwrite")
    assert Cancellable.objects.cancel(1) == 1
    assert Cancellable.objects.all()["id"].to_list() == [2]


# ---------- every lookup works when deleting, as it does when reading ----------

LOOKUPS = [
    {"id": 3},
    {"id__ne": 3},
    {"id__lt": 3},
    {"id__lte": 3},
    {"id__gt": 3},
    {"id__gte": 3},
    {"id__in": [1, 4, 9]},
    {"id__in": []},
    {"id__range": (2, 4)},
    {"amount__gte": 30.0},
    {"amount__range": (15.0, 45.5)},
    {"paid": True},
    {"paid__ne": True},
    {"status": "paid"},
    {"status__in": ["new", "shipped"]},
    {"customer__contains": "a"},
    {"customer__startswith": "a"},
    {"customer__endswith": "n"},
    {"customer": "o'neil"},
    {"customer__contains": "'"},
    {"note__contains": "%"},
    {"note__contains": "_"},
    {"note__startswith": "50%"},
    {"note__endswith": "!"},
    {"note__contains": "!"},
    {"note__contains": "\\"},
    {"note__startswith": "back\\"},
    {"note__isnull": True},
    {"note__isnull": False},
    {"note": None},
    {"note__ne": None},
    {"note": "x"},
    {"note__ne": "x"},
    {"placed_on": date(2025, 3, 1)},
    {"placed_on__gte": date(2025, 3, 1)},
    {"placed_on__range": (date(2025, 2, 1), date(2025, 4, 1))},
    {"placed_at__lt": datetime(2025, 2, 1, 9)},
    {"placed_at__lte": datetime(2025, 2, 1, 9)},
    {"placed_at__gt": datetime(2025, 1, 1, 12, 30)},
    {"placed_at": datetime(2025, 3, 1, 9)},
    {"placed_at__in": [datetime(2025, 1, 1, 9), datetime(2025, 5, 1, 9)]},
    {"placed_at__range": (datetime(2025, 1, 1, 10), datetime(2025, 3, 1, 9))},
    {"placed_at__gte": datetime(2025, 1, 1, 9, 0, 0, 500)},
    {"customer__contains": "a", "paid": False, "placed_at__gt": datetime(2025, 1, 1)},
]


@pytest.mark.parametrize("lookups", LOOKUPS, ids=repr)
def test_a_lookup_deletes_the_rows_it_reads(orders, lookups):
    expected = sorted(Order.objects.where(**lookups).all()["id"].to_list())
    assert Order.objects.where(**lookups).delete() == len(expected)
    assert _ids() == sorted(set(ALL_IDS) - set(expected))


@pytest.mark.parametrize("lookups", LOOKUPS, ids=repr)
def test_an_exclude_lookup_deletes_what_reading_does_not_keep(orders, lookups):
    kept = sorted(Order.objects.exclude(**lookups).all()["id"].to_list())
    assert Order.objects.exclude(**lookups).delete() == len(kept)
    assert _ids() == sorted(set(ALL_IDS) - set(kept))


def test_lookups_in_sql_and_where_mix_with_exclude_lookups(orders):
    query = Order.objects.where(sql="amount > 15", note__contains="_").exclude(
        "status = 'new'",
        customer__startswith="g",
    )
    expected = sorted(query.all()["id"].to_list())
    assert query.delete() == len(expected)
    assert _ids() == sorted(set(ALL_IDS) - set(expected))
