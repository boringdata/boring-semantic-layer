"""Structured queries may be limited to fields declared by the model (#273)."""

import ibis
import pytest
from ibis import _

from boring_semantic_layer import to_semantic_table
from boring_semantic_layer.query import Filter


@pytest.fixture
def sales():
    table = ibis.memtable(
        {"day": ["2024-01-01", "2024-02-01"], "status": ["open", "open"], "cost": [10, 20]}
    ).mutate(day=_.day.cast("timestamp"))
    return (
        to_semantic_table(table, "sales")
        .with_dimensions(status=_.status, day={"expr": _.day, "is_time_dimension": True})
        .with_measures(total=_.cost.sum())
    )


PERIODS = {
    "current_time_range": {"start": "2024-02-01", "end": "2024-02-28"},
    "previous_time_range": {"start": "2024-01-01", "end": "2024-01-31"},
}
PRIVATE = {"field": "cost", "operator": ">", "value": 10}


@pytest.mark.parametrize(
    "request_fields",
    [
        {"dimensions": ["cost"]},
        {"measures": ["cost"]},
        {"filters": [Filter(filter=PRIVATE)]},
        {"filters": [{"operator": "OR", "conditions": [{**PRIVATE, "field": "sales.cost"}]}]},
        {"having": [PRIVATE]},
        {"order_by": [("cost", "desc")]},
        {"time_grains": {"cost": "day"}},
    ],
)
def test_only_declared_fields(sales, request_fields):
    with pytest.raises(ValueError, match="cost"):
        sales.query(**{"measures": ["total"], **request_fields}, strict_semantic_boundaries=True)


@pytest.mark.parametrize("spec", ["_.cost > 10", lambda t: t.cost > 10])
def test_strict_requires_structured_filters(sales, spec):
    for raw in (spec, Filter(filter=spec)):
        with pytest.raises(ValueError, match="dictionary"):
            sales.query(measures=["total"], having=[raw], strict_semantic_boundaries=True)
        with pytest.raises(ValueError, match="dictionary"):
            sales.compare_periods(
                measures=["total"], filters=[raw], strict_semantic_boundaries=True, **PERIODS
            )


def test_strict_is_opt_in_for_python(sales):
    assert sales.query(measures=["total"], filters=[PRIVATE]).execute().total.tolist() == [20]
    df = sales.query(
        dimensions=["sales.day"],
        measures=["sales.total"],
        filters=[{"field": "sales.status", "operator": "=", "value": "open"}],
        time_grains={"sales.day": "month"},
        strict_semantic_boundaries=True,
    ).execute()
    assert sorted(df.total) == [10, 20]


@pytest.mark.parametrize(
    "invalid",
    [
        {"time_dimension": "cost"},
        {"order_by": [("cost", "asc")]},
        {"filters": [PRIVATE]},
    ],
)
def test_strict_comparisons_reject_physical_fields(sales, invalid):
    with pytest.raises(ValueError, match="cost"):
        sales.compare_periods(
            measures=["total"], strict_semantic_boundaries=True, **PERIODS, **invalid
        )


def test_strict_comparison_can_order_by_delta(sales):
    result = sales.compare_periods(
        measures=["total"],
        time_dimension="sales.day",
        order_by=[("total_delta", "desc")],
        strict_semantic_boundaries=True,
        **PERIODS,
    ).execute()
    assert result.total_delta.tolist() == [10]


def test_prefixed_filter_uses_declared_dimension_even_with_dotted_physical_column():
    table = ibis.memtable(
        {"status": ["open", "closed"], "sales.status": ["closed", "open"], "v": [1, 2]}
    )
    model = (
        to_semantic_table(table, "sales")
        .with_dimensions(status=_.status)
        .with_measures(total=_.v.sum())
    )
    result = model.query(
        measures=["total"],
        filters=[{"field": "sales.status", "operator": "=", "value": "open"}],
        strict_semantic_boundaries=True,
    ).execute()
    assert result.total.tolist() == [1]
