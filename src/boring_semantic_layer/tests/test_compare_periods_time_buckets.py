"""compare_periods() grouped by the time dimension it compares.

Bucket k of the current range must meet bucket k of the previous range.
Every expected number below is worked out by hand from the rows in the test.
"""

import ibis
import pandas as pd
import pytest

from boring_semantic_layer import to_semantic_table

JAN = {"start": "2024-01-01", "end": "2024-01-31"}
FEB = {"start": "2024-02-01", "end": "2024-02-29"}


@pytest.fixture(scope="module")
def con():
    return ibis.duckdb.connect(":memory:")


def _model(con, rows, *, dtype="timestamp", smallest_grain=None):
    """Orders from ``(when, amount)`` or ``(when, amount, region)`` rows."""
    df = pd.DataFrame(
        {
            "ordered_at": pd.to_datetime([row[0] for row in rows], format="ISO8601"),
            "amount": [row[1] for row in rows],
            "region": [row[2] if len(row) > 2 else "EU" for row in rows],
        }
    )
    table = con.create_table("period_bucket_orders", df, overwrite=True)
    table = table.mutate(ordered_at=table.ordered_at.cast(dtype))
    return (
        to_semantic_table(table, "orders")
        .with_dimensions(
            order_date={
                "expr": lambda t: t.ordered_at,
                "is_time_dimension": True,
                "smallest_time_grain": smallest_grain,
            },
            region=lambda t: t.region,
        )
        .with_measures(revenue=lambda t: t.amount.sum())
    )


def _cell(value):
    if pd.isna(value):
        return None
    if isinstance(value, str):
        return value
    if hasattr(value, "isoformat"):
        return value.isoformat().removesuffix("T00:00:00")
    return round(float(value), 4)


def _rows(result):
    return [tuple(_cell(v) for v in row) for row in result.execute().itertuples(index=False)]


def _compare(model, current, previous, grain=None, **kwargs):
    kwargs.setdefault("dimensions", ["order_date"])
    kwargs.setdefault("order_by", [("order_date", "asc"), ("order_date_previous", "asc")])
    return model.compare_periods(
        measures=["revenue"],
        current_time_range=current,
        previous_time_range=previous,
        time_grain=grain,
        **kwargs,
    )


def test_month_meets_previous_month(con):
    model = _model(con, [("2024-01-10", 60), ("2024-01-31", 40), ("2024-02-10", 120)])

    result = _compare(model, FEB, JAN, "TIME_GRAIN_MONTH")

    assert result.execute().columns.tolist() == [
        "order_date",
        "order_date_previous",
        "revenue_current",
        "revenue_previous",
        "revenue_delta",
        "revenue_pct_change",
    ]
    assert _rows(result) == [("2024-02-01", "2024-01-01", 120, 100, 20, 0.2)]


@pytest.mark.parametrize(
    ("grain", "current", "previous", "rows", "expected"),
    [
        pytest.param(
            "month",
            ("2024-01-01", "2024-03-31"),
            ("2023-01-01", "2023-03-31"),
            [
                ("2023-01-31", 10),
                ("2023-02-28", 20),
                ("2023-03-31", 40),
                ("2024-01-31", 15),
                ("2024-02-29", 10),
                ("2024-03-31", 50),
            ],
            [
                ("2024-01-01", "2023-01-01", 15, 10, 5, 0.5),
                ("2024-02-01", "2023-02-01", 10, 20, -10, -0.5),
                ("2024-03-01", "2023-03-01", 50, 40, 10, 0.25),
            ],
            id="month-year-over-year",
        ),
        pytest.param(
            # Both ranges start mid-month: the first bucket is the part of the
            # month inside the range, so 14 March and 14 December stay out.
            "month",
            ("2024-03-15", "2024-05-14"),
            ("2023-12-15", "2024-02-14"),
            [
                ("2023-12-14", 1000),
                ("2023-12-20", 10),
                ("2024-01-20", 20),
                ("2024-02-14", 40),
                ("2024-03-14", 1000),
                ("2024-03-20", 20),
                ("2024-04-20", 25),
                ("2024-05-14", 30),
            ],
            [
                ("2024-03-01", "2023-12-01", 20, 10, 10, 1),
                ("2024-04-01", "2024-01-01", 25, 20, 5, 0.25),
                ("2024-05-01", "2024-02-01", 30, 40, -10, -0.25),
            ],
            id="month-range-starts-mid-bucket",
        ),
        pytest.param(
            "quarter",
            ("2024-04-01", "2024-09-30"),
            ("2023-10-01", "2024-03-31"),
            [("2023-11-05", 10), ("2024-03-05", 20), ("2024-05-05", 15), ("2024-09-05", 10)],
            [
                ("2024-04-01", "2023-10-01", 15, 10, 5, 0.5),
                ("2024-07-01", "2024-01-01", 10, 20, -10, -0.5),
            ],
            id="quarter",
        ),
        pytest.param(
            "year",
            ("2023-01-01", "2024-12-31"),
            ("2021-01-01", "2022-12-31"),
            [("2021-06-01", 10), ("2022-06-01", 20), ("2023-06-01", 30), ("2024-06-01", 25)],
            [
                ("2023-01-01", "2021-01-01", 30, 10, 20, 2),
                ("2024-01-01", "2022-01-01", 25, 20, 5, 0.25),
            ],
            id="year",
        ),
        pytest.param(
            # 1 February is a Thursday (week of 29 January), 1 January a Monday:
            # the ranges start 31 days apart, their first weeks 28.
            "week",
            ("2024-02-01", "2024-02-29"),
            ("2024-01-01", "2024-01-31"),
            [("2024-01-07", 10), ("2024-01-08", 20), ("2024-02-04", 15), ("2024-02-05", 30)],
            [
                ("2024-01-29", "2024-01-01", 15, 10, 5, 0.5),
                ("2024-02-05", "2024-01-08", 30, 20, 10, 0.5),
            ],
            id="week-starts-28-days-apart",
        ),
        pytest.param(
            # 1 April is a Monday, 1 March a Friday (week of 26 February):
            # again 31 days apart, but the first weeks are 35.
            "week",
            ("2024-04-01", "2024-04-30"),
            ("2024-03-01", "2024-03-31"),
            [("2024-03-03", 10), ("2024-03-04", 20), ("2024-04-07", 15), ("2024-04-08", 30)],
            [
                ("2024-04-01", "2024-02-26", 15, 10, 5, 0.5),
                ("2024-04-08", "2024-03-04", 30, 20, 10, 0.5),
            ],
            id="week-starts-35-days-apart",
        ),
        pytest.param(
            # The current range ends at 01:59:59, so hour 2 has no partner.
            "hour",
            ("2024-02-01T00:30:00", "2024-02-01T01:59:59"),
            ("2024-01-01T00:00:00", "2024-01-01T02:59:59"),
            [
                ("2024-01-01T00:10:00", 10),
                ("2024-01-01T01:10:00", 20),
                ("2024-01-01T02:10:00", 40),
                ("2024-02-01T00:40:00", 5),
                ("2024-02-01T01:40:00", 30),
            ],
            [
                ("2024-02-01", "2024-01-01", 5, 10, -5, -0.5),
                ("2024-02-01T01:00:00", "2024-01-01T01:00:00", 30, 20, 10, 0.5),
                (None, "2024-01-01T02:00:00", None, 40, None, None),
            ],
            id="hour",
        ),
    ],
)
def test_bucket_k_meets_bucket_k(con, grain, current, previous, rows, expected):
    ranges = [dict(zip(("start", "end"), r, strict=True)) for r in (current, previous)]
    assert _rows(_compare(_model(con, rows), *ranges, grain)) == expected


@pytest.mark.parametrize("dtype", ["timestamp", "date"])
def test_days_one_range_does_not_have_stay_visible_as_null(con, dtype):
    rows = [("2024-01-28", 10), ("2024-01-30", 30), ("2024-01-31", 40), ("2024-02-28", 15)]
    model = _model(con, rows, dtype=dtype)

    # February 2024 has 29 days, so 30 and 31 January have nothing to meet.
    assert _rows(_compare(model, FEB, JAN, "day")) == [
        ("2024-02-28", "2024-01-28", 15, 10, 5, 0.5),
        (None, "2024-01-30", None, 30, None, None),
        (None, "2024-01-31", None, 40, None, None),
    ]
    # The same the other way round: those days are now in the current range.
    assert _rows(_compare(model, JAN, FEB, "day")) == [
        ("2024-01-28", "2024-02-28", 10, 15, -5, -0.3333),
        ("2024-01-30", None, 30, None, None, None),
        ("2024-01-31", None, 40, None, None, None),
    ]


def test_bucket_without_rows_does_not_shift_later_buckets(con):
    """Both ranges have a day 2 and 4, so an empty one counts as 0, like a missing group."""
    rows = [
        ("2024-01-01", 10),
        ("2024-01-02", 20),
        ("2024-01-03", 40),
        ("2024-01-05", 50),
        ("2024-02-01", 11),
        ("2024-02-03", 30),
        ("2024-02-04", 7),
        ("2024-02-05", 60),
    ]
    assert _rows(_compare(_model(con, rows), FEB, JAN, "day")) == [
        ("2024-02-01", "2024-01-01", 11, 10, 1, 0.1),
        ("2024-02-02", "2024-01-02", None, 20, -20, -1),
        ("2024-02-03", "2024-01-03", 30, 40, -10, -0.25),
        ("2024-02-04", "2024-01-04", 7, None, 7, None),
        ("2024-02-05", "2024-01-05", 60, 50, 10, 0.2),
    ]


def test_leap_day_takes_the_next_position(con):
    """Days are matched by position, so 29 February 2024 meets 1 March 2023."""
    rows = [
        ("2023-02-28", 10),
        ("2023-03-01", 20),
        ("2023-03-02", 40),
        ("2024-02-28", 12),
        ("2024-02-29", 30),
        ("2024-03-01", 20),
        ("2024-03-02", 50),
    ]
    current = {"start": "2024-02-28", "end": "2024-03-02"}
    previous = {"start": "2023-02-28", "end": "2023-03-02"}
    assert _rows(_compare(_model(con, rows), current, previous, "day")) == [
        ("2024-02-28", "2023-02-28", 12, 10, 2, 0.2),
        ("2024-02-29", "2023-03-01", 30, 20, 10, 0.5),
        ("2024-03-01", "2023-03-02", 20, 40, -20, -0.5),
        ("2024-03-02", None, 50, None, None, None),
    ]


def test_second_dimension_is_matched_within_each_bucket(con):
    rows = [
        ("2024-01-05", 10, "EU"),
        ("2024-01-05", 20, None),
        ("2024-01-05", 70, "US"),
        ("2024-02-05", 15, "EU"),
        ("2024-02-05", 50, None),
        ("2024-02-05", 60, "APAC"),
    ]
    result = _compare(
        _model(con, rows),
        FEB,
        JAN,
        time_grains={"order_date": "month"},
        dimensions=["region", "order_date"],
        order_by=[("region", "asc")],
    )
    buckets = ("2024-02-01", "2024-01-01")
    # A region absent from one month keeps the +60 / -70 deltas it has when the
    # comparison is not grouped by time.
    assert _rows(result) == [
        ("APAC", *buckets, 60, None, 60, None),
        ("EU", *buckets, 15, 10, 5, 0.5),
        ("US", *buckets, None, 70, -70, -1),
        (None, *buckets, 50, 20, 30, 1.5),
    ]


def test_without_a_grain_values_keep_their_distance_from_the_start(con):
    rows = [
        ("2024-01-01T09:30:00", 10),
        ("2024-01-02T09:30:00", 20),
        ("2024-02-01T09:30:00", 15),
        ("2024-02-02T10:00:00", 5),
    ]
    assert _rows(_compare(_model(con, rows), FEB, JAN)) == [
        ("2024-02-01T09:30:00", "2024-01-01T09:30:00", 15, 10, 5, 0.5),
        ("2024-02-02T09:30:00", "2024-01-02T09:30:00", None, 20, -20, -1),
        ("2024-02-02T10:00:00", "2024-01-02T10:00:00", 5, None, 5, None),
    ]


def test_monthly_dimension_without_a_grain_asks_for_one(con):
    model = _model(con, [("2024-01-01", 10), ("2024-02-01", 15)], smallest_grain="month")

    with pytest.raises(ValueError, match="Pass time_grain"):
        _compare(model, FEB, JAN)
    assert _rows(_compare(model, FEB, JAN, "month")) == [
        ("2024-02-01", "2024-01-01", 15, 10, 5, 0.5)
    ]


def test_grain_given_per_dimension_decides_how_buckets_are_matched(con):
    """1 March 2023 plus the 365 days between the starts is 29 February 2024, not 1 March."""
    model = _model(con, [("2023-03-10", 40), ("2024-03-10", 50)])
    current = {"start": "2024-01-01", "end": "2024-03-31"}
    previous = {"start": "2023-01-01", "end": "2023-03-31"}

    result = _compare(model, current, previous, time_grains={"order_date": "month"})

    assert _rows(result) == [("2024-03-01", "2023-03-01", 50, 40, 10, 0.25)]


def test_order_by_and_limit_apply_to_the_matched_rows(con):
    rows = [
        ("2024-01-01", 10),
        ("2024-01-02", 20),
        ("2024-01-03", 30),
        ("2024-02-01", 15),
        ("2024-02-02", 60),
        ("2024-02-03", 31),
    ]
    model = _model(con, rows)
    top = _compare(model, FEB, JAN, "day", order_by=[("revenue_delta", "desc")], limit=2)
    assert _rows(top) == [
        ("2024-02-02", "2024-01-02", 60, 20, 40, 2),
        ("2024-02-01", "2024-01-01", 15, 10, 5, 0.5),
    ]
    latest = _compare(
        model, FEB, JAN, "day", order_by=[("orders.order_date_previous", "desc")], limit=1
    )
    assert _rows(latest) == [("2024-02-03", "2024-01-03", 31, 30, 1, 0.0333)]


def test_no_previous_date_column_unless_grouped_by_the_compared_time_dimension(con):
    model = _model(con, [("2024-01-05", 70, "US"), ("2024-02-05", 60, "APAC")])
    result = _compare(model, FEB, JAN, dimensions=["region"], order_by=[("region", "asc")])

    assert "order_date_previous" not in result.execute().columns
    assert _rows(result) == [("APAC", 60, None, 60, None), ("US", None, 70, -70, -1)]
