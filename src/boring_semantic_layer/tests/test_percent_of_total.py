import ibis
import pandas as pd
import pytest

from boring_semantic_layer import to_semantic_table


def test_percent_of_total_grand_total():
    con = ibis.duckdb.connect(":memory:")
    flights = pd.DataFrame({"carrier": ["AA", "AA", "UA", "DL", "DL", "DL"]})
    carriers = pd.DataFrame(
        {"code": ["AA", "UA", "DL"], "nickname": ["American", "United", "Delta"]},
    )
    f_tbl = con.create_table("flights", flights)
    c_tbl = con.create_table("carriers", carriers)

    flights_st = to_semantic_table(f_tbl, "flights").with_measures(
        flight_count=lambda t: t.count(),
    )
    carriers_st = to_semantic_table(c_tbl, "carriers").with_dimensions(
        code=lambda t: t.code,
        nickname=lambda t: t.nickname,
    )

    joined = (
        flights_st.join_many(carriers_st, lambda f, c: f.carrier == c.code)
        .with_dimensions(nickname=lambda t: t.nickname)
        .with_measures(
            percent_of_total=lambda t: t["flights.flight_count"] / t.all(t["flights.flight_count"]),
        )
    )

    df = joined.group_by("nickname").aggregate("percent_of_total").order_by("nickname").execute()

    expected = {"American": 2 / 6, "Delta": 3 / 6, "United": 1 / 6}
    got = dict(zip(df.nickname, df.percent_of_total, strict=False))
    for k, v in expected.items():
        assert pytest.approx(v) == got[k]
    assert pytest.approx(sum(got.values())) == 1.0


def test_all_totals_postgres_avoids_first_aggregate():
    """Postgres dialect compiles .all(...) totals to MIN/BOOL_OR, never FIRST() (#281)."""
    from boring_semantic_layer import from_config
    from boring_semantic_layer._xorq import ibis as xibis

    tbl = ibis.table({"phase": "string", "target_cells": "int64"}, name="target_phase_cells")
    models = from_config(
        {
            "target_phase_cells": {
                "table": "target_phase_cells",
                "dimensions": {"phase": "_.phase"},
                "measures": {"target_cells": "_.target_cells.sum()"},
                "calculated_measures": {
                    "pct_of_all_target_cells": "_.target_cells / _.all(_.target_cells) * 100"
                },
            }
        },
        tables={"target_phase_cells": tbl},
    )
    q = models["target_phase_cells"].query(
        dimensions=("phase",), measures=("pct_of_all_target_cells",)
    )
    sql = xibis.to_sql(q.to_untagged(), dialect="postgres")
    assert "FIRST(" not in sql.upper()
    assert "MIN(" in sql.upper()


def test_all_totals_boolean_measure_postgres_uses_bool_or():
    """Boolean measures referenced via t.all(...) compile to BOOL_OR, never FIRST() or MIN()."""
    from boring_semantic_layer._xorq import ibis as xibis

    tbl = ibis.table({"phase": "string", "flag": "boolean"}, name="phase_flags")
    model = (
        to_semantic_table(tbl, name="phase_flags")
        .with_dimensions(phase=lambda t: t.phase)
        .with_measures(any_flag=lambda t: t.flag.any())
        .with_measures(same_as_global=lambda t: t.any_flag == t.all(t.any_flag))
    )
    sql = xibis.to_sql(
        model.group_by("phase").aggregate("same_as_global").to_untagged(), dialect="postgres"
    )
    assert "FIRST(" not in sql.upper()
    assert "BOOL_OR(" in sql.upper()
