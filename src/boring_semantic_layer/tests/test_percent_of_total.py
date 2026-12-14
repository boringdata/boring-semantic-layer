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
    """Postgres dialect compiles Tier 1 .all(...) totals to OVER () and Tier 2 to MIN(), never FIRST() (#281)."""
    from boring_semantic_layer import from_config
    from boring_semantic_layer._xorq import ibis as xibis

    tbl = ibis.table(
        {"phase": "string", "target_cells": "int64", "user_id": "string"},
        name="target_phase_cells",
    )
    models = from_config(
        {
            "target_phase_cells": {
                "table": "target_phase_cells",
                "dimensions": {"phase": "_.phase"},
                "measures": {
                    "target_cells": "_.target_cells.sum()",
                    "unique_users": "_.user_id.nunique()",
                },
                "calculated_measures": {
                    "pct_of_all_target_cells": "_.target_cells / _.all(_.target_cells) * 100",
                    "pct_of_all_users": "_.unique_users / _.all(_.unique_users) * 100",
                },
            }
        },
        tables={"target_phase_cells": tbl},
    )
    # Tier 1 (Sum): post-agg SUM(...) OVER (), no MIN() and no FIRST()
    q_tier1 = models["target_phase_cells"].query(
        dimensions=("phase",), measures=("pct_of_all_target_cells",)
    )
    sql_tier1 = xibis.to_sql(q_tier1.to_untagged(), dialect="postgres")
    assert "FIRST(" not in sql_tier1.upper()
    assert "MIN(" not in sql_tier1.upper()
    assert "OVER" in sql_tier1.upper()

    # Tier 2 (CountDistinct): pre-agg OVER () carried via MIN(), never FIRST()
    q_tier2 = models["target_phase_cells"].query(
        dimensions=("phase",), measures=("pct_of_all_users",)
    )
    sql_tier2 = xibis.to_sql(q_tier2.to_untagged(), dialect="postgres")
    assert "FIRST(" not in sql_tier2.upper()
    assert "MIN(" in sql_tier2.upper()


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


def test_all_totals_decomposable_agg_ops():
    """Tier 1 post-agg OVER () supports Sum, Count, CountStar, Min, Max, Any, All, and Mean."""
    con = ibis.duckdb.connect(":memory:")
    df = pd.DataFrame(
        {
            "grp": ["A", "A", "B"],
            "val": [10, 20, 30],  # A mean=15, B mean=30; global weighted mean=20 (not 22.5)
            "flag_any": [False, True, False],
            "flag_all": [True, True, False],
        }
    )
    tbl = con.create_table("decomposable_tbl", df)

    model = (
        to_semantic_table(tbl, "decomposable_tbl")
        .with_dimensions(grp=lambda t: t.grp)
        .with_measures(
            val_sum=lambda t: t.val.sum(),
            row_cnt=lambda t: t.count(),
            val_cnt=lambda t: t.val.count(),
            val_min=lambda t: t.val.min(),
            val_max=lambda t: t.val.max(),
            any_f=lambda t: t.flag_any.any(),
            all_f=lambda t: t.flag_all.all(),
            val_mean=lambda t: t.val.mean(),
        )
        .with_measures(
            all_sum=lambda t: t.all(t.val_sum),
            all_row_cnt=lambda t: t.all(t.row_cnt),
            all_val_cnt=lambda t: t.all(t.val_cnt),
            all_min=lambda t: t.all(t.val_min),
            all_max=lambda t: t.all(t.val_max),
            all_any=lambda t: t.all(t.any_f),
            all_all=lambda t: t.all(t.all_f),
            all_mean=lambda t: t.all(t.val_mean),
            mean_ratio=lambda t: t.val_mean / t.all(t.val_mean),
        )
    )

    out = (
        model.group_by("grp")
        .aggregate(
            "all_sum",
            "all_row_cnt",
            "all_val_cnt",
            "all_min",
            "all_max",
            "all_any",
            "all_all",
            "all_mean",
            "mean_ratio",
        )
        .order_by("grp")
        .execute()
    )
    # Hidden __bsl_mean_* columns must be pruned from output.
    assert not any(c.startswith("__bsl_mean_") for c in out.columns)
    assert not any(c.startswith("__bsl_totals__") for c in out.columns)

    assert (out["all_sum"] == 60).all()
    assert (out["all_row_cnt"] == 3).all()
    assert (out["all_val_cnt"] == 3).all()
    assert (out["all_min"] == 10).all()
    assert (out["all_max"] == 30).all()
    assert (out["all_any"]).all()
    assert not (out["all_all"]).any()
    assert pytest.approx(out["all_mean"].tolist()) == [20.0, 20.0]
    assert pytest.approx(out["mean_ratio"].tolist()) == [15.0 / 20.0, 30.0 / 20.0]


def test_all_totals_nested_idempotent():
    """Nested t.all(t.all(t.m)) is idempotent and returns the same global total."""
    con = ibis.duckdb.connect(":memory:")
    df = pd.DataFrame({"grp": ["A", "A", "B"], "val": [10, 20, 30]})
    tbl = con.create_table("nested_all", df)

    model = (
        to_semantic_table(tbl, "nested_all")
        .with_dimensions(grp=lambda t: t.grp)
        .with_measures(total_val=lambda t: t.val.sum())
        .with_measures(
            nested_total=lambda t: t.all(t.all(t.total_val)),
            nested_expr=lambda t: t.all(t.all(t.total_val) * 2),
        )
    )
    out = model.group_by("grp").aggregate("nested_total", "nested_expr").execute()
    assert (out["nested_total"] == 60).all()
    assert (out["nested_expr"] == 120).all()


def test_all_totals_ungrouped():
    """Ungrouped t.all(t.m) works for both Sum/Count and Mean without OVER()."""
    con = ibis.duckdb.connect(":memory:")
    df = pd.DataFrame({"val": [10, 20, 30]})
    tbl = con.create_table("ungrouped_all", df)

    model = (
        to_semantic_table(tbl, "ungrouped_all")
        .with_measures(
            total_val=lambda t: t.val.sum(),
            avg_val=lambda t: t.val.mean(),
        )
        .with_measures(
            sum_ratio=lambda t: t.total_val / t.all(t.total_val),
            mean_ratio=lambda t: t.avg_val / t.all(t.avg_val),
        )
    )
    out = model.aggregate("sum_ratio", "mean_ratio").execute()
    assert pytest.approx(out["sum_ratio"].iloc[0]) == 1.0
    assert pytest.approx(out["mean_ratio"].iloc[0]) == 1.0


def test_all_totals_decimal_mean_keeps_mean_dtype():
    """A grouped decimal Mean total stays decimal and keeps its exact ratio."""
    con = ibis.duckdb.connect(":memory:")
    df = pd.DataFrame({"grp": ["A", "A", "B", "B", "B"], "val": [1.00, 2.00, 2.00, 0.01, 5.13]})
    tbl = con.create_table("decimal_mean", df)
    tbl = tbl.mutate(val=tbl.val.cast("decimal(10, 2)"))

    model = (
        to_semantic_table(tbl, "decimal_mean")
        .with_dimensions(grp=lambda t: t.grp)
        .with_measures(avg_val=lambda t: t.val.mean())
        .with_measures(
            all_avg=lambda t: t.all(t.avg_val),
            avg_ratio=lambda t: t.avg_val / t.all(t.avg_val),
        )
    )
    grouped = model.group_by("grp").aggregate("all_avg", "avg_ratio").order_by("grp")
    ungrouped = model.aggregate("all_avg")
    assert grouped.to_untagged().schema()["all_avg"].is_decimal()
    assert grouped.to_untagged().schema()["all_avg"] == ungrouped.to_untagged().schema()["all_avg"]
    out = grouped.execute()
    expected = ungrouped.execute()["all_avg"].iloc[0]
    assert out["all_avg"].tolist() == [expected, expected]
    # Grand mean is 10.14 / 5 = 2.028 (not rounded to the decimal scale).
    assert pytest.approx(out["avg_ratio"].tolist()) == [1.5 / 2.028, 2.38 / 2.028]


def test_all_totals_null_groups_and_filtered_reductions():
    """NULL group keys and filtered reductions (where=...) are included accurately in totals."""
    con = ibis.duckdb.connect(":memory:")
    df = pd.DataFrame(
        {
            "grp": ["A", "A", None, "B"],
            "val": [10, 20, 30, 40],
            "keep": [True, False, True, True],
        }
    )
    tbl = con.create_table("null_filtered", df)

    model = (
        to_semantic_table(tbl, "null_filtered")
        .with_dimensions(grp=lambda t: t.grp)
        .with_measures(
            kept_sum=lambda t: t.val.sum(where=t.keep),
            kept_mean=lambda t: t.val.mean(where=t.keep),
        )
        .with_measures(
            kept_sum_share=lambda t: t.kept_sum / t.all(t.kept_sum),
            kept_mean_total=lambda t: t.all(t.kept_mean),
        )
    )
    out = model.group_by("grp").aggregate("kept_sum", "kept_sum_share", "kept_mean_total").execute()
    # Kept rows: 10 (A), 30 (None), 40 (B) -> sum=80, mean=80/3
    assert pytest.approx(out["kept_sum_share"].sum()) == 1.0
    assert pytest.approx(out["kept_mean_total"].iloc[0]) == 80.0 / 3.0


def test_all_totals_integer_division_dialects():
    """Integer division (e.g. count / all(count)) preserves float division across DuckDB/DataFusion/Postgres."""
    from boring_semantic_layer._xorq import ibis as xibis

    tbl = ibis.table({"grp": "string"}, name="int_div")
    model = (
        to_semantic_table(tbl, "int_div")
        .with_dimensions(grp=lambda t: t.grp)
        .with_measures(cnt=lambda t: t.count())
        .with_measures(share=lambda t: t.cnt / t.all(t.cnt))
    )
    expr = model.group_by("grp").aggregate("share").to_untagged()
    for dialect in ("postgres", "datafusion"):
        sql = xibis.to_sql(expr, dialect=dialect)
        assert "DOUBLE PRECISION" in sql.upper(), f"Expected float cast in {dialect}: {sql}"


def test_all_totals_float_sum_and_mean_do_not_cancel_across_groups():
    """Grouped float Sum / Mean totals equal SUM / AVG over the base rows.

    Re-summing per-group float subtotals cancels ``1e16 + 1.0`` against
    ``-1e16`` (total 0, mean 0, shares +-inf), so float totals stay on
    the pre-aggregation window path.
    """
    con = ibis.duckdb.connect(":memory:")
    con.raw_sql("CREATE TABLE float_cancel (g INTEGER, v DOUBLE)")
    con.raw_sql("INSERT INTO float_cancel VALUES (1, 1e16), (2, -1e16), (1, 1.0)")
    [(base_sum, base_avg)] = con.raw_sql("SELECT SUM(v), AVG(v) FROM float_cancel").fetchall()
    group_sums = dict(con.raw_sql("SELECT g, SUM(v) FROM float_cancel GROUP BY g").fetchall())
    assert base_sum == 1.0  # the fixture only bites if the base total is not 0

    model = (
        to_semantic_table(con.table("float_cancel"), "float_cancel")
        .with_dimensions(g=lambda t: t.g)
        .with_measures(v_sum=lambda t: t.v.sum(), v_mean=lambda t: t.v.mean())
        .with_measures(
            all_sum=lambda t: t.all(t.v_sum),
            all_mean=lambda t: t.all(t.v_mean),
            share=lambda t: t.v_sum / t.all(t.v_sum),
        )
    )
    out = model.group_by("g").aggregate("all_sum", "all_mean", "share").order_by("g").execute()
    assert out["all_sum"].tolist() == [base_sum, base_sum]
    assert out["all_mean"].tolist() == pytest.approx([base_avg, base_avg])
    assert out["share"].tolist() == pytest.approx(
        [group_sums[1] / base_sum, group_sums[2] / base_sum]
    )


def test_all_totals_mean_hidden_columns_keep_user_measures():
    """Hidden Mean sum/count columns never replace or drop a user measure of the same name."""
    con = ibis.duckdb.connect(":memory:")
    con.raw_sql("CREATE TABLE mean_collide (g VARCHAR, v BIGINT, keep BOOLEAN)")
    con.raw_sql("INSERT INTO mean_collide VALUES ('a', 1, true), ('a', 2, false), ('b', 3, NULL)")
    [(kept_avg,)] = con.raw_sql("SELECT AVG(v) FILTER (WHERE keep) FROM mean_collide").fetchall()
    per_group = con.raw_sql(
        "SELECT g, MAX(v), MIN(v) FROM mean_collide GROUP BY g ORDER BY g"
    ).fetchall()

    model = (
        to_semantic_table(con.table("mean_collide"), "mean_collide")
        .with_dimensions(g=lambda t: t.g)
        .with_measures(
            a=lambda t: t.v.mean(where=t.keep),
            __bsl_mean_sum_a=lambda t: t.v.max(),
            __bsl_mean_cnt_a=lambda t: t.v.min(),
        )
        .with_measures(c=lambda t: t["__bsl_mean_sum_a"] + t.all(t.a))
    )
    out = (
        model.group_by("g")
        .aggregate("c", "__bsl_mean_sum_a", "__bsl_mean_cnt_a")
        .order_by("g")
        .execute()
    )
    assert out["__bsl_mean_sum_a"].tolist() == [mx for _, mx, _ in per_group]
    assert out["__bsl_mean_cnt_a"].tolist() == [mn for _, _, mn in per_group]
    assert out["c"].tolist() == pytest.approx([mx + kept_avg for _, mx, _ in per_group])
    assert list(out.columns) == ["g", "c", "__bsl_mean_sum_a", "__bsl_mean_cnt_a"]


def test_all_totals_integer_mean_sqlite_does_not_overflow():
    """Integer Mean totals sum float64 partials, so SQLite's ``SUM(integer)`` cannot overflow."""
    con = ibis.sqlite.connect()
    big = 5_000_000_000_000_000_000
    con.raw_sql("CREATE TABLE big_mean (g TEXT, v INTEGER, small INTEGER)")
    con.raw_sql(f"INSERT INTO big_mean VALUES ('a', {big}, 1), ('a', {big}, 2), ('b', {big}, 4)")
    [(avg_big, avg_small)] = con.raw_sql("SELECT AVG(v), AVG(small) FROM big_mean").fetchall()

    model = (
        to_semantic_table(con.table("big_mean"), "big_mean")
        .with_dimensions(g=lambda t: t.g)
        .with_measures(mean_big=lambda t: t.v.mean(), mean_small=lambda t: t.small.mean())
        .with_measures(
            all_big=lambda t: t.all(t.mean_big),
            all_small=lambda t: t.all(t.mean_small),
        )
    )
    out = model.group_by("g").aggregate("all_big", "all_small").order_by("g").execute()
    assert out["all_big"].tolist() == [avg_big, avg_big]
    assert out["all_small"].tolist() == [avg_small, avg_small]


def test_all_totals_resummed_integer_totals_keep_bigint_on_postgres():
    """Re-summed count / int32-sum / Mean-count totals are cast back to BIGINT on Postgres.

    Postgres types ``SUM(bigint) OVER ()`` as ``numeric``, while ibis keeps
    typing the total as int64, so ``total & 1`` would fail with
    ``operator does not exist: numeric & integer``.
    """
    import re

    from boring_semantic_layer._xorq import ibis as xibis

    tbl = ibis.table({"g": "string", "v": "int32"}, name="int_totals")
    model = (
        to_semantic_table(tbl, "int_totals")
        .with_dimensions(g=lambda t: t.g)
        .with_measures(n=lambda t: t.count(), s=lambda t: t.v.sum(), m=lambda t: t.v.mean())
        .with_measures(
            all_n=lambda t: t.all(t.n),
            all_s=lambda t: t.all(t.s),
            all_m=lambda t: t.all(t.m),
        )
    )
    expr = model.group_by("g").aggregate("all_n", "all_s", "all_m").to_untagged()
    schema = expr.schema()
    assert schema["all_n"].is_int64()
    assert schema["all_s"].is_int64()
    assert schema["all_m"].is_float64()

    sql = " ".join(xibis.to_sql(expr, dialect="postgres").split())
    window = r"OVER \(ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING\)"
    for col in ("n", "s", "__bsl_mean_cnt_m"):
        cast = rf'CAST\(SUM\("\w+"\."{col}"\) {window} AS BIGINT\)'
        assert re.search(cast, sql), f"no BIGINT cast of the re-summed {col!r}: {sql}"
    # The Mean numerator is summed as DOUBLE PRECISION, never as an integer.
    assert re.search(r'SUM\(CAST\("\w+"\."v" AS DOUBLE PRECISION\)\) AS "__bsl_mean_sum_m"', sql)
