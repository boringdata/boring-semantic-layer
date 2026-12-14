import ibis
import pandas as pd
import pytest

from boring_semantic_layer import to_semantic_table
from boring_semantic_layer._xorq import ibis as xibis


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
    """Postgres compiles .all(...) totals to MIN() carries or OVER (), never FIRST() (#281).

    A Sum total (Tier 2) is a window over the base rows carried through the
    GROUP BY with MIN(); a Count total (Tier 1) re-sums the per-group counts
    with OVER () after the GROUP BY.
    """
    from boring_semantic_layer import from_config
    from boring_semantic_layer._xorq import ibis as xibis

    tbl = ibis.table({"phase": "string", "target_cells": "int64"}, name="target_phase_cells")
    models = from_config(
        {
            "target_phase_cells": {
                "table": "target_phase_cells",
                "dimensions": {"phase": "_.phase"},
                "measures": {
                    "target_cells": "_.target_cells.sum()",
                    "phase_rows": "_.count()",
                },
                "calculated_measures": {
                    "pct_of_all_target_cells": "_.target_cells / _.all(_.target_cells) * 100",
                    "pct_of_all_rows": "_.phase_rows / _.all(_.phase_rows) * 100",
                },
            }
        },
        tables={"target_phase_cells": tbl},
    )
    # Tier 2 (Sum): pre-agg SUM(...) OVER () carried via MIN(), never FIRST()
    q_tier2 = models["target_phase_cells"].query(
        dimensions=("phase",), measures=("pct_of_all_target_cells",)
    )
    sql_tier2 = xibis.to_sql(q_tier2.to_untagged(), dialect="postgres")
    assert "FIRST(" not in sql_tier2.upper()
    assert "MIN(" in sql_tier2.upper()

    # Tier 1 (Count): post-agg SUM(...) OVER (), no MIN() and no FIRST()
    q_tier1 = models["target_phase_cells"].query(
        dimensions=("phase",), measures=("pct_of_all_rows",)
    )
    sql_tier1 = xibis.to_sql(q_tier1.to_untagged(), dialect="postgres")
    assert "FIRST(" not in sql_tier1.upper()
    assert "MIN(" not in sql_tier1.upper()
    assert "OVER" in sql_tier1.upper()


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
    """Grouped .all() totals are right for every reduction.

    Count, CountStar, Min, Max, Any and All use post-agg OVER (); Sum and
    Mean use the pre-agg window.
    """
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


def test_all_totals_nested_inline_reduction_is_idempotent():
    """t.all(t.all(<inline reduction>)) is the same total, not a nested window."""
    con = ibis.duckdb.connect(":memory:")
    df = pd.DataFrame({"grp": [1, 1, 2, 3, None], "val": [10, 20, None, 5, 30]})
    tbl = con.create_table("nested_inline_all", df)

    model = (
        to_semantic_table(tbl, "nested_inline_all")
        .with_dimensions(grp=lambda t: t.grp)
        .with_measures(n=lambda t: t.val.count())
        .with_measures(
            once=lambda t: t.all(t.val.count()),
            twice=lambda t: t.all(t.all(t.val.count())),
            named=lambda t: t.all(t.all(t.n)),
        )
    )
    out = model.group_by("grp").aggregate("once", "twice", "named").execute()
    assert (out["once"] == 4).all()
    assert (out["twice"] == 4).all()
    assert (out["named"] == 4).all()


@pytest.mark.parametrize(
    "make",
    [
        pytest.param(
            lambda t: t.all(t.v.count().over(xibis.window(rows=(-1, -1)))), id="framed_count"
        ),
        pytest.param(lambda t: t.all(t.g.lag().over(xibis.window())), id="lag"),
    ],
)
def test_all_totals_rejects_windows_that_are_not_totals(make):
    """A framed count or a lag inside t.all() is not a whole-table total.

    Returning it unchanged gave per-row values ([3, 3, 3] for a count over
    one preceding row, [NULL, 1, 2] for a lag); like main, it must fail.
    """
    con = ibis.duckdb.connect(":memory:")
    tbl = con.create_table("not_totals", pd.DataFrame({"g": [1, 2, 3], "v": [10, 20, 30]}))
    model = (
        to_semantic_table(tbl, "not_totals").with_dimensions(g=lambda t: t.g).with_measures(x=make)
    )
    with pytest.raises(Exception):  # noqa: B017 - the backend's own error, as on main
        model.group_by("g").aggregate("x").execute()


def test_all_totals_ungrouped():
    """Ungrouped t.all(t.m) equals the measure itself for Sum, Mean and Count."""
    con = ibis.duckdb.connect(":memory:")
    df = pd.DataFrame({"val": [10, 20, 30]})
    tbl = con.create_table("ungrouped_all", df)

    model = (
        to_semantic_table(tbl, "ungrouped_all")
        .with_measures(
            total_val=lambda t: t.val.sum(),
            avg_val=lambda t: t.val.mean(),
            rows=lambda t: t.count(),
        )
        .with_measures(
            sum_ratio=lambda t: t.total_val / t.all(t.total_val),
            mean_ratio=lambda t: t.avg_val / t.all(t.avg_val),
            count_ratio=lambda t: t.rows / t.all(t.rows),
        )
    )
    out = model.aggregate("sum_ratio", "mean_ratio", "count_ratio").execute()
    assert pytest.approx(out["sum_ratio"].iloc[0]) == 1.0
    assert pytest.approx(out["mean_ratio"].iloc[0]) == 1.0
    assert pytest.approx(out["count_ratio"].iloc[0]) == 1.0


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


def _connect(backend):
    return ibis.duckdb.connect(":memory:") if backend == "duckdb" else ibis.sqlite.connect()


@pytest.mark.parametrize("backend", ["duckdb", "sqlite"])
@pytest.mark.parametrize("col_type", ["DOUBLE", "BIGINT"])
def test_all_totals_sum_and_mean_do_not_cancel_across_groups(backend, col_type):
    """Grouped Sum / Mean totals equal SUM / AVG over the base rows.

    Re-summing per-group partial sums cancels ``1e16 + 1`` against
    ``-1e16`` (DOUBLE total 0; a BIGINT mean whose numerator is summed
    as float64 gives mean 0), turning shares into +-inf or NULL, so Sum
    and Mean totals stay on the pre-aggregation window path.
    """
    con = _connect(backend)
    con.raw_sql(f"CREATE TABLE cancel (g INTEGER, v {col_type})")
    con.raw_sql("INSERT INTO cancel VALUES (1, 10000000000000000), (2, -10000000000000000), (1, 1)")
    [(base_sum, base_avg)] = con.raw_sql("SELECT SUM(v), AVG(v) FROM cancel").fetchall()
    group_stats = {
        g: (s_, a_)
        for g, s_, a_ in con.raw_sql("SELECT g, SUM(v), AVG(v) FROM cancel GROUP BY g").fetchall()
    }
    assert base_sum == 1  # the fixture only bites if the base total is not 0

    model = (
        to_semantic_table(con.table("cancel"), "cancel")
        .with_dimensions(g=lambda t: t.g)
        .with_measures(v_sum=lambda t: t.v.sum(), v_mean=lambda t: t.v.mean())
        .with_measures(
            all_sum=lambda t: t.all(t.v_sum),
            all_mean=lambda t: t.all(t.v_mean),
            share=lambda t: t.v_sum / t.all(t.v_sum),
            mean_ratio=lambda t: t.v_mean / t.all(t.v_mean),
        )
    )
    out = (
        model.group_by("g")
        .aggregate("all_sum", "all_mean", "share", "mean_ratio")
        .order_by("g")
        .execute()
    )
    assert out["all_sum"].tolist() == [base_sum, base_sum]
    assert out["all_mean"].tolist() == pytest.approx([base_avg, base_avg])
    assert out["share"].tolist() == pytest.approx(
        [group_stats[1][0] / base_sum, group_stats[2][0] / base_sum]
    )
    assert out["mean_ratio"].tolist() == pytest.approx(
        [group_stats[1][1] / base_avg, group_stats[2][1] / base_avg]
    )


@pytest.mark.parametrize("backend", ["duckdb", "sqlite"])
def test_all_totals_mean_hidden_columns_keep_user_measures(backend):
    """User measures named like internal Mean columns, in any case, never change a Mean total."""
    con = _connect(backend)
    con.raw_sql("CREATE TABLE mean_collide (g VARCHAR, v BIGINT, keep BOOLEAN)")
    con.raw_sql("INSERT INTO mean_collide VALUES ('a', 1, true), ('a', 2, false), ('b', 3, NULL)")
    [(kept_avg, all_avg)] = con.raw_sql(
        "SELECT AVG(v) FILTER (WHERE keep), AVG(v) FROM mean_collide"
    ).fetchall()
    per_group = con.raw_sql(
        "SELECT g, MAX(v), MIN(v) FROM mean_collide GROUP BY g ORDER BY g"
    ).fetchall()

    model = (
        to_semantic_table(con.table("mean_collide"), "mean_collide")
        .with_dimensions(g=lambda t: t.g)
        .with_measures(
            a=lambda t: t.v.mean(where=t.keep),
            b=lambda t: t.v.mean(),
            __bsl_mean_sum_a=lambda t: t.v.max(),
            __BSL_MEAN_CNT_B=lambda t: t.v.min(),
        )
        .with_measures(
            c=lambda t: t["__bsl_mean_sum_a"] + t.all(t.a),
            all_b=lambda t: t.all(t.b),
        )
    )
    out = (
        model.group_by("g")
        .aggregate("c", "all_b", "__bsl_mean_sum_a", "__BSL_MEAN_CNT_B")
        .order_by("g")
        .execute()
    )
    assert out["__bsl_mean_sum_a"].tolist() == [mx for _, mx, _ in per_group]
    assert out["__BSL_MEAN_CNT_B"].tolist() == [mn for _, _, mn in per_group]
    assert out["c"].tolist() == pytest.approx([mx + kept_avg for _, mx, _ in per_group])
    assert out["all_b"].tolist() == pytest.approx([all_avg, all_avg])
    assert list(out.columns) == ["g", "c", "all_b", "__bsl_mean_sum_a", "__BSL_MEAN_CNT_B"]


def test_all_totals_integer_mean_sqlite_does_not_overflow():
    """Integer Mean totals use the base-row AVG, so SQLite's ``SUM(integer)`` cannot overflow."""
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


def test_all_totals_resummed_count_totals_keep_bigint_on_postgres():
    """Re-summed count totals are cast back to BIGINT on Postgres; Sum / Mean are not re-summed.

    Postgres types ``SUM(bigint) OVER ()`` as ``numeric``, while ibis keeps
    typing the total as int64, so ``total & 1`` would fail with
    ``operator does not exist: numeric & integer``. Sum and Mean totals
    are windows over the base rows carried with ``MIN()``.
    """
    import re

    from boring_semantic_layer._xorq import ibis as xibis

    tbl = ibis.table({"g": "string", "v": "int32"}, name="int_totals")
    model = (
        to_semantic_table(tbl, "int_totals")
        .with_dimensions(g=lambda t: t.g)
        .with_measures(
            n=lambda t: t.count(),
            nv=lambda t: t.v.count(),
            s=lambda t: t.v.sum(),
            m=lambda t: t.v.mean(),
        )
        .with_measures(
            all_n=lambda t: t.all(t.n),
            all_nv=lambda t: t.all(t.nv),
            all_s=lambda t: t.all(t.s),
            all_m=lambda t: t.all(t.m),
        )
    )
    expr = model.group_by("g").aggregate("all_n", "all_nv", "all_s", "all_m").to_untagged()
    schema = expr.schema()
    assert schema["all_n"].is_int64()
    assert schema["all_nv"].is_int64()
    assert schema["all_s"].is_int64()
    assert schema["all_m"].is_float64()

    sql = " ".join(xibis.to_sql(expr, dialect="postgres").split())
    window = r"OVER \(ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING\)"
    for col in ("n", "nv"):
        cast = rf'CAST\(SUM\("\w+"\."{col}"\) {window} AS BIGINT\)'
        assert re.search(cast, sql), f"no BIGINT cast of the re-summed {col!r}: {sql}"
    for col, fn in (("s", "SUM"), ("m", "AVG")):
        assert re.search(rf'{fn}\("\w+"\."v"\) {window} AS "__bsl_totals__{col}"', sql), sql
        assert re.search(rf'MIN\("\w+"\."__bsl_totals__{col}"\)', sql), sql
    assert not re.search(r'SUM\("\w+"\."[sm]"\) OVER', sql), sql
    assert "__bsl_mean" not in sql
    assert "FIRST(" not in sql.upper()


@pytest.mark.parametrize(
    ("backend", "col_type", "rows"),
    [
        # DuckDB widens SUM(BIGINT / UBIGINT) to HUGEINT; a cast back to the
        # column type would fail with "INT128 ... out of range".
        ("duckdb", "BIGINT", "(1, 5000000000000000000), (2, 5000000000000000000)"),
        ("duckdb", "UBIGINT", "(1, 10000000000000000000), (2, 10000000000000000000)"),
        # SQLite SUM(integer) raises "integer overflow" when per-group sums
        # are re-summed in group order (B + B) instead of row order.
        (
            "sqlite",
            "INTEGER",
            "(1, 5000000000000000000), (3, -5000000000000000000), (2, 5000000000000000000)",
        ),
    ],
)
def test_all_totals_integer_sum_matches_native_sum(backend, col_type, rows):
    """Grouped integer Sum totals equal the native SUM over the base rows."""
    con = _connect(backend)
    con.raw_sql(f"CREATE TABLE big_sum (g INTEGER, v {col_type})")
    con.raw_sql(f"INSERT INTO big_sum VALUES {rows}")
    [(native_sum,)] = con.raw_sql("SELECT SUM(v) FROM big_sum").fetchall()
    group_sums = dict(con.raw_sql("SELECT g, SUM(v) FROM big_sum GROUP BY g").fetchall())

    model = (
        to_semantic_table(con.table("big_sum"), "big_sum")
        .with_dimensions(g=lambda t: t.g)
        .with_measures(s=lambda t: t.v.sum())
        .with_measures(all_s=lambda t: t.all(t.s), share=lambda t: t.s / t.all(t.s))
    )
    out = model.group_by("g").aggregate("all_s", "share").order_by("g").execute()
    assert [int(x) for x in out["all_s"]] == [native_sum] * len(group_sums)
    assert out["share"].tolist() == pytest.approx(
        [float(group_sums[g]) / float(native_sum) for g in sorted(group_sums)]
    )


def _sql_without_casts(node):
    """``node``'s SQL with every CAST unwrapped, however deeply nested."""
    from sqlglot import exp

    node = node.copy()
    while (cast := node.find(exp.Cast)) is not None:
        if cast is node:
            node = cast.this
        else:
            cast.replace(cast.this)
    return node.sql()


def _datafusion_module():
    for name in ("xorq_datafusion", "datafusion"):
        try:
            return __import__(name)
        except ImportError:
            continue
    return None


@pytest.mark.parametrize("dtype", ["int32", "int64", "uint64", "float64", "boolean"])
def test_all_totals_sum_and_mean_together_compile_without_duplicate_aggregates(dtype):
    """``all(sum(v))`` and ``all(mean(v))`` together run on DataFusion.

    DataFusion rejects a projection whose aggregates share an unqualified
    name (``SUM(v)`` next to ``SUM(CAST(v AS DOUBLE))`` are both
    ``sum(t1.v)``), so no SELECT may repeat an aggregate up to casts.
    Executes on DataFusion when it is installed.
    """
    import pyarrow as pa
    import sqlglot
    from sqlglot import exp

    from boring_semantic_layer._xorq import ibis as xibis

    tbl = ibis.table({"g": "int32", "v": dtype}, name="typed")
    model = (
        to_semantic_table(tbl, "typed")
        .with_dimensions(g=lambda t: t.g)
        .with_measures(s=lambda t: t.v.sum(), a=lambda t: t.v.mean())
        .with_measures(all_s=lambda t: t.all(t.s), all_a=lambda t: t.all(t.a))
    )
    expr = model.group_by("g").aggregate("all_s", "all_a").order_by("g").to_untagged()
    sql = str(xibis.to_sql(expr, dialect="datafusion"))

    for select in sqlglot.parse_one(sql, read="postgres").find_all(exp.Select):
        aggs = [
            _sql_without_casts(agg)
            for proj in select.expressions
            for agg in proj.find_all(exp.AggFunc)
            if agg.find_ancestor(exp.Select) is select and not agg.find_ancestor(exp.Window)
        ]
        assert len(aggs) == len(set(aggs)), f"duplicate aggregates {aggs} in: {sql}"

    df_mod = _datafusion_module()
    if df_mod is None:
        return
    ctx = df_mod.SessionContext()
    values = [True, False, True, None] if dtype == "boolean" else [1, 2, 6, None]
    arrow = pa.table({"g": [1, 1, 2, 3], "v": values}, schema=tbl.schema().to_pyarrow())
    ctx.register_record_batches("typed", [arrow.to_batches()])
    result = ctx.sql(sql).to_pylist()
    expected_sum, expected_mean = (2, 2 / 3) if dtype == "boolean" else (9, 3.0)
    assert [r["all_s"] for r in result] == [expected_sum] * 3
    assert [r["all_a"] for r in result] == pytest.approx([expected_mean] * 3)


@pytest.mark.parametrize("backend", ["duckdb", "sqlite"])
def test_all_totals_count_of_empty_ungrouped_input_is_zero(backend):
    """An ungrouped count total over no rows is 0, like COUNT itself."""
    con = _connect(backend)
    tbl = con.create_table("empty_count_all", pd.DataFrame({"k": [1, 2], "val": [10, None]}))

    model = (
        to_semantic_table(tbl, "empty_count_all")
        .with_measures(n=lambda t: t.val.count(), rows=lambda t: t.count())
        .with_measures(all_n=lambda t: t.all(t.n), all_rows=lambda t: t.all(t.rows))
    )
    out = model.filter(lambda t: t.k < 0).aggregate("all_n", "all_rows").execute()
    assert out["all_n"].tolist() == [0]
    assert out["all_rows"].tolist() == [0]


def test_all_totals_string_min_max_keep_sqlite_collation():
    """String min/max totals follow the column's collation (SQLite NOCASE)."""
    con = ibis.sqlite.connect()
    con.raw_sql("CREATE TABLE collated (g INTEGER, v TEXT COLLATE NOCASE)")
    con.raw_sql("INSERT INTO collated VALUES (1, 'a'), (2, 'Z')")
    native = con.raw_sql("SELECT MIN(v), MAX(v) FROM collated").fetchall()
    assert native == [("a", "Z")]

    model = (
        to_semantic_table(con.table("collated"), "collated")
        .with_dimensions(g=lambda t: t.g)
        .with_measures(lo=lambda t: t.v.min(), hi=lambda t: t.v.max())
        .with_measures(low=lambda t: t.all(t.lo), high=lambda t: t.all(t.hi))
    )
    out = model.group_by("g").aggregate("low", "high").execute()
    assert out["low"].tolist() == ["a", "a"]
    assert out["high"].tolist() == ["Z", "Z"]


def test_all_totals_date_min_max_keep_sqlite_collation():
    """Date min/max totals follow the column's collation (SQLite stores dates as text)."""
    con = ibis.sqlite.connect()
    con.con.create_collation("reverse", lambda a, b: (a < b) - (a > b))
    con.raw_sql("CREATE TABLE collated_dates (g INTEGER, v DATE COLLATE reverse)")
    con.raw_sql("INSERT INTO collated_dates VALUES (1, '2024-01-01'), (2, '2024-02-01')")
    native = con.raw_sql("SELECT MIN(v), MAX(v) FROM collated_dates").fetchall()
    assert native == [("2024-02-01", "2024-01-01")]

    model = (
        to_semantic_table(con.table("collated_dates"), "collated_dates")
        .with_dimensions(g=lambda t: t.g)
        .with_measures(lo=lambda t: t.v.min(), hi=lambda t: t.v.max())
        .with_measures(low=lambda t: t.all(t.lo), high=lambda t: t.all(t.hi))
    )
    out = model.group_by("g").aggregate("low", "high").execute()
    assert [str(v)[:10] for v in out["low"]] == ["2024-02-01", "2024-02-01"]
    assert [str(v)[:10] for v in out["high"]] == ["2024-01-01", "2024-01-01"]


def test_all_totals_json_min_max_keep_sqlite_collation():
    """JSON min/max totals follow the column's collation, like native SQLite."""
    con = ibis.sqlite.connect()
    con.raw_sql("CREATE TABLE collated_json (g INTEGER, v JSON COLLATE NOCASE)")
    con.raw_sql("""INSERT INTO collated_json VALUES (1, '"a"'), (2, '"Z"')""")
    native = con.raw_sql("SELECT MIN(v), MAX(v) FROM collated_json").fetchall()
    assert native == [('"a"', '"Z"')]

    model = (
        to_semantic_table(con.table("collated_json"), "collated_json")
        .with_dimensions(g=lambda t: t.g)
        .with_measures(lo=lambda t: t.v.min(), hi=lambda t: t.v.max())
        .with_measures(low=lambda t: t.all(t.lo), high=lambda t: t.all(t.hi))
    )
    out = model.group_by("g").aggregate("low", "high").execute()
    # Plain ibis decodes the JSON strings; xorq returns them as JSON text.
    assert [str(v).strip('"') for v in out["low"]] == ["a", "a"]
    assert [str(v).strip('"') for v in out["high"]] == ["Z", "Z"]
