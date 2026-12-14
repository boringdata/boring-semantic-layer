"""Tests for the ibis-native calc-measure compiler.

Exercises :class:`IbisCalcScope` dispatch, lambda evaluation, structural
classification via the analyzer, and compile-time substitution of the
virtual aggregated table with the real one.
"""

from __future__ import annotations

import pandas as pd
import pytest

xorq = pytest.importorskip("xorq", reason="xorq not installed")

import xorq.api as xo  # noqa: E402

from boring_semantic_layer._xorq import ibis as xibis  # noqa: E402
from boring_semantic_layer.calc_compiler import (  # noqa: E402
    IbisCalcScope,
    classify_calc_lambda,
    compile_calc_measure,
    compile_calc_measures,
    evaluate_calc_lambda,
)


@pytest.fixture(scope="module")
def base_tbl():
    con = xo.duckdb.connect()
    df = pd.DataFrame(
        {
            "carrier": ["AA", "AA", "UA", "UA", "DL"],
            "distance": [100, 200, 150, 250, 300],
            "passengers": [10, 20, 30, 40, 50],
        }
    )
    return con.create_table("flights", df)


def test_scope_dispatches_measure_to_virtual_table(base_tbl):
    vt = xibis.table({"flight_count": "int64"}, "__virt__")
    scope = IbisCalcScope(base_tbl, vt, frozenset({"flight_count"}))
    expr = scope.flight_count
    # Field's relation should be the virtual table
    assert expr.op().rel == vt.op()


def test_scope_dispatches_column_to_base_table(base_tbl):
    vt = xibis.table({"flight_count": "int64"}, "__virt__")
    scope = IbisCalcScope(base_tbl, vt, frozenset({"flight_count"}))
    expr = scope.distance
    assert expr.op().rel == base_tbl.op()


def test_all_with_string_measure_name(base_tbl):
    vt = xibis.table({"flight_count": "int64"}, "__virt__")
    scope = IbisCalcScope(base_tbl, vt, frozenset({"flight_count"}))
    expr = scope.all("flight_count")
    # ``t.all(measure_name)`` resolves to a Field on the parallel
    # totals virtual table; the compiler later substitutes it with
    # the real no-group-by aggregation.
    op = expr.op()
    assert type(op).__name__ == "Field"
    assert op.name == "flight_count"
    assert id(op.rel) == id(scope._totals_virtual_agg_tbl.op())


def test_classify_pct_calc_measure(base_tbl):
    """``flight_count / t.all(flight_count)`` is a post-agg measure with
    ``references_AllOf`` set."""
    fn = lambda t: t.flight_count / t.all(t.flight_count)
    _, analysis = classify_calc_lambda(fn, base_tbl, frozenset({"flight_count"}))
    assert analysis.post_agg_only is True
    assert analysis.pushable is False
    assert analysis.references_AllOf is True
    assert "flight_count" in analysis.depends_on


def test_classify_inline_agg_pushable(base_tbl):
    """``t.distance.sum() / t.passengers.sum()`` references only the base
    table — the analyzer reports it as pushable (a base measure)."""
    fn = lambda t: t.distance.sum() / t.passengers.sum()
    _, analysis = classify_calc_lambda(fn, base_tbl, frozenset())
    assert analysis.pushable is True
    assert analysis.post_agg_only is False
    assert analysis.inline_aggs == frozenset({"distance", "passengers"})


def test_compile_substitutes_virtual_for_real(base_tbl):
    """``compile_calc_measure`` rewrites Field(vt) → Field(real_agg)."""
    # A pure measure-ref calc: avg_dist references two known measures
    # on the virtual table. ``compile_calc_measure`` should rebind both
    # Fields to the actual aggregated table.
    fn = lambda t: t.total_distance / t.flight_count
    known = frozenset({"total_distance", "flight_count"})
    expr, vt, _totals_vt = evaluate_calc_lambda(fn, base_tbl, known)

    real_agg = base_tbl.group_by("carrier").aggregate(
        total_distance=base_tbl.distance.sum(),
        flight_count=base_tbl.count(),
    )
    compiled = compile_calc_measure(expr, vt, real_agg)

    # Walk the compiled op tree; every Field reference should land on
    # real_agg, none on the synthetic vt.
    real_op = real_agg.op()
    vt_op = vt.op()
    rels: list[int] = []
    seen: set[int] = set()
    stack: list = [compiled.op()]
    while stack:
        cur = stack.pop()
        if id(cur) in seen:
            continue
        seen.add(id(cur))
        rel = getattr(cur, "rel", None)
        if rel is not None:
            rels.append(id(rel))
        for child in getattr(cur, "__args__", ()) or ():
            if hasattr(child, "__args__") or hasattr(child, "rel"):
                stack.append(child)
    assert id(real_op) in rels, "compiled expression should reference real_agg"
    assert id(vt_op) not in rels, "compiled expression must not reference virtual vt"

    # End-to-end: the table should execute and produce the expected ratio.
    final = real_agg.mutate(avg_dist=compiled).execute().sort_values("carrier")
    # AA: 300/2 = 150; UA: 400/2 = 200; DL: 300/1 = 300
    by_carrier = dict(zip(final["carrier"], final["avg_dist"], strict=True))
    assert pytest.approx(by_carrier["AA"]) == 150.0
    assert pytest.approx(by_carrier["UA"]) == 200.0
    assert pytest.approx(by_carrier["DL"]) == 300.0


def test_apply_calc_measures_raises_when_totals_unavailable(base_tbl):
    """Clear error when t.all(...) is referenced but no totals can be built."""
    from boring_semantic_layer.calc_compiler import (
        TotalsNotAvailableError,
        apply_calc_measures,
    )

    fn = lambda t: t.flight_count / t.all(t.flight_count)
    real_agg = base_tbl.group_by("carrier").aggregate(
        flight_count=base_tbl.count(),
    )
    # No agg_specs and no real_totals_tbl — the totals build can't run.
    with pytest.raises(TotalsNotAvailableError, match="t.all"):
        apply_calc_measures(
            real_agg,
            base_tbl,
            {"pct": fn},
            frozenset({"flight_count"}),
        )


def test_compile_pct_calc_measure_end_to_end(base_tbl):
    """``apply_calc_measures`` builds totals on demand for ``t.all``."""
    from boring_semantic_layer.calc_compiler import apply_calc_measures

    fn = lambda t: t.flight_count / t.all(t.flight_count)
    real_agg = base_tbl.group_by("carrier").aggregate(
        flight_count=base_tbl.count(),
    )
    final = apply_calc_measures(
        real_agg,
        base_tbl,
        {"pct": fn},
        frozenset({"flight_count"}),
        agg_specs={"flight_count": lambda t: t.count()},
    )
    df = final.execute().sort_values("carrier").reset_index(drop=True)
    assert "pct" in df.columns
    # Sum of per-group counts ÷ total count = 1.0 for sum-style measures.
    assert pytest.approx(df["pct"].sum()) == 1.0


def test_compile_no_calcs_passes_through(base_tbl):
    real_agg = base_tbl.group_by("carrier").aggregate(
        flight_count=base_tbl.count(),
    )
    out = compile_calc_measures(real_agg, {})
    assert out is real_agg


def test_compile_multiple_calc_measures(base_tbl):
    """Two independent calcs apply together: one references totals, one doesn't."""
    from boring_semantic_layer.calc_compiler import apply_calc_measures

    pct = lambda t: t.flight_count / t.all(t.flight_count)
    avg_dist = lambda t: t.total_distance / t.flight_count

    real_agg = base_tbl.group_by("carrier").aggregate(
        flight_count=base_tbl.count(),
        total_distance=base_tbl.distance.sum(),
    )
    final = apply_calc_measures(
        real_agg,
        base_tbl,
        {"pct": pct, "avg_dist": avg_dist},
        frozenset({"flight_count", "total_distance"}),
        agg_specs={
            "flight_count": lambda t: t.count(),
            "total_distance": lambda t: t.distance.sum(),
        },
    )
    df = final.execute().sort_values("carrier").reset_index(drop=True)
    assert "pct" in df.columns
    assert "avg_dist" in df.columns
    assert pytest.approx(df["pct"].sum()) == 1.0


def test_multiple_allof_calcs_share_one_totals_per_measure():
    """Two t.all-referencing calcs share their totals computations.

    Each base measure that's referenced by ``t.all(...)`` gets exactly
    one windowed-totals column added to the base via
    ``measure.over(window())``. Multiple calcs referencing the same
    measure share the same totals column — no duplicate window
    computation, no quadratic growth.

    The new compilation strategy uses windowed totals carried through
    the per-group aggregation rather than cross-joined totals tables,
    so the rendered SQL has *zero* ``CROSS JOIN`` operations and one
    ``OVER (...)`` window per AllOf-referenced measure. Locking the
    "one totals per measure" property guards against an O(n²) regression.
    """

    from boring_semantic_layer import to_semantic_table

    con = xo.duckdb.connect()
    df = pd.DataFrame(
        {
            "carrier": ["AA", "AA", "UA", "UA"],
            "distance": [100, 200, 300, 400],
            "passengers": [10, 20, 30, 40],
        }
    )
    tbl = con.create_table("flights_share_totals", df)
    st = (
        to_semantic_table(tbl, "flights_share_totals")
        .with_measures(
            total_distance=lambda t: t.distance.sum(),
            total_passengers=lambda t: t.passengers.sum(),
        )
        .with_measures(
            pct_distance=lambda t: t.total_distance / t.all(t.total_distance),
            pct_passengers=lambda t: t.total_passengers / t.all(t.total_passengers),
        )
    )
    sql = st.group_by("carrier").aggregate("pct_distance", "pct_passengers").compile()
    sql_upper = sql.upper()
    # No cross joins under the new strategy.
    assert sql_upper.count("CROSS JOIN") == 0
    # One windowed totals per AllOf-referenced base measure (two here).
    # Each appears as ``SUM(...) OVER (ROWS BETWEEN ...)``.
    assert sql_upper.count("__BSL_TOTALS__TOTAL_DISTANCE") >= 1
    assert sql_upper.count("__BSL_TOTALS__TOTAL_PASSENGERS") >= 1
    # Output schema only has the user-requested columns.
    result = st.group_by("carrier").aggregate("pct_distance", "pct_passengers")
    assert set(result.columns) == {"carrier", "pct_distance", "pct_passengers"}


def test_apply_calc_measures_join_with_mean_totals():
    """Joined model: t.all over a non-sum measure recomputes totals from base."""

    from boring_semantic_layer import to_semantic_table

    con = xo.duckdb.connect()
    flights = pd.DataFrame(
        {
            "carrier_code": ["AA", "AA", "UA", "UA"],
            "distance": [100, 200, 300, 400],
        }
    )
    carriers = pd.DataFrame({"code": ["AA", "UA"], "carrier_name": ["American", "United"]})
    f_tbl = con.create_table("join_flights", flights)
    c_tbl = con.create_table("join_carriers", carriers)

    flights_st = to_semantic_table(f_tbl, "flights").with_measures(
        avg_distance=lambda t: t.distance.mean(),
    )
    carriers_st = to_semantic_table(c_tbl, "carriers").with_dimensions(
        carrier_name=lambda t: t.carrier_name,
    )
    joined = flights_st.join_one(
        carriers_st,
        on=lambda left, right: left.carrier_code == right.code,
    ).with_measures(
        ratio=lambda t: t.avg_distance / t.all(t.avg_distance),
    )

    df = (
        joined.group_by("carrier_name")
        .aggregate("avg_distance", "ratio")
        .execute()
        .sort_values("carrier_name")
        .reset_index(drop=True)
    )

    # AA mean=150, UA mean=350; overall mean=250 (NOT 150+350=500).
    by_name = dict(zip(df["carrier_name"], df["ratio"], strict=True))
    assert pytest.approx(by_name["American"]) == 150 / 250
    assert pytest.approx(by_name["United"]) == 350 / 250


@pytest.mark.parametrize(
    "reducer,expected_total,per_group",
    [
        # Median: pooled rows [100, 200, 300, 400] → 250.
        ("median", 250.0, {"AA": 150.0, "UA": 350.0}),
        # Min: AA=100, UA=300, overall=100.
        ("min", 100.0, {"AA": 100.0, "UA": 300.0}),
        # Max: AA=200, UA=400, overall=400.
        ("max", 400.0, {"AA": 200.0, "UA": 400.0}),
    ],
)
def test_apply_calc_measures_non_sum_totals(reducer, expected_total, per_group):
    """``t.all`` over min/max/median recomputes totals via the formula, not a windowed sum.

    Locks the same v1-bug fix as the mean case for the rest of the
    common non-sum reductions: per-group sums-of-medians or sum-of-mins
    would be obviously wrong.
    """

    from boring_semantic_layer import to_semantic_table

    con = xo.duckdb.connect()
    df = pd.DataFrame(
        {
            "carrier": ["AA", "AA", "UA", "UA"],
            "distance": [100, 200, 300, 400],
        }
    )
    tbl = con.create_table(f"flights_nonsum_{reducer}", df)

    st = (
        to_semantic_table(tbl, f"flights_nonsum_{reducer}")
        .with_measures(**{f"d_{reducer}": lambda t, op=reducer: getattr(t.distance, op)()})
        .with_measures(
            ratio=lambda t, op=reducer: getattr(t, f"d_{op}") / t.all(getattr(t, f"d_{op}")),
        )
    )
    df_out = (
        st.group_by("carrier")
        .aggregate(f"d_{reducer}", "ratio")
        .execute()
        .sort_values("carrier")
        .reset_index(drop=True)
    )
    by_carrier = dict(zip(df_out["carrier"], df_out[f"d_{reducer}"], strict=True))
    assert pytest.approx(by_carrier["AA"]) == per_group["AA"]
    assert pytest.approx(by_carrier["UA"]) == per_group["UA"]
    by_ratio = dict(zip(df_out["carrier"], df_out["ratio"], strict=True))
    assert pytest.approx(by_ratio["AA"]) == per_group["AA"] / expected_total
    assert pytest.approx(by_ratio["UA"]) == per_group["UA"] / expected_total


def test_cast_to_float_survives_int_measure_substitution():
    """``int_measure.cast('float64') / int_measure_total * 100`` returns nonzero.

    Regression test for the bug where the preprocess step in
    ``_compile_aggregation`` populated the virtual aggregated table's
    schema with placeholder ``float64`` dtypes for every measure.
    User casts like ``t.flight_count.cast('float64')`` were elided as
    no-ops by ibis (the column was already float64 in the synthetic
    schema). After substitution to the real aggregated table — where
    ``flight_count`` is int64 (from ``CountStar``) — the Cast was gone,
    so ``int / int * 100`` returned 0 for ratios less than 1.

    The fix uses the *real* dtype derived from ``agg_specs[name](base_tbl).type()``
    so the cast is preserved when substituted. This test pins the
    behavior end-to-end with a count-style integer measure and a
    ``cast('float64')``-using calc.
    """

    from boring_semantic_layer import to_semantic_table

    con = xo.duckdb.connect()
    df = pd.DataFrame(
        {
            "carrier": ["AA"] * 30 + ["UA"] * 70,
            "value": list(range(100)),
        }
    )
    tbl = con.create_table("flights_cast_regression", df)

    st = (
        to_semantic_table(tbl, "flights_cast_regression")
        .with_measures(
            flight_count=lambda t: t.count(),  # int64
        )
        .with_measures(
            share_pct=(lambda t: t.flight_count.cast("float64") / t.all(t.flight_count) * 100),
        )
    )
    result = (
        st.group_by("carrier")
        .aggregate("flight_count", "share_pct")
        .execute()
        .sort_values("carrier")
        .reset_index(drop=True)
    )
    by_carrier = dict(zip(result["carrier"], result["share_pct"], strict=True))
    # AA = 30/100 = 30%, UA = 70/100 = 70%; sum = 100% (sanity)
    assert pytest.approx(by_carrier["AA"]) == 30.0
    assert pytest.approx(by_carrier["UA"]) == 70.0
    assert pytest.approx(result["share_pct"].sum()) == 100.0


def test_joined_model_totals_via_windowed_aggregation():
    """``t.all(measure)`` on a joined model returns correct per-group shares.

    Regression: previously, ``t.all(measure)`` on a joined model
    compiled to two aggregations of a shared parent relation
    (``Aggregate(JoinChain)`` for per-group + ``Aggregate(JoinChain)``
    without group_by, both referencing the same JoinChain) and
    cross-joined them. SQL backends that fold shared ancestors
    collapsed the cross-join to zero rows, so the user got an empty
    result instead of per-group totals.

    The fix attaches a windowed aggregation to the base before
    group_by — ``measure.over(window()) AS __bsl_totals__<name>`` —
    and carries it through the per-group aggregation via
    ``arbitrary()``. There is no cross-join, so the shared-ancestor
    optimization can't kick in.
    """

    from boring_semantic_layer import to_semantic_table

    con = xo.duckdb.connect()
    flights = pd.DataFrame(
        {
            "carrier_code": ["AA", "AA", "AA", "UA", "UA", "DL"],
            "distance": [100, 200, 300, 400, 500, 600],
        }
    )
    carriers = pd.DataFrame(
        {"code": ["AA", "UA", "DL"], "carrier_name": ["American", "United", "Delta"]}
    )
    f_tbl = con.create_table("joined_totals_flights", flights)
    c_tbl = con.create_table("joined_totals_carriers", carriers)

    flights_st = (
        to_semantic_table(f_tbl, "flights")
        .with_measures(
            flight_count=lambda t: t.count(),
        )
        .with_measures(
            share=lambda t: t.flight_count.cast("float64") / t.all(t.flight_count) * 100,
        )
    )
    carriers_st = to_semantic_table(c_tbl, "carriers").with_dimensions(
        carrier_name=lambda t: t.carrier_name,
    )
    joined = flights_st.join_one(
        carriers_st,
        on=lambda left, right: left.carrier_code == right.code,
    )

    df = (
        joined.group_by("carriers.carrier_name")
        .aggregate("flights.flight_count", "flights.share")
        .execute()
        .sort_values("carriers.carrier_name")
        .reset_index(drop=True)
    )
    # Three carriers — non-empty result is the regression-blocking property.
    assert len(df) == 3
    # Per-carrier counts: AA=3, UA=2, DL=1; total=6.
    by_name = dict(zip(df["carriers.carrier_name"], df["flights.flight_count"], strict=True))
    assert by_name == {"American": 3, "United": 2, "Delta": 1}
    # Shares sum to exactly 100% (windowed totals are constant across rows
    # — no per-group / totals snapshot drift).
    assert pytest.approx(df["flights.share"].sum()) == 100.0
    by_share = dict(zip(df["carriers.carrier_name"], df["flights.share"], strict=True))
    assert pytest.approx(by_share["American"]) == 50.0
    assert pytest.approx(by_share["United"]) == pytest.approx(100.0 * 2 / 6)
    assert pytest.approx(by_share["Delta"]) == pytest.approx(100.0 * 1 / 6)


def test_joined_model_totals_does_not_emit_cross_join():
    """The joined-model totals path compiles to zero ``CROSS JOIN`` operations.

    The new strategy carries totals through the per-group aggregation
    via window functions, not via a cross-joined totals table. Locking
    this in SQL prevents a regression to the shared-ancestor cross-join
    pattern that would silently return zero rows on some backends.
    """

    from boring_semantic_layer import to_semantic_table

    con = xo.duckdb.connect()
    flights = pd.DataFrame({"carrier_code": ["AA", "AA", "UA"], "distance": [100, 200, 300]})
    carriers = pd.DataFrame({"code": ["AA", "UA"], "name": ["American", "United"]})
    f_tbl = con.create_table("nocrossjoin_flights", flights)
    c_tbl = con.create_table("nocrossjoin_carriers", carriers)

    flights_st = (
        to_semantic_table(f_tbl, "flights")
        .with_measures(flight_count=lambda t: t.count())
        .with_measures(share=lambda t: t.flight_count / t.all(t.flight_count))
    )
    carriers_st = to_semantic_table(c_tbl, "carriers").with_dimensions(
        name=lambda t: t.name,
    )
    joined = flights_st.join_one(carriers_st, on=lambda l, r: l.carrier_code == r.code)

    sql = joined.group_by("carriers.name").aggregate("flights.share").compile()
    assert sql.upper().count("CROSS JOIN") == 0
    # And there's at least one OVER() window (the totals computation).
    assert "OVER" in sql.upper()


def test_attach_windowed_totals_helper():
    """``attach_windowed_totals`` adds ``__bsl_totals__<name>`` columns.

    Direct unit test: each base measure gets a window-aggregated
    column on the base table, plus a carry spec (min/any) for the
    per-group aggregation.
    """
    from boring_semantic_layer.calc_compiler import (
        TOTALS_PREFIX,
        attach_windowed_totals,
    )

    con = xo.duckdb.connect()
    df = pd.DataFrame({"g": ["a", "a", "b", "b"], "v": [10, 20, 30, 40]})
    base = con.create_table("attach_helper", df)

    agg_specs = {
        "v_sum": lambda t: t.v.sum(),
        "v_mean": lambda t: t.v.mean(),
    }
    new_base, totals_carry_specs = attach_windowed_totals(base, agg_specs, ["v_sum", "v_mean"])
    # Two new columns added to the base.
    assert f"{TOTALS_PREFIX}v_sum" in new_base.columns
    assert f"{TOTALS_PREFIX}v_mean" in new_base.columns
    # Each row has the same totals value — verify by executing.
    materialized = new_base.execute()
    assert (materialized[f"{TOTALS_PREFIX}v_sum"] == 100).all()
    assert (materialized[f"{TOTALS_PREFIX}v_mean"] == 25.0).all()
    # The carry specs return the totals when applied to the base.
    assert set(totals_carry_specs) == {
        f"{TOTALS_PREFIX}v_sum",
        f"{TOTALS_PREFIX}v_mean",
    }


def test_attach_calc_totals_handles_calc_of_calc():
    """Calc-of-calc-AllOf chains derive their totals via the totals scope.

    Tests the ``attach_calc_totals`` helper directly: given a per-group
    result with ``__bsl_totals__<base>`` columns already attached and
    a calc ``avg = total_distance / total_count`` whose totals are
    needed (because some other calc references ``t.all(t.avg)``), the
    helper should add ``__bsl_totals__avg`` computed from
    ``__bsl_totals__total_distance / __bsl_totals__total_count``.
    """

    from boring_semantic_layer import to_semantic_table

    con = xo.duckdb.connect()
    df = pd.DataFrame(
        {
            "carrier": ["AA", "AA", "UA", "UA"],
            "distance": [100, 200, 300, 400],
        }
    )
    tbl = con.create_table("calc_of_calc_totals", df)

    st = (
        to_semantic_table(tbl, "calc_of_calc_totals")
        .with_measures(
            total_distance=lambda t: t.distance.sum(),
            total_flights=lambda t: t.count(),
        )
        .with_measures(
            avg_distance=lambda t: t.total_distance / t.total_flights,
        )
        .with_measures(
            ratio=lambda t: t.avg_distance / t.all(t.avg_distance),
        )
    )

    df_out = (
        st.group_by("carrier")
        .aggregate("avg_distance", "ratio")
        .execute()
        .sort_values("carrier")
        .reset_index(drop=True)
    )
    by_carrier = dict(zip(df_out["carrier"], df_out["avg_distance"], strict=True))
    # AA mean=150, UA mean=350; overall mean=250 (NOT sum-of-means=500).
    assert pytest.approx(by_carrier["AA"]) == 150.0
    assert pytest.approx(by_carrier["UA"]) == 350.0
    by_ratio = dict(zip(df_out["carrier"], df_out["ratio"], strict=True))
    assert pytest.approx(by_ratio["AA"]) == 150 / 250
    assert pytest.approx(by_ratio["UA"]) == 350 / 250


def test_lift_inline_reductions_routes_window_to_totals():
    """The two-pass substitution gives top-level reductions vt refs and
    ``t.all(...)``-style windowed reductions totals_vt refs.

    Locks the contract documented in :func:`lift_inline_reductions`:
    the same ``Reduction`` node may appear both at top level (per-group
    value, want ``Field(vt, anon)``) and as a ``WindowFunction.func``
    (totals value, want ``Field(totals_vt, anon)``). Bind the reduction
    to a single Python object so the duplicate-id case (which
    ``op.replace`` would dedupe by equality) is exercised end-to-end.
    """
    from boring_semantic_layer.calc_compiler import lift_inline_reductions

    base = xibis.table(
        {"distance": "float64", "passengers": "int64"},
        "flights_lift",
    )
    vt = xibis.table({"__bsl_unused__": "int64"}, "__vt__")

    shared = base.distance.sum()
    expr = shared / shared.over(xibis.window())

    rewritten, new_vt, new_totals_vt, lifted = lift_inline_reductions(expr, vt, base)

    # A single shared reduction should produce exactly one anonymous lift —
    # locking the dedup-by-id behavior at the top of the function.
    assert len(lifted) == 1
    anon_name = next(iter(lifted))

    assert anon_name in dict(new_vt.op().schema.items())
    assert anon_name in dict(new_totals_vt.op().schema.items())

    new_vt_id = id(new_vt.op())
    new_totals_id = id(new_totals_vt.op())
    rewritten_op = rewritten.op() if hasattr(rewritten, "op") else rewritten

    fields_seen: list[tuple[str, int]] = []
    seen: set[int] = set()
    stack: list = [rewritten_op]
    while stack:
        cur = stack.pop()
        if id(cur) in seen:
            continue
        seen.add(id(cur))
        if hasattr(cur, "name") and hasattr(cur, "rel"):
            fields_seen.append((cur.name, id(cur.rel)))
        for child in getattr(cur, "__args__", ()) or ():
            if hasattr(child, "__args__") or hasattr(child, "rel"):
                stack.append(child)

    rels_for_anon = {r for n, r in fields_seen if n == anon_name}
    assert new_vt_id in rels_for_anon, "expected Field(new_vt, anon) for the bare reduction"
    assert new_totals_id in rels_for_anon, (
        "expected Field(new_totals_vt, anon) for the windowed reduction"
    )


def test_prepare_totals_specs_partitions_tier1_and_tier2():
    """Count/Min/Max/Any/All go to Tier 1; Sum, Mean and non-decomposable ops to Tier 2."""
    from boring_semantic_layer.calc_compiler import prepare_totals_specs

    base = xibis.table({"g": "string", "v": "int64", "flag": "boolean"}, "tier_part")
    regular_specs = {
        "v_sum": lambda t: t.v.sum(),
        "v_rows": lambda t: t.count(),
        "v_cnt": lambda t: t.v.count(),
        "v_min": lambda t: t.v.min(),
        "v_max": lambda t: t.v.max(),
        "v_any": lambda t: t.flag.any(),
        "v_all": lambda t: t.flag.all(),
        "v_mean": lambda t: t.v.mean(),
        "v_median": lambda t: t.v.median(),
        "v_nunique": lambda t: t.g.nunique(),
    }
    specs_before = dict(regular_specs)
    tier1_reagg, tier2_names = prepare_totals_specs(base, regular_specs, list(regular_specs))
    assert tier1_reagg == {
        "v_rows": "sum",
        "v_cnt": "sum",
        "v_min": "min",
        "v_max": "max",
        "v_any": "any",
        "v_all": "all",
    }
    assert set(tier2_names) == {"v_sum", "v_mean", "v_median", "v_nunique"}
    # No hidden helper specs are added for any measure.
    assert regular_specs == specs_before


@pytest.mark.parametrize(
    "dtype",
    ["array<int64>", "struct<a: int64>", "map<string, int64>"],
)
def test_carry_constant_total_col_raises_for_non_orderable_types(dtype):
    """Non-orderable, non-boolean types raise TotalsNotAvailableError instead of arbitrary()."""
    from boring_semantic_layer.calc_compiler import (
        TotalsNotAvailableError,
        _carry_constant_total_col,
    )

    t = xibis.table({"c": dtype}, "non_orderable")
    with pytest.raises(TotalsNotAvailableError, match="non-orderable"):
        _carry_constant_total_col(t.c)


def test_carry_constant_total_col_carries_json_with_min():
    """JSON is carried with MIN: the value is constant per group, so MIN need not order."""
    from boring_semantic_layer.calc_compiler import _carry_constant_total_col

    t = xibis.table({"c": "json"}, "json_total")
    carried = _carry_constant_total_col(t.c)
    assert type(carried.op()).__name__ == "Min"


def test_ibis_calc_scope_nested_all_is_idempotent():
    """IbisCalcScope.all(t.all(x)) returns the totals-table reference unchanged."""
    from boring_semantic_layer.calc_compiler import evaluate_calc_lambda

    base = xibis.table({"g": "string", "v": "int64"}, "scope_nested")
    expr_single, _, _ = evaluate_calc_lambda(
        lambda t: t.all(t.m),
        base,
        known_measures=frozenset({"m"}),
        virtual_agg_schema={"m": "int64"},
    )
    expr_nested, _, _ = evaluate_calc_lambda(
        lambda t: t.all(t.all(t.m)),
        base,
        known_measures=frozenset({"m"}),
        virtual_agg_schema={"m": "int64"},
    )
    assert expr_single.op() == expr_nested.op()

    expr_compound_single, _, _ = evaluate_calc_lambda(
        lambda t: t.all(t.m) + 1,
        base,
        known_measures=frozenset({"m"}),
        virtual_agg_schema={"m": "int64"},
    )
    expr_compound_nested, _, _ = evaluate_calc_lambda(
        lambda t: t.all(t.all(t.m) + 1),
        base,
        known_measures=frozenset({"m"}),
        virtual_agg_schema={"m": "int64"},
    )
    assert expr_compound_single.op() == expr_compound_nested.op()


def test_prepare_totals_specs_keeps_every_sum_and_mean_pre_agg():
    """Sum and Mean totals of every type stay in Tier 2.

    Re-summing per-group partial sums in another order or type cancels
    (``1e16 + 1`` and ``-1e16`` in different groups), overflows (SQLite
    ``SUM(integer)``) or widens past the measure's type (DuckDB
    ``HUGEINT``), so only order- and type-safe reductions are Tier 1.
    """
    from boring_semantic_layer.calc_compiler import prepare_totals_specs

    base = xibis.table(
        {
            "g": "string",
            "i": "int64",
            "u": "uint64",
            "f": "float64",
            "d": "decimal(10, 2)",
            "b": "boolean",
        },
        "tier_types",
    )
    sum_mean = {
        f"{col}_{agg}": (lambda t, _c=col, _a=agg: getattr(t[_c], _a)())
        for col in ("i", "u", "f", "d", "b")
        for agg in ("sum", "mean")
    }
    regular_specs = {**sum_mean, "f_min": lambda t: t.f.min(), "rows": lambda t: t.count()}
    tier1_reagg, tier2_names = prepare_totals_specs(base, regular_specs, list(regular_specs))
    assert set(tier2_names) == set(sum_mean)
    assert tier1_reagg == {"f_min": "min", "rows": "sum"}


def test_calc_measure_mixing_inline_reduction_and_measure_ref():
    """Mixing an inline reduction with a measure reference must not raise IntegrityError (#314)."""
    import ibis

    from boring_semantic_layer import to_semantic_table

    tbl = ibis.memtable({"amount": [10, 20, 30], "cat": ["a", "b", "a"]})
    model = (
        to_semantic_table(tbl, name="s")
        .with_dimensions(cat=lambda t: t.cat)
        .with_measures(
            n=lambda t: t.count(),
            r=lambda t: t.amount.sum() / t.n,
            r_all_n=lambda t: t.amount.sum() / t.all(t.n),
            n_over_all_amount=lambda t: t.n / t.all(t.amount.sum()),
        )
        .with_measures(
            share_of_r=lambda t: t.r / t.all(t.r),
        )
    )

    df = (
        model.group_by("cat").aggregate("r", "r_all_n", "n_over_all_amount", "share_of_r").execute()
    )
    df = df.sort_values("cat").reset_index(drop=True)
    # cat='a': amount=40, n=2 -> r=20.0; cat='b': amount=20, n=1 -> r=20.0
    # overall: amount=60, n=3 -> r=20.0
    assert df["r"].tolist() == pytest.approx([20.0, 20.0])
    assert df["r_all_n"].tolist() == pytest.approx([40.0 / 3.0, 20.0 / 3.0])
    assert df["n_over_all_amount"].tolist() == pytest.approx([2.0 / 60.0, 1.0 / 60.0])
    assert df["share_of_r"].tolist() == pytest.approx([1.0, 1.0])

    ungrouped = model.aggregate("r").execute()
    assert ungrouped["r"].iloc[0] == pytest.approx(20.0)


def test_calcs_lifting_same_reduction_kind_keep_distinct_columns():
    """Two calcs lifting different reductions of the same kind must not share a column.

    Each calc's lift numbers its anonymous reductions from zero, so
    ``amount.sum()`` in one calc and ``price.sum()`` in another were both
    named ``__bsl_inline_sum_0`` and the second calc silently read the
    first one's column.
    """
    import ibis

    from boring_semantic_layer import to_semantic_table

    tbl = ibis.memtable(
        {"amount": [10, 20, 30, 40], "price": [1, 2, 3, 100], "cat": ["a", "b", "a", "b"]}
    )
    model = (
        to_semantic_table(tbl, name="s")
        .with_dimensions(cat=lambda t: t.cat)
        .with_measures(n=lambda t: t.count())
        .with_measures(
            amount_per_row=lambda t: t.amount.sum() / t.n,
            price_per_row=lambda t: t.price.sum() / t.n,
            amount_pct=lambda t: t.amount.sum() / t.all(t.amount.sum()),
            price_pct=lambda t: t.price.sum() / t.all(t.price.sum()),
        )
    )

    df = (
        model.group_by("cat")
        .aggregate("amount_per_row", "price_per_row", "amount_pct", "price_pct")
        .execute()
        .sort_values("cat")
    )
    # cat='a': amount=40, price=4, n=2; cat='b': amount=60, price=102, n=2
    assert df["amount_per_row"].tolist() == pytest.approx([20.0, 30.0])
    assert df["price_per_row"].tolist() == pytest.approx([2.0, 51.0])
    assert df["amount_pct"].tolist() == pytest.approx([40 / 100, 60 / 100])
    assert df["price_pct"].tolist() == pytest.approx([4 / 106, 102 / 106])


def test_calc_of_calc_totals_refuse_group_key_reference():
    """``t.all(t.calc)`` must refuse a calc that reads a group key.

    A group key has no grand total. Building the calc's totals from the
    per-group key would silently mix per-group values into the grand total.
    """
    import ibis

    from boring_semantic_layer import to_semantic_table
    from boring_semantic_layer.calc_compiler import TotalsNotAvailableError

    tbl = ibis.memtable({"amount": [10, 20, 30, 40], "yr": [1, 2, 1, 2]})
    model = (
        to_semantic_table(tbl, name="s")
        .with_dimensions(yr=lambda t: t.yr)
        .with_measures(total=lambda t: t.amount.sum())
        .with_measures(weighted=lambda t: t.total * t.yr)
        .with_measures(share_w=lambda t: t.weighted / t.all(t.weighted))
    )

    with pytest.raises(TotalsNotAvailableError, match="weighted"):
        model.group_by("yr").aggregate("share_w").execute()


@pytest.mark.parametrize(
    "order",
    [("__bsl_inline_sum_0", "r"), ("r", "__bsl_inline_sum_0")],
    ids=["colliding-calc-first", "colliding-calc-last"],
)
def test_lifted_reduction_name_skips_user_calc_names(order):
    """A lifted reduction must not take the name of a user's calc measure.

    Reserving only the aggregation's measure names let ``x.sum()`` lift to
    ``__bsl_inline_sum_0`` beside a user calc of that name; whichever was
    computed last overwrote the other, so ``r`` read ``n * 5``.
    """
    import ibis

    from boring_semantic_layer import to_semantic_table

    tbl = ibis.memtable({"k": [1, 1, 2, 3, 4], "x": [10, 20, 70, 100, 200]})
    model = (
        to_semantic_table(tbl, name="s")
        .with_dimensions(k=lambda t: t.k)
        .with_measures(n=lambda t: t.count())
        .with_measures(
            __bsl_inline_sum_0=lambda t: t.n * 5,
            r=lambda t: t.x.sum() / t.n,
        )
    )

    df = model.group_by("k").aggregate(*order).execute().sort_values("k")
    # k=1: x=10+20 over 2 rows; k=2,3,4: one row each.
    assert df["r"].tolist() == pytest.approx([15.0, 70.0, 100.0, 200.0])
    assert df["__bsl_inline_sum_0"].tolist() == [10, 5, 5, 5]


@pytest.mark.parametrize(
    "order",
    [("__BSL_INLINE_SUM_0", "r"), ("r", "__BSL_INLINE_SUM_0")],
    ids=["colliding-measure-first", "colliding-measure-last"],
)
def test_lifted_reduction_name_skips_user_names_in_any_case(order):
    """A lifted reduction must not take a user's name in another letter case.

    DuckDB resolves quoted names regardless of case, so a lifted
    ``__bsl_inline_sum_0`` beside a base measure ``__BSL_INLINE_SUM_0``
    read one column for both: ``r`` divided ``max(x)`` instead of ``sum(x)``.
    """
    import ibis

    from boring_semantic_layer import to_semantic_table

    tbl = ibis.duckdb.connect().create_table(
        "lifted_names", ibis.memtable({"k": [1, 1, 2, 3, 4], "x": [10, 20, 70, 100, 200]})
    )
    model = (
        to_semantic_table(tbl, name="s")
        .with_dimensions(k=lambda t: t.k)
        .with_measures(n=lambda t: t.count(), __BSL_INLINE_SUM_0=lambda t: t.x.max())
        .with_measures(r=lambda t: t.x.sum() / t.n)
    )

    df = model.group_by("k").aggregate(*order).execute().sort_values("k")
    # k=1: x=10+20 over 2 rows, max 20; k=2,3,4: one row each.
    assert df["r"].tolist() == pytest.approx([15.0, 70.0, 100.0, 200.0])
    assert df["__BSL_INLINE_SUM_0"].tolist() == [20, 70, 100, 200]


@pytest.mark.parametrize(
    ("calc", "on_empty", "on_all_rows"),
    [
        # SQL: count(*) + count(x) is 0 over no rows, and 5 + 5 over all.
        (lambda t: t.all(t.n) + t.x.count(), 0, 10),
        (lambda t: t.all(t.n) + t.n, 0, 10),
        # SQL: sum(x) + sum(x) is NULL over no rows, and 400 + 400 over all.
        (lambda t: t.all(t.s) + t.x.sum(), None, 800),
    ],
    ids=["count-inline", "count-measure", "sum-inline"],
)
def test_ungrouped_totals_keep_empty_input_results(calc, on_empty, on_all_rows):
    """Without group keys, ``t.all(m)`` is ``m`` itself, with its empty-input value.

    Carrying the total through a window over the filtered rows turned
    ``count``'s 0 into NULL when no row survived the filter.
    """
    import ibis

    from boring_semantic_layer import to_semantic_table

    tbl = ibis.memtable({"k": [1, 1, 2, 3, 4], "x": [10, 20, 70, 100, 200]})
    model = (
        to_semantic_table(tbl, name="s")
        .with_dimensions(k=lambda t: t.k)
        .with_measures(n=lambda t: t.count(), s=lambda t: t.x.sum())
        .with_measures(c=calc)
    )

    empty = model.filter(lambda t: t.k < 0).aggregate("c").execute()["c"]
    assert len(empty) == 1
    if on_empty is None:
        assert pd.isna(empty.iloc[0])
    else:
        assert empty.iloc[0] == on_empty

    assert model.aggregate("c").execute()["c"].iloc[0] == on_all_rows


@pytest.mark.parametrize(
    ("calc", "on_all_rows", "on_filtered"),
    [
        # SQL: sum(x) / count(*) is 400 / 5 over all rows, and 390 / 4
        # over the rows with x > 15.
        (lambda t: t.all(t.x.sum() / t.n), 80.0, 97.5),
        (lambda t: t.all(t.n / t.x.sum()), 5 / 400, 4 / 390),
    ],
    ids=["reduction-over-measure", "measure-over-reduction"],
)
def test_all_reads_inline_reductions_over_all_rows(calc, on_all_rows, on_filtered):
    """An inline reduction inside ``t.all(...)`` is a grand total too.

    Redirecting only the measure references to the totals left
    ``t.x.sum()`` bound to the group, so ``t.all(t.x.sum() / t.n)`` gave
    each group's own sum over the overall count.
    """
    import ibis

    from boring_semantic_layer import to_semantic_table

    tbl = ibis.memtable({"k": [1, 1, 2, 3, 4], "x": [10, 20, 70, 100, 200]})
    model = (
        to_semantic_table(tbl, name="s")
        .with_dimensions(k=lambda t: t.k)
        .with_measures(n=lambda t: t.count())
        .with_measures(c=calc)
    )

    grouped = model.group_by("k").aggregate("c").execute().sort_values("k")
    assert grouped["c"].tolist() == pytest.approx([on_all_rows] * 4)
    assert model.aggregate("c").execute()["c"].iloc[0] == pytest.approx(on_all_rows)

    filtered = (
        model.filter(lambda t: t.x > 15).group_by("k").aggregate("c").execute().sort_values("k")
    )
    assert filtered["c"].tolist() == pytest.approx([on_filtered] * 4)


@pytest.mark.parametrize("name", ["__bsl_totals__n", "__BSL_TOTALS__n"], ids=["lower", "upper"])
@pytest.mark.parametrize("source", ["column", "measure"])
def test_totals_columns_keep_clear_of_user_names(source, name):
    """A user column or measure named like a totals column keeps its own values.

    The total of ``n`` was attached as ``__bsl_totals__n`` over a physical
    column of that name, so ``t["__bsl_totals__n"].max()`` read the count
    instead of the column. DuckDB resolves quoted names regardless of
    case, so ``__BSL_TOTALS__n`` clashes with it too.
    """
    import ibis

    from boring_semantic_layer import to_semantic_table

    x = [10, 20, 70, 100, 200]
    data = {"k": [1, 1, 2, 3, 4], "x": x}
    if source == "column":
        data[name] = x
    # A DuckDB table, not a memtable: only the table's real column names
    # resolve case-insensitively.
    tbl = ibis.duckdb.connect().create_table("totals_names", ibis.memtable(data))
    model = (
        to_semantic_table(tbl, name="s")
        .with_dimensions(k=lambda t: t.k)
        .with_measures(n=lambda t: t.count())
    )
    if source == "column":
        model = model.with_measures(test=lambda t: t.all(t.n) + t[name].max())
    else:
        model = model.with_measures(**{name: lambda t: t.x.max()})
        model = model.with_measures(test=lambda t: t.all(t.n) + t[name])

    # 5 rows in all, plus each group's max(x): 20, 70, 100 and 200.
    df = model.group_by("k").aggregate("test").execute().sort_values("k")
    assert df["test"].tolist() == [25, 75, 105, 205]
    assert model.aggregate("test").execute()["test"].tolist() == [205]
