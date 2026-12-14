"""Tests for the definition vs query-result boundary, .to_ibis(), select(), and mutate()."""

import ibis
import pytest
from ibis import _

import boring_semantic_layer as bsl
from boring_semantic_layer import (
    SemanticModel,
    SemanticTable,
    to_ibis,
    to_semantic_table,
    to_untagged,
)
from boring_semantic_layer._xorq import HAS_XORQ
from boring_semantic_layer._xorq import api as xo
from boring_semantic_layer.errors import QueryError
from boring_semantic_layer.expr import SemanticAggregate
from boring_semantic_layer.nested_compile import get_ibis_module


@pytest.fixture
def con():
    return ibis.duckdb.connect(":memory:")


@pytest.fixture
def orders(con):
    t = con.create_table(
        "orders",
        {
            "id": [1, 2, 3, 4],
            "cust": ["a", "b", "a", "b"],
            "amt": [10, 20, 30, 40],
            "order_date": ["2024-01-15", "2024-01-20", "2024-02-10", "2024-02-15"],
        },
    )
    t = t.mutate(order_date=t.order_date.cast("date"))
    return (
        to_semantic_table(t, name="orders")
        .with_dimensions(
            cust=lambda x: x.cust,
            order_date={"expr": lambda x: x.order_date, "is_time_dimension": True},
        )
        .with_measures(
            revenue=lambda x: x.amt.sum(),
            order_count=lambda x: x.id.count(),
        )
    )


@pytest.fixture
def customers():
    con = ibis.duckdb.connect(":memory:")
    t = con.create_table("customers", {"cust": ["a", "b"], "tier": ["gold", "silver"]})
    return to_semantic_table(t, name="customers").with_dimensions(
        cust=lambda x: x.cust,
        tier=lambda x: x.tier,
    )


@pytest.fixture
def people(con):
    # Declares only `cust`; `secret` is a raw physical column that no query
    # may expose.
    t = con.create_table("people", {"cust": ["a", "b"], "secret": [88, 99]})
    return to_semantic_table(t, name="people").with_dimensions(cust=lambda x: x.cust)


# The error a mixed-flavor comparison raises while BSL resolves a value.
MIXED_FLAVOR = "mixes a xorq-backed column with a plain-ibis expression"


def _assert_is_a_or_refused(result, col):
    """A plain-ibis literal compared to a xorq column is a Python bool: it
    must raise, never select a constant False (plain ibis computes it)."""

    def is_a(t):
        return t[col] == ibis.literal("a")

    if HAS_XORQ:
        with pytest.raises(TypeError, match=MIXED_FLAVOR):
            result.select(col, is_a=is_a)
    else:
        df = result.select(col, is_a=is_a).execute().sort_values(col)
        assert df["is_a"].tolist() == [True, False]


class TestToIbis:
    def test_module_and_method_to_ibis(self, orders, customers):
        assert isinstance(to_ibis(orders), xo.Table)
        assert isinstance(orders.to_ibis(), xo.Table)
        assert orders.to_ibis().execute().shape == (4, 4)

        joined = orders.join_one(customers, on="cust")
        assert isinstance(joined.to_ibis(), xo.Table)

        agg = orders.group_by("cust").aggregate("revenue")
        assert isinstance(agg.to_ibis(), xo.Table)
        assert isinstance(to_ibis(agg), xo.Table)

        idx = orders.index("cust")
        assert isinstance(idx.to_ibis(), xo.Table)
        assert isinstance(to_ibis(idx), xo.Table)

    def test_to_untagged_is_alias_for_to_ibis(self, orders):
        assert to_untagged(orders).equals(to_ibis(orders))
        assert orders.to_untagged().equals(orders.to_ibis())
        assert bsl.to_ibis is to_ibis


class TestPostAggSelect:
    def test_select_on_aggregate_and_wrappers(self, orders):
        agg = orders.group_by("cust").aggregate("revenue", "order_count")
        for expr in (
            agg,
            agg.order_by("cust"),
            agg.filter(lambda t: t.revenue > 0),
            agg.limit(2),
        ):
            res = expr.select("cust", "revenue")
            assert isinstance(res, xo.Table)
            assert not isinstance(res, SemanticTable)
            assert list(res.columns) == ["cust", "revenue"]

    def test_select_with_deferred_and_kwargs(self, orders):
        agg = orders.group_by("cust").aggregate("revenue", "order_count").order_by("cust")
        res = agg.select(_.cust, doubled=_.revenue * 2)
        assert isinstance(res, xo.Table)
        assert not isinstance(res, SemanticTable)
        df = res.execute()
        assert list(df.columns) == ["cust", "doubled"]
        assert df["doubled"].tolist() == [80, 120]

    def test_select_with_plain_ibis_expr_and_selectors(self, orders):
        agg = orders.group_by("cust").aggregate("revenue").order_by("cust")
        res = agg.select("cust", tag=ibis.literal("ok"))
        assert isinstance(res, xo.Table)
        assert not isinstance(res, SemanticTable)
        assert res.execute()["tag"].tolist() == ["ok", "ok"]

        sel_cols = agg.select(xo.selectors.numeric())
        assert isinstance(sel_cols, xo.Table)
        assert list(sel_cols.columns) == ["revenue"]

    def test_select_list_tuple_and_dict_forms(self, orders):
        # ibis' own container forms; the values inside them are resolved
        # like variadic ones (a plain-ibis `_` used to recurse on xorq).
        q = orders.group_by("cust").aggregate("revenue").order_by("cust")
        expected = {"cust": ["a", "b"], "revenue": [40, 60]}
        for res in (
            q.select(_.cust, _.revenue),
            q.select([_.cust, _.revenue]),
            q.select((_.cust, "revenue")),
            q.select({"cust": _.cust, "revenue": lambda t: t.revenue}),
            q.select(v for v in [_.cust, _.revenue]),
        ):
            assert res.execute().to_dict("list") == expected

        tagged = q.select(["cust", ibis.literal("ok").name("tag")])
        assert tagged.execute()["tag"].tolist() == ["ok", "ok"]
        assert list(q.select([xo.selectors.numeric()]).columns) == ["revenue"]

    def test_select_lambda_never_selects_a_mixed_flavor_bool(self, orders):
        q = orders.group_by("cust").aggregate("revenue").order_by("cust")
        assert q.select(big=lambda t: t.revenue > 50).execute()["big"].tolist() == [False, True]
        _assert_is_a_or_refused(q, "cust")

    def test_lambda_returning_a_container_is_refused(self, orders):
        # A lambda returns one value, as in ibis. Unpacking what it returns
        # would bind the contents unchecked: on xorq a mixed-flavor
        # comparison inside selected a constant False.
        q = orders.group_by("cust").aggregate("revenue").order_by("cust")
        for returns_container in (
            lambda t: {"cust": t.cust, "is_a": t.cust == "a"},
            lambda t: [t.cust, t.cust == "a"],
            lambda t: [_.cust, _.revenue],
            lambda t: (q.cust, "revenue"),
            # ibis' iterable rule: iterators and generators are containers too.
            lambda t: iter([t.cust, t.cust == "a"]),
            lambda t: (c for c in [t.cust, t.revenue]),
        ):
            with pytest.raises(TypeError, match="must return one value"):
                q.select(returns_container)
            with pytest.raises(TypeError, match="must return one value"):
                q.select(cols=returns_container)
        for returns_container in (lambda t: [t.revenue], lambda t: iter([t.revenue])):
            with pytest.raises(TypeError, match="must return one value"):
                q.mutate(copy=returns_container)

    def test_nested_containers_bind_like_ibis(self, orders):
        # ibis unpacks only the outer container; a dict or list inside it is
        # a literal, so a lambda in it is refused, never bound unchecked
        # (on xorq that bound `t.cust == ibis.literal("a")` as False).
        q = orders.group_by("cust").aggregate("revenue").order_by("cust")
        for nested in (
            [{"flag": lambda t: t.cust == ibis.literal("a")}],
            [[lambda t: t.cust == ibis.literal("a")]],
            [{"flag": lambda t: t.cust == "a"}],
            ("cust", [lambda t: t.revenue]),
        ):
            with pytest.raises(Exception) as expected:
                q.to_ibis().select(nested)
            with pytest.raises(expected.type):
                q.select(nested)


class TestPostAggMutate:
    def test_mutate_on_aggregate_stays_semantic(self, orders):
        agg = orders.group_by("cust").aggregate("revenue").mutate(dbl=lambda t: t.revenue * 2)
        assert isinstance(agg, SemanticAggregate)
        df = agg.order_by("cust").execute()
        assert df["dbl"].tolist() == [80, 120]

    def test_mutate_on_wrapped_aggregate_with_lambda_and_deferred(self, orders):
        wrapped = orders.group_by("cust").aggregate("revenue").order_by("cust")

        res_lambda = wrapped.mutate(dbl=lambda t: t.revenue * 2)
        assert isinstance(res_lambda, xo.Table)
        assert not isinstance(res_lambda, SemanticTable)
        assert res_lambda.execute()["dbl"].tolist() == [80, 120]

        res_deferred = wrapped.mutate(dbl=_.revenue * 2)
        assert isinstance(res_deferred, xo.Table)
        assert not isinstance(res_deferred, SemanticTable)
        assert res_deferred.execute()["dbl"].tolist() == [80, 120]

    def test_mutate_with_scalar_literals(self, orders):
        wrapped = orders.group_by("cust").aggregate("revenue").order_by("cust")
        res = wrapped.mutate(one=1, flag=True)
        assert isinstance(res, xo.Table)
        assert not isinstance(res, SemanticTable)
        df = res.execute()
        assert df["one"].tolist() == [1, 1]
        assert df["flag"].tolist() == [True, True]

        idx_res = orders.index("cust").mutate(one=1)
        assert isinstance(idx_res, xo.Table)
        assert idx_res.execute()["one"].unique().tolist() == [1]

    def test_mutate_binds_every_kwarg_to_the_input_table(self, orders):
        # Like ibis' own mutate: a later kwarg reads the input column, not
        # the value an earlier kwarg just wrote to the same name.
        wrapped = orders.group_by("cust").aggregate("revenue").order_by("cust")
        res = wrapped.mutate(revenue=lambda t: t.revenue * 10, orig=lambda t: t.revenue)
        expected = wrapped.to_ibis().mutate(
            revenue=lambda t: t.revenue * 10, orig=lambda t: t.revenue
        )
        df = res.execute()
        assert df["orig"].tolist() == [40, 60]
        assert df.equals(expected.execute())

        idx = orders.index("cust")
        idx_df = idx.mutate(weight=_.weight * 10, orig=_.weight).execute()
        assert (idx_df["weight"] == idx_df["orig"] * 10).all()


class TestSemanticIndexOpQueryResult:
    def test_index_select_resolves_lambdas_and_lists(self, orders):
        idx = orders.index("cust")
        for result in (idx, idx.order_by("fieldValue")):
            _assert_is_a_or_refused(result, "fieldValue")
            df = result.select([_.fieldValue, _.weight]).execute().sort_values("fieldValue")
            assert df.to_dict("list") == {"fieldValue": ["a", "b"], "weight": [2, 2]}

    def test_index_select_and_mutate(self, orders):
        idx = orders.index("cust")
        sel = idx.select("fieldValue", "weight")
        assert isinstance(sel, xo.Table)
        assert not isinstance(sel, SemanticTable)
        assert list(sel.columns) == ["fieldValue", "weight"]

        mut = idx.mutate(double_weight=_.weight * 2)
        assert isinstance(mut, xo.Table)
        assert not isinstance(mut, SemanticTable)
        df = mut.execute()
        assert (df["double_weight"] == df["weight"] * 2).all()

    def test_wrapped_index_select_and_mutate(self, orders):
        wrapped = orders.index("cust").filter(lambda t: t.fieldValue == "a")
        sel = wrapped.select(_.fieldValue, w2=_.weight * 2)
        assert isinstance(sel, xo.Table)
        assert not isinstance(sel, SemanticTable)
        assert sel.execute()["w2"].tolist() == [4]

        mut = wrapped.mutate(w2=lambda t: t.weight * 2)
        assert isinstance(mut, xo.Table)
        assert not isinstance(mut, SemanticTable)
        assert mut.execute()["w2"].tolist() == [4]


def _mixed_flavor_values(key, num, cutoff):
    """Valid outer expressions with a plain-ibis comparison nested inside.

    On a xorq-backed result each nested comparison is Python's identity
    fallback, a plain bool, which used to compile to a constant.
    """
    lit = ibis.literal("a")
    return (
        (_[num] > cutoff) | (_[key] == lit),
        lambda t: (t[num] > cutoff) | (t[key] == lit),
        lambda t: ibis.ifelse(t[key] == lit, 1, 0),
        lambda t: (t[num] > cutoff) & (lit != t[key]),
    )


def _assert_mixed_flavors_refused_or_computed(result, key, num, cutoff, *, mutate=True):
    """xorq refuses each value; plain ibis computes what ``to_ibis()`` does."""
    for value in _mixed_flavor_values(key, num, cutoff):
        calls = [("select", (key,), {"flag": value}), ("select", (key, value), {})]
        if mutate:
            calls.append(("mutate", (), {"flag": value}))
        for method, args, kwargs in calls:
            if HAS_XORQ:
                with pytest.raises(TypeError, match=MIXED_FLAVOR):
                    getattr(result, method)(*args, **kwargs)
            else:
                got = getattr(result, method)(*args, **kwargs).execute()
                want = getattr(result.to_ibis(), method)(*args, **kwargs).execute()
                assert (
                    got.sort_values(key)
                    .reset_index(drop=True)
                    .equals(want.sort_values(key).reset_index(drop=True))
                )


class TestMixedFlavorExpressions:
    """A plain-ibis comparison nested in a result's select()/mutate() value."""

    def test_reported_nested_or_and_ifelse(self, orders):
        q = orders.group_by("cust").aggregate("revenue").order_by("cust")
        nested_or = (_.revenue > 50) | (_.cust == ibis.literal("a"))

        def ifelse(t):
            return ibis.ifelse(t.cust == ibis.literal("a"), 1, 0)

        if HAS_XORQ:
            for call in (
                lambda: q.select(flag=nested_or),
                lambda: q.mutate(flag=nested_or),
                lambda: q.select(flag=ifelse),
                lambda: q.mutate(flag=ifelse),
            ):
                with pytest.raises(TypeError, match=MIXED_FLAVOR):
                    call()
        else:
            assert q.select(flag=nested_or).execute()["flag"].tolist() == [True, True]
            assert q.mutate(flag=nested_or).execute()["flag"].tolist() == [True, True]
            assert q.select(flag=ifelse).execute()["flag"].tolist() == [1, 0]
            assert q.mutate(flag=ifelse).execute()["flag"].tolist() == [1, 0]

    def test_task_started_in_a_lambda_is_unguarded_after_select(self, orders):
        """A task created inside a select() lambda copies the context, not the guard's lifetime."""
        import asyncio

        q = orders.group_by("cust").aggregate("revenue")
        tasks = []

        async def compare_later(col):
            return col == ibis.literal("a")

        def flag(t):
            tasks.append(asyncio.get_running_loop().create_task(compare_later(t.cust)))
            return t.cust == "a"

        async def run():
            q.select(flag=flag)
            return await tasks[0]

        # Runs after select() returned: xorq's own result, not the guard's TypeError.
        asyncio.run(run())

    def test_aggregate_results(self, orders):
        agg = orders.group_by("cust").aggregate("revenue")
        for result in (agg.order_by("cust"), agg.filter(lambda t: t.revenue > 0)):
            _assert_mixed_flavors_refused_or_computed(result, "cust", "revenue", 50)
        # as_table() is a model again: only its select() reads the result.
        _assert_mixed_flavors_refused_or_computed(
            agg.as_table(), "cust", "revenue", 50, mutate=False
        )

    def test_index_results(self, orders):
        idx = orders.index("cust")
        for result in (idx, idx.order_by("fieldValue")):
            _assert_mixed_flavors_refused_or_computed(result, "fieldValue", "weight", 2)

    def test_joined_results(self, orders):
        revenue = orders.group_by("cust").aggregate("revenue").as_table()
        counts = orders.group_by("cust").aggregate("order_count").as_table()
        joined = revenue.join_one(counts, on="cust")
        for result in (joined, joined.order_by("cust")):
            _assert_mixed_flavors_refused_or_computed(result, "cust", "revenue", 50)

    def test_same_flavor_values_still_compute(self, orders):
        # Only plain-ibis operands are refused: Python values, `_`, and the
        # table's own flavor keep working on every backend.
        q = orders.group_by("cust").aggregate("revenue").order_by("cust")
        own = get_ibis_module(q.to_ibis())
        df = q.select(
            a=(_.revenue > 50) | (_.cust == "a"),
            b=lambda t: (t.cust == own.literal("a")).ifelse(1, 0),
            c=lambda t: t.cust != "a",
        ).execute()
        assert df.to_dict("list") == {"a": [True, True], "b": [1, 0], "c": [False, True]}


class TestQueryObjectColumns:
    def test_query_columns_rebind_to_the_compiled_result(self, orders):
        q = orders.group_by("cust").aggregate("revenue").order_by("cust")
        assert q.select(q.cust).execute()["cust"].tolist() == ["a", "b"]
        renamed = q.select(c=q.cust, r=q.revenue.name("ignored")).execute()
        assert renamed.to_dict("list") == {"c": ["a", "b"], "r": [40, 60]}
        assert q.select([q.cust, "revenue"]).execute()["revenue"].tolist() == [40, 60]
        assert q.mutate(copy=q.revenue).execute()["copy"].tolist() == [40, 60]

        wrapped_idx = orders.index("cust").filter(lambda t: t.fieldValue == "a")
        assert wrapped_idx.select(wrapped_idx.fieldValue).execute()["fieldValue"].tolist() == ["a"]

    def test_query_columns_returned_by_a_lambda_rebind(self, orders):
        q = orders.group_by("cust").aggregate("revenue").order_by("cust")
        assert q.select(copy=lambda t: q.cust).execute()["copy"].tolist() == ["a", "b"]
        assert q.select(lambda t: q.revenue).execute()["revenue"].tolist() == [40, 60]
        assert q.mutate(copy=lambda t: q.revenue).execute()["copy"].tolist() == [40, 60]

    @pytest.mark.skipif(HAS_XORQ, reason="q.col on a xorq-backed model has no arithmetic")
    def test_compound_query_column_expressions_rebind(self, orders):
        q = orders.group_by("cust").aggregate("revenue").order_by("cust")
        assert q.select(dbl=q.revenue * 2).execute()["dbl"].tolist() == [80, 120]
        assert q.mutate(dbl=q.revenue * 2).execute()["dbl"].tolist() == [80, 120]

    def test_columns_of_another_semantic_expression_are_refused(self, orders):
        agg = orders.group_by("cust").aggregate("revenue")
        q = agg.order_by("cust")
        for foreign in (agg.cust, orders.cust):
            with pytest.raises(TypeError, match="with `_` or a lambda"):
                q.select(foreign)
            with pytest.raises(TypeError, match="with `_` or a lambda"):
                q.mutate(copy=foreign)
            with pytest.raises(TypeError, match="with `_` or a lambda"):
                q.select(copy=lambda t, foreign=foreign: foreign)
            with pytest.raises(TypeError, match="with `_` or a lambda"):
                q.mutate(copy=lambda t, foreign=foreign: foreign)


class TestResultStatusFollowsTheChain:
    def test_join_with_a_definition_is_not_a_result(self, orders, people):
        # One side being a result does not make the join one: as_table()
        # must not open select()/execute() onto people's raw `secret`.
        result = orders.group_by("cust").aggregate("revenue").as_table()
        for joined in (result.join_one(people, on="cust"), people.join_one(result, on="cust")):
            model = joined.as_table()
            with pytest.raises(NotImplementedError, match="to_ibis"):
                model.select("secret")
            with pytest.raises(QueryError, match="definition, not a query"):
                model.execute()

    def test_pending_group_by_over_a_result_is_not_a_result(self, orders):
        result = orders.group_by("cust").aggregate("revenue").as_table()
        model = result.group_by("cust").limit(1).as_table()
        with pytest.raises(NotImplementedError, match="to_ibis"):
            model.select("revenue")
        with pytest.raises(QueryError, match="definition, not a query"):
            model.execute()

    def test_chains_over_results_stay_results(self, orders):
        revenue = orders.group_by("cust").aggregate("revenue").as_table()
        counts = orders.group_by("cust").aggregate("order_count").as_table()

        filtered = revenue.filter(lambda t: t.revenue > 50).as_table()
        assert filtered.select("cust").execute()["cust"].tolist() == ["b"]

        joined = revenue.join_one(counts, on="cust").as_table()
        df = joined.select("cust", "revenue", "order_count").order_by("cust").execute()
        assert df.to_dict("list") == {
            "cust": ["a", "b"],
            "revenue": [40, 60],
            "order_count": [2, 2],
        }

    def test_mutate_on_a_join_of_results_is_row_math(self, orders):
        revenue = orders.group_by("cust").aggregate("revenue").as_table()
        counts = orders.group_by("cust").aggregate("order_count").as_table()
        joined = revenue.join_one(counts, on="cust")
        for expr, expected in (
            (joined, [40, 60]),
            (joined.order_by("cust"), [40, 60]),
            (joined.filter(lambda t: t.revenue > 50), [60]),
            (joined.order_by("cust").limit(1), [40]),
        ):
            res = expr.mutate(copy=lambda t: t.revenue)
            assert isinstance(res, xo.Table)
            assert not isinstance(res, SemanticTable)
            assert sorted(res.execute()["copy"].tolist()) == expected

    def test_mutate_on_a_join_with_a_definition_stays_semantic(self, orders, people):
        result = orders.group_by("cust").aggregate("revenue").as_table()
        mut = result.join_one(people, on="cust").mutate(copy=lambda t: t.cust)
        assert isinstance(mut, SemanticModel)
        assert "copy" in mut.dimensions
        with pytest.raises(QueryError, match="definition, not a query"):
            mut.execute()
        df = mut.group_by("copy").aggregate().execute()
        assert sorted(df["copy"].tolist()) == ["a", "b"]


class TestAsTableAndComparePeriods:
    def test_select_on_as_table_from_aggregate_is_query_result(self, orders):
        tbl_model = orders.group_by("cust").aggregate("revenue").as_table()
        assert isinstance(tbl_model, SemanticModel)
        sel = tbl_model.select(_.cust, _.revenue)
        assert isinstance(sel, xo.Table)
        assert not isinstance(sel, SemanticTable)
        assert sel.execute().shape == (2, 2)

    def test_mutate_on_as_table_stays_semantic(self, orders):
        # as_table() turns a result back into a model: .mutate() registers a
        # dimension on it that a new query can group on.
        tbl_model = orders.group_by("cust").aggregate("revenue").as_table()
        mut = tbl_model.mutate(big=lambda t: t.revenue > 50)
        assert isinstance(mut, SemanticModel)
        assert "big" in mut.dimensions
        df = (
            mut.with_measures(n=lambda t: t.count())
            .group_by("big")
            .aggregate("n")
            .order_by("big")
            .execute()
        )
        assert df["big"].tolist() == [False, True]
        assert df["n"].tolist() == [1, 1]

    def test_as_table_from_filter_is_still_definition(self, orders):
        filtered_model = orders.filter(lambda t: t.amt > 10).as_table()
        with pytest.raises(QueryError, match="definition, not a query"):
            filtered_model.execute()
        with pytest.raises(NotImplementedError, match="to_ibis"):
            filtered_model.select("cust")

    def test_compare_periods_is_query_result(self, orders):
        cp = orders.compare_periods(
            dimensions=["cust"],
            measures=["revenue"],
            current_time_range={"start": "2024-02-01", "end": "2024-02-28"},
            previous_time_range={"start": "2024-01-01", "end": "2024-01-31"},
        )
        sel = cp.select("cust", "revenue_current", "revenue_previous")
        assert isinstance(sel, xo.Table)
        assert not isinstance(sel, SemanticTable)
        df = sel.execute()
        assert set(df.columns) == {"cust", "revenue_current", "revenue_previous"}

        mut = cp.mutate(delta=lambda t: t.revenue_current - t.revenue_previous)
        assert isinstance(mut, SemanticModel)
        assert "delta" in mut.dimensions
        assert mut.execute()["delta"].tolist() == [20, 20]


class TestDefinitionSideRefusals:
    def test_select_refused_on_definitions(self, orders, customers):
        for expr in (
            orders,
            orders.filter(lambda t: t.amt > 5),
            orders.order_by("cust"),
            orders.limit(2),
            orders.join_one(customers, on="cust"),
            orders.group_by("cust"),
        ):
            with pytest.raises(NotImplementedError, match="to_ibis"):
                expr.select("cust")

    def test_mutate_refused_on_group_by(self, orders):
        for expr in (
            orders.group_by("cust"),
            orders.group_by("cust").order_by("cust"),
            orders.group_by("cust").limit(2),
        ):
            with pytest.raises(QueryError, match="before .aggregate"):
                expr.mutate(x=lambda t: t.amt * 2)

    def test_execute_refused_on_definitions(self, orders, customers):
        for expr in (
            orders,
            orders.filter(lambda t: t.amt > 5),
            orders.join_one(customers, on="cust"),
        ):
            with pytest.raises(QueryError, match="to_ibis"):
                expr.execute()

    def test_blocked_ibis_method_error_mentions_to_ibis(self, orders):
        with pytest.raises(AttributeError, match="to_ibis"):
            orders.head(2)
