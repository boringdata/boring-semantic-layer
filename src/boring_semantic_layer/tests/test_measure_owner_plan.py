"""Which rows a measure aggregates on a joined model (#315).

Every expected value is also computed by hand-written SQL on DuckDB, over the
same rows, by the ``sql`` fixture.
"""

import duckdb
import ibis
import pandas as pd
import pytest
from ibis import _

from boring_semantic_layer._xorq import HAS_XORQ
from boring_semantic_layer.api import to_semantic_table

# a JOIN b USING (id) has three rows: (1, x, 10), (1, x, 10), (2, y, 20).
A = pd.DataFrame({"id": [1, 1, 2], "score": [5, 6, 7], "g": ["x", "x", "y"]})
B = pd.DataFrame({"id": [1, 2], "score": [10.0, 20.0]})
C = pd.DataFrame({"id": [1, 1, 1, 2], "z": [1, 2, 3, 4]})


@pytest.fixture(scope="module")
def sql():
    con = duckdb.connect()
    for name, df in {"a": A, "b": B, "c": C}.items():
        con.register(name, df)

    def run(query):
        rows = con.execute(query).fetchall()
        return rows[0][0] if len(rows) == 1 and len(rows[0]) == 1 else dict(rows)

    yield run
    con.close()


def _a(columns=("id", "score", "g")):
    return (
        to_semantic_table(ibis.memtable(A[list(columns)]), name="a")
        .with_dimensions(**{c: _[c] for c in columns})
        .with_measures(ac=_.count())
    )


def _b():
    return (
        to_semantic_table(ibis.memtable(B), name="b")
        .with_dimensions(score=_.score, tw=_.score * 2)
        .with_measures(braw=_.score.sum(), bsum=_.tw.sum(), bc=_.count())
    )


def _joined(join="join_one", left=None):
    return getattr(_a() if left is None else left, join)(_b(), on="id")


def _value(expr, name):
    return expr.execute()[name].tolist()


def _by_g(expr, name):
    rows = expr.execute()
    return dict(zip(rows["a.g"], rows[name], strict=True))


# SUM(b.score) over b's rows that join a: each b row counts once.
_B_SUM = "SELECT SUM(score) FROM b WHERE id IN (SELECT id FROM a)"


@pytest.mark.parametrize("join", ["join_one", "join_many"])
@pytest.mark.parametrize("name", ["b.braw", "a.ac", "w"])
def test_wrapper_measure_reading_one_model_aggregates_its_rows(sql, join, name):
    model = _joined(join).with_measures(**{name: lambda t: t["b.score"].sum() * 2})
    # Over the joined rows it would be 2 * 40 = 80.
    assert sql(f"SELECT 2 * ({_B_SUM})") == 60
    assert _value(model.aggregate(name), name) == [60]


@pytest.mark.parametrize("join", ["join_one", "join_many"])
@pytest.mark.parametrize("name", ["b.braw", "w"])
def test_serialized_wrapper_measure_keeps_its_owner(sql, join, name):
    pytest.importorskip("xorq")
    from boring_semantic_layer.serialization import from_tagged, to_tagged

    model = _joined(join).with_measures(**{name: lambda t: t["b.score"].sum() * 2})
    restored = from_tagged(to_tagged(model))
    assert sql(f"SELECT 2 * ({_B_SUM})") == 60
    assert _value(restored.aggregate(name), name) == [60]


@pytest.mark.parametrize("join", ["join_one", "join_many"])
def test_inline_alias_named_like_a_stored_measure_keeps_the_calc_on_the_stored_one(sql, join):
    model = _joined(join).with_measures(v=lambda t: t["b.braw"] + 1)
    row = model.aggregate("v", **{"b.braw": lambda t: t.count()}).execute()
    # v reads the stored b.braw; the inline b.braw only names a joined-row count.
    assert sql(f"SELECT ({_B_SUM}) + 1") == 31
    assert sql("SELECT COUNT(*) FROM a JOIN b USING (id)") == 3
    assert row.to_dict("records") == [{"v": 31, "b.braw": 3}]


@pytest.mark.parametrize("join", ["join_one", "join_many"])
@pytest.mark.parametrize("siblings", [(), ("b.bc",)], ids=["alone", "with_sibling"])
def test_chained_wrapper_measures_keep_the_inner_owner(sql, join, siblings):
    model = (
        _joined(join)
        .with_measures(w=lambda t: t["b.score"].sum())
        .with_measures(v=lambda t: t.w + 1)
    )
    assert sql(f"SELECT ({_B_SUM}) + 1") == 31
    assert _value(model.aggregate("v", *siblings), "v") == [31]


@pytest.mark.parametrize("siblings", [(), ("b.bc",)], ids=["alone", "with_sibling"])
def test_model_column_named_like_a_qualified_field_does_not_shadow_the_model(sql, siblings):
    # The left table has a raw column literally named "b.score".
    left = (
        to_semantic_table(
            ibis.memtable({"id": [1, 2], "b.score": [99, 0], "score": [1, 2]}), name="l"
        )
        .with_dimensions(id=_.id)
        .with_measures(cnt=_.count())
    )
    joined = left.join_one(_b(), on="id")
    assert sql("SELECT SUM(b.score) FROM b JOIN (VALUES (1), (2)) l(id) USING (id)") == 30
    query = joined.aggregate(*siblings, total=lambda t: t.b.score.sum())
    assert _value(query, "total") == [30]


@pytest.mark.parametrize("join", ["join_one", "join_many"])
def test_ordered_limited_rows_keep_their_order(sql, join):
    joined = _joined(join)
    query = "SELECT MAX(id) FROM (SELECT a.id FROM a JOIN b USING (id) ORDER BY a.id {} LIMIT 1)"
    assert sql(query.format("DESC")) == 2
    assert sql(query.format("ASC")) == 1
    for key, expected in ((_.id.desc(), 2), (_.id.asc(), 1)):
        top = joined.order_by(key).as_table().limit(1).as_table()
        assert _value(top.aggregate(mx=lambda t: t.id.max()), "mx") == [expected]


@pytest.mark.parametrize("join", ["join_one", "join_many"])
def test_filter_after_order_by_before_as_table_keeps_measure_owner(sql, join):
    flat = _joined(join).order_by("id").filter(_["a.id"] > 0).as_table()
    assert sql("SELECT SUM(score) FROM b WHERE id IN (SELECT id FROM a WHERE id > 0)") == 30
    assert _value(flat.aggregate("b.braw"), "b.braw") == [30]


@pytest.mark.parametrize("join", ["join_one", "join_many"])
def test_filter_after_limit_before_as_table_refuses_join_measures(join):
    flat = _joined(join).limit(3).filter(_["a.id"] > 0).as_table()
    with pytest.raises(ValueError, match="limit"):
        flat.aggregate("b.braw").execute()


@pytest.mark.parametrize("join", ["join_one", "join_many"])
def test_explicit_expressions_on_a_flattened_join_aggregate_the_joined_rows(sql, join):
    # An expression written in the query, or declared on a relation that
    # no longer knows its models, aggregates the rows it is given.
    assert sql("SELECT SUM(b.score) FROM a JOIN b USING (id)") == 40
    flat = _joined(join).as_table()
    assert _value(flat.aggregate(total=lambda t: t["b.score"].sum()), "total") == [40]
    limited = _joined(join, left=_a(("id", "g"))).limit(3).as_table()
    declared = limited.with_measures(w=lambda t: t.score.sum())
    assert _value(declared.aggregate("w"), "w") == [40]


# Per a.g, over b's rows that join the group (each b row once), and over
# the joined rows for t.count().
_B_ROWS = "SELECT DISTINCT a.g, b.id, b.score FROM a JOIN b USING (id)"
_GROUP_CALCS = {
    "distinct": (
        lambda t: t["b.score"].nunique() + t["b.bc"],
        f"SELECT g, COUNT(DISTINCT score) + COUNT(*) FROM ({_B_ROWS}) GROUP BY g",
        {"x": 2, "y": 2},
    ),
    "count": (
        lambda t: t.count() + t["b.bc"],
        "SELECT g, COUNT(*) + COUNT(DISTINCT b.id) FROM a JOIN b USING (id) GROUP BY g",
        {"x": 3, "y": 2},
    ),
    "mean": (
        lambda t: t["b.score"].mean() / t.all(t["b.score"].mean()),
        f"SELECT g, AVG(score) / (SELECT AVG(score) FROM ({_B_ROWS})) FROM ({_B_ROWS}) GROUP BY g",
        {"x": 2 / 3, "y": 4 / 3},
    ),
}


@pytest.mark.parametrize("case", sorted(_GROUP_CALCS))
def test_grouped_calc_reads_each_model_at_its_grain(sql, case):
    calc, query, expected = _GROUP_CALCS[case]
    assert sql(query) == pytest.approx(expected)
    model = _joined().with_measures(w=calc).group_by("a.g")
    assert _by_g(model.aggregate("w"), "w") == pytest.approx(expected)


@pytest.mark.parametrize("join", ["join_one", "join_many"])
def test_filtered_reduction_over_two_models_refuses_unrelated_fan_out(sql, join):
    c = to_semantic_table(ibis.memtable(C), name="c").with_dimensions(z=_.z)
    joined = _joined(join).join_many(c, on="id")
    # c repeats every a-b row three times for x: over the joined rows,
    # SUM(b.score) WHERE a.score > 5 is 30 for x instead of 10.
    query = "SELECT a.g, SUM(b.score) FROM a JOIN b USING (id) {} WHERE a.score > 5 GROUP BY a.g"
    assert sql(query.format("")) == {"x": 10, "y": 20}
    assert sql(query.format("JOIN c USING (id)")) == {"x": 30, "y": 20}
    query = joined.with_measures(w=lambda t: t.b.score.sum(where=t.a.score > 5) + t.a.ac)
    with pytest.raises(ValueError, match="fan"):
        query.group_by("a.g").aggregate("w").execute()


def _fees():
    region = pd.DataFrame({"id": [1, 2], "region": ["x", "y"], "fee": [77, 88]})
    fee = pd.DataFrame({"id": [1, 2], "fee": [10, 20]})
    left = to_semantic_table(ibis.memtable(region), name="c").with_dimensions(
        region=lambda t: t.region
    )
    right = to_semantic_table(ibis.memtable(fee), name="d").with_measures(
        fee_total=lambda t: t.fee.sum()
    )
    return left.join_one(right, on=lambda l, r: l.id == r.id), region, fee


@pytest.mark.parametrize("name", ["fee_total", "d.fee_total"])
def test_right_measure_by_bare_name_reads_its_own_column(name):
    joined, region, fee = _fees()
    con = duckdb.connect()
    con.register("c", region)
    con.register("d", fee)
    expected = dict(
        con.execute("SELECT region, SUM(d.fee) FROM c JOIN d USING (id) GROUP BY region").fetchall()
    )
    assert expected == {"x": 10, "y": 20}
    rows = joined.group_by("c.region").aggregate(name).execute()
    assert dict(zip(rows["c.region"], rows[name], strict=True)) == expected


def _facts():
    facts = pd.DataFrame({"k": [1, 1, 2], "x": [10, 20, 70]})
    dims = pd.DataFrame({"id": [1, 2], "label": ["a", "b"], "x": [1000, 2000]})
    u = (
        to_semantic_table(ibis.memtable(facts), name="u")
        .with_dimensions(k=lambda t: t.k)
        .with_measures(n=lambda t: t.count())
    )
    v = (
        to_semantic_table(ibis.memtable(dims), name="v")
        .with_dimensions(label=lambda t: t.label, vx=lambda t: t.x)
        .with_measures(vmax=lambda t: t.x.max())
    )
    con = duckdb.connect()
    con.register("facts", facts)
    con.register("dims", dims)
    return u.join_one(v, on=lambda a, b: a.k == b.id), con


def test_with_dimensions_after_filter_reads_the_right_model():
    joined, con = _facts()
    expected = dict(
        con.execute(
            "SELECT d.x, COUNT(*) FROM facts f LEFT JOIN dims d ON f.k = d.id "
            "WHERE f.k > 0 GROUP BY d.x"
        ).fetchall()
    )
    assert expected == {1000: 2, 2000: 1}
    model = joined.filter(lambda t: t.k > 0).with_dimensions(d=lambda t: t["v.vx"])
    rows = model.group_by("d").aggregate("u.n").execute()
    assert dict(zip(rows["d"], rows["u.n"], strict=True)) == expected


@pytest.mark.parametrize(
    "measure",
    [lambda t: t["v.vx"].max(), lambda t: t["v.vmax"] * 1],
    ids=["column", "calc"],
)
@pytest.mark.parametrize("filtered", [False, True], ids=["joined", "filtered"])
def test_with_measures_on_a_joined_model_reads_the_right_model(measure, filtered):
    joined, con = _facts()
    expected = dict(
        con.execute(
            "SELECT f.k, MAX(d.x) FROM facts f LEFT JOIN dims d ON f.k = d.id GROUP BY f.k"
        ).fetchall()
    )
    assert expected == {1: 1000, 2: 2000}
    model = joined.filter(lambda t: t.k > 0) if filtered else joined
    rows = model.with_measures(m=measure).group_by("u.k").aggregate("m").execute()
    assert dict(zip(rows["u.k"], rows["m"], strict=True)) == expected


# -- flattening keeps every filter and ordering of the chain ---------------


@pytest.mark.parametrize("join", ["join_one", "join_many"])
@pytest.mark.parametrize(
    ("name", "query", "expected"),
    [
        ("a.ac", "SELECT COUNT(*) FROM a WHERE id > 1", 1),
        ("b.braw", "SELECT SUM(score) FROM b WHERE id IN (SELECT id FROM a WHERE id > 1)", 20),
    ],
)
def test_repeated_order_by_after_a_filter_keeps_the_filter(sql, join, name, query, expected):
    assert sql(query) == expected
    flat = _joined(join).filter(_["a.id"] > 1).order_by("id").order_by("id").as_table()
    assert _value(flat.aggregate(name), name) == [expected]


@pytest.mark.parametrize("join", ["join_one", "join_many"])
def test_ordering_after_a_filter_survives_a_later_limit(sql, join):
    query = (
        "SELECT MAX(id) FROM (SELECT a.id FROM a JOIN b USING (id) WHERE a.id > 0 "
        "ORDER BY a.id {} LIMIT 1)"
    )
    for key, direction in ((_.id.desc(), "DESC"), (_.id.asc(), "ASC")):
        expected = sql(query.format(direction))
        assert expected == (2 if direction == "DESC" else 1)
        flat = _joined(join).filter(_["a.id"] > 0).order_by(key).as_table()
        top = flat.limit(1).as_table()
        assert _value(top.aggregate(mx=lambda t: t.id.max()), "mx") == [expected]


@pytest.mark.parametrize("join", ["join_one", "join_many"])
def test_filters_on_both_sides_of_an_order_by_all_apply(sql, join):
    assert sql("SELECT SUM(score) FROM b WHERE id > 1 AND id IN (SELECT id FROM a)") == 20
    assert sql("SELECT COUNT(*) FROM a JOIN b USING (id) WHERE a.id > 1") == 1
    chain = _joined(join).filter(_.id > 1).order_by("id").filter(_.id > 0)
    flat = chain.as_table()
    assert _value(flat.aggregate("b.braw"), "b.braw") == [20]
    assert _value(flat.aggregate(n=lambda t: t.count()), "n") == [1]
    declared = chain.with_measures(w=lambda t: t["b.score"].sum())
    assert _value(declared.aggregate("w"), "w") == [20]


# -- a query alias never replaces a stored measure's dependency ------------


@pytest.mark.parametrize("join", ["join_one", "join_many"])
@pytest.mark.parametrize("reverse", [False, True], ids=["alias_first", "alias_last"])
def test_short_alias_of_a_stored_measure_keeps_the_stored_calc_dependency(sql, join, reverse):
    model = _joined(join).with_measures(v=lambda t: t.braw + 1)
    aliases = {"braw": lambda t: t.count(), "other": lambda t: t.v}
    if reverse:
        aliases = dict(reversed(aliases.items()))
    assert sql(f"SELECT ({_B_SUM}) + 1") == 31
    assert sql("SELECT COUNT(*) FROM a JOIN b USING (id)") == 3
    row = model.aggregate(**aliases).execute().to_dict("records")
    assert row == [{**dict.fromkeys(aliases), "braw": 3, "other": 31, "v": 31}]


# -- a compound measure declared on the join lifts each reduction ----------


_COMPOUND = {
    "sum_plus_count": (
        lambda t: t.b.score.sum() + t.count(),
        f"SELECT ({_B_SUM}) + (SELECT COUNT(*) FROM a JOIN b USING (id))",
        "SELECT g, SUM(score) + MAX(n) FROM (SELECT DISTINCT a.g, b.id, b.score FROM a "
        "JOIN b USING (id)) JOIN (SELECT g, COUNT(*) n FROM a JOIN b USING (id) GROUP BY g) "
        "USING (g) GROUP BY g",
        33,
        {"x": 12, "y": 21},
    ),
    "sum_per_count": (
        lambda t: t.b.score.sum() / t.count(),
        f"SELECT ({_B_SUM}) / (SELECT COUNT(*) FROM a JOIN b USING (id))",
        "SELECT g, SUM(score) / MAX(n) FROM (SELECT DISTINCT a.g, b.id, b.score FROM a "
        "JOIN b USING (id)) JOIN (SELECT g, COUNT(*) n FROM a JOIN b USING (id) GROUP BY g) "
        "USING (g) GROUP BY g",
        10,
        {"x": 5, "y": 20},
    ),
}


@pytest.mark.parametrize("join", ["join_one", "join_many"])
@pytest.mark.parametrize("case", sorted(_COMPOUND))
def test_compound_join_measure_aggregates_each_reduction_at_its_grain(sql, join, case):
    # b's own SUM(score) is 30; t.count() counts the 3 joined rows.
    measure, total_sql, grouped_sql, total, grouped = _COMPOUND[case]
    assert sql(total_sql) == pytest.approx(total)
    assert sql(grouped_sql) == pytest.approx(grouped)
    model = _joined(join).with_measures(w=measure)
    assert _value(model.aggregate("w"), "w") == pytest.approx([total])
    assert _by_g(model.group_by("a.g").aggregate("w"), "w") == pytest.approx(grouped)


# -- positional column access reads the declaring model's columns ----------


P = pd.DataFrame({"id": [1, 2], "score": [10, 40], "last": [100, 900]})
Q = pd.DataFrame({"id": [1, 2], "last": [90, 80], "score": [60, 50]})
Z = pd.DataFrame({"id": [1, 1, 2], "z": [1, 2, 3]})


@pytest.fixture(scope="module")
def positional_sql():
    con = duckdb.connect()
    for name, df in {"p": P, "q": Q, "zt": Z}.items():
        con.register(name, df)
    yield lambda query: dict(con.execute(query).fetchall())
    con.close()


def _p(position, direct):
    def column(t):
        return t[position] if direct else t[t.columns[position]]

    return to_semantic_table(ibis.memtable(P), name="p").with_measures(
        m=lambda t: column(t).sum(),
        v=lambda t: column(t).sum() / t.all(column(t).sum()),
    )


@pytest.mark.parametrize("join", ["join_one", "join_many"])
@pytest.mark.parametrize("name", ["p.m", "p.v"])
@pytest.mark.parametrize("direct", [True, False])
def test_positional_column_in_a_right_model_measure_reads_that_model(
    positional_sql, join, name, direct
):
    # p.columns[1] is score; on the join, position 1 is q's "last".
    query = {
        "p.m": "SELECT q.id, SUM(p.score) FROM q JOIN p USING (id) GROUP BY q.id",
        "p.v": "SELECT q.id, p.score / SUM(p.score) OVER () FROM q JOIN p USING (id)",
    }[name]
    expected = positional_sql(query)
    assert expected == pytest.approx({"m": {1: 10, 2: 40}, "v": {1: 0.2, 2: 0.8}}[name[2:]])
    q = to_semantic_table(ibis.memtable(Q), name="q").with_dimensions(id=_.id)
    rows = getattr(q, join)(_p(1, direct), on="id").group_by("q.id").aggregate(name).execute()
    assert dict(zip(rows["q.id"], rows[name], strict=True)) == pytest.approx(expected)


@pytest.mark.parametrize("join", ["join_one", "join_many"])
@pytest.mark.parametrize("name", ["p.m", "p.v"])
@pytest.mark.parametrize("direct", [True, False])
def test_positional_column_in_a_root_measure_ignores_joined_columns(
    positional_sql, join, name, direct
):
    # p.columns[-1] is last; on the join, the last column is zt's "z".
    query = {
        "p.m": "SELECT id, last FROM p",
        "p.v": "SELECT id, last / SUM(last) OVER () FROM p",
    }[name]
    expected = positional_sql(query)
    assert expected == pytest.approx({"m": {1: 100, 2: 900}, "v": {1: 0.1, 2: 0.9}}[name[2:]])
    zt = to_semantic_table(ibis.memtable(Z), name="zt").with_dimensions(z=_.z)
    p = _p(-1, direct).with_dimensions(id=_.id)
    rows = getattr(p, join)(zt, on="id").group_by("p.id").aggregate(name).execute()
    assert dict(zip(rows["p.id"], rows[name], strict=True)) == pytest.approx(expected)


@pytest.mark.parametrize("column", ["field", "column", "dimension"])
def test_namespace_methods_do_not_shadow_columns(positional_sql, column):
    p = to_semantic_table(ibis.memtable(P.rename(columns={"score": column})), name="p")
    p = p.with_measures(m=lambda t: getattr(t, column).sum())
    q = to_semantic_table(ibis.memtable(Q), name="q").with_dimensions(id=_.id)
    rows = q.join_one(p, on="id").group_by("q.id").aggregate("p.m").execute()
    assert dict(zip(rows["q.id"], rows["p.m"], strict=True)) == positional_sql(
        "SELECT id, score FROM p"
    )


def test_user_metadata_cannot_disable_a_serialized_measure(sql):
    pytest.importorskip("xorq")
    from boring_semantic_layer.serialization import from_tagged, to_tagged

    model = _a().with_measures(total={"expr": _.score.sum(), "metadata": {"unavailable": False}})
    restored = from_tagged(to_tagged(model))
    assert _value(restored.aggregate("total"), "total") == [sql("SELECT SUM(score) FROM a")]


# -- a measure's owner is the model that declared it, whatever its name ----


@pytest.mark.parametrize("join", ["join_one", "join_many"])
def test_right_model_with_a_dotted_name_owns_its_measures(sql, join):
    right = to_semantic_table(ibis.memtable(B), name="d.foo").with_measures(fee=_.score.sum())
    joined = getattr(_a(), join)(right, on="id")
    expected = sql(f"SELECT g, SUM(score) FROM ({_B_ROWS}) GROUP BY g")
    assert expected == {"x": 10, "y": 20}
    assert _by_g(joined.group_by("a.g").aggregate("fee"), "fee") == expected


@pytest.mark.parametrize("join", ["join_one", "join_many"])
def test_output_alias_cannot_collide_with_a_generated_column(sql, join):
    assert sql("SELECT COUNT(*) FROM a JOIN b USING (id)") == 3
    assert sql("SELECT SUM(a.score) FROM a JOIN b USING (id)") == 18
    aliases = {"b.braw": lambda t: t.count(), "__bsl_out_b_braw": lambda t: t.score.sum()}
    row = _joined(join).aggregate(**aliases).execute().to_dict("records")
    assert row == [{"b.braw": 3, "__bsl_out_b_braw": 18}]


@pytest.mark.parametrize("join", ["join_one", "join_many"])
def test_limited_flattened_join_serializes_and_still_refuses(sql, join):
    pytest.importorskip("xorq")
    from boring_semantic_layer.serialization import from_tagged, to_tagged

    restored = from_tagged(to_tagged(_joined(join).limit(1).as_table()))
    with pytest.raises(ValueError, match="limit"):
        restored.aggregate("b.braw").execute()
    assert sql("SELECT COUNT(*) FROM (SELECT * FROM a JOIN b USING (id) LIMIT 1)") == 1
    assert _value(restored.aggregate(n=lambda t: t.count()), "n") == [1]


_QUERIES = {
    "stored": (lambda j: j.aggregate("b.braw"), "b.braw", _B_SUM, 30),
    "declared": (
        lambda j: j.with_measures(w=lambda t: t["b.score"].sum() * 2).aggregate("w"),
        "w",
        f"SELECT 2 * ({_B_SUM})",
        60,
    ),
    "compound": (
        lambda j: j.with_measures(w=lambda t: t.a.score.sum() + t.count()).aggregate("w"),
        "w",
        "SELECT (SELECT SUM(score) FROM a) + (SELECT COUNT(*) FROM a JOIN b USING (id))",
        21,
    ),
}


@pytest.mark.parametrize("join", ["join_one", "join_many"])
@pytest.mark.parametrize("case", sorted(_QUERIES))
def test_serialized_query_recovers_each_model_table(sql, join, case):
    pytest.importorskip("xorq")
    from boring_semantic_layer.serialization import from_tagged, to_tagged

    query, name, expected_sql, expected = _QUERIES[case]
    assert sql(expected_sql) == expected
    restored = from_tagged(to_tagged(query(_joined(join))))
    assert _value(restored, name) == [expected]


@pytest.mark.parametrize(("name", "expected"), [("a.ac", 3), ("b.bc", 2)])
def test_cross_join_aggregates_each_model_on_its_own_rows(sql, name, expected):
    query = {"a.ac": "SELECT COUNT(*) FROM a", "b.bc": "SELECT COUNT(*) FROM b"}[name]
    assert sql(query) == expected
    assert sql("SELECT COUNT(*) FROM a CROSS JOIN b") == 6
    assert _value(_a().join_cross(_b()).aggregate(name), name) == [expected]


_COUNTS = {
    "a.ac": "SELECT COUNT(*) FROM a",
    "b.bc": "SELECT COUNT(*) FROM b WHERE id IN (SELECT id FROM a)",
    "cnt": "SELECT COUNT(*) FROM a JOIN b USING (id)",
}


@pytest.mark.parametrize("join", ["join_one", "join_many"])
def test_counts_of_each_model_and_of_the_joined_rows_on_plain_ibis(sql, join):
    assert {name: sql(query) for name, query in _COUNTS.items()} == {"a.ac": 3, "b.bc": 2, "cnt": 3}
    con = ibis.duckdb.connect()
    a = to_semantic_table(con.create_table("a", A), name="a").with_measures(ac=_.count())
    b = to_semantic_table(con.create_table("b", B), name="b").with_measures(bc=_.count())
    row = getattr(a, join)(b, on="id").aggregate("a.ac", "b.bc", cnt=lambda t: t.count())
    assert row.execute().to_dict("records") == [{"a.ac": 3, "b.bc": 2, "cnt": 3}]


@pytest.mark.xfail(
    HAS_XORQ,
    reason="xorq's DataFusion join_selection rule reports a schema mismatch; pre-existing on main",
    raises=ValueError,
    strict=True,
)
@pytest.mark.parametrize("join", ["join_one", "join_many"])
def test_counts_of_each_model_and_of_the_joined_rows(sql, join):
    assert {name: sql(query) for name, query in _COUNTS.items()} == {"a.ac": 3, "b.bc": 2, "cnt": 3}
    row = _joined(join).aggregate("a.ac", "b.bc", cnt=lambda t: t.count()).execute()
    assert row.to_dict("records") == [{"a.ac": 3, "b.bc": 2, "cnt": 3}]


# -- a keyless join keeps each side's participation (#329 review, round 2) --


def _cross(right=None):
    return _a().join_cross(_b() if right is None else right)


def _is_null(value):
    return value is None or pd.isna(value)


_CROSS_FILTERS = {
    # Filtering one side of a cross join empties or keeps the other side.
    "b_empties_a": (
        lambda t: t["b.score"] > 25,
        "a.ac",
        "SELECT COUNT(*) FROM a WHERE EXISTS (SELECT 1 FROM b WHERE score > 25)",
        0,
    ),
    "a_empties_b": (
        lambda t: t["a.id"] > 5,
        "b.braw",
        "SELECT SUM(score) FROM b WHERE EXISTS (SELECT 1 FROM a WHERE id > 5)",
        None,
    ),
    "b_keeps_a": (
        lambda t: t["b.score"] > 15,
        "a.ac",
        "SELECT COUNT(*) FROM a WHERE EXISTS (SELECT 1 FROM b WHERE score > 15)",
        3,
    ),
    "a_keeps_b": (
        lambda t: t["a.id"] > 1,
        "b.braw",
        "SELECT SUM(score) FROM b WHERE EXISTS (SELECT 1 FROM a WHERE id > 1)",
        30,
    ),
}


@pytest.mark.parametrize("case", sorted(_CROSS_FILTERS))
def test_cross_join_filter_on_one_side_restricts_the_other(sql, case):
    predicate, name, query, expected = _CROSS_FILTERS[case]
    if expected is None:
        assert _is_null(sql(query))
        assert [_is_null(v) for v in _value(_cross().filter(predicate).aggregate(name), name)] == [
            True
        ]
        return
    assert sql(query) == expected
    assert _value(_cross().filter(predicate).aggregate(name), name) == [expected]


def test_cross_join_without_filter_aggregates_each_model_on_its_own_rows(sql):
    assert sql("SELECT COUNT(*) FROM a WHERE EXISTS (SELECT 1 FROM b)") == 3
    assert sql("SELECT SUM(score) FROM b WHERE EXISTS (SELECT 1 FROM a)") == 30
    row = _cross().aggregate("a.ac", "b.braw").execute().to_dict("records")
    assert row == [{"a.ac": 3, "b.braw": 30}]


@pytest.mark.parametrize("backend", ["memtable", "plain_ibis"])
def test_cross_join_with_an_empty_side_has_no_participating_rows(sql, backend):
    assert sql("SELECT COUNT(*) FROM a WHERE EXISTS (SELECT 1 FROM b WHERE id < 0)") == 0
    if backend == "memtable":
        # DataFusion cannot plan a join against a pandas frame with no rows.
        table = ibis.memtable(B).filter(_.id < 0)
    else:
        table = ibis.duckdb.connect().create_table("b", B.iloc[:0])
    empty = to_semantic_table(table, name="b").with_measures(bc=_.count())
    row = _cross(empty).aggregate("a.ac", "b.bc").execute().to_dict("records")
    assert row == [{"a.ac": 0, "b.bc": 0}]


@pytest.mark.parametrize(
    "backend",
    [
        pytest.param(
            "memtable",
            marks=pytest.mark.xfail(
                HAS_XORQ,
                reason="DataFusion's schema-metadata check fails on any grouping over a "
                "cross join of two pandas frames; pre-existing on main",
                raises=ValueError,
                strict=True,
            ),
        ),
        "plain_ibis",
    ],
)
def test_grouped_cross_join_attaches_the_other_side_to_every_group(sql, backend):
    expected_a = sql(
        "SELECT g, COUNT(*) FROM a WHERE EXISTS (SELECT 1 FROM b WHERE score > 15) GROUP BY g"
    )
    expected_b = sql(
        "SELECT g, (SELECT SUM(score) FROM b WHERE score > 15) FROM (SELECT DISTINCT g FROM a)"
    )
    assert (expected_a, expected_b) == ({"x": 2, "y": 1}, {"x": 20, "y": 20})
    a, b = (_a(), _b()) if backend == "memtable" else _plain_models()
    query = (
        a.join_cross(b)
        .filter(lambda t: t["b.score"] > 15)
        .group_by("a.g")
        .aggregate("a.ac", "b.braw")
    )
    assert _by_g(query, "a.ac") == expected_a
    assert _by_g(query, "b.braw") == expected_b


# -- generated columns never collide with requested names, whatever the case --


def _plain_models():
    """``a`` and ``b`` on a plain ibis DuckDB connection (never xorq)."""
    con = ibis.duckdb.connect()
    a = (
        to_semantic_table(con.create_table("a", A), name="a")
        .with_dimensions(id=_.id, score=_.score, g=_.g)
        .with_measures(ac=_.count())
    )
    b = (
        to_semantic_table(con.create_table("b", B), name="b")
        .with_dimensions(score=_.score)
        .with_measures(braw=_.score.sum())
    )
    return a, b


def _plain_joined(join):
    a, b = _plain_models()
    return getattr(a, join)(b, on="id")


@pytest.mark.parametrize("backend", ["memtable", "plain_ibis"])
@pytest.mark.parametrize("join", ["join_one", "join_many"])
def test_output_alias_differing_only_in_case_from_a_generated_column(sql, join, backend):
    assert sql("SELECT COUNT(*) FROM a JOIN b USING (id)") == 3
    assert sql("SELECT SUM(a.score) FROM a JOIN b USING (id)") == 18
    joined = _joined(join) if backend == "memtable" else _plain_joined(join)
    aliases = {"b.braw": lambda t: t.count(), "__BSL_OUT_B_BRAW": lambda t: t.score.sum()}
    row = joined.aggregate(**aliases).execute().to_dict("records")
    assert row == [{"b.braw": 3, "__BSL_OUT_B_BRAW": 18}]


# -- index() weights by the model that declared the measure ------------------

L = pd.DataFrame({"id": [1, 2], "score": [77, 88], "g": ["x", "y"]})


@pytest.fixture(scope="module")
def fee_sql():
    con = duckdb.connect()
    con.register("l", L)
    con.register("d", B)
    yield lambda query: dict(con.execute(query).fetchall())
    con.close()


def _l():
    return to_semantic_table(ibis.memtable(L), name="l").with_dimensions(id=_.id, g=_.g)


def _by_column(expr, key, name):
    rows = expr.execute()
    return dict(zip(rows[key], rows[name], strict=True))


def _weights(index):
    rows = index.execute()
    return dict(zip(rows["fieldValue"], rows["weight"], strict=True))


_FEE_BY_G = "SELECT l.g, SUM(d.score) FROM l JOIN d USING (id) GROUP BY l.g"


@pytest.mark.parametrize("join", ["join_one", "join_many"])
def test_index_weight_of_a_dotted_model_name_reads_that_model(fee_sql, join):
    right = to_semantic_table(ibis.memtable(B), name="d.foo").with_measures(fee=_.score.sum())
    joined = getattr(_l(), join)(right, on="id")
    expected = fee_sql(_FEE_BY_G)
    assert expected == {"x": 10, "y": 20}
    assert _by_column(joined.group_by("l.g").aggregate("d.foo.fee"), "l.g", "d.foo.fee") == expected
    assert _weights(joined.index("l.g", by="d.foo.fee")) == expected


# -- a right model without a name ----------------------------------------------


def _unnamed(columns=("id", "score")):
    # A projection has no table name, so the model has none either.
    return (
        to_semantic_table(ibis.memtable(B).select(*columns))
        .with_measures(fee=_.score.sum(), n=_.count())
        .with_measures(share=lambda t: t.score.sum() / t.all(t.score.sum()))
    )


@pytest.mark.parametrize("join", ["join_one", "join_many"])
@pytest.mark.parametrize("name", ["fee", "share"])
def test_unnamed_right_measure_reading_a_shared_column_refuses(fee_sql, join, name):
    # On the flattened join, "score" is l's column: summing it gives 77/88.
    assert fee_sql(_FEE_BY_G) == {"x": 10, "y": 20}
    assert fee_sql("SELECT l.g, SUM(l.score) FROM l JOIN d USING (id) GROUP BY l.g") == {
        "x": 77,
        "y": 88,
    }
    joined = getattr(_l(), join)(_unnamed(), on="id")
    assert _unnamed().name is None
    with pytest.raises(ValueError, match=rf"(?s)'{name}'.*no name.*'score'"):
        joined.group_by("l.g").aggregate(name).execute()


@pytest.mark.parametrize("join", ["join_one", "join_many"])
def test_unnamed_right_index_weight_reads_that_model(fee_sql, join):
    expected = fee_sql(_FEE_BY_G)
    assert expected == {"x": 10, "y": 20}
    joined = getattr(_l(), join)(_unnamed(), on="id")
    assert _weights(joined.index("l.g", by="fee")) == expected


@pytest.mark.parametrize("join", ["join_one", "join_many"])
def test_unnamed_right_measure_reading_its_own_column_still_aggregates(join):
    # Only "fee" is read, and only the unnamed model has it.
    con = duckdb.connect()
    con.register("l", L)
    con.register("d", B.rename(columns={"score": "fee"}))
    expected = dict(
        con.execute("SELECT l.g, SUM(d.fee) FROM l JOIN d USING (id) GROUP BY l.g").fetchall()
    )
    assert expected == {"x": 10, "y": 20}
    right = to_semantic_table(
        ibis.memtable(B.rename(columns={"score": "fee"})).select("id", "fee")
    ).with_measures(total=_.fee.sum(), n=_.count())
    joined = getattr(_l(), join)(right, on="id")
    assert _by_column(joined.group_by("l.g").aggregate("total"), "l.g", "total") == expected
    assert con.execute("SELECT COUNT(*) FROM l JOIN d USING (id)").fetchone()[0] == 2
    assert _value(joined.aggregate("n"), "n") == [2]


# -- a query round trip keeps every model's own table -------------------------

P2 = pd.DataFrame({"id": [1, 2], "score": [10.0, 20.0]})
Q2 = pd.DataFrame({"id": [1, 1, 2], "score": [5.0, 6.0, 7.0]})


@pytest.fixture(scope="module")
def shared_sql():
    con = duckdb.connect()
    con.register("p", P2)
    con.register("q", Q2)
    yield lambda query: con.execute(query).fetchone()[0]
    con.close()


def _shared_table_join():
    # yy and zz are two models over the same table; q repeats id 1, so only
    # join_many describes these joins.
    p, q = ibis.memtable(P2), ibis.memtable(Q2)
    x = to_semantic_table(p, name="xx").with_measures(xs=_.score.sum())
    y = to_semantic_table(q, name="yy").with_measures(ys=_.score.sum())
    z = to_semantic_table(q, name="zz").with_measures(zs=_.count())
    return x.join_many(y, on="id").join_many(z, on="id")


_SHARED = {
    "xx.xs": ("SELECT SUM(score) FROM p", 30),
    "yy.ys": ("SELECT SUM(score) FROM q WHERE id IN (SELECT id FROM p)", 18),
    "zz.zs": ("SELECT COUNT(*) FROM q WHERE id IN (SELECT id FROM p)", 3),
}


@pytest.mark.parametrize("name", sorted(_SHARED))
def test_round_trip_keeps_models_that_share_one_table(shared_sql, name):
    pytest.importorskip("xorq")
    from boring_semantic_layer.serialization import from_tagged, to_tagged

    query, expected = _SHARED[name]
    assert shared_sql(query) == expected
    joined = _shared_table_join()
    assert _value(joined.aggregate(name), name) == [expected]
    assert _value(from_tagged(to_tagged(joined)).aggregate(name), name) == [expected]
    if name != "xx.xs":
        assert _value(from_tagged(to_tagged(joined.aggregate(name))), name) == [expected]


def test_query_round_trip_refuses_a_model_table_its_plan_lacks(shared_sql):
    pytest.importorskip("xorq")
    from boring_semantic_layer.serialization import from_tagged, to_tagged

    # Only xx's table is aggregated: the plan holds no table for yy or zz,
    # and recovering one from the plan would hand them xx's table.
    assert shared_sql(_SHARED["xx.xs"][0]) == 30
    query = _shared_table_join().aggregate("xx.xs")
    assert _value(query, "xx.xs") == [30]
    with pytest.raises(ValueError, match="could not recover the table of model 'yy'"):
        from_tagged(to_tagged(query))


@pytest.mark.parametrize("join", ["join_one", "join_many"])
def test_round_trip_keeps_the_ordering_of_a_flattened_model(sql, join):
    pytest.importorskip("xorq")
    from boring_semantic_layer.serialization import from_tagged, to_tagged

    query = "SELECT MAX(id) FROM (SELECT a.id FROM a JOIN b USING (id) ORDER BY a.id {} LIMIT 1)"
    for key, direction, expected in ((_.id.desc(), "DESC", 2), (_.id.asc(), "ASC", 1)):
        assert sql(query.format(direction)) == expected
        for chain in (_joined(join), _joined(join).filter(lambda t: t["a.id"] > 0)):
            ordered = chain.order_by(key).as_table()
            for model in (ordered, from_tagged(to_tagged(ordered))):
                top = model.limit(1).as_table().aggregate(mx=lambda t: t.id.max())
                assert _value(top, "mx") == [expected]


# -- a cross join nested in a keyed join cannot show which rows take part ------

ZS = pd.DataFrame({"z": [8, 9]})


@pytest.fixture(scope="module")
def nested_sql():
    con = duckdb.connect()
    tables = {"a": A, "z": ZS, "p1": pd.DataFrame({"id": [1]}), "p34": pd.DataFrame({"id": [3, 4]})}
    for name, df in tables.items():
        con.register(name, df)

    def run(query):
        rows = con.execute(query).fetchall()
        return rows[0][0] if len(rows) == 1 and len(rows[0]) == 1 else dict(rows)

    yield run
    con.close()


def _nested(p_ids):
    """``a`` joined many to ``p`` cross joined with ``c``: c has no key to a."""
    p = (
        to_semantic_table(ibis.memtable(pd.DataFrame({"id": list(p_ids)})), name="p")
        .with_dimensions(id=_.id)
        .with_measures(pc=_.count())
    )
    c = to_semantic_table(ibis.memtable(ZS), name="c").with_measures(cs=_.z.sum())
    return _a().join_many(p.join_cross(c), on="id")


# c's rows take part only next to an a row whose id p matched.
_NESTED = {
    "filtered": (
        lambda n: n.filter(_["a.g"] == "y").aggregate("c.cs"),
        (1,),
        "SELECT SUM(z) FROM z WHERE EXISTS (SELECT 1 FROM a JOIN p1 USING (id) WHERE a.g = 'y')",
        None,
    ),
    "grouped": (
        lambda n: n.group_by("a.g").aggregate("c.cs"),
        (1,),
        "SELECT g, (SELECT SUM(z) FROM z WHERE EXISTS "
        "(SELECT 1 FROM a a2 JOIN p1 USING (id) WHERE a2.g = ga.g)) "
        "FROM (SELECT DISTINCT g FROM a) ga",
        {"x": 17, "y": None},
    ),
    "unmatched": (
        lambda n: n.aggregate("c.cs"),
        (3, 4),
        "SELECT SUM(z) FROM z WHERE EXISTS (SELECT 1 FROM a JOIN p34 USING (id))",
        None,
    ),
}


@pytest.mark.parametrize("case", sorted(_NESTED))
def test_cross_join_nested_in_a_keyed_join_refuses_its_keyless_model(nested_sql, case):
    # The previous head of this PR gave 17 for every one of them (and 17 for
    # every group): any joined row, matched or not, counted as c taking part.
    query, p_ids, expected_sql, expected = _NESTED[case]
    assert nested_sql(expected_sql) == expected
    with pytest.raises(ValueError, match="join_cross inside the right side of a keyed join"):
        query(_nested(p_ids)).execute()


_NESTED_KEYED = {
    "matched": ((1,), "TRUE", "p1", 1),
    "filtered": ((1,), "a.g = 'y'", "p1", 0),
    "unmatched": ((3, 4), "TRUE", "p34", 0),
}


@pytest.mark.parametrize("case", sorted(_NESTED_KEYED))
def test_keyed_model_inside_a_nested_cross_join_still_aggregates(nested_sql, case):
    # p has the join key: its rows take part where that key matched an a row.
    # main and the previous head of this PR give the same values.
    p_ids, where, table, expected = _NESTED_KEYED[case]
    query = f"SELECT COUNT(*) FROM {table} WHERE id IN (SELECT id FROM a WHERE {where})"
    assert nested_sql(query) == expected
    nested = _nested(p_ids)
    if where != "TRUE":
        nested = nested.filter(_["a.g"] == "y")
    assert _value(nested.aggregate("p.pc"), "p.pc") == [expected]


EW = pd.DataFrame({"w": [1, 2]})


def _outer_cross(nested):
    """``nested`` cross joined at the top level with ``e(w)`` = 1, 2."""
    e = to_semantic_table(ibis.memtable(EW), name="e").with_dimensions(w=_.w)
    return nested.join_cross(e)


@pytest.mark.parametrize("case", sorted(_NESTED))
def test_outer_cross_join_keeps_the_nested_cross_refusal(nested_sql, case):
    # A top-level join_cross over the nested shape made c keyless too, which
    # skipped the refusal: the previous head gave 17 (filtered) and x 17, y 17
    # (grouped). e is not empty, so c's right values are those of _NESTED.
    query, p_ids, expected_sql, expected = _NESTED[case]
    assert nested_sql(expected_sql) == expected
    with pytest.raises(ValueError, match="join_cross inside the right side of a keyed join"):
        query(_outer_cross(_nested(p_ids))).execute()


@pytest.mark.xfail(
    HAS_XORQ,
    reason="DataFusion's schema check fails on this cross join of pandas frames; "
    "pre-existing on main",
    raises=ValueError,
    strict=True,
)
@pytest.mark.parametrize("case", sorted(_NESTED_KEYED))
def test_keyed_model_inside_a_nested_cross_join_under_an_outer_cross_join(nested_sql, case):
    # p keeps aggregating through its key when the whole join is cross joined
    # with a non-empty e.
    p_ids, where, table, expected = _NESTED_KEYED[case]
    query = f"SELECT COUNT(*) FROM {table} WHERE id IN (SELECT id FROM a WHERE {where})"
    assert nested_sql(query) == expected
    nested = _outer_cross(_nested(p_ids))
    if where != "TRUE":
        nested = nested.filter(_["a.g"] == "y")
    assert _value(nested.aggregate("p.pc"), "p.pc") == [expected]


# -- rows of a model no LEFT JOIN pads keep a NULL join key ---------------------

D = pd.DataFrame({"id": pd.array([1, 1, None], dtype="Int64")})


@pytest.fixture(scope="module")
def null_key_sql():
    con = duckdb.connect()
    for name, df in {"d": D, "b": B, "fees": B.rename(columns={"score": "fee"}), "z": ZS}.items():
        con.register(name, df)
    yield lambda query: con.execute(query).fetchone()[0]
    con.close()


def _null_key_models(backend):
    """d(id) = 1, 1, NULL; b(id, score); c(z); bf(id, fee): b with ``fee``."""
    frames = {"d": D, "b": B, "c": ZS, "bf": B.rename(columns={"score": "fee"})}
    if backend == "memtable":
        tables = {name: ibis.memtable(df) for name, df in frames.items()}
    else:
        con = ibis.duckdb.connect()
        tables = {name: con.create_table(name, df) for name, df in frames.items()}
    d = (
        to_semantic_table(tables["d"], name="d")
        .with_dimensions(id=_.id)
        .with_measures(dc=_.count())
    )
    b = to_semantic_table(tables["b"], name="b").with_dimensions(score=_.score)
    c = to_semantic_table(tables["c"], name="c").with_dimensions(z=_.z)
    bf = to_semantic_table(tables["bf"], name="b").with_dimensions(fee=_.fee)
    return d, b, c, bf


# Count d's rows that take part in the filtered join, by row number.
_D_ROWS = "SELECT COUNT(DISTINCT rid) FROM (SELECT row_number() OVER () AS rid, id FROM d) d "

_NULL_KEY = {
    "cross_filter": (
        lambda d, b, c, bf: d.join_one(b, on="id").join_cross(c).filter(_["c.z"] > 8),
        _D_ROWS + "LEFT JOIN b USING (id) CROSS JOIN z WHERE z.z > 8",
        3,
    ),
    "left_spine_cross": (
        lambda d, b, c, bf: d.join_cross(c).join_one(b, on="id").filter(_["c.z"] > 8),
        _D_ROWS + "CROSS JOIN z LEFT JOIN b USING (id) WHERE z.z > 8",
        3,
    ),
    "unmatched_filter": (
        lambda d, b, c, bf: d.join_many(bf, on="id").filter(_["b.fee"].isnull()),
        _D_ROWS + "LEFT JOIN fees USING (id) WHERE fees.fee IS NULL",
        1,
    ),
}

_DATAFUSION_CROSS = pytest.mark.xfail(
    HAS_XORQ,
    reason="DataFusion's schema check fails on this cross join of pandas frames; "
    "pre-existing on main",
    raises=ValueError,
    strict=True,
)


@pytest.mark.parametrize(
    ("case", "backend"),
    [
        ("cross_filter", "plain_ibis"),
        pytest.param("cross_filter", "memtable", marks=_DATAFUSION_CROSS),
        ("left_spine_cross", "plain_ibis"),
        ("unmatched_filter", "plain_ibis"),
        ("unmatched_filter", "memtable"),
    ],
)
def test_root_rows_with_a_null_join_key_keep_taking_part(null_key_sql, case, backend):
    # main gave 3, 3 and 0; the previous head of this PR gave 2, 2 and 0.
    query, expected_sql, expected = _NULL_KEY[case]
    assert null_key_sql(expected_sql) == expected
    model = query(*_null_key_models(backend))
    assert _value(model.aggregate("d.dc"), "d.dc") == [expected]


# -- a filtered flattened join round-trips -------------------------------------


def _b_with(column):
    frame = B.rename(columns={"score": column})
    return (
        to_semantic_table(ibis.memtable(frame), name="b")
        .with_dimensions(**{column: getattr(_, column)})
        .with_measures(braw=getattr(_, column).sum())
    )


_FLAT_ROUND_TRIP = {
    # b's rows that take part next to an a row with id > 1.
    "join_one": "SELECT SUM(score) FROM b WHERE id IN (SELECT id FROM a WHERE id > 1)",
    "join_many": "SELECT SUM(score) FROM b WHERE id IN (SELECT id FROM a WHERE id > 1)",
    "join_cross": "SELECT SUM(score) FROM b WHERE EXISTS (SELECT 1 FROM a WHERE id > 1)",
}


@pytest.mark.parametrize("join", sorted(_FLAT_ROUND_TRIP))
@pytest.mark.parametrize("column", ["score", "fee"], ids=["shared_column", "own_column"])
def test_filtered_flattened_join_round_trips(sql, join, column):
    pytest.importorskip("xorq")
    from boring_semantic_layer.serialization import from_tagged, to_tagged

    # On join_one and join_many main gave a.ac 1, and b.braw 7 (a's score) or
    # 20 (an own column); on join_cross DataFusion raised. The previous head of
    # this PR raised "Filter #0 does not resolve" after the round trip.
    expected_ac = sql("SELECT COUNT(*) FROM a WHERE id > 1")
    expected_b = sql(_FLAT_ROUND_TRIP[join])
    assert (expected_ac, expected_b) == (1, 30 if join == "join_cross" else 20)
    a, b = _a(), _b_with(column)
    joined = a.join_cross(b) if join == "join_cross" else getattr(a, join)(b, on="id")
    flat = joined.filter(_["a.id"] > 1).as_table()
    declared = flat.with_measures(w=lambda t, c=column: t.b[c].sum())
    for model in (flat, from_tagged(to_tagged(flat))):
        row = model.aggregate("a.ac", "b.braw").execute().to_dict("records")
        assert row == [{"a.ac": expected_ac, "b.braw": expected_b}]
    for model in (declared, from_tagged(to_tagged(declared))):
        assert _value(model.aggregate("w"), "w") == [expected_b]


@pytest.mark.parametrize("join", ["join_one", "join_many"])
@pytest.mark.parametrize("column", ["score", "fee"])
def test_adding_a_dimension_preserves_the_qualified_filter(sql, join, column):
    pytest.importorskip("xorq")
    from boring_semantic_layer.serialization import from_tagged, to_tagged

    joined = getattr(_a(), join)(_b_with(column), on="id")
    filtered = joined.filter(_["b." + column] > 15).with_dimensions(x=_["a.id"] * 10).as_table()
    expected = sql("SELECT COUNT(*), SUM(b.score) FROM a JOIN b USING (id) WHERE b.score > 15")
    for model in (filtered, from_tagged(to_tagged(filtered))):
        row = model.aggregate("a.ac", "b.braw").execute()
        assert dict(zip(row["a.ac"], row["b.braw"], strict=True)) == expected


@pytest.mark.parametrize("join", ["join_one", "join_many"])
def test_filter_retains_original_dimension_after_redefinition(sql, join):
    joined = _joined(join).with_dimensions(key=_.id)
    model = joined.filter(_["key"] > 1).as_table().with_dimensions(key=-_.id)
    expected = sql("SELECT COUNT(*) FROM a WHERE id > 1")
    assert _value(model.aggregate("a.ac"), "a.ac") == [expected]
    if HAS_XORQ:
        from boring_semantic_layer.serialization import from_tagged, to_tagged

        assert _value(from_tagged(to_tagged(model)).aggregate("a.ac"), "a.ac") == [expected]


@pytest.mark.parametrize("key", ["key", _.key.desc()])
def test_saved_order_uses_original_dimension_after_redefinition(sql, key):
    pytest.importorskip("xorq")
    from boring_semantic_layer.serialization import from_tagged, to_tagged

    joined = _joined().with_dimensions(key=_.id)
    model = joined.order_by(key).as_table().with_dimensions(key=-_.id)
    expected = sql("SELECT MIN(id) FROM a" if isinstance(key, str) else "SELECT MAX(id) FROM a")
    for ordered in (model, from_tagged(to_tagged(model))):
        top = ordered.limit(1).as_table().aggregate(mx=lambda t: t.id.max())
        assert _value(top, "mx") == [expected]


def test_qualified_column_of_dotted_model_beats_literal_column(positional_sql):
    q = to_semantic_table(ibis.memtable(Q.rename(columns={"last": "d.foo.score"})), name="q")
    p = to_semantic_table(ibis.memtable(P), name="d.foo").with_dimensions(score=_.score)
    joined = q.join_one(p, on="id").with_measures(total=lambda t: t["d.foo.score"].sum())
    expected = sum(positional_sql("SELECT id, score FROM p").values())
    assert _value(joined.aggregate("total"), "total") == [expected]


@pytest.mark.parametrize("join", [None, "join_one", "join_many"])
def test_filter_brackets_keep_a_physical_column_when_a_dimension_shares_its_name(sql, join):
    base = _joined(join) if join else _a()
    name = "a.ac" if join else "ac"
    filtered = base.with_dimensions(score=-_.score).filter(_["score"] > 0)
    expected = sql("SELECT COUNT(*) FROM a WHERE score > 0")
    assert _value(filtered.aggregate(name), name) == [expected]
    updated = filtered.with_dimensions(tag=_.id)
    assert _value(updated.aggregate(name), name) == [expected]
    if HAS_XORQ:
        from boring_semantic_layer.serialization import from_tagged, to_tagged

        assert _value(from_tagged(to_tagged(updated)).aggregate(name), name) == [expected]
