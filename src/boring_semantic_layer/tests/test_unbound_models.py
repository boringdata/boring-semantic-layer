"""Tests for first-class unbound models: sql(dialect=...), bind(), and execute(backend=...)."""

import inspect

import ibis
import pandas as pd
import pytest

from boring_semantic_layer import to_semantic_table
from boring_semantic_layer.errors import QueryError


@pytest.fixture
def unbound_orders():
    tbl = ibis.table(
        {"o_id": "int64", "cust": "string", "amt": "float64", "tags": "array<string>"},
        name="orders",
    )
    return (
        to_semantic_table(tbl, name="orders")
        .with_dimensions(cust=lambda t: t.cust)
        .with_measures(revenue=lambda t: t.amt.sum(), n=lambda t: t.count())
    )


@pytest.fixture
def unbound_customers():
    tbl = ibis.table({"cust": "string", "region": "string"}, name="customers")
    return to_semantic_table(tbl, name="customers").with_dimensions(
        cust=lambda t: t.cust,
        region=lambda t: t.region,
    )


def _make_duckdb_with_orders(rows):
    con = ibis.duckdb.connect(":memory:")
    con.create_table("orders", pd.DataFrame(rows))
    return con


def _make_duckdb_with_orders_and_customers():
    con = ibis.duckdb.connect(":memory:")
    con.create_table(
        "orders",
        pd.DataFrame(
            {
                "o_id": [1, 2, 3],
                "cust": ["a", "b", "a"],
                "amt": [10.0, 20.0, 30.0],
                "tags": [["x"], ["y"], ["z"]],
            }
        ),
    )
    con.create_table(
        "customers",
        pd.DataFrame({"cust": ["a", "b"], "region": ["west", "east"]}),
    )
    return con


# ---------------------------------------------------------------------------
# Offline SQL compilation across dialects
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("dialect", ["duckdb", "postgres", "snowflake", "bigquery"])
def test_unbound_sql_and_to_sql_across_dialects(unbound_orders, dialect):
    q = (
        unbound_orders.filter(lambda t: t.amt > 5)
        .group_by("cust")
        .aggregate("revenue")
        .order_by("cust")
        .limit(10)
    )
    sql_str = str(q.sql(dialect=dialect))
    to_sql_str = str(q.to_sql(dialect=dialect))
    assert sql_str == to_sql_str
    assert "orders" in sql_str
    assert "SUM" in sql_str.upper()
    if dialect == "bigquery":
        assert "`orders`" in sql_str
    else:
        assert '"orders"' in sql_str


def test_unbound_joined_sql_across_dialects(unbound_orders, unbound_customers):
    q = (
        unbound_orders.join_one(unbound_customers, on="cust")
        .group_by("customers.region")
        .aggregate("orders.revenue")
    )
    sql_str = str(q.sql(dialect="postgres"))
    assert '"orders"' in sql_str
    assert '"customers"' in sql_str


@pytest.mark.parametrize("dialect", ["duckdb", "postgres"])
def test_offline_sql_matches_sql_of_bound_model(unbound_orders, unbound_customers, dialect):
    con = _make_duckdb_with_orders_and_customers()

    def query(orders, customers):
        return (
            orders.join_one(customers, on="cust")
            .filter(lambda t: t.amt > 5)
            .group_by("customers.region")
            .aggregate("orders.revenue")
            .order_by("customers.region")
        )

    offline = query(unbound_orders, unbound_customers).sql(dialect=dialect)
    assert offline == query(unbound_orders, unbound_customers).bind(con).sql(dialect=dialect)
    assert offline == query(unbound_orders.bind(con), unbound_customers.bind(con)).sql(
        dialect=dialect
    )


# ---------------------------------------------------------------------------
# .bind(con) across plain ibis, xorq, joins, _source_join, mappings, tables
# ---------------------------------------------------------------------------


def test_bind_definition_and_query_plain_ibis(unbound_orders):
    con = _make_duckdb_with_orders(
        {"o_id": [1, 2], "cust": ["a", "b"], "amt": [10.0, 25.0], "tags": [["x"], ["y"]]}
    )
    # Definition-side bind succeeds without raising QueryError
    bound_model = unbound_orders.bind(con)
    df = bound_model.group_by("cust").aggregate("revenue").order_by("cust").execute()
    assert df["cust"].tolist() == ["a", "b"]
    assert df["revenue"].tolist() == [10.0, 25.0]

    # Query-side bind also works
    q = unbound_orders.filter(lambda t: t.amt > 15).group_by("cust").aggregate("revenue")
    df_q = q.bind(con).execute()
    assert df_q["cust"].tolist() == ["b"]
    assert df_q["revenue"].tolist() == [25.0]


def test_bind_xorq_table_and_backend():
    xo = pytest.importorskip("xorq.api")
    unbound_tbl = xo.table({"cust": "string", "amt": "float64"}, name="orders")
    model = (
        to_semantic_table(unbound_tbl, name="orders")
        .with_dimensions(cust=lambda t: t.cust)
        .with_measures(revenue=lambda t: t.amt.sum())
    )
    con = xo.duckdb.connect()
    con.con.execute("CREATE TABLE orders (cust VARCHAR, amt DOUBLE)")
    con.con.execute("INSERT INTO orders VALUES ('a', 12.0), ('a', 8.0)")

    df = model.bind(con).group_by("cust").aggregate("revenue").execute()
    assert df["cust"].tolist() == ["a"]
    assert df["revenue"].tolist() == [20.0]


def test_bind_multi_table_join_and_source_join(unbound_orders, unbound_customers):
    con = _make_duckdb_with_orders_and_customers()
    joined = unbound_orders.join_one(unbound_customers, on="cust")

    df = joined.bind(con).group_by("customers.region").aggregate("orders.revenue").execute()
    assert dict(zip(df["customers.region"], df["orders.revenue"], strict=True)) == {
        "west": 40.0,
        "east": 20.0,
    }

    # _source_join (via with_measures / with_dimensions on a join)
    wrapped = joined.with_measures(double_rev=lambda t: t.amt.sum() * 2)
    assert wrapped.op()._source_join is not None
    df_wrapped = wrapped.bind(con).group_by("customers.region").aggregate("double_rev").execute()
    assert dict(zip(df_wrapped["customers.region"], df_wrapped["double_rev"], strict=True)) == {
        "west": 80.0,
        "east": 40.0,
    }


def test_bind_mapping_and_missing_key(unbound_orders, unbound_customers):
    con = _make_duckdb_with_orders_and_customers()
    joined = unbound_orders.join_one(unbound_customers, on="cust")

    bound = joined.bind({"orders": con.table("orders"), "customers": con.table("customers")})
    df = bound.group_by("customers.region").aggregate("orders.revenue").execute()
    assert len(df) == 2

    with pytest.raises(KeyError, match="customers"):
        joined.bind({"orders": con.table("orders")})


def test_bind_single_table_and_reject_multi_table(unbound_orders, unbound_customers):
    con = _make_duckdb_with_orders_and_customers()
    df = (
        unbound_orders.bind(con.table("orders"))
        .group_by("cust")
        .aggregate("revenue")
        .order_by("cust")
        .execute()
    )
    assert df["revenue"].tolist() == [40.0, 20.0]

    joined = unbound_orders.join_one(unbound_customers, on="cust")
    with pytest.raises(ValueError, match="single Table"):
        joined.bind(con.table("orders"))


def _schema_qualified_orders():
    con = ibis.duckdb.connect(":memory:")
    con.raw_sql(
        "CREATE SCHEMA a; CREATE SCHEMA b;"
        "CREATE TABLE a.orders (id BIGINT, amt DOUBLE); INSERT INTO a.orders VALUES (1, 10);"
        "CREATE TABLE b.orders (id BIGINT, amt DOUBLE); INSERT INTO b.orders VALUES (1, 90);"
    )

    def model(database, name):
        tbl = ibis.table({"id": "int64", "amt": "float64"}, name="orders", database=database)
        return (
            to_semantic_table(tbl, name=name)
            .with_dimensions(id=lambda t: t.id)
            .with_measures(total=lambda t: t.amt.sum())
        )

    return con, model


@pytest.mark.parametrize("a_first", [True, False])
def test_bind_keeps_schema_qualified_tables_apart(a_first):
    con, model = _schema_qualified_orders()
    a, b = model("a", "a_orders"), model("b", "b_orders")
    first, second = (a, b) if a_first else (b, a)
    q = (
        first.join_one(second, on="id")
        .group_by(f"{first.name}.id")
        .aggregate("a_orders.total", "b_orders.total")
    )
    a_tbl, b_tbl = con.table("orders", database="a"), con.table("orders", database="b")

    expected = {"a_orders.total": [10.0], "b_orders.total": [90.0]}
    for target in (con, {"a.orders": a_tbl, "b.orders": b_tbl}):
        df = q.execute(backend=target)
        assert {k: df[k].tolist() for k in expected} == expected

    with pytest.raises(ValueError, match=r"multi-table expression \('a.orders', 'b.orders'\)"):
        q.execute(backend=a_tbl)
    # A bare name matches both tables, whichever is bound first or by a qualified key.
    for target in ({"orders": a_tbl}, {"a.orders": a_tbl, "orders": b_tbl}):
        with pytest.raises(ValueError, match="Mapping key 'orders' is ambiguous"):
            q.execute(backend=target)

    # On its own, a qualified table still binds by its bare name.
    alone = a.group_by("id").aggregate("total")
    assert alone.execute(backend={"orders": a_tbl})["total"].tolist() == [10.0]
    assert alone.execute(backend=a_tbl)["total"].tolist() == [10.0]


def test_bind_self_join_of_one_table_to_a_single_table_or_bare_key():
    con, model = _schema_qualified_orders()
    q = (
        model("a", "left_orders")
        .join_one(model("a", "right_orders"), on="id")
        .group_by("left_orders.id")
        .aggregate("left_orders.total", "right_orders.total")
    )
    a_tbl = con.table("orders", database="a")
    for target in (a_tbl, {"orders": a_tbl}, {"a.orders": a_tbl}):
        df = q.execute(backend=target)
        assert df["left_orders.total"].tolist() == df["right_orders.total"].tolist() == [10.0]


def _orders_in_three_schemas(scale):
    """A connection holding a.orders, b.orders and main.orders, with distinct amounts."""
    con = ibis.duckdb.connect(":memory:")
    for schema, amt in (("a", 10), ("b", 90), ("main", 777)):
        con.raw_sql(
            f"CREATE SCHEMA IF NOT EXISTS {schema};"
            f"CREATE TABLE {schema}.orders AS SELECT 1::BIGINT AS id, {amt * scale}::BIGINT AS amt"
        )
    return con


def _total_by_id(tbl, name):
    return (
        to_semantic_table(tbl, name=name)
        .with_dimensions(id=lambda t: t.id)
        .with_measures(total=lambda t: t.amt.sum())
    )


def test_rebind_keeps_the_schema_of_bound_tables():
    con1, con2 = _orders_in_three_schemas(1), _orders_in_three_schemas(2)

    def joined(a_tbl, b_tbl):
        a, b = _total_by_id(a_tbl, "a"), _total_by_id(b_tbl, "b")
        return a.join_one(b, on="id").group_by("a.id").aggregate("a.total", "b.total")

    def totals(df):
        return df["a.total"].tolist() + df["b.total"].tolist()

    bound = joined(con1.table("orders", database="a"), con1.table("orders", database="b"))
    assert totals(bound.execute()) == [10, 90]
    # Its own connection, another one, or a bind() chain: never the default schema's orders.
    assert totals(bound.execute(backend=con1)) == [10, 90]
    assert totals(bound.execute(backend=con2)) == [20, 180]
    single = _total_by_id(con1.table("orders", database="a"), "a").aggregate("total")
    assert single.execute(backend=con1)["total"].tolist() == [10]

    unbound = joined(
        *(ibis.table({"id": "int64", "amt": "int64"}, name="orders", database=s) for s in "ab")
    )
    assert totals(unbound.execute(backend=con2)) == [20, 180]
    assert totals(unbound.bind(con1).execute(backend=con2)) == [20, 180]

    # A target without the schema refuses the table instead of reading its bare name.
    only_main = ibis.duckdb.connect(":memory:")
    only_main.raw_sql("CREATE TABLE orders AS SELECT 1::BIGINT AS id, 5::BIGINT AS amt")
    with pytest.raises(Exception, match="orders"):
        single.execute(backend=only_main)


def test_rebind_drops_only_the_source_connection_default_catalog(tmp_path):
    source = ibis.duckdb.connect(str(tmp_path / "source_db.duckdb"))
    source.raw_sql("CREATE SCHEMA s; CREATE TABLE s.orders AS SELECT 1 AS id, 5 AS amt")
    ext = ibis.duckdb.connect(str(tmp_path / "ext.duckdb"))
    ext.raw_sql("CREATE TABLE orders AS SELECT 1 AS id, 3 AS amt")
    ext.disconnect()
    source.raw_sql(f"ATTACH '{tmp_path / 'ext.duckdb'}' AS ext")
    target = ibis.duckdb.connect(":memory:")
    target.raw_sql(
        "CREATE SCHEMA s; CREATE TABLE s.orders AS SELECT 1 AS id, 6 AS amt;"
        "CREATE TABLE orders AS SELECT 1 AS id, 999 AS amt"
    )

    # The file stem is the source's own default catalog: the target's default stands in.
    stem = _total_by_id(source.table("orders", database=("source_db", "s")), "o")
    assert stem.aggregate("total").execute(backend=source)["total"].tolist() == [5]
    assert stem.aggregate("total").execute(backend=target)["total"].tolist() == [6]

    # Any other catalog is the table's own: a target without it refuses the table.
    attached = _total_by_id(source.table("orders", database=("ext", "main")), "o")
    assert attached.aggregate("total").execute(backend=source)["total"].tolist() == [3]
    with pytest.raises(Exception, match="ext"):
        attached.aggregate("total").execute(backend=target)


def test_bind_mapping_refuses_a_key_naming_a_dotted_table_and_a_qualified_one():
    con = _orders_in_three_schemas(1)
    con.raw_sql('CREATE TABLE "a.orders" AS SELECT 1::BIGINT AS id, 123::BIGINT AS amt')
    schema = {"id": "int64", "amt": "int64"}
    qualified = _total_by_id(ibis.table(schema, name="orders", database="a"), "a")
    dotted = _total_by_id(ibis.table(schema, name="a.orders"), "b")
    q = qualified.join_one(dotted, on="id").group_by("a.id").aggregate("a.total", "b.total")

    df = q.execute(backend=con)
    assert df["a.total"].tolist() + df["b.total"].tolist() == [10, 123]
    # The key "a.orders" names both the table a.orders and the table literally named "a.orders".
    with pytest.raises(ValueError, match="Mapping key 'a.orders' is ambiguous"):
        q.execute(backend={"a.orders": con.table("orders", database="a")})


def test_bind_filtered_xorq_table_to_a_xorq_remote_table():
    xo = pytest.importorskip("xorq.api")
    remote = xo.memtable({"id": [1], "amt": [23]}, name="src").into_backend(
        xo.duckdb.connect(), "orders"
    )
    unbound = ibis.table({"id": "int64", "amt": "int64"}, name="orders")
    xorq_unbound = xo.table({"id": "int64", "amt": "int64"}, name="orders")
    for tbl in (unbound.filter(unbound.amt > 0), xorq_unbound.filter(lambda t: t.amt > 0)):
        model = _total_by_id(tbl, "o").aggregate("total")
        assert model.execute(backend=remote)["total"].tolist() == [23]


def test_rebind_con1_to_con2():
    con1 = _make_duckdb_with_orders({"o_id": [1], "cust": ["a"], "amt": [10.0], "tags": [["x"]]})
    con2 = _make_duckdb_with_orders(
        {"o_id": [1, 2], "cust": ["a", "a"], "amt": [100.0, 50.0], "tags": [["x"], ["y"]]}
    )
    model_on_con1 = (
        to_semantic_table(con1.table("orders"), name="orders")
        .with_dimensions(cust=lambda t: t.cust)
        .with_measures(revenue=lambda t: t.amt.sum())
    )
    assert model_on_con1.group_by("cust").aggregate("revenue").execute()["revenue"].tolist() == [
        10.0
    ]

    model_on_con2 = model_on_con1.bind(con2)
    assert model_on_con2.group_by("cust").aggregate("revenue").execute()["revenue"].tolist() == [
        150.0
    ]


def test_bind_forwards_namespace_only_when_set():
    calls = []

    class RecordingBackend:
        def __init__(self, real_con):
            self._con = real_con

        def table(self, name, **kwargs):
            calls.append((name, kwargs))
            return self._con.table(name, **kwargs)

    con = ibis.duckdb.connect(":memory:")
    con.raw_sql("CREATE SCHEMA analytics; CREATE TABLE analytics.orders (cust VARCHAR, amt DOUBLE)")
    con.raw_sql("INSERT INTO analytics.orders VALUES ('a', 42.0)")
    con.raw_sql("CREATE TABLE plain_orders (cust VARCHAR, amt DOUBLE)")
    con.raw_sql("INSERT INTO plain_orders VALUES ('b', 7.0)")

    rec = RecordingBackend(con)

    # Without catalog/database -> no database kwarg passed
    m_plain = (
        to_semantic_table(ibis.table({"cust": "string", "amt": "float64"}, name="plain_orders"))
        .with_dimensions(cust=lambda t: t.cust)
        .with_measures(revenue=lambda t: t.amt.sum())
    )
    df1 = m_plain.bind(rec).group_by("cust").aggregate("revenue").execute()
    assert calls[-1] == ("plain_orders", {})
    assert df1["revenue"].tolist() == [7.0]

    # With database -> database kwarg forwarded
    m_ns = (
        to_semantic_table(
            ibis.table({"cust": "string", "amt": "float64"}, name="orders", database="analytics")
        )
        .with_dimensions(cust=lambda t: t.cust)
        .with_measures(revenue=lambda t: t.amt.sum())
    )
    df2 = m_ns.bind(rec).group_by("cust").aggregate("revenue").execute()
    assert calls[-1] == ("orders", {"database": "analytics"})
    assert df2["revenue"].tolist() == [42.0]


def test_bind_leaves_memtable_untouched():
    mem = ibis.memtable({"cust": ["a", "b"], "amt": [5.0, 15.0]})
    model = (
        to_semantic_table(mem, name="mem_orders")
        .with_dimensions(cust=lambda t: t.cust)
        .with_measures(revenue=lambda t: t.amt.sum())
    )
    con = ibis.duckdb.connect(":memory:")
    # Even though `con` has no `mem_orders` table, MemTable is untouched
    df = model.bind(con).group_by("cust").aggregate("revenue").order_by("cust").execute()
    assert df["revenue"].tolist() == [5.0, 15.0]


def test_bind_refuses_sql_backed_model_on_another_connection():
    con_a = _make_duckdb_with_orders({"amt": [50.0]})
    con_b = _make_duckdb_with_orders({"amt": [500.0]})
    model = to_semantic_table(con_a.sql("SELECT * FROM orders"), name="orders").with_measures(
        total=lambda t: t.amt.sum()
    )
    q = model.aggregate("total")
    for target in (con_b, {"orders": con_b.table("orders")}, con_b.table("orders")):
        with pytest.raises(ValueError, match="Cannot bind SQLQueryResult"):
            q.execute(backend=target)
        with pytest.raises(ValueError, match="Cannot bind SQLQueryResult"):
            model.bind(target)

    # Binding to the connection the SQL already runs on is faithful.
    assert q.execute(backend=con_a)["total"].tolist() == [50.0]
    assert model.bind(con_a).aggregate("total").execute()["total"].tolist() == [50.0]


def test_bind_compound_table_expression():
    tbl = ibis.table({"cust": "string", "amt": "float64"}, name="orders").filter(
        lambda t: t.amt > 15
    )
    model = (
        to_semantic_table(tbl, name="orders")
        .with_dimensions(cust=lambda t: t.cust)
        .with_measures(revenue=lambda t: t.amt.sum())
    )
    con = _make_duckdb_with_orders(
        {"o_id": [1, 2], "cust": ["a", "a"], "amt": [10.0, 30.0], "tags": [["x"], ["y"]]}
    )
    df = model.bind(con).group_by("cust").aggregate("revenue").execute()
    assert df["revenue"].tolist() == [30.0]


def test_bind_all_remaining_semantic_ops(unbound_orders):
    con = _make_duckdb_with_orders(
        {"o_id": [1, 2], "cust": ["a", "b"], "amt": [10.0, 20.0], "tags": [["x", "y"], ["z"]]}
    )
    # SemanticProjectOp
    from boring_semantic_layer.expr import SemanticProject

    proj = SemanticProject(unbound_orders.op(), ("cust", "revenue"))
    bound_proj = proj.bind(con)
    assert isinstance(bound_proj, SemanticProject)
    assert len(bound_proj.to_untagged().execute()) == 2

    # SemanticGroupByOp (bind definition, then aggregate)
    gb = unbound_orders.group_by("cust")
    assert gb.bind(con).aggregate("revenue").execute()["revenue"].sum() == 30.0

    # SemanticOrderByOp & SemanticLimitOp
    ordered_limited = unbound_orders.group_by("cust").aggregate("revenue").order_by("cust").limit(1)
    assert ordered_limited.bind(con).execute()["cust"].tolist() == ["a"]

    # SemanticUnnestOp
    unnested = unbound_orders.unnest("tags").group_by("tags").aggregate("n")
    assert len(unnested.bind(con).execute()) == 3


_RELATION_FIELDS = ("table", "source", "left", "right", "_source_join")


def _paired_semantic_ops(original, bound):
    yield original, bound
    for field in _RELATION_FIELDS[1:]:
        child = getattr(original, field, None) if field in original.__argnames__ else None
        if child is not None:
            yield from _paired_semantic_ops(child, getattr(bound, field))


def test_bind_carries_over_every_op_field(unbound_orders, unbound_customers):
    """bind() swaps the tables and nothing else, on every Semantic*Op type."""
    from boring_semantic_layer.expr import SemanticProject

    con = _make_duckdb_with_orders_and_customers()
    joined = unbound_orders.join_one(unbound_customers, on="cust")
    queries = [
        joined.with_measures(dbl=lambda t: t.amt.sum() * 2)
        .filter(lambda t: t.amt > 5)
        .group_by("customers.region")
        .aggregate("dbl")
        .order_by("customers.region")
        .limit(5, offset=1),
        unbound_orders.unnest("tags").group_by("tags").aggregate("n"),
        SemanticProject(unbound_orders.op(), ("cust", "revenue")),
    ]
    pairs = [(q.op(), q.bind(con).op()) for q in queries]
    index = unbound_orders.index("cust", by="revenue", sample=10)  # an op, not an expr
    pairs.append((index, index.bind(con)))

    covered = set()
    for op, bound in pairs:
        for original, rebound in _paired_semantic_ops(op, bound):
            assert type(rebound) is type(original)
            covered.add(type(original).__name__)
            before = dict(zip(original.__argnames__, original.__args__, strict=True))
            after = dict(zip(rebound.__argnames__, rebound.__args__, strict=True))
            for name in before.keys() - set(_RELATION_FIELDS):
                # ibis wraps ``Callable``-annotated fields (the join ``on``) anew
                # on every construction; compare the user's function underneath.
                old, new = before[name], after[name]
                if callable(old):
                    old, new = inspect.unwrap(old), inspect.unwrap(new)
                assert new == old, f"{type(original).__name__}.{name} changed"

    assert covered == {
        "SemanticTableOp",
        "SemanticJoinOp",
        "SemanticFilterOp",
        "SemanticProjectOp",
        "SemanticGroupByOp",
        "SemanticAggregateOp",
        "SemanticOrderByOp",
        "SemanticLimitOp",
        "SemanticUnnestOp",
        "SemanticIndexOp",
    }


# ---------------------------------------------------------------------------
# nest= aggregations: the inner query is rebound too
# ---------------------------------------------------------------------------


def _orders_by_customer(table):
    return (
        to_semantic_table(table, name="orders")
        .with_dimensions(id=lambda t: t.id, cust=lambda t: t.cust)
        .with_measures(rev=lambda t: t.amt.sum())
    )


_ORDERS_SCHEMA = {"id": "int64", "cust": "string", "amt": "float64"}


def _nested_items(t):
    # HAVING, ordering and limit all ride on the nest spec, not on its inner op.
    return (
        t.group_by("cust")
        .aggregate("rev")
        .filter(lambda r: r.rev > 1)
        .order_by(lambda r: r.rev.desc())
        .limit(2)
    )


def test_bind_rebinds_nested_aggregation_to_a_filtered_table():
    con = _make_duckdb_with_orders(
        {"id": [1, 1, 1], "cust": ["a", "b", "c"], "amt": [10.0, 20.0, 5.0]}
    )
    target = {"orders": con.table("orders").filter(lambda t: t.cust != "b")}
    model = _orders_by_customer(ibis.table(_ORDERS_SCHEMA, name="orders"))

    q = model.group_by("id").aggregate("rev", nest={"items": _nested_items})
    expected = [
        {"id": 1, "rev": 15.0, "items": [{"cust": "a", "rev": 10.0}, {"cust": "c", "rev": 5.0}]}
    ]
    assert q.execute(backend=target).to_dict("records") == expected
    assert q.bind(target).execute().to_dict("records") == expected
    built_on_target = (
        model.bind(target).group_by("id").aggregate("rev", nest={"items": _nested_items})
    )
    assert built_on_target.execute().to_dict("records") == expected


def test_bind_rebinds_nested_only_aggregation_across_connections():
    con_a = _make_duckdb_with_orders({"id": [1], "cust": ["a"], "amt": [50.0]})
    con_b = _make_duckdb_with_orders({"id": [1, 1], "cust": ["a", "b"], "amt": [500.0, 7.0]})
    model = _orders_by_customer(con_a.table("orders"))

    keyless = model.aggregate(nest={"items": _nested_items})
    assert keyless.execute(backend=con_b).to_dict("records") == [
        {"items": [{"cust": "a", "rev": 500.0}, {"cust": "b", "rev": 7.0}]}
    ]
    grouped = model.group_by("id").aggregate(nest={"items": _nested_items})
    assert grouped.execute(backend=con_b).to_dict("records") == [
        {"id": 1, "items": [{"cust": "a", "rev": 500.0}, {"cust": "b", "rev": 7.0}]}
    ]


# ---------------------------------------------------------------------------
# Execution sinks with backend=con
# ---------------------------------------------------------------------------


def test_sinks_accept_backend_kwarg(unbound_orders, tmp_path):
    con = _make_duckdb_with_orders(
        {"o_id": [1, 2], "cust": ["a", "b"], "amt": [10.0, 20.0], "tags": [["x"], ["y"]]}
    )
    q = unbound_orders.group_by("cust").aggregate("revenue").order_by("cust")

    assert q.execute(backend=con)["revenue"].tolist() == [10.0, 20.0]
    assert q.to_pandas(backend=con)["revenue"].tolist() == [10.0, 20.0]
    assert q.to_pyarrow(backend=con).num_rows == 2
    assert q.compile(backend=con) is not None

    csv_path = tmp_path / "out.csv"
    q.to_csv(csv_path, backend=con)
    assert csv_path.exists()

    pq_path = tmp_path / "out.parquet"
    q.to_parquet(pq_path, backend=con)
    assert pq_path.exists()


# ---------------------------------------------------------------------------
# Plain-ibis fallback backend (unsupported by xorq)
# ---------------------------------------------------------------------------


def _refuse_xorq_conversion(monkeypatch):
    """Make every xorq conversion fail, as for a backend xorq does not support."""
    calls = []

    def unsupported_backend(tbl):
        calls.append(tbl)
        raise TypeError("simulated unsupported backend")

    monkeypatch.setattr("boring_semantic_layer._xorq.from_ibis", unsupported_backend)
    return calls


def _assert_plain_ibis_table(model):
    table = model.op().table
    assert isinstance(table, ibis.expr.types.Table), type(table)
    assert type(table.op()) is ibis.expr.operations.DatabaseTable


def test_bind_plain_ibis_fallback_backend(unbound_orders, monkeypatch):
    """When xorq conversion fails for a backend, direct UnboundTable bind still works."""
    con = _make_duckdb_with_orders({"o_id": [1], "cust": ["a"], "amt": [99.0], "tags": [["x"]]})

    class PlainOnlyBackend:
        def table(self, name):
            return con.table(name)

    calls = _refuse_xorq_conversion(monkeypatch)  # after the fixture is built
    bound = unbound_orders.bind(PlainOnlyBackend())
    assert calls, "the bound table never went through the xorq conversion"
    _assert_plain_ibis_table(bound)

    df = bound.group_by("cust").aggregate("revenue").execute()
    assert df["revenue"].tolist() == [99.0]


# ---------------------------------------------------------------------------
# SemanticIndexOp bind / execute(backend=...) / sql(dialect=...)
# ---------------------------------------------------------------------------


def test_index_bind_execute_and_sql(unbound_orders):
    con = _make_duckdb_with_orders(
        {"o_id": [1, 2], "cust": ["a", "b"], "amt": [10.0, 20.0], "tags": [["x"], ["y"]]}
    )
    idx = unbound_orders.index("cust")

    sql_str = str(idx.sql(dialect="duckdb"))
    assert "orders" in sql_str

    df_bound = idx.bind(con).execute()
    assert set(df_bound["fieldValue"].tolist()) == {"a", "b"}

    df_direct = idx.execute(backend=con)
    assert set(df_direct["fieldValue"].tolist()) == {"a", "b"}

    assert idx.compile(backend=con) is not None


# ---------------------------------------------------------------------------
# PR #306 guard enforcement on unbound models
# ---------------------------------------------------------------------------


def test_guard_still_blocks_unbound_definitions(unbound_orders):
    con = _make_duckdb_with_orders({"o_id": [1], "cust": ["a"], "amt": [10.0], "tags": [["x"]]})
    with pytest.raises(QueryError, match="definition, not a query"):
        unbound_orders.execute(backend=con)
    with pytest.raises(QueryError, match="definition, not a query"):
        unbound_orders.filter(lambda t: t.amt > 5).sql(dialect="duckdb")
    with pytest.raises(QueryError, match=r"\.aggregate"):
        unbound_orders.group_by("cust").execute(backend=con)


def test_bind_mapping_rejects_non_table_value(unbound_orders):
    with pytest.raises(TypeError, match="must be an ibis or xorq Table"):
        unbound_orders.bind({"orders": "not_a_table"})


def test_bind_rejects_semantic_table_target(unbound_orders):
    # A semantic table subclasses ibis.Table but has no physical table to bind to.
    with pytest.raises(TypeError, match="Cannot bind to 'SemanticModel'"):
        unbound_orders.bind(unbound_orders)
    with pytest.raises(TypeError, match="must be an ibis or xorq Table"):
        unbound_orders.bind({"orders": unbound_orders})


@pytest.mark.parametrize("target", ["backend", "mapping", "table"])
@pytest.mark.parametrize(
    ("ddl", "message"),
    [
        (
            "CREATE TABLE orders (o_id BIGINT, cust VARCHAR, tags VARCHAR[])",
            r"Cannot bind table 'orders': missing column\(s\) 'amt'",
        ),
        (
            "CREATE TABLE orders (o_id BIGINT, cust VARCHAR, amt VARCHAR, tags VARCHAR[])",
            r"Cannot bind table 'orders': type mismatch for 'amt' \(expected float64, got string\)",
        ),
    ],
)
def test_bind_rejects_table_that_does_not_match_declared_schema(
    unbound_orders, target, ddl, message
):
    con = ibis.duckdb.connect(":memory:")
    con.raw_sql(ddl)
    bind_to = {
        "backend": con,
        "mapping": {"orders": con.table("orders")},
        "table": con.table("orders"),
    }[target]
    q = unbound_orders.group_by("cust").aggregate("revenue")
    with pytest.raises(ValueError, match=message):
        unbound_orders.bind(bind_to)
    with pytest.raises(ValueError, match=message):
        q.execute(backend=bind_to)


def test_bind_tolerates_backend_type_parameters_and_extra_columns():
    # Width, precision, scale, timezone and nullability vary by backend
    # (DuckDB's TIMESTAMP is timestamp(6)); only the kind of type must match.
    model = (
        to_semantic_table(
            ibis.table(
                {"id": "int64", "ts": "timestamp", "price": "decimal", "amt": "float64"},
                name="events",
            ),
            name="events",
        )
        .with_dimensions(id=lambda t: t.id, day=lambda t: t.ts.truncate("D"))
        .with_measures(total=lambda t: t.price.sum(), amt=lambda t: t.amt.sum())
    )
    con = ibis.duckdb.connect(":memory:")
    con.raw_sql(
        "CREATE TABLE events (id INTEGER NOT NULL, ts TIMESTAMPTZ, price DECIMAL(18, 3), "
        "amt FLOAT, extra VARCHAR)"
    )
    con.raw_sql("INSERT INTO events VALUES (1, '2024-01-01 10:00:00+00', 2.5, 1.5, 'x')")
    df = model.bind(con).group_by("id").aggregate("total", "amt").execute()
    assert df["id"].tolist() == [1]
    assert float(df["total"].iloc[0]) == 2.5
    assert df["amt"].tolist() == [1.5]


@pytest.mark.parametrize(
    ("declared", "column_ddl", "compatible"),
    [
        ("array<int64>", "VARCHAR[]", False),
        ("array<array<int64>>", "VARCHAR[][]", False),
        ("map<string, int64>", "MAP(VARCHAR, VARCHAR)", False),
        ("map<string, int64>", "MAP(BIGINT, BIGINT)", False),
        ("struct<a: int64, b: string>", "STRUCT(a VARCHAR, b VARCHAR)", False),
        ("struct<a: int64, b: string>", "STRUCT(a BIGINT)", False),
        ("struct<a: int64>", "STRUCT(a BIGINT, extra VARCHAR)", False),
        # The same tolerance for scalar parameters as top-level columns get.
        ("array<int64>", "INTEGER[]", True),
        ("array<timestamp>", "TIMESTAMPTZ[]", True),
        ("map<string, float64>", "MAP(VARCHAR, FLOAT)", True),
        ("struct<p: decimal, ts: timestamp>", "STRUCT(ts TIMESTAMP, p DECIMAL(18, 3))", True),
    ],
)
def test_bind_compares_nested_types_member_by_member(declared, column_ddl, compatible):
    model = to_semantic_table(
        ibis.table({"id": "int64", "v": declared}, name="t"), name="t"
    ).with_dimensions(id=lambda t: t.id)
    con = ibis.duckdb.connect(":memory:")
    con.raw_sql(f"CREATE TABLE t (id BIGINT, v {column_ddl})")
    if compatible:
        model.bind(con)
    else:
        with pytest.raises(ValueError, match=r"Cannot bind table 't': type mismatch for 'v'"):
            model.bind(con)


def test_bind_refuses_array_of_another_element_type_before_it_runs():
    model = (
        to_semantic_table(ibis.table({"id": "int64", "xs": "array<int64>"}, name="t"), name="t")
        .with_dimensions(id=lambda t: t.id)
        .with_measures(n=lambda t: t.count())
    )
    con = ibis.duckdb.connect(":memory:")
    con.raw_sql("CREATE TABLE t (id BIGINT, xs VARCHAR[]); INSERT INTO t VALUES (1, ['bad'])")
    with pytest.raises(ValueError, match=r"expected array<int64>, got array<string>"):
        model.unnest("xs").group_by("xs").aggregate("n").execute(backend=con)


def test_bind_compound_expr_flavor_mismatch(monkeypatch):
    from boring_semantic_layer.ops._compat import _bind_table_expr

    con = _make_duckdb_with_orders({"o_id": [1], "cust": ["a"], "amt": [10.0], "tags": [["x"]]})
    # 1. xorq compound expr -> plain-ibis-only backend raises TypeError
    xo = pytest.importorskip("xorq.api")
    xorq_compound = xo.table({"cust": "string", "amt": "float64"}, name="orders").filter(
        lambda t: t.amt > 5
    )

    def fail_on_duckdb(tbl):
        raise TypeError("simulated unsupported backend")

    monkeypatch.setattr("boring_semantic_layer._xorq.from_ibis", fail_on_duckdb)
    with pytest.raises(TypeError, match="Cannot rebind compound xorq"):
        _bind_table_expr(xorq_compound, con)

    # 2. plain-ibis compound expr -> xorq table raises TypeError
    plain_compound = ibis.table({"cust": "string", "amt": "float64"}, name="orders").filter(
        lambda t: t.amt > 5
    )
    xo_tbl = xo.table({"cust": "string", "amt": "float64"}, name="orders")
    with pytest.raises(TypeError, match="Cannot rebind compound plain-ibis"):
        _bind_table_expr(plain_compound, xo_tbl)


def test_rebind_databasetable_does_not_leak_old_catalog(tmp_path):
    db1_path = tmp_path / "source_db.duckdb"
    con1 = ibis.duckdb.connect(str(db1_path))
    con1.create_table("orders", pd.DataFrame({"cust": ["a"], "amt": [10.0]}))

    con2 = ibis.duckdb.connect(":memory:")
    con2.create_table("orders", pd.DataFrame({"cust": ["a"], "amt": [20.0]}))

    calls = []

    class RecordingBackend:
        def table(self, name, **kwargs):
            calls.append((name, kwargs))
            return con2.table(name, **kwargs)

    model = (
        to_semantic_table(con1.table("orders"), name="orders")
        .with_dimensions(cust=lambda t: t.cust)
        .with_measures(revenue=lambda t: t.amt.sum())
    )
    df = model.bind(RecordingBackend()).group_by("cust").aggregate("revenue").execute()
    # Must NOT forward con1's catalog ("source_db") to con2
    assert calls == [("orders", {})]
    assert df["revenue"].tolist() == [20.0]


def test_index_to_sql_and_plain_ibis_fallback_sql(unbound_orders, monkeypatch):
    idx = unbound_orders.index("cust")
    assert str(idx.to_sql(dialect="duckdb")) == str(idx.sql(dialect="duckdb"))

    con = _make_duckdb_with_orders({"o_id": [1], "cust": ["a"], "amt": [42.0], "tags": [["x"]]})

    class PlainOnlyBackend:
        def table(self, name):
            return con.table(name)

    calls = _refuse_xorq_conversion(monkeypatch)  # after the fixture is built
    bound = unbound_orders.bind(PlainOnlyBackend())
    assert calls, "the bound table never went through the xorq conversion"
    _assert_plain_ibis_table(bound)

    sql_str = str(bound.group_by("cust").aggregate("revenue").sql(dialect="postgres"))
    assert '"orders"' in sql_str
