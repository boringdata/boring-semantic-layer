"""Tests for SemanticView, BoundSemanticView, .with_views(), .view(), and CREATE VIEW DDL."""

import re

import ibis
import pytest

from boring_semantic_layer import (
    BoundSemanticView,
    DefinitionError,
    Dimension,
    Measure,
    QueryError,
    SemanticModel,
    SemanticView,
    UnknownFieldError,
    to_semantic_table,
)
from boring_semantic_layer._xorq import HAS_XORQ
from boring_semantic_layer.views import render_create_view_sql

FLIGHTS_SCHEMA = {
    "carrier": "string",
    "origin": "string",
    "distance": "int64",
    "dep_time": "string",
}


def _build_flights_model(tbl=None):
    """The flights model over a live DuckDB table, or over ``tbl`` when given."""
    if tbl is None:
        tbl = _flights_duckdb_table()
    return (
        to_semantic_table(tbl, name="flights", description="Flights dataset")
        .with_dimensions(
            carrier=Dimension(expr=lambda t: t.carrier, description="Airline carrier code"),
            origin=Dimension(expr=lambda t: t.origin, description="Origin airport"),
            dep_date=Dimension(
                expr=lambda t: t.dep_time.cast("date"),
                description="Departure date",
                is_time_dimension=True,
                smallest_time_grain="TIME_GRAIN_DAY",
            ),
        )
        .with_measures(
            flight_count=Measure(expr=lambda t: t.count(), description="Total flights"),
            total_distance=Measure(
                expr=lambda t: t.distance.sum(), description="Total distance flown"
            ),
            avg_distance=lambda t: t.total_distance / t.flight_count,
        )
    )


FLIGHTS_DATA = {
    "carrier": ["AA", "AA", "UA", "UA", "DL"],
    "origin": ["JFK", "LAX", "JFK", "ORD", "JFK"],
    "distance": [2475, 1000, 740, 1745, 760],
    "dep_time": ["2024-01-15", "2024-01-20", "2024-02-10", "2024-02-15", "2024-03-01"],
}


def _flights_duckdb_table():
    con = ibis.duckdb.connect(":memory:")
    return con.create_table("flights", ibis.memtable(FLIGHTS_DATA))


@pytest.fixture
def flights_model():
    return _build_flights_model()


@pytest.fixture
def unbound_flights_model():
    """The flights model over an unbound table: DDL exports to any dialect."""
    return _build_flights_model(ibis.table(FLIGHTS_SCHEMA, name="flights"))


@pytest.fixture(params=["xorq", "plain"])
def flavor(request, monkeypatch):
    """Build the test's models on xorq-wrapped tables, then on plain ibis tables.

    "plain" simulates a backend xorq can't wrap; without xorq installed both
    params run on plain ibis.
    """
    if request.param == "plain":
        import boring_semantic_layer._xorq as bsl_xorq

        def _unsupported(table):
            raise RuntimeError("simulated backend unsupported by xorq")

        monkeypatch.setattr(bsl_xorq, "from_ibis", _unsupported)
    return request.param


@pytest.fixture
def flavored_flights_model(flavor):
    """The flights model on xorq-wrapped tables and on plain ibis tables."""
    model = _build_flights_model()
    is_xorq = "xorq" in type(model.op().table).__module__
    assert is_xorq == (flavor == "xorq" and HAS_XORQ)
    return model


def test_semantic_view_validation():
    with pytest.raises(DefinitionError, match="empty"):
        SemanticView()

    with pytest.raises(DefinitionError, match="combine 'expr'"):
        SemanticView(expr=lambda m: m.group_by("carrier"), dimensions=["carrier"])

    with pytest.raises(DefinitionError, match="both 'time_grain' and 'time_grains'"):
        SemanticView(
            dimensions=["dep_date"],
            measures=["flight_count"],
            time_grain="TIME_GRAIN_MONTH",
            time_grains={"dep_date": "TIME_GRAIN_DAY"},
        )

    with pytest.raises(DefinitionError, match="limit"):
        SemanticView(dimensions=["carrier"], limit=-1)

    with pytest.raises(DefinitionError, match="limit"):
        SemanticView(dimensions=["carrier"], limit=True)


def test_semantic_view_hashable_and_to_json():
    v1 = SemanticView(
        dimensions=["carrier"],
        measures=["flight_count"],
        filters=[{"field": "origin", "operator": "in", "value": ["JFK", "LAX"]}],
        having=[lambda t: t.flight_count > 1],
        order_by=[("flight_count", "desc")],
        limit=5,
        description="Top carriers",
        metadata={"owner": "analytics", "tags": ["core"]},
    )
    v2 = SemanticView(
        dimensions=["carrier"],
        measures=["flight_count"],
        filters=[{"field": "origin", "operator": "in", "value": ["JFK", "LAX"]}],
        order_by=[("flight_count", "desc")],
        limit=5,
        description="Top carriers",
    )
    assert isinstance(hash(v1), int)
    assert isinstance(hash(v2), int)

    j1 = v1.to_json()
    assert j1["dimensions"] == ["carrier"]
    assert j1["measures"] == ["flight_count"]
    assert j1["limit"] == 5
    assert j1["description"] == "Top carriers"
    assert j1["metadata"] == {"owner": "analytics", "tags": ["core"]}

    v_fn = SemanticView(
        expr=lambda m: m.group_by("carrier").aggregate("flight_count"), description="Fn"
    )
    assert isinstance(hash(v_fn), int)
    assert v_fn.to_json() == {"description": "Fn", "type": "callable"}


def test_with_views_definition_styles_and_introspection(flights_model):
    # Empty json_definition omits views
    assert "views" not in flights_model.json_definition
    assert tuple(flights_model.get_views()) == ()

    model = flights_model.with_views(
        top_carriers=SemanticView(
            dimensions=["carrier"],
            measures=["flight_count", "total_distance"],
            order_by=[("flight_count", "desc")],
            limit=2,
            description="Top carriers by flight count",
        ),
        jfk_summary={
            "dimensions": ["carrier"],
            "measures": ["flight_count"],
            "filters": [{"field": "origin", "operator": "=", "value": "JFK"}],
        },
        custom_fn=lambda m: m.group_by("origin")
        .aggregate("flight_count")
        .order_by("origin")
        .limit(2),
    )

    assert tuple(model.get_views()) == ("top_carriers", "jfk_summary", "custom_fn")
    assert "views" in model.json_definition
    assert model.json_definition["views"]["top_carriers"]["limit"] == 2
    assert model.json_definition["views"]["custom_fn"]["type"] == "callable"

    rendered = repr(model)
    assert "top_carriers [view]" in rendered
    assert "jfk_summary [view]" in rendered
    assert "custom_fn [view]" in rendered


def test_unknown_view_raises_with_suggestion(flights_model):
    model = flights_model.with_views(
        top_carriers=SemanticView(dimensions=["carrier"], measures=["flight_count"])
    )
    with pytest.raises(UnknownFieldError, match="Did you mean: top_carriers"):
        model.view("top_carreirs")


def test_view_preserved_across_chaining(flights_model):
    model = flights_model.with_views(
        by_carrier=SemanticView(dimensions=["carrier"], measures=["flight_count"])
    )
    # Preserved across with_dimensions / with_measures / filter / mutate
    m2 = model.with_dimensions(carrier_upper=lambda t: t.carrier.upper())
    assert tuple(m2.get_views()) == ("by_carrier",)

    m3 = m2.with_measures(min_dist=lambda t: t.distance.min())
    assert tuple(m3.get_views()) == ("by_carrier",)

    filtered = m3.filter(lambda t: t.origin == "JFK")
    assert tuple(filtered.get_views()) == ("by_carrier",)
    filtered_plus = filtered.with_views(
        by_origin=SemanticView(dimensions=["origin"], measures=["flight_count"])
    )
    assert tuple(filtered_plus.get_views()) == ("by_carrier", "by_origin")

    mutated = m3.mutate(double_dist=lambda t: t.distance * 2)
    assert tuple(mutated.get_views()) == ("by_carrier",)


def test_view_preserved_on_join():
    con = ibis.duckdb.connect(":memory:")
    flights_tbl = con.create_table(
        "flights",
        ibis.memtable({"carrier": ["AA", "UA", "DL"], "distance": [100, 200, 300]}),
    )
    carriers_tbl = con.create_table(
        "carriers",
        ibis.memtable({"code": ["AA", "UA", "DL"], "full_name": ["American", "United", "Delta"]}),
    )
    m = (
        to_semantic_table(flights_tbl, name="flights")
        .with_dimensions(carrier=lambda t: t.carrier)
        .with_measures(flight_count=lambda t: t.count())
        .with_views(by_carrier=SemanticView(dimensions=["carrier"], measures=["flight_count"]))
    )
    carriers = to_semantic_table(carriers_tbl, name="carriers").with_dimensions(
        code=Dimension(expr=lambda t: t.code, is_entity=True),
        full_name=lambda t: t.full_name,
    )
    joined = m.join_one(carriers, lambda f, c: f.carrier == c.code)
    assert "flights.by_carrier" in joined.get_views()

    # Execute inherited prefixed view on the join
    inherited_df = joined.view("flights.by_carrier").execute()
    assert set(inherited_df["flights.carrier"]) == {"AA", "UA", "DL"}
    assert inherited_df["flights.flight_count"].sum() == 3

    joined_with_view = joined.with_views(
        carrier_names={
            "dimensions": ["carriers.full_name"],
            "measures": ["flights.flight_count"],
        }
    )
    assert "carrier_names" in joined_with_view.get_views()
    df = joined_with_view.view("carrier_names").execute()
    assert set(df["carriers.full_name"]) == {"American", "United", "Delta"}


def test_declarative_view_refinement_and_limit_clear(flights_model):
    model = flights_model.with_views(
        top_carriers=SemanticView(
            dimensions=["carrier"],
            measures=["flight_count", "total_distance"],
            order_by=[("flight_count", "desc"), ("carrier", "asc")],
            limit=1,
            description="Top carriers",
        )
    )
    bound = model.view("top_carriers")
    assert isinstance(bound, BoundSemanticView)

    # Default limit=1 returns 1 row
    df1 = bound.execute()
    assert len(df1) == 1

    # .limit(None) clears default limit; original bound is unchanged (immutable)
    df_all = bound.limit(None).execute()
    assert len(df_all) == 3
    assert len(bound.execute()) == 1

    # Pre-agg filter + post-agg having
    df_jfk = bound.limit(None).filter(lambda t: t.origin == "JFK").execute()
    assert dict(zip(df_jfk["carrier"], df_jfk["flight_count"], strict=True)) == {
        "AA": 1,
        "DL": 1,
        "UA": 1,
    }

    df_having = (
        bound.limit(None).having({"field": "flight_count", "operator": ">", "value": 1}).execute()
    )
    assert set(df_having["carrier"]) == {"AA", "UA"}

    # Post-agg having chained BEFORE pre-agg filter
    df_having_then_filter = (
        bound.limit(None)
        .having(lambda t: t.flight_count >= 1)
        .filter(lambda t: t.origin == "JFK")
        .execute()
    )
    assert set(df_having_then_filter["carrier"]) == {"AA", "UA", "DL"}
    assert df_having_then_filter["flight_count"].sum() == 3

    # refine() with dimensions, measures, add_measures, order_by, and ibis._ Deferred
    df_refined = bound.refine(
        dimensions=["origin"],
        measures=["flight_count"],
        add_measures=["total_distance"],
        order_by=[("origin", "asc")],
        filters=[ibis._.origin != "ORD"],
        having=[ibis._.flight_count >= 1],
        limit=None,
    ).execute()
    assert list(df_refined["origin"]) == ["JFK", "LAX"]
    assert "total_distance" in df_refined.columns

    # refine() with time_grains
    time_model = model.with_views(
        daily=SemanticView(dimensions=["dep_date"], measures=["flight_count"], limit=2)
    )
    df_tg = (
        time_model.view("daily")
        .refine(time_grains={"dep_date": "TIME_GRAIN_MONTH"}, limit=None)
        .execute()
    )
    assert len(df_tg) == 3

    # group_by / aggregate extends
    df_ext = bound.limit(None).group_by("origin").aggregate("avg_distance").execute()
    assert "origin" in df_ext.columns
    assert "avg_distance" in df_ext.columns

    # refine() with time_grain, time_range, add_dimensions, limit=None
    time_model = model.with_views(
        daily=SemanticView(
            dimensions=["dep_date"],
            measures=["flight_count"],
            limit=2,
        )
    )
    df_monthly = (
        time_model.view("daily")
        .refine(
            time_grain="TIME_GRAIN_MONTH",
            time_range={"start": "2024-01-01", "end": "2024-02-28"},
            limit=None,
        )
        .execute()
    )
    assert len(df_monthly) == 2


def test_declarative_view_delegated_exports(flavored_flights_model):
    model = flavored_flights_model.with_views(
        summary=SemanticView(dimensions=["carrier"], measures=["flight_count"])
    )
    bound = model.view("summary")
    assert len(bound.to_pandas()) == 3
    assert bound.to_pyarrow().num_rows == 3
    assert "SELECT" in bound.sql().upper()
    assert bound.to_sql() == bound.sql()
    assert bound.compile() is not None


def test_callable_view_refinement_and_peeling(flights_model):
    model = flights_model.with_views(
        fn_view=lambda m: (
            m.group_by("carrier")
            .aggregate("flight_count", "total_distance")
            .order_by(ibis.desc("flight_count"), "carrier")
            .limit(1)
        )
    )
    bound = model.view("fn_view")
    assert len(bound.execute()) == 1

    # limit(None) peels trailing SemanticLimitOp while keeping order_by
    df_all = bound.limit(None).execute()
    assert len(df_all) == 3

    # Pre-agg filter applies before fn(filtered_source)
    df_jfk = bound.limit(None).filter(lambda t: t.origin == "JFK").execute()
    assert df_jfk["flight_count"].sum() == 3

    # Post-agg having peels limit & order_by, filters, and re-applies order_by
    df_having = bound.limit(None).having(lambda t: t.flight_count > 1).execute()
    assert set(df_having["carrier"]) == {"AA", "UA"}

    # Override order_by
    df_ord = bound.limit(None).order_by(("carrier", "desc")).execute()
    assert list(df_ord["carrier"]) == ["UA", "DL", "AA"]

    # Structural refinements raise QueryError on callable views
    with pytest.raises(QueryError, match="callable view"):
        bound.group_by("origin")
    with pytest.raises(QueryError, match="callable view"):
        bound.aggregate("avg_distance")
    with pytest.raises(QueryError, match="callable view"):
        bound.refine(time_grain="TIME_GRAIN_MONTH")
    with pytest.raises(QueryError, match="callable view"):
        bound.refine(time_range={"start": "2024-01-01", "end": "2024-02-01"})


def test_create_view_sql_multidialect_and_quoting(unbound_flights_model):
    model = unbound_flights_model.with_views(
        carrier_stats=SemanticView(
            dimensions=["carrier"],
            measures=["flight_count", "avg_distance"],
            description="O'Hare's carrier summary",
        )
    )

    duck_sql = model.to_create_view_sql(
        "carrier_stats", sql_name="analytics.carrier_stats", dialect="duckdb", or_replace=True
    )
    assert 'CREATE OR REPLACE VIEW "analytics"."carrier_stats" AS' in duck_sql
    assert (
        "COMMENT ON VIEW \"analytics\".\"carrier_stats\" IS 'O''Hare''s carrier summary';"
        in duck_sql
    )
    assert (
        'COMMENT ON COLUMN "analytics"."carrier_stats"."carrier" IS \'Airline carrier code\';'
        in duck_sql
    )
    assert (
        'COMMENT ON COLUMN "analytics"."carrier_stats"."flight_count" IS \'Total flights\';'
        in duck_sql
    )

    pg_sql = model.view("carrier_stats").to_create_view_sql("carrier_stats", dialect="postgres")
    assert 'CREATE VIEW "carrier_stats" AS' in pg_sql
    assert "COMMENT ON VIEW \"carrier_stats\" IS 'O''Hare''s carrier summary';" in pg_sql

    bq_sql = model.to_create_view_sql(
        "carrier_stats", sql_name="proj.carrier_stats", dialect="bigquery", or_replace=True
    )
    assert "CREATE OR REPLACE VIEW `proj`.`carrier_stats`" in bq_sql
    assert "`carrier` OPTIONS(description='Airline carrier code')" in bq_sql
    assert "OPTIONS(description='O\\'Hare\\'s carrier summary')" in bq_sql

    sf_sql = model.to_create_view_sql("carrier_stats", dialect="snowflake")
    assert 'CREATE VIEW "carrier_stats"' in sf_sql
    assert "\"carrier\" COMMENT 'Airline carrier code'" in sf_sql
    assert "COMMENT = 'O''Hare''s carrier summary'" in sf_sql

    db_sql = model.to_create_view_sql("carrier_stats", dialect="databricks")
    assert "CREATE VIEW `carrier_stats`" in db_sql
    assert "`carrier` COMMENT 'Airline carrier code'" in db_sql
    assert "COMMENT 'O\\'Hare\\'s carrier summary'" in db_sql

    sqlite_sql = model.to_create_view_sql("carrier_stats", dialect="sqlite")
    assert "-- O'Hare's carrier summary" in sqlite_sql
    assert "-- carrier: Airline carrier code" in sqlite_sql
    assert 'CREATE VIEW "carrier_stats" AS' in sqlite_sql

    # Direct render_create_view_sql on a query expression
    direct_sql = render_create_view_sql(
        model.view("carrier_stats"), view_name="v_direct", dialect="spark"
    )
    assert "CREATE VIEW `v_direct`" in direct_sql

    # Backslash escaping in BigQuery, Snowflake, Databricks
    bs_model = unbound_flights_model.with_dimensions(
        carrier=Dimension(expr=lambda t: t.carrier, description=r"Line1\nLine2's")
    ).with_views(
        bs_view=SemanticView(
            dimensions=["carrier"],
            measures=["flight_count"],
            description=r"Path C:\data\flights",
        )
    )
    for d, quote in (("bigquery", r"\'"), ("snowflake", "''"), ("databricks", r"\'")):
        ddl_bs = bs_model.to_create_view_sql("bs_view", dialect=d)
        assert r"C:\\data\\flights" in ddl_bs
        assert rf"Line1\\nLine2{quote}s" in ddl_bs

    # Multi-line column description in SQLite emits '--' on every line
    ml_model = unbound_flights_model.with_dimensions(
        carrier=Dimension(expr=lambda t: t.carrier, description="Line one\nLine two")
    ).with_views(ml_view=SemanticView(dimensions=["carrier"], measures=["flight_count"]))
    sqlite_ml = ml_model.to_create_view_sql("ml_view", dialect="sqlite")
    assert "-- carrier: Line one\n--   Line two" in sqlite_ml

    # SQLite rejects or_replace=True; invalid qualified names rejected
    with pytest.raises(ValueError, match="SQLite does not support"):
        ml_model.to_create_view_sql("ml_view", dialect="sqlite", or_replace=True)
    for bad_name in ("", ".view", "schema..view", "view."):
        with pytest.raises(ValueError, match="Invalid view name"):
            ml_model.to_create_view_sql("ml_view", sql_name=bad_name, dialect="duckdb")


def test_unnest_with_views():
    con = ibis.duckdb.connect(":memory:")
    tbl = con.create_table(
        "events",
        ibis.memtable({"id": [1, 2], "tags": [["a", "b"], ["b"]]}),
    )
    m = (
        to_semantic_table(tbl, name="events")
        .with_dimensions(tag=lambda t: t.tags)
        .with_measures(event_count=lambda t: t.count())
    )
    u = m.unnest("tags").with_views(
        by_tag=SemanticView(dimensions=["tag"], measures=["event_count"])
    )
    assert "by_tag" in u.get_views()
    df = u.view("by_tag").execute()
    assert set(df["tag"]) == {"a", "b"}


def test_create_view_sql_executes_in_live_duckdb(flights_model):
    model = flights_model.with_views(
        carrier_stats=SemanticView(
            dimensions=["carrier"],
            measures=["flight_count", "total_distance"],
            description="O'Hare's carrier summary",
        )
    )
    ddl = model.to_create_view_sql("carrier_stats", dialect="duckdb", or_replace=True)

    con = flights_model.table._find_backend()
    for stmt in ddl.split(";"):
        stmt = stmt.strip()
        if stmt:
            con.raw_sql(stmt)

    rows = con.table("carrier_stats").order_by("carrier").to_pandas()
    assert list(rows["carrier"]) == ["AA", "DL", "UA"]
    assert list(rows["flight_count"]) == [2, 1, 2]

    view_meta = con.sql(
        "SELECT comment FROM duckdb_views() WHERE view_name = 'carrier_stats'"
    ).to_pandas()
    assert view_meta["comment"].iloc[0] == "O'Hare's carrier summary"

    col_meta = con.sql(
        "SELECT column_name, comment FROM duckdb_columns() "
        "WHERE table_name = 'carrier_stats' ORDER BY column_name"
    ).to_pandas()
    comments = dict(zip(col_meta["column_name"], col_meta["comment"], strict=True))
    assert comments["carrier"] == "Airline carrier code"
    assert comments["flight_count"] == "Total flights"
    assert comments["total_distance"] == "Total distance flown"


HOSTILE_DESCRIPTION = "O'Hare \\ C:\\data\n*/ next line'); DROP TABLE flights; --"
HOSTILE_COLUMN_DESCRIPTION = 'it\'s\r\n"quoted" `ticked` */'


def _with_hostile_descriptions(model):
    return (
        model.with_dimensions(
            carrier=Dimension(expr=lambda t: t.carrier, description=HOSTILE_COLUMN_DESCRIPTION)
        )
        .with_measures(
            flight_count=Measure(expr=lambda t: t.count(), description=HOSTILE_DESCRIPTION)
        )
        .with_views(
            stats=SemanticView(
                dimensions=["carrier"],
                measures=["flight_count"],
                description=HOSTILE_DESCRIPTION,
            )
        )
    )


@pytest.mark.parametrize(
    "dialect", ["duckdb", "postgres", "bigquery", "snowflake", "databricks", "spark"]
)
def test_create_view_sql_comment_literals_round_trip(unbound_flights_model, dialect):
    """Every description parses back verbatim in its dialect (no '' or raw newline leaks)."""
    import sqlglot

    ddl = _with_hostile_descriptions(unbound_flights_model).to_create_view_sql(
        "stats", dialect=dialect
    )
    literals = {
        lit.this
        for stmt in sqlglot.parse(ddl, read=dialect)
        for lit in stmt.find_all(sqlglot.exp.Literal)
        if lit.is_string
    }
    assert literals == {HOSTILE_DESCRIPTION, HOSTILE_COLUMN_DESCRIPTION}


def test_create_view_sql_bigquery_identifier_escapes_backtick(unbound_flights_model):
    ddl = _with_hostile_descriptions(unbound_flights_model).to_create_view_sql(
        "stats", sql_name="proj.we`ird", dialect="bigquery"
    )
    assert ddl.startswith("CREATE VIEW `proj`.`we\\`ird`")


@pytest.mark.parametrize("dialect", ["duckdb", "sqlite"])
def test_create_view_sql_hostile_descriptions_execute_live(dialect, tmp_path):
    """The DDL runs as one script, returns the semantic query's rows and injects nothing."""
    data = ibis.memtable({"carrier": ["AA", "AA", "UA", "DL"], "distance": [1, 2, 3, 4]})
    path = tmp_path / f"db.{dialect}"
    con = ibis.duckdb.connect(str(path)) if dialect == "duckdb" else ibis.sqlite.connect(str(path))
    base = to_semantic_table(con.create_table("flights", data), name="flights")
    model = _with_hostile_descriptions(base)
    expected = model.view("stats").execute().sort_values("carrier")
    ddl = model.to_create_view_sql("stats", sql_name="carrier stats", dialect=dialect)

    if dialect == "duckdb":
        raw = con.con
        raw.execute(ddl)
        comment = raw.execute(
            "SELECT comment FROM duckdb_views() WHERE view_name = 'carrier stats'"
        ).fetchone()[0]
        assert comment == HOSTILE_DESCRIPTION
    else:
        import sqlite3

        raw = sqlite3.connect(path)
        raw.executescript(ddl)

    rows = raw.execute('SELECT carrier, flight_count FROM "carrier stats" ORDER BY carrier')
    assert [tuple(r) for r in rows.fetchall()] == list(
        zip(expected["carrier"], expected["flight_count"], strict=True)
    )
    assert raw.execute("SELECT count(*) FROM flights").fetchone()[0] == 4


def test_create_view_sql_sqlite_header_keeps_column_names_in_comment(tmp_path):
    import sqlite3

    path = tmp_path / "db.sqlite"
    con = ibis.sqlite.connect(str(path))
    tbl = con.create_table("flights", ibis.memtable({"carrier": ["AA", "UA"]}))
    hostile_name = "carrier\nDROP TABLE flights; --"
    model = (
        to_semantic_table(tbl, name="flights")
        .with_dimensions(**{hostile_name: Dimension(expr=lambda t: t.carrier, description="d")})
        .with_measures(n=lambda t: t.count())
        .with_views(v=SemanticView(dimensions=[hostile_name], measures=["n"]))
    )
    ddl = model.to_create_view_sql("v", dialect="sqlite")

    header = ddl[: ddl.index("CREATE VIEW")].splitlines()
    assert header == ["-- carrier DROP TABLE flights; --: d"]

    raw = sqlite3.connect(path)
    raw.executescript(ddl)
    assert raw.execute("SELECT count(*) FROM flights").fetchone()[0] == 2


def test_semantic_model_positional_signature_unchanged(flights_model):
    """``views`` is keyword-only and last, so positional calls keep main's meaning."""
    from boring_semantic_layer import SemanticModel
    from boring_semantic_layer.ops import SemanticTableOp

    table = flights_model.op().table
    model = SemanticModel(table, {}, {}, {}, "air", "desc")
    assert (model.name, model.description, tuple(model.get_views())) == ("air", "desc", ())

    op = SemanticTableOp(table, {}, {}, {}, "air", "desc")
    assert (op.name, op.description) == ("air", "desc")
    assert SemanticTableOp.__argnames__[-1] == "views"


@pytest.mark.parametrize(
    "builder",
    [
        pytest.param(lambda t: t.filter(lambda t: t.origin == "JFK"), id="filter-only"),
        pytest.param(lambda t: t.group_by("carrier"), id="group-by-without-aggregate"),
        pytest.param(lambda t: t.order_by("carrier").limit(2), id="order-limit-only"),
    ],
)
def test_create_view_sql_refuses_unaggregated_definitions(flights_model, builder):
    """DDL export runs the same guard as execute()/sql(): no raw-table views."""
    bound = flights_model.with_views(raw=builder).view("raw")
    for export in (
        bound.execute,
        bound.sql,
        bound.to_create_view_sql,
        lambda: flights_model.with_views(raw=builder).to_create_view_sql("raw"),
        lambda: render_create_view_sql(bound, dialect="postgres"),
    ):
        with pytest.raises(QueryError):
            export()
    with pytest.raises(QueryError, match="definition, not a query"):
        render_create_view_sql(flights_model)


@pytest.mark.parametrize(
    "make_op",
    [lambda t: t.op(), lambda t: t.filter(lambda x: x.origin == "JFK").op()],
    ids=["model_op", "filter_op"],
)
def test_render_create_view_sql_refuses_definition_ops(flavored_flights_model, make_op):
    """A bare semantic op meets the same guard as its expression: no raw-table DDL."""
    with pytest.raises(QueryError, match="definition, not a query"):
        render_create_view_sql(make_op(flavored_flights_model), view_name="published")
    query_op = flavored_flights_model.group_by("carrier").aggregate("flight_count").op()
    assert "CREATE VIEW" in render_create_view_sql(query_op, view_name="published")


def test_cleared_callable_view_keeps_expression_api(flavored_flights_model):
    """Peeling a callable view's limit returns the peeled op's own expression class."""
    from boring_semantic_layer.expr import SemanticAggregate

    model = flavored_flights_model.with_views(
        fn=lambda t: t.group_by("carrier").aggregate("flight_count").limit(1)
    )
    bound = model.view("fn").limit(None)
    query = bound.to_query()
    direct = model.group_by("carrier").aggregate("flight_count")
    assert isinstance(query, SemanticAggregate)
    assert query.get_measures() == direct.get_measures()
    assert query.get_dimensions() == direct.get_dimensions()
    # .schema (and .columns) of any aggregate over plain-ibis tables fails while
    # xorq is installed (it builds a xorq Schema from plain dtypes): not
    # view-specific, so only checked where a direct query has a schema.
    if not HAS_XORQ or "xorq" in type(model.op().table).__module__:
        assert query.columns == ("carrier", "flight_count")
        assert bound.schema == direct.schema
        assert list(bound.schema.names) == ["carrier", "flight_count"]
    assert sorted(bound.execute()["carrier"]) == ["AA", "DL", "UA"]


def _carrier_counts(t):
    return t.group_by("carrier").aggregate("flight_count")


def _always(t):
    return t.flight_count > 0


@pytest.mark.parametrize(
    ("builder", "rows"),
    [
        pytest.param(
            lambda t: _carrier_counts(t).order_by("carrier").limit(1).limit(2),
            ["AA"],
            id="limit-then-limit",
        ),
        pytest.param(
            lambda t: _carrier_counts(t)
            .order_by("carrier")
            .limit(1)
            .order_by(ibis.desc("carrier")),
            ["AA"],
            id="order-limit-order",
        ),
        pytest.param(
            lambda t: _carrier_counts(t).order_by("carrier").limit(2, offset=1),
            ["DL", "UA"],
            id="limit-with-offset",
        ),
        pytest.param(
            lambda t: _carrier_counts(t).order_by(ibis.desc("flight_count"), "carrier").limit(2),
            ["AA", "UA"],
            id="order-limit",
        ),
    ],
)
def test_callable_view_noop_having_keeps_rows(flights_model, builder, rows):
    """An always-true having inserts HAVING without reordering the view's steps."""
    bound = flights_model.with_views(v=builder).view("v")
    assert sorted(bound.execute()["carrier"]) == rows
    assert sorted(bound.having(_always).execute()["carrier"]) == rows


@pytest.mark.parametrize(
    "builder",
    [
        pytest.param(
            lambda t: _carrier_counts(t).order_by("carrier").limit(1).limit(2), id="two-limits"
        ),
        pytest.param(
            lambda t: _carrier_counts(t)
            .order_by("carrier")
            .limit(1)
            .order_by(ibis.desc("carrier")),
            id="order-after-limit",
        ),
    ],
)
def test_callable_view_override_refuses_ambiguous_chains(flights_model, builder):
    bound = flights_model.with_views(v=builder).view("v")
    for refine in (
        lambda b: b.limit(None),
        lambda b: b.limit(3),
        lambda b: b.order_by("carrier"),
        lambda b: b.refine(order_by=[("carrier", "desc")], limit=None),
    ):
        with pytest.raises(QueryError, match="no single trailing"):
            refine(bound).execute()


def test_callable_view_refuses_refinement_below_an_inner_limit(flights_model):
    """A limit under the view's last step can't take HAVING or overrides faithfully."""
    bound = flights_model.with_views(
        v=lambda t: _carrier_counts(t).order_by("carrier").limit(1).filter(_always)
    ).view("v")
    assert list(bound.execute()["carrier"]) == ["AA"]
    for refine in (
        lambda b: b.having(_always),
        lambda b: b.limit(None),
        lambda b: b.order_by("carrier"),
    ):
        with pytest.raises(QueryError, match=r"applies a \.limit\(\) before its last step"):
            refine(bound).execute()


def test_callable_view_limit_override_keeps_offset(flights_model):
    bound = flights_model.with_views(
        v=lambda t: _carrier_counts(t).order_by("carrier").limit(1, offset=1)
    ).view("v")
    assert list(bound.execute()["carrier"]) == ["DL"]
    assert list(bound.limit(2).execute()["carrier"]) == ["DL", "UA"]
    assert list(bound.order_by(("carrier", "desc")).execute()["carrier"]) == ["DL"]
    with pytest.raises(QueryError, match="an offset needs a limit"):
        bound.limit(None).execute()


@pytest.fixture
def amounts_model():
    """Measure ``amount`` sums the physical column ``amount`` it shares a name with."""
    con = ibis.duckdb.connect(":memory:")
    tbl = con.create_table("sales", ibis.memtable({"day": [1, 1, 2], "amount": [6, 6, 20]}))
    return (
        to_semantic_table(tbl, name="sales")
        .with_dimensions(day=lambda t: t.day)
        .with_measures(amount=lambda t: t.amount.sum(), n=lambda t: t.count())
        .with_views(
            declarative=SemanticView(dimensions=["day"], measures=["amount"]),
            shorthand={"dimensions": ["day"], "measures": ["amount"]},
            callable=lambda t: t.group_by("day").aggregate("amount"),
        )
    )


@pytest.mark.parametrize("view_name", ["declarative", "shorthand", "callable"])
def test_view_filter_runs_before_aggregation(amounts_model, view_name):
    """.filter() reads the physical column at row grain, never the measure (HAVING)."""
    bound = amounts_model.view(view_name)
    row_filter = {"field": "amount", "operator": ">", "value": 10}

    def rows(b):
        return sorted(zip(*b.execute()[["day", "amount"]].to_dict("list").values(), strict=True))

    assert rows(bound) == [(1, 12), (2, 20)]
    assert rows(bound.filter(row_filter)) == [(2, 20)]
    assert rows(bound.refine(filters=[row_filter])) == [(2, 20)]
    assert rows(bound.filter({"field": "sales.amount", "operator": ">", "value": 10})) == [(2, 20)]
    # Post-aggregation predicates go through .having().
    assert rows(bound.having(row_filter)) == [(1, 12), (2, 20)]
    assert rows(bound.having({"field": "amount", "operator": ">", "value": 15})) == [(2, 20)]


def test_view_filter_on_a_measure_points_at_having(flights_model):
    bound = flights_model.with_views(
        v=SemanticView(dimensions=["carrier"], measures=["flight_count"])
    ).view("v")
    measure_filter = {"field": "flight_count", "operator": ">", "value": 1}
    with pytest.raises(QueryError, match=r"Use \.having\(\)"):
        bound.filter(measure_filter).execute()
    with pytest.raises(QueryError, match=r"Use \.having\(\)"):
        bound.refine(filters=[{"operator": "AND", "conditions": [measure_filter]}]).execute()
    assert set(bound.having(measure_filter).execute()["carrier"]) == {"AA", "UA"}


def _label_model(con, name, labels):
    """A model whose ``label`` and ``n`` collide with the other side of the join."""
    label_a = {"field": "label", "operator": "=", "value": "A"}
    tbl = con.create_table(name, ibis.memtable({"id": [1, 2, 3], "label": labels}))
    return (
        to_semantic_table(tbl, name=name)
        .with_dimensions(id=Dimension(expr=lambda t: t.id, is_entity=True), label=lambda t: t.label)
        .with_measures(n=lambda t: t.count())
        .with_views(
            # Re-scoped on a join: field names, dict filters, string order keys.
            declarative=SemanticView(
                dimensions=["label"],
                measures=["n"],
                filters=[label_a],
                having=[{"field": "n", "operator": ">", "value": 0}],
                order_by=[("label", "desc")],
            ),
            shorthand={"dimensions": ["label"], "measures": ["n"], "filters": [label_a]},
            # Not re-scopable: refused when bound on a join.
            lambda_filter=SemanticView(
                dimensions=["label"], measures=["n"], filters=[lambda t: t.label == "A"]
            ),
            string_filter=SemanticView(
                dimensions=["label"], measures=["n"], filters=["_.label == 'A'"]
            ),
            lambda_having=SemanticView(
                dimensions=["label"], measures=["n"], having=[lambda t: t.n > 0]
            ),
            deferred_order=SemanticView(
                dimensions=["label"], measures=["n"], order_by=[ibis._.label.desc()]
            ),
            callable=lambda t: t.group_by("label").aggregate("n"),
        )
    )


@pytest.fixture
def colliding_join(flavor):
    """Rows (id, lhs.label, rhs.label): (1, A, C), (2, B, B), (3, C, A)."""
    con = ibis.duckdb.connect(":memory:")
    lhs = _label_model(con, "lhs", ["A", "B", "C"])
    rhs = _label_model(con, "rhs", ["C", "B", "A"])
    return lhs, rhs, lhs.join_one(rhs, lambda l, r: l.id == r.id)


@pytest.mark.parametrize("root", ["lhs", "rhs"])
@pytest.mark.parametrize("view_name", ["declarative", "shorthand"])
def test_inherited_view_filters_its_own_model_on_a_join(colliding_join, root, view_name):
    """Each root's inherited view reads its own ``label``, not the other root's."""
    *_, joined = colliding_join
    df = joined.view(f"{root}.{view_name}").execute()
    assert df.to_dict("records") == [{f"{root}.label": "A", f"{root}.n": 1}]


@pytest.mark.parametrize("root", ["lhs", "rhs"])
@pytest.mark.parametrize(
    ("view_name", "part"),
    [
        ("lambda_filter", "filters[0]"),
        ("string_filter", "filters[0]"),
        ("lambda_having", "having[0]"),
        ("deferred_order", "order_by[0]"),
        ("callable", "expr"),
    ],
)
def test_inherited_view_refuses_what_it_cannot_rescope(colliding_join, root, view_name, part):
    """Never resolve an inherited lambda, Deferred or string against the wrong root."""
    lhs, rhs, joined = colliding_join
    standalone = {"lhs": lhs, "rhs": rhs}[root].view(view_name).execute()
    assert "A" in set(standalone["label"])  # fine on its own model

    name = f"{root}.{view_name}"
    assert name in joined.get_views()
    match = rf"View '{root}\.{view_name}' is inherited from model '{root}'.*its {re.escape(part)}"
    with pytest.raises(QueryError, match=match):
        joined.view(name)
    with pytest.raises(QueryError, match=match):
        joined.to_create_view_sql(name)
    # Still refused after the join is re-wrapped with views of its own.
    with pytest.raises(QueryError, match=match):
        joined.with_views(extra={"dimensions": ["lhs.label"]}).view(name)


def test_views_defined_on_a_join_use_prefixed_names(colliding_join):
    """The spelling the refusal points at: define the view on the join itself."""
    *_, joined = colliding_join
    model = joined.with_views(
        flt=SemanticView(
            dimensions=["rhs.label"],
            measures=["rhs.n"],
            filters=[lambda t: t.rhs.label == "A"],
        ),
        fn=lambda t: t.filter(lambda t: t.rhs.label == "A")
        .group_by("rhs.label")
        .aggregate("rhs.n"),
    )
    expected = [{"rhs.label": "A", "rhs.n": 1}]
    assert model.view("flt").execute().to_dict("records") == expected
    assert model.view("fn").execute().to_dict("records") == expected


def test_with_views_on_a_filtered_join_keeps_its_results(colliding_join):
    """Adding a view to a filtered join leaves every colliding column on its own root."""
    *_, joined = colliding_join
    filtered = joined.filter(lambda t: t.id > 0)
    spec = {"dimensions": ["rhs.label", "lhs.id"], "measures": ["rhs.n"]}
    with_view = filtered.with_views(v=spec)

    def rows(expr):
        return expr.execute().sort_values("lhs.id").to_dict("records")

    expected = rows(filtered.query(**spec))
    assert [row["rhs.label"] for row in expected] == ["C", "B", "A"]
    assert rows(with_view.query(**spec)) == expected
    assert rows(with_view.view("v")) == expected

    inherited = [{"rhs.label": "A", "rhs.n": 1}]
    assert filtered.view("rhs.declarative").execute().to_dict("records") == inherited
    assert with_view.view("rhs.declarative").execute().to_dict("records") == inherited


@pytest.mark.parametrize("derive", ["select", "filter"])
def test_join_refuses_views_of_a_model_without_a_name(colliding_join, derive):
    """A model over a projected or filtered table has no name to re-scope its views to."""
    lhs, rhs, _ = colliding_join
    table = rhs.op().table
    table = table.select("id", "label") if derive == "select" else table.filter(table.id > 0)
    unnamed = SemanticModel(table, rhs.get_dimensions(), rhs.get_measures()).with_views(
        fn=lambda t: t.filter(lambda x: x.label == "A").group_by("id").aggregate("n"),
        decl={
            "dimensions": ["id"],
            "measures": ["n"],
            "filters": [{"field": "label", "operator": "=", "value": "A"}],
        },
    )
    assert unnamed.name is None
    for name in ("fn", "decl"):
        assert unnamed.view(name).execute().to_dict("records") == [{"id": 3, "n": 1}]

    # On the join, both would read lhs's ``label`` (id 1): refused instead.
    joined = lhs.join_one(unnamed, lambda a, b: a.id == b.id)
    rewrapped = joined.with_views(other={"dimensions": ["lhs.id"]})
    for model in (joined, joined.filter(lambda t: t.id > 0), rewrapped):
        for name in ("fn", "decl"):
            assert name in model.get_views()
            match = rf"View '{name}' is inherited through a join from a model without a name"
            with pytest.raises(QueryError, match=match):
                model.view(name)
            with pytest.raises(QueryError, match=match):
                model.to_create_view_sql(name)


@pytest.mark.parametrize("dialect", ["sqlite", "postgres", "bigquery"])
def test_create_view_sql_refuses_tables_qualified_for_another_backend(flights_model, dialect):
    """A DuckDB-bound model reads "memory"."main"."flights", which no other dialect resolves."""
    model = flights_model.with_views(
        stats=SemanticView(dimensions=["carrier"], measures=["flight_count"])
    )
    with pytest.raises(ValueError, match=r"reads memory\.main\.flights, qualified for .* duckdb"):
        model.to_create_view_sql("stats", dialect=dialect)
    native = model.to_create_view_sql("stats")
    assert '"memory"."main"."flights"' in native
    assert model.to_create_view_sql("stats", dialect="duckdb") == native


def test_create_view_sql_from_unbound_model_runs_in_sqlite(
    unbound_flights_model, flights_model, tmp_path
):
    """Cross-dialect DDL from an unbound model executes as-is in that dialect."""
    import sqlite3

    view = SemanticView(
        dimensions=["carrier"],
        measures=["flight_count", "total_distance"],
        description="Per-carrier totals",
    )
    ddl = unbound_flights_model.with_views(stats=view).to_create_view_sql("stats", dialect="sqlite")
    assert "memory" not in ddl

    path = tmp_path / "flights.sqlite"
    ibis.sqlite.connect(str(path)).create_table("flights", ibis.memtable(FLIGHTS_DATA))
    raw = sqlite3.connect(path)
    raw.executescript(ddl)
    rows = raw.execute(
        "SELECT carrier, flight_count, total_distance FROM stats ORDER BY carrier"
    ).fetchall()

    expected = flights_model.with_views(stats=view).view("stats").execute()
    expected = expected.sort_values("carrier")
    assert rows == list(
        zip(expected["carrier"], expected["flight_count"], expected["total_distance"], strict=True)
    )


@pytest.mark.parametrize(
    "fn",
    [lambda t: t.op(), lambda t: t.filter(lambda x: x.origin == "JFK").op()],
    ids=["model_op", "filter_op"],
)
def test_callable_view_returning_a_definition_op_is_refused(flavored_flights_model, fn):
    """An op is checked like an expression: no DDL that publishes the raw table."""
    view = flavored_flights_model.with_views(raw=fn).view("raw")
    for run in (
        view.to_create_view_sql,
        view.execute,
        view.sql,
        lambda: view.limit(None).execute(),
    ):
        with pytest.raises(QueryError, match="is a definition, not a query"):
            run()


def test_callable_view_returning_an_index_op(flights_model):
    """``t.index()`` returns an op: wrapped, it executes and takes refinements."""
    view = flights_model.with_views(idx=lambda t: t.index(["carrier"])).view("idx")
    df = view.execute()
    assert dict(zip(df["fieldValue"], df["weight"], strict=True)) == {"AA": 2, "UA": 2, "DL": 1}
    assert len(view.limit(None).execute()) == 3
    assert len(view.order_by("weight").limit(1).execute()) == 1
    assert "CREATE VIEW" in view.to_create_view_sql()


@pytest.mark.parametrize(
    "fn",
    [lambda t: t.to_untagged(), lambda t: t.op().to_expr(), lambda t: None],
    ids=["ibis_table", "untagged_op_expr", "none"],
)
def test_callable_view_must_return_a_semantic_table(flavored_flights_model, fn):
    view = flavored_flights_model.with_views(bad=fn).view("bad")
    match = r"Callable view 'bad' must return a semantic table expression"
    for run in (view.to_create_view_sql, view.execute, lambda: view.limit(None).execute()):
        with pytest.raises(QueryError, match=match):
            run()


def test_a_views_column_is_not_shadowed():
    """No ``.views`` property: ``t.views`` still reads a column named ``views``."""
    con = ibis.duckdb.connect(":memory:")
    tbl = con.create_table("stats", ibis.memtable({"views": [1, 2, 2], "k": ["a", "b", "a"]}))
    model = (
        to_semantic_table(tbl, name="stats")
        .with_dimensions(views=lambda t: t.views, k=lambda t: t.k)
        .with_measures(n=lambda t: t.count())
        .with_views(by_views={"dimensions": ["views"], "measures": ["n"]})
    )
    agg = model.group_by("views").aggregate("n")
    assert model.views.get_name() == agg.views.get_name() == "views"
    with pytest.raises(TypeError, match="Expected a string name"):
        model.group_by(model.views)  # as on a model without views, not a grand total
    assert agg.filter(lambda t: t.views > 1).execute().to_dict("records") == [{"views": 2, "n": 2}]
    assert tuple(model.get_views()) == ("by_views",)
    by_views = model.view("by_views").execute().sort_values("views")
    assert by_views.to_dict("records") == [{"views": 1, "n": 1}, {"views": 2, "n": 2}]
