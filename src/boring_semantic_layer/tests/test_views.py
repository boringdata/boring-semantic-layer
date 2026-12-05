"""Tests for SemanticView, BoundSemanticView, .with_views(), .view(), and CREATE VIEW DDL."""

import ibis
import pytest

from boring_semantic_layer import (
    BoundSemanticView,
    DefinitionError,
    Dimension,
    Measure,
    QueryError,
    SemanticView,
    UnknownFieldError,
    to_semantic_table,
)
from boring_semantic_layer.views import render_create_view_sql


@pytest.fixture
def flights_model():
    con = ibis.duckdb.connect(":memory:")
    flights_df = ibis.memtable(
        {
            "carrier": ["AA", "AA", "UA", "UA", "DL"],
            "origin": ["JFK", "LAX", "JFK", "ORD", "JFK"],
            "distance": [2475, 1000, 740, 1745, 760],
            "dep_time": [
                "2024-01-15",
                "2024-01-20",
                "2024-02-10",
                "2024-02-15",
                "2024-03-01",
            ],
        }
    )
    tbl = con.create_table("flights", flights_df)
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

    v_fn = SemanticView(expr=lambda m: m.group_by("carrier").aggregate("flight_count"), description="Fn")
    assert isinstance(hash(v_fn), int)
    assert v_fn.to_json() == {"description": "Fn", "type": "callable"}


def test_with_views_definition_styles_and_introspection(flights_model):
    # Empty json_definition omits views
    assert "views" not in flights_model.json_definition
    assert flights_model.views == ()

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
        custom_fn=lambda m: m.group_by("origin").aggregate("flight_count").order_by("origin").limit(2),
    )

    assert model.views == ("top_carriers", "jfk_summary", "custom_fn")
    assert set(model.get_views().keys()) == {"top_carriers", "jfk_summary", "custom_fn"}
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
    assert m2.views == ("by_carrier",)

    m3 = m2.with_measures(min_dist=lambda t: t.distance.min())
    assert m3.views == ("by_carrier",)

    filtered = m3.filter(lambda t: t.origin == "JFK")
    assert filtered.views == ("by_carrier",)
    filtered_plus = filtered.with_views(
        by_origin=SemanticView(dimensions=["origin"], measures=["flight_count"])
    )
    assert filtered_plus.views == ("by_carrier", "by_origin")

    mutated = m3.mutate(double_dist=lambda t: t.distance * 2)
    assert mutated.views == ("by_carrier",)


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
    assert "flights.by_carrier" in joined.views

    joined_with_view = joined.with_views(
        carrier_names={
            "dimensions": ["carriers.full_name"],
            "measures": ["flights.flight_count"],
        }
    )
    assert "carrier_names" in joined_with_view.views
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
        bound.limit(None)
        .having({"field": "flight_count", "operator": ">", "value": 1})
        .execute()
    )
    assert set(df_having["carrier"]) == {"AA", "UA"}

    # group_by / aggregate extends
    df_ext = (
        bound.limit(None)
        .group_by("origin")
        .aggregate("avg_distance")
        .execute()
    )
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


def test_declarative_view_delegated_exports(flights_model):
    model = flights_model.with_views(
        summary=SemanticView(dimensions=["carrier"], measures=["flight_count"])
    )
    bound = model.view("summary")
    assert len(bound.to_pandas()) == 3
    assert bound.to_pyarrow().num_rows == 3
    assert "SELECT" in bound.sql().upper()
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
    df_having = (
        bound.limit(None)
        .having(lambda t: t.flight_count > 1)
        .execute()
    )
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


def test_create_view_sql_multidialect_and_quoting(flights_model):
    model = flights_model.with_views(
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
    assert "COMMENT ON VIEW \"analytics\".\"carrier_stats\" IS 'O''Hare''s carrier summary';" in duck_sql
    assert 'COMMENT ON COLUMN "analytics"."carrier_stats"."carrier" IS \'Airline carrier code\';' in duck_sql
    assert 'COMMENT ON COLUMN "analytics"."carrier_stats"."flight_count" IS \'Total flights\';' in duck_sql

    pg_sql = model.view("carrier_stats").to_create_view_sql("carrier_stats", dialect="postgres")
    assert 'CREATE VIEW "carrier_stats" AS' in pg_sql
    assert "COMMENT ON VIEW \"carrier_stats\" IS 'O''Hare''s carrier summary';" in pg_sql

    bq_sql = model.to_create_view_sql(
        "carrier_stats", sql_name="proj.carrier_stats", dialect="bigquery", or_replace=True
    )
    assert "CREATE OR REPLACE VIEW `proj`.`carrier_stats`" in bq_sql
    assert "`carrier` OPTIONS(description='Airline carrier code')" in bq_sql
    assert "OPTIONS(description='O''Hare''s carrier summary')" in bq_sql

    sf_sql = model.to_create_view_sql("carrier_stats", dialect="snowflake")
    assert 'CREATE VIEW "carrier_stats"' in sf_sql
    assert "\"carrier\" COMMENT 'Airline carrier code'" in sf_sql
    assert "COMMENT = 'O''Hare''s carrier summary'" in sf_sql

    db_sql = model.to_create_view_sql("carrier_stats", dialect="databricks")
    assert "CREATE VIEW `carrier_stats`" in db_sql
    assert "`carrier` COMMENT 'Airline carrier code'" in db_sql
    assert "COMMENT 'O''Hare''s carrier summary'" in db_sql

    sqlite_sql = model.to_create_view_sql("carrier_stats", dialect="sqlite")
    assert "-- O'Hare's carrier summary" in sqlite_sql
    assert "-- carrier: Airline carrier code" in sqlite_sql
    assert 'CREATE VIEW "carrier_stats" AS' in sqlite_sql

    # Direct render_create_view_sql on a query expression
    direct_sql = render_create_view_sql(
        model.view("carrier_stats"), view_name="v_direct", dialect="spark"
    )
    assert "CREATE VIEW `v_direct`" in direct_sql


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
