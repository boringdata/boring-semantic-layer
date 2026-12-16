"""Tests for YAML loading functionality with semantic API."""

import os
import tempfile

import ibis
import pandas as pd
import pytest

from boring_semantic_layer import SemanticTable, from_config, from_yaml


@pytest.fixture
def duckdb_conn():
    """Create a DuckDB connection for testing."""
    return ibis.duckdb.connect()


@pytest.fixture
def sample_tables(duckdb_conn):
    """Create sample tables for testing."""
    # Create carriers table
    carriers_data = {
        "code": ["AA", "UA", "DL", "SW"],
        "name": [
            "American Airlines",
            "United Airlines",
            "Delta Airlines",
            "Southwest Airlines",
        ],
        "nickname": ["American", "United", "Delta", "Southwest"],
    }
    carriers_tbl = duckdb_conn.create_table("carriers", carriers_data)

    # Create flights table
    flights_data = {
        "carrier": ["AA", "UA", "DL", "AA", "SW", "UA"],
        "origin": ["JFK", "LAX", "ATL", "JFK", "DAL", "ORD"],
        "destination": ["LAX", "JFK", "ORD", "ATL", "HOU", "LAX"],
        "dep_delay": [10, -5, 20, 0, 15, 30],
        "distance": [2475, 2475, 606, 760, 239, 1744],
        "tail_num": ["N123", "N456", "N789", "N123", "N987", "N654"],
        "arr_time": [
            "2024-01-01 10:00:00",
            "2024-01-01 11:00:00",
            "2024-01-01 12:00:00",
            "2024-01-01 13:00:00",
            "2024-01-01 14:00:00",
            "2024-01-01 15:00:00",
        ],
        "dep_time": [
            "2024-01-01 07:00:00",
            "2024-01-01 08:00:00",
            "2024-01-01 09:00:00",
            "2024-01-01 10:00:00",
            "2024-01-01 11:00:00",
            "2024-01-01 12:00:00",
        ],
    }
    # Convert time strings to timestamp
    flights_tbl = duckdb_conn.create_table("flights", flights_data)
    flights_tbl = flights_tbl.mutate(
        arr_time=flights_tbl.arr_time.cast("timestamp"),
        dep_time=flights_tbl.dep_time.cast("timestamp"),
    )

    return {"carriers_tbl": carriers_tbl, "flights_tbl": flights_tbl}


def test_load_simple_model(sample_tables):
    """Test loading a simple model without joins."""
    yaml_content = """
carriers:
  table: carriers_tbl
  description: "Airline carriers"

  dimensions:
    code: _.code
    name: _.name
    nickname: _.nickname

  measures:
    carrier_count: _.count()
"""

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
        f.write(yaml_content)
        yaml_path = f.name

    try:
        # Load model from YAML
        models = from_yaml(yaml_path, tables=sample_tables)
        model = models["carriers"]

        # Verify it's a SemanticTable
        assert isinstance(model, SemanticTable)
        assert model.name == "carriers"

        # Verify dimensions
        assert "code" in model.dimensions
        assert "name" in model.dimensions
        assert "nickname" in model.dimensions

        # Verify measures
        assert "carrier_count" in model.measures

        # Test a query
        result = model.group_by("name").aggregate("carrier_count").execute()
        assert len(result) == 4
        assert "carrier_count" in result.columns

    finally:
        os.unlink(yaml_path)


def test_load_model_with_descriptions(sample_tables):
    """Test loading a model with descriptions in extended format."""
    yaml_content = """
carriers:
  table: carriers_tbl

  dimensions:
    code:
      expr: _.code
      description: "Airline code"
    name:
      expr: _.name
      description: "Full airline name"

  measures:
    carrier_count:
      expr: _.count()
      description: "Number of carriers"
"""

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
        f.write(yaml_content)
        yaml_path = f.name

    try:
        models = from_yaml(yaml_path, tables=sample_tables)
        model = models["carriers"]

        # Verify dimensions with descriptions
        assert model.get_dimensions()["code"].description == "Airline code"
        assert model.get_dimensions()["name"].description == "Full airline name"

        # Verify measures with descriptions (use _base_measures to get Measure objects)
        assert model._base_measures["carrier_count"].description == "Number of carriers"

    finally:
        os.unlink(yaml_path)


def test_load_model_with_time_dimension(sample_tables):
    """Test loading a model with time dimension metadata."""
    yaml_content = """
flights:
  table: flights_tbl

  dimensions:
    origin: _.origin
    arr_time:
      expr: _.arr_time
      description: "Arrival time"
      is_time_dimension: true
      smallest_time_grain: "TIME_GRAIN_DAY"

  measures:
    flight_count: _.count()
"""

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
        f.write(yaml_content)
        yaml_path = f.name

    try:
        models = from_yaml(yaml_path, tables=sample_tables)
        model = models["flights"]

        # Verify time dimension metadata
        arr_time_dim = model.get_dimensions()["arr_time"]
        assert arr_time_dim.is_time_dimension is True
        assert arr_time_dim.smallest_time_grain == "TIME_GRAIN_DAY"

    finally:
        os.unlink(yaml_path)


def test_load_model_with_join_one(sample_tables):
    """Test loading a model with a one-to-one join."""
    yaml_content = """
carriers:
  table: carriers_tbl
  dimensions:
    code: _.code
    name: _.name
  measures:
    carrier_count: _.count()

flights:
  table: flights_tbl
  dimensions:
    origin: _.origin
    carrier: _.carrier
  measures:
    flight_count: _.count()
    avg_distance: _.distance.mean()
  joins:
    carriers:
      model: carriers
      type: one
      left_on: carrier
      right_on: code
"""

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
        f.write(yaml_content)
        yaml_path = f.name

    try:
        models = from_yaml(yaml_path, tables=sample_tables)
        flights = models["flights"]
        assert flights.how == "left"

        # Test query with joined dimension (use dot notation)
        result = (
            flights.group_by("flights.origin", "carriers.name")
            .aggregate("flights.flight_count")
            .execute()
        )

        # Verify the join worked
        assert "flights.origin" in result.columns
        assert "carriers.name" in result.columns
        assert "flights.flight_count" in result.columns
        assert len(result) > 0

    finally:
        os.unlink(yaml_path)


def test_load_multiple_models(sample_tables):
    """Test loading multiple models from the same YAML file."""
    yaml_content = """
carriers:
  table: carriers_tbl
  dimensions:
    code: _.code
    name: _.name
  measures:
    carrier_count: _.count()

flights:
  table: flights_tbl
  dimensions:
    origin: _.origin
    destination: _.destination
  measures:
    flight_count: _.count()
"""

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
        f.write(yaml_content)
        yaml_path = f.name

    try:
        models = from_yaml(yaml_path, tables=sample_tables)

        # Verify both models were loaded
        assert "carriers" in models
        assert "flights" in models

        # Test both models work
        carriers_result = models["carriers"].group_by("name").aggregate("carrier_count").execute()
        assert len(carriers_result) == 4

        flights_result = models["flights"].group_by("origin").aggregate("flight_count").execute()
        assert len(flights_result) > 0

    finally:
        os.unlink(yaml_path)


def test_error_on_missing_table(sample_tables):
    """Test that an error is raised when referencing a non-existent table."""
    yaml_content = """
missing:
  table: nonexistent_table
  dimensions:
    col: _.col
  measures:
    count: _.count()
"""

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
        f.write(yaml_content)
        yaml_path = f.name

    try:
        with pytest.raises(KeyError, match="Table 'nonexistent_table' not found"):
            from_yaml(yaml_path, tables=sample_tables)
    finally:
        os.unlink(yaml_path)


def test_error_on_missing_join_model(sample_tables):
    """Test that an error is raised when joining to a non-existent model."""
    yaml_content = """
flights:
  table: flights_tbl
  dimensions:
    origin: _.origin
  measures:
    flight_count: _.count()
  joins:
    missing:
      model: nonexistent_model
      type: one
      left_on: carrier
      right_on: code
"""

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
        f.write(yaml_content)
        yaml_path = f.name

    try:
        with pytest.raises(KeyError, match="Model 'nonexistent_model'.*not found"):
            from_yaml(yaml_path, tables=sample_tables)
    finally:
        os.unlink(yaml_path)


def test_mixed_simple_and_extended_format(sample_tables):
    """Test mixing simple and extended dimension/measure formats."""
    yaml_content = """
flights:
  table: flights_tbl
  dimensions:
    origin: _.origin
    destination:
      expr: _.destination
      description: "Destination airport"
  measures:
    flight_count: _.count()
    avg_distance:
      expr: _.distance.mean()
      description: "Average flight distance"
"""

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
        f.write(yaml_content)
        yaml_path = f.name

    try:
        models = from_yaml(yaml_path, tables=sample_tables)
        model = models["flights"]

        # Simple format dimension has no description
        assert model.get_dimensions()["origin"].description is None

        # Extended format dimension has description
        assert model.get_dimensions()["destination"].description == "Destination airport"

        # Simple format measure has no description (use _base_measures to get Measure objects)
        assert model._base_measures["flight_count"].description is None

        # Extended format measure has description
        assert model._base_measures["avg_distance"].description == "Average flight distance"

    finally:
        os.unlink(yaml_path)


def test_computed_dimensions(sample_tables):
    """Test loading models with computed/derived dimensions."""
    yaml_content = """
flights:
  table: flights_tbl
  dimensions:
    origin: _.origin
    destination: _.destination
    route: _.origin + '-' + _.destination
    is_delayed: _.dep_delay > 0
  measures:
    flight_count: _.count()
"""

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
        f.write(yaml_content)
        yaml_path = f.name

    try:
        models = from_yaml(yaml_path, tables=sample_tables)
        model = models["flights"]

        # Test computed dimension in query
        result = model.group_by("route").aggregate("flight_count").execute()

        routes = result["route"].tolist()
        assert "JFK-LAX" in routes
        assert "LAX-JFK" in routes
        assert len(result) == 6  # 6 unique routes

    finally:
        os.unlink(yaml_path)


def test_complex_measure_expressions(sample_tables):
    """Test loading models with complex measure expressions.

    Note: With ColumnProxy enabled, complex BinOp expressions need base measures defined first.
    """
    yaml_content = """
flights:
  table: flights_tbl
  dimensions:
    carrier: _.carrier
  measures:
    flight_count: _.count()
    on_time_rate: (_.dep_delay <= 0).mean()
    total_delay: _.dep_delay.sum()
    total_distance: _.distance.sum()
"""

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
        f.write(yaml_content)
        yaml_path = f.name

    try:
        models = from_yaml(yaml_path, tables=sample_tables)
        model = models["flights"]

        # Test complex measures - we can add calc measures after loading
        flights_with_calc = model.with_measures(
            delay_per_mile=lambda t: t.total_delay / t.total_distance,
        )

        # Test complex measures
        result = (
            flights_with_calc.group_by("carrier")
            .aggregate("on_time_rate", "delay_per_mile")
            .execute()
        )

        assert "on_time_rate" in result.columns
        assert "delay_per_mile" in result.columns
        assert len(result) == 4  # 4 carriers

        # Test without grouping
        result = model.group_by().aggregate("on_time_rate", "total_delay").execute()
        assert 0 <= result.iloc[0]["on_time_rate"] <= 1
        assert result.iloc[0]["total_delay"] is not None

    finally:
        os.unlink(yaml_path)


def test_yaml_base_measure_with_post_ops(duckdb_conn):
    """Test YAML base measures with post-aggregation method chaining."""
    nullable_tbl = duckdb_conn.create_table(
        "nullable_values_yaml",
        {
            "grp": ["a", "a", "b", "b"],
            "value": [1, None, None, None],
        },
    )

    yaml_content = """
events:
  table: nullable_values_tbl
  dimensions:
    grp: _.grp
  measures:
    total_value_safe: _.value.sum().coalesce(0)
"""

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
        f.write(yaml_content)
        yaml_path = f.name

    try:
        models = from_yaml(yaml_path, tables={"nullable_values_tbl": nullable_tbl})
        result = (
            models["events"].group_by("grp").aggregate("total_value_safe").order_by("grp").execute()
        )

        got = dict(zip(result["grp"], result["total_value_safe"], strict=False))
        assert pytest.approx(got["a"]) == 1.0
        assert pytest.approx(got["b"]) == 0.0
    finally:
        os.unlink(yaml_path)


def test_yaml_calc_measure_with_inline_aggregation_post_ops(duckdb_conn):
    """Test YAML calc measures with inline AggregationExpr post-ops."""
    nullable_tbl = duckdb_conn.create_table(
        "nullable_values_yaml_calc",
        {
            "grp": ["a", "a", "b", "b"],
            "value": [1, None, None, None],
        },
    )

    yaml_content = """
events:
  table: nullable_values_tbl
  dimensions:
    grp: _.grp
  measures:
    safe_avg_value: _.value.sum().coalesce(0) / 2
"""

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
        f.write(yaml_content)
        yaml_path = f.name

    try:
        models = from_yaml(yaml_path, tables={"nullable_values_tbl": nullable_tbl})
        result = (
            models["events"].group_by("grp").aggregate("safe_avg_value").order_by("grp").execute()
        )

        got = dict(zip(result["grp"], result["safe_avg_value"], strict=False))
        assert pytest.approx(got["a"]) == 0.5
        assert pytest.approx(got["b"]) == 0.0
    finally:
        os.unlink(yaml_path)


def test_file_not_found():
    """Test handling of non-existent YAML file."""
    with pytest.raises(FileNotFoundError):
        from_yaml("nonexistent.yml", tables={})


def test_invalid_dimension_format(sample_tables):
    """Test error handling for invalid dimension format."""
    yaml_content = """
test:
  table: flights_tbl
  dimensions:
    invalid_dim:
      description: "Missing expr field"
  measures:
    count: _.count()
"""

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
        f.write(yaml_content)
        yaml_path = f.name

    try:
        with pytest.raises(
            ValueError,
            match="Dimension 'invalid_dim' must specify 'expr' field when using dict format",
        ):
            from_yaml(yaml_path, tables=sample_tables)
    finally:
        os.unlink(yaml_path)


def test_invalid_measure_format(sample_tables):
    """Test error handling for invalid measure format."""
    yaml_content = """
test:
  table: flights_tbl
  dimensions:
    origin: _.origin
  measures:
    invalid_measure:
      description: "Missing expr field"
"""

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
        f.write(yaml_content)
        yaml_path = f.name

    try:
        with pytest.raises(
            ValueError,
            match="Measure 'invalid_measure' must specify 'expr' field when using dict format",
        ):
            from_yaml(yaml_path, tables=sample_tables)
    finally:
        os.unlink(yaml_path)


def test_duplicate_table_names_from_profiles():
    """Test error when different profiles provide tables with the same name."""
    with tempfile.TemporaryDirectory() as tmpdir:
        # Create parquet files first
        import ibis

        data_dir = os.path.join(tmpdir, "data")
        os.makedirs(data_dir)

        flights1 = ibis.memtable({"id": [1, 2]})
        flights1_path = os.path.join(data_dir, "flights1.parquet")
        flights1.to_parquet(flights1_path)

        flights2 = ibis.memtable({"id": [3, 4]})
        flights2_path = os.path.join(data_dir, "flights2.parquet")
        flights2.to_parquet(flights2_path)

        # Create two profile files with overlapping table names
        profile1_path = os.path.join(tmpdir, "profile1.yml")
        with open(profile1_path, "w") as f:
            f.write(f"""
db1:
  type: duckdb
  database: ":memory:"
  tables:
    flights: "{flights1_path}"
""")

        profile2_path = os.path.join(tmpdir, "profile2.yml")
        with open(profile2_path, "w") as f:
            f.write(f"""
db2:
  type: duckdb
  database: ":memory:"
  tables:
    flights: "{flights2_path}"
""")

        # Create YAML with two models using different profiles
        yaml_content = f"""
flights1:
  profile:
    name: db1
    file: {profile1_path}
  table: flights
  dimensions:
    id: _.id

flights2:
  profile:
    name: db2
    file: {profile2_path}
  table: flights
  dimensions:
    id: _.id
"""

        yaml_path = os.path.join(tmpdir, "model.yml")
        with open(yaml_path, "w") as f:
            f.write(yaml_content)

        # Should raise error about duplicate table name
        with pytest.raises(ValueError, match="Table name conflict.*flights"):
            from_yaml(yaml_path)


def test_duplicate_table_names_from_manual_and_profile():
    """Test error when manually provided tables conflict with profile tables."""
    with tempfile.TemporaryDirectory() as tmpdir:
        # Create parquet file
        import ibis

        data_dir = os.path.join(tmpdir, "data")
        os.makedirs(data_dir)
        test_data = ibis.memtable({"id": [1, 2]})
        parquet_path = os.path.join(data_dir, "test.parquet")
        test_data.to_parquet(parquet_path)

        # Create a profile with a table
        profile_path = os.path.join(tmpdir, "profile.yml")
        with open(profile_path, "w") as f:
            f.write(f"""
test_db:
  type: duckdb
  database: ":memory:"
  tables:
    my_table: "{parquet_path}"
""")

        # Create YAML
        yaml_content = f"""
model1:
  profile:
    name: test_db
    file: {profile_path}
  table: my_table
  dimensions:
    id: _.id
"""

        yaml_path = os.path.join(tmpdir, "model.yml")
        with open(yaml_path, "w") as f:
            f.write(yaml_content)

        # Create manual table with same name
        con = ibis.duckdb.connect()
        manual_table = con.create_table("my_table", {"x": [10, 20]})

        # Should raise error about duplicate table name
        with pytest.raises(ValueError, match="Table name conflict"):
            from_yaml(yaml_path, tables={"my_table": manual_table})


def test_load_model_with_entity_dimensions(sample_tables):
    """Test loading a model with entity dimension metadata."""
    yaml_content = """
flights:
  table: flights_tbl

  dimensions:
    origin:
      expr: _.origin
      description: "Origin airport"
      is_entity: true
    tail_num:
      expr: _.tail_num
      description: "Aircraft tail number"
      is_entity: true
    destination: _.destination

  measures:
    flight_count: _.count()
"""

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
        f.write(yaml_content)
        yaml_path = f.name

    try:
        models = from_yaml(yaml_path, tables=sample_tables)
        model = models["flights"]

        # Verify entity dimension metadata
        origin_dim = model.get_dimensions()["origin"]
        assert origin_dim.is_entity is True
        assert origin_dim.description == "Origin airport"

        tail_num_dim = model.get_dimensions()["tail_num"]
        assert tail_num_dim.is_entity is True
        assert tail_num_dim.description == "Aircraft tail number"

        # Regular dimension should not be an entity
        dest_dim = model.get_dimensions()["destination"]
        assert dest_dim.is_entity is False

        # Verify json_definition includes entity dimensions
        json_def = model.json_definition
        assert "entity_dimensions" in json_def
        assert "origin" in json_def["entity_dimensions"]
        assert "tail_num" in json_def["entity_dimensions"]
        assert json_def["dimensions"]["origin"]["is_entity"] is True
        assert json_def["dimensions"]["tail_num"]["is_entity"] is True

    finally:
        os.unlink(yaml_path)


def test_load_model_with_event_timestamp(sample_tables):
    """Test loading a model with event timestamp dimension metadata."""
    yaml_content = """
flights:
  table: flights_tbl

  dimensions:
    origin: _.origin
    arr_time:
      expr: _.arr_time
      description: "Arrival timestamp"
      is_event_timestamp: true
      is_time_dimension: true
      smallest_time_grain: "TIME_GRAIN_MINUTE"
    dep_time:
      expr: _.dep_time
      description: "Departure time (regular time dim)"
      is_time_dimension: true
      smallest_time_grain: "TIME_GRAIN_MINUTE"

  measures:
    flight_count: _.count()
"""

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
        f.write(yaml_content)
        yaml_path = f.name

    try:
        models = from_yaml(yaml_path, tables=sample_tables)
        model = models["flights"]

        # Verify event timestamp dimension metadata
        arr_time_dim = model.get_dimensions()["arr_time"]
        assert arr_time_dim.is_event_timestamp is True
        assert arr_time_dim.is_time_dimension is True
        assert arr_time_dim.smallest_time_grain == "TIME_GRAIN_MINUTE"
        assert arr_time_dim.description == "Arrival timestamp"

        # Regular time dimension should not be event timestamp
        dep_time_dim = model.get_dimensions()["dep_time"]
        assert dep_time_dim.is_event_timestamp is False
        assert dep_time_dim.is_time_dimension is True
        assert dep_time_dim.smallest_time_grain == "TIME_GRAIN_MINUTE"

        # Verify json_definition includes event timestamp
        json_def = model.json_definition
        assert "event_timestamp" in json_def
        assert "arr_time" in json_def["event_timestamp"]
        assert json_def["dimensions"]["arr_time"]["is_event_timestamp"] is True
        # dep_time should NOT be in event_timestamp
        assert "dep_time" not in json_def["event_timestamp"]

    finally:
        os.unlink(yaml_path)


def test_load_model_with_filter(sample_tables):
    """Test loading a model with a filter applied."""
    yaml_content = """
flights:
  table: flights_tbl
  filter: _.distance > 500
  dimensions:
    origin: _.origin
    destination: _.destination
  measures:
    flight_count: _.count()
    avg_distance: _.distance.mean()
"""

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
        f.write(yaml_content)
        yaml_path = f.name

    try:
        models = from_yaml(yaml_path, tables=sample_tables)
        model = models["flights"]

        # Query the filtered model
        result = model.group_by().aggregate("flight_count", "avg_distance").execute()

        # Original data has 6 flights, but only 3 have distance > 500
        # JFK-LAX: 2475, LAX-JFK: 2475, ATL-ORD: 606, JFK-ATL: 760, DAL-HOU: 239, ORD-LAX: 1744
        # Filter keeps: JFK-LAX, LAX-JFK, ATL-ORD, JFK-ATL, ORD-LAX = 5 flights
        assert result.iloc[0]["flight_count"] == 5

    finally:
        os.unlink(yaml_path)


def test_load_model_with_complex_filter(sample_tables):
    """Test loading a model with a complex filter expression."""
    yaml_content = """
flights:
  table: flights_tbl
  filter: _.origin.isin(['JFK', 'LAX'])
  dimensions:
    origin: _.origin
    carrier: _.carrier
  measures:
    flight_count: _.count()
"""

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
        f.write(yaml_content)
        yaml_path = f.name

    try:
        models = from_yaml(yaml_path, tables=sample_tables)
        model = models["flights"]

        # Query by origin
        result = model.group_by("origin").aggregate("flight_count").execute()

        # Filter keeps flights from JFK or LAX origins
        # JFK origins: JFK-LAX, JFK-ATL = 2
        # LAX origins: LAX-JFK = 1
        # Total: 3 flights
        total = result["flight_count"].sum()
        assert total == 3

    finally:
        os.unlink(yaml_path)


# ============================================================================
# from_config tests
# ============================================================================


def test_from_config_simple_model(sample_tables):
    """Test loading a simple model from a config dict."""
    config = {
        "carriers": {
            "table": "carriers_tbl",
            "description": "Airline carriers",
            "dimensions": {
                "code": "_.code",
                "name": "_.name",
            },
            "measures": {
                "carrier_count": "_.count()",
            },
        }
    }

    models = from_config(config, tables=sample_tables)
    model = models["carriers"]

    # Verify it's a SemanticTable
    assert isinstance(model, SemanticTable)
    assert model.name == "carriers"

    # Verify dimensions and measures
    assert "code" in model.dimensions
    assert "name" in model.dimensions
    assert "carrier_count" in model.measures

    # Test a query
    result = model.group_by("name").aggregate("carrier_count").execute()
    assert len(result) == 4


def test_from_config_with_descriptions(sample_tables):
    """Test loading a model with descriptions from config dict."""
    config = {
        "carriers": {
            "table": "carriers_tbl",
            "dimensions": {
                "code": {"expr": "_.code", "description": "Airline code"},
                "name": {"expr": "_.name", "description": "Full airline name"},
            },
            "measures": {
                "carrier_count": {"expr": "_.count()", "description": "Number of carriers"},
            },
        }
    }

    models = from_config(config, tables=sample_tables)
    model = models["carriers"]

    # Verify descriptions
    assert model.get_dimensions()["code"].description == "Airline code"
    assert model.get_dimensions()["name"].description == "Full airline name"
    assert model._base_measures["carrier_count"].description == "Number of carriers"


def test_from_config_with_filter(sample_tables):
    """Test loading a model with a filter from config dict."""
    config = {
        "flights": {
            "table": "flights_tbl",
            "filter": "_.distance > 500",
            "dimensions": {
                "origin": "_.origin",
            },
            "measures": {
                "flight_count": "_.count()",
            },
        }
    }

    models = from_config(config, tables=sample_tables)
    model = models["flights"]

    result = model.group_by().aggregate("flight_count").execute()
    # 5 flights have distance > 500
    assert result.iloc[0]["flight_count"] == 5


def test_from_config_with_joins(sample_tables):
    """Test loading models with joins from config dict."""
    config = {
        "carriers": {
            "table": "carriers_tbl",
            "dimensions": {"code": "_.code", "name": "_.name"},
            "measures": {"carrier_count": "_.count()"},
        },
        "flights": {
            "table": "flights_tbl",
            "dimensions": {"origin": "_.origin", "carrier": "_.carrier"},
            "measures": {"flight_count": "_.count()"},
            "joins": {
                "carriers": {
                    "model": "carriers",
                    "type": "one",
                    "left_on": "carrier",
                    "right_on": "code",
                }
            },
        },
    }

    models = from_config(config, tables=sample_tables)
    flights = models["flights"]

    # Test query with joined dimension
    result = (
        flights.group_by("flights.origin", "carriers.name")
        .aggregate("flights.flight_count")
        .execute()
    )

    assert "flights.origin" in result.columns
    assert "carriers.name" in result.columns
    assert len(result) > 0


def test_from_config_multiple_models(sample_tables):
    """Test loading multiple models from config dict."""
    config = {
        "carriers": {
            "table": "carriers_tbl",
            "dimensions": {"code": "_.code"},
            "measures": {"carrier_count": "_.count()"},
        },
        "flights": {
            "table": "flights_tbl",
            "dimensions": {"origin": "_.origin"},
            "measures": {"flight_count": "_.count()"},
        },
    }

    models = from_config(config, tables=sample_tables)

    assert "carriers" in models
    assert "flights" in models
    assert isinstance(models["carriers"], SemanticTable)
    assert isinstance(models["flights"], SemanticTable)


def test_from_config_error_missing_table(sample_tables):
    """Test error when config references non-existent table."""
    config = {
        "missing": {
            "table": "nonexistent_table",
            "dimensions": {"col": "_.col"},
            "measures": {"count": "_.count()"},
        }
    }

    with pytest.raises(KeyError, match="Table 'nonexistent_table' not found"):
        from_config(config, tables=sample_tables)


def test_load_model_with_database_kwarg():
    """Test loading a model with database kwarg for multi-part table identifiers."""
    import ibis

    # Create a DuckDB connection with a schema
    con = ibis.duckdb.connect()

    # Create a schema and table in that schema
    con.raw_sql("CREATE SCHEMA test_schema")
    con.raw_sql("CREATE TABLE test_schema.my_table (id INTEGER, value VARCHAR)")
    con.raw_sql("INSERT INTO test_schema.my_table VALUES (1, 'a'), (2, 'b')")

    # Test via from_config with a table that has the connection
    config = {
        "test_model": {
            "table": "my_table",
            "database": "test_schema",
            "dimensions": {"id": "_.id", "value": "_.value"},
            "measures": {"count": "_.count()"},
        }
    }

    # Create a table reference that has the connection
    base_table = con.table("my_table", database="test_schema")
    models = from_config(config, tables={"my_table": base_table})
    model = models["test_model"]

    # Verify the model works
    result = model.group_by().aggregate("count").execute()
    assert result.iloc[0]["count"] == 2


def test_load_model_with_database_list_kwarg():
    """Test that database kwarg list gets converted to tuple for ibis."""
    import ibis

    con = ibis.duckdb.connect()

    # Create schema and table
    con.raw_sql("CREATE SCHEMA analytics")
    con.raw_sql("CREATE TABLE analytics.events (event_id INTEGER, event_name VARCHAR)")
    con.raw_sql("INSERT INTO analytics.events VALUES (1, 'click'), (2, 'view')")

    config = {
        "events": {
            "table": "events",
            "database": "analytics",
            "dimensions": {"event_id": "_.event_id", "event_name": "_.event_name"},
            "measures": {"event_count": "_.count()"},
        }
    }

    # Create base table with connection
    base_table = con.table("events", database="analytics")
    models = from_config(config, tables={"events": base_table})
    model = models["events"]

    # Verify the model works
    result = model.group_by("event_name").aggregate("event_count").execute()
    assert len(result) == 2


def test_database_list_to_tuple_conversion():
    """Test that database list is converted to tuple in _load_table_for_yaml_model."""
    from unittest.mock import MagicMock, patch

    from boring_semantic_layer.yaml import _load_table_for_yaml_model

    # Mock the get_connection to return a mock connection
    mock_connection = MagicMock()
    mock_table = MagicMock()
    mock_connection.table.return_value = mock_table

    with patch("boring_semantic_layer.yaml.get_connection", return_value=mock_connection):
        model_config = {
            "profile": {"type": "duckdb"},
            "database": ["catalog", "schema"],  # List form
        }

        tables_dict, table = _load_table_for_yaml_model(model_config, {}, "my_table")

        # Verify table was called with tuple (converted from list)
        mock_connection.table.assert_called_once_with("my_table", database=("catalog", "schema"))
        assert "my_table" in tables_dict
        assert table is mock_table


def test_database_kwarg_does_not_mutate_shared_tables():
    """Test that database kwarg doesn't affect other models using the same table."""
    import ibis

    con = ibis.duckdb.connect()

    # Create two schemas with same table name but different data
    con.raw_sql("CREATE SCHEMA schema_a")
    con.raw_sql("CREATE SCHEMA schema_b")
    con.raw_sql("CREATE TABLE schema_a.data (id INTEGER, source VARCHAR)")
    con.raw_sql("CREATE TABLE schema_b.data (id INTEGER, source VARCHAR)")
    con.raw_sql("INSERT INTO schema_a.data VALUES (1, 'A')")
    con.raw_sql("INSERT INTO schema_b.data VALUES (2, 'B')")

    # Also create a default table
    con.raw_sql("CREATE TABLE data (id INTEGER, source VARCHAR)")
    con.raw_sql("INSERT INTO data VALUES (0, 'default')")

    # Config with two models: first uses database override, second uses default
    config = {
        "model_a": {
            "table": "data",
            "database": "schema_a",
            "dimensions": {"id": "_.id", "source": "_.source"},
            "measures": {"count": "_.count()"},
        },
        "model_b": {
            "table": "data",
            # No database - should use default table, not schema_a
            "dimensions": {"id": "_.id", "source": "_.source"},
            "measures": {"count": "_.count()"},
        },
    }

    # Provide the default table
    default_table = con.table("data")
    models = from_config(config, tables={"data": default_table})

    # model_a should get data from schema_a
    result_a = models["model_a"].group_by("source").aggregate("count").execute()
    assert result_a.iloc[0]["source"] == "A"

    # model_b should get data from default table, NOT schema_a
    result_b = models["model_b"].group_by("source").aggregate("count").execute()
    assert result_b.iloc[0]["source"] == "default"


def test_multiple_models_different_databases_same_table():
    """Test multiple models can use same table name with different database overrides."""
    import ibis

    con = ibis.duckdb.connect()

    # Create schemas with same table name but different data
    con.raw_sql("CREATE SCHEMA schema_a")
    con.raw_sql("CREATE SCHEMA schema_b")
    con.raw_sql("CREATE TABLE schema_a.data (id INTEGER, source VARCHAR)")
    con.raw_sql("CREATE TABLE schema_b.data (id INTEGER, source VARCHAR)")
    con.raw_sql("INSERT INTO schema_a.data VALUES (1, 'A')")
    con.raw_sql("INSERT INTO schema_b.data VALUES (2, 'B')")

    # Default table for the base connection
    con.raw_sql("CREATE TABLE data (id INTEGER, source VARCHAR)")
    con.raw_sql("INSERT INTO data VALUES (0, 'default')")

    # Three models: two with different database overrides, one without
    config = {
        "model_a": {
            "table": "data",
            "database": "schema_a",
            "dimensions": {"source": "_.source"},
            "measures": {"count": "_.count()"},
        },
        "model_b": {
            "table": "data",
            "database": "schema_b",
            "dimensions": {"source": "_.source"},
            "measures": {"count": "_.count()"},
        },
        "model_default": {
            "table": "data",
            # No database override
            "dimensions": {"source": "_.source"},
            "measures": {"count": "_.count()"},
        },
    }

    default_table = con.table("data")
    models = from_config(config, tables={"data": default_table})

    # Each model should get its own data
    assert (
        models["model_a"].group_by("source").aggregate("count").execute().iloc[0]["source"] == "A"
    )
    assert (
        models["model_b"].group_by("source").aggregate("count").execute().iloc[0]["source"] == "B"
    )
    assert (
        models["model_default"].group_by("source").aggregate("count").execute().iloc[0]["source"]
        == "default"
    )


def test_from_config_matches_from_yaml(sample_tables):
    """Test that from_config produces same result as from_yaml."""
    yaml_content = """
carriers:
  table: carriers_tbl
  dimensions:
    code: _.code
    name: _.name
  measures:
    carrier_count: _.count()
"""

    config = {
        "carriers": {
            "table": "carriers_tbl",
            "dimensions": {
                "code": "_.code",
                "name": "_.name",
            },
            "measures": {
                "carrier_count": "_.count()",
            },
        }
    }

    with tempfile.NamedTemporaryFile(mode="w", suffix=".yml", delete=False) as f:
        f.write(yaml_content)
        yaml_path = f.name

    try:
        yaml_models = from_yaml(yaml_path, tables=sample_tables)
        config_models = from_config(config, tables=sample_tables)

        # Both should produce same query results
        yaml_result = yaml_models["carriers"].group_by("name").aggregate("carrier_count").execute()
        config_result = (
            config_models["carriers"].group_by("name").aggregate("carrier_count").execute()
        )

        assert len(yaml_result) == len(config_result)
        assert set(yaml_result.columns) == set(config_result.columns)

    finally:
        os.unlink(yaml_path)


def test_from_config_with_filter_and_joins():
    """Regression test for #186: from_config crashes when a model has both
    a filter and joins because SemanticFilter lacked join methods."""
    con = ibis.duckdb.connect(":memory:")
    orders = con.create_table(
        "orders_186",
        pd.DataFrame({"oid": [1, 2, 3], "cid": [1, 1, 2], "amount": [10, 20, 30]}),
    )
    customers = con.create_table(
        "custs_186",
        pd.DataFrame({"cid": [1, 2], "name": ["Alice", "Bob"]}),
    )
    config = {
        "customers": {
            "table": "custs_186",
            "dimensions": {"name": {"expr": "_.name"}},
        },
        "orders": {
            "table": "orders_186",
            "dimensions": {"oid": {"expr": "_.oid"}},
            "measures": {"total": {"expr": "_.amount.sum()"}},
            "filter": "_.amount > 5",
            "joins": {
                "customers": {
                    "model": "customers",
                    "type": "one",
                    "left_on": "cid",
                    "right_on": "cid",
                },
            },
        },
    }
    models = from_config(config, tables={"orders_186": orders, "custs_186": customers})
    result = models["orders"].group_by("orders.oid").aggregate("orders.total").execute()
    assert "orders.oid" in result.columns
    assert len(result) == 3


# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# Issue #114: self-joins in YAML
# ---------------------------------------------------------------------------


def test_yaml_self_joins(duckdb_conn):
    """Test joining the same model multiple times with different aliases (#114)."""
    from boring_semantic_layer import to_semantic_table

    duckdb_conn.raw_sql("CREATE TABLE airports_114 (code VARCHAR, city VARCHAR)")
    duckdb_conn.raw_sql(
        "INSERT INTO airports_114 VALUES ('SFO', 'San Francisco'), "
        "('JFK', 'New York'), ('LAX', 'Los Angeles')"
    )
    duckdb_conn.raw_sql(
        "CREATE TABLE flights_114 (origin VARCHAR, destination VARCHAR, distance INTEGER)"
    )
    duckdb_conn.raw_sql(
        "INSERT INTO flights_114 VALUES ('SFO', 'JFK', 2586), "
        "('JFK', 'LAX', 2475), ('LAX', 'SFO', 337)"
    )

    airports_model = to_semantic_table(
        duckdb_conn.table("airports_114"), name="airports"
    ).with_dimensions(code=lambda t: t.code, city=lambda t: t.city)

    config = {
        "flights": {
            "table": "flights_114",
            "dimensions": {"origin": "_.origin", "destination": "_.destination"},
            "measures": {"total_distance": "_.distance.sum()"},
            "joins": {
                "origin_airport": {
                    "model": "airports",
                    "type": "one",
                    "left_on": "origin",
                    "right_on": "code",
                },
                "destination_airport": {
                    "model": "airports",
                    "type": "one",
                    "left_on": "destination",
                    "right_on": "code",
                },
            },
        },
    }

    models = from_config(
        config,
        tables={
            "flights_114": duckdb_conn.table("flights_114"),
            "airports": airports_model,
        },
    )
    df = (
        models["flights"]
        .group_by("origin_airport.city", "destination_airport.city")
        .aggregate("total_distance")
        .execute()
    )
    assert len(df) == 3
    assert "origin_airport.city" in df.columns
    assert "destination_airport.city" in df.columns


# ---------------------------------------------------------------------------
# Issue #202: calculated_measures in YAML
# ---------------------------------------------------------------------------


def test_yaml_calculated_measures(duckdb_conn):
    """Test calculated_measures section in YAML config (#202)."""
    tbl = duckdb_conn.create_table(
        "calc_meas_tbl",
        {"a": [1, 2, 3], "b": [10, 20, 30]},
    )

    config = {
        "test": {
            "table": "calc_meas_tbl",
            "dimensions": {"a": "_.a"},
            "measures": {
                "total_a": "_.a.sum()",
                "total_b": "_.b.sum()",
            },
            "calculated_measures": {
                "ratio": {
                    "expr": "_.total_a / _.total_b",
                    "description": "ratio of a to b",
                },
            },
        },
    }

    models = from_config(config, tables={"calc_meas_tbl": tbl})
    df = models["test"].query(dimensions=("a",), measures=("ratio",)).execute()
    assert len(df) == 3
    assert "ratio" in df.columns
    assert pytest.approx(df["ratio"].sum(), abs=0.01) == 0.3


def test_yaml_calculated_measures_simple_format(duckdb_conn):
    """Test calculated_measures with simple string format (#202)."""
    tbl = duckdb_conn.create_table(
        "calc_meas_simple_tbl",
        {"x": [10, 20], "y": [2, 5]},
    )

    config = {
        "test": {
            "table": "calc_meas_simple_tbl",
            "dimensions": {"x": "_.x"},
            "measures": {
                "sum_x": "_.x.sum()",
                "sum_y": "_.y.sum()",
            },
            "calculated_measures": {
                "ratio": "_.sum_x / _.sum_y",
            },
        },
    }

    models = from_config(config, tables={"calc_meas_simple_tbl": tbl})
    df = models["test"].query(dimensions=("x",), measures=("ratio",)).execute()
    assert len(df) == 2
    assert "ratio" in df.columns


def test_yaml_calculated_measures_prefer_same_named_measures(duckdb_conn):
    """YAML calculated measures resolve colliding names to measures, not raw columns."""
    tbl = duckdb_conn.create_table(
        "calc_meas_collision_tbl",
        {
            "phase": ["approved", "approved", "review"],
            "required_people": [10, 20, 5],
            "scheduled_people": [12, 18, 10],
            "target_cells": [2, 3, 1],
        },
    )

    config = {
        "targets": {
            "table": "calc_meas_collision_tbl",
            "dimensions": {"phase": "_.phase"},
            "measures": {
                "target_cells": "_.target_cells.sum()",
                "required_people": "_.required_people.sum()",
                "scheduled_people": "_.scheduled_people.sum()",
            },
            "calculated_measures": {
                "coverage_ratio": "_.scheduled_people / _.required_people",
                "avg_required_per_cell": "_.required_people / _.target_cells",
            },
        },
    }

    model = from_config(config, tables={"calc_meas_collision_tbl": tbl})["targets"]
    assert set(model.get_calculated_measures()) == {
        "coverage_ratio",
        "avg_required_per_cell",
    }

    df = (
        model.query(
            dimensions=("phase",),
            measures=("coverage_ratio", "avg_required_per_cell"),
        )
        .execute()
        .sort_values("phase")
        .reset_index(drop=True)
    )
    assert df["coverage_ratio"].tolist() == pytest.approx([1.0, 2.0])
    assert df["avg_required_per_cell"].tolist() == pytest.approx([6.0, 5.0])


@pytest.mark.parametrize(
    "expr",
    [
        "_.revenue / _['customers.n']",
        "_['orders.revenue'] / _['customers.n']",
        "_.revenue / _.customers.n",
    ],
)
def test_yaml_calculated_measures_over_joined_model(duckdb_conn, expr):
    """A calculated measure may read a joined model's measure.

    Only customers 1 and 2 have orders, so ``customers.n`` is 2 (not the
    5 order rows), and the ratio is 150 / 2.
    """
    orders = duckdb_conn.create_table(
        "calc_join_orders",
        {"customer_id": [1, 1, 1, 2, 2], "revenue": [10, 20, 30, 40, 50]},
    )
    # A qualified measure must win over a physical column with the same spelling.
    customers = duckdb_conn.create_table(
        "calc_join_customers", {"id": [1, 2, 3], "customers.n": [7, 8, 9]}
    )

    config = {
        "customers": {
            "table": "calc_join_customers",
            "dimensions": {"id": "_.id"},
            "measures": {"n": "_.count()", "revenue": "_.id.sum()"},
        },
        "orders": {
            "table": "calc_join_orders",
            "dimensions": {"customer_id": "_.customer_id"},
            "measures": {"revenue": "_.revenue.sum()"},
            "calculated_measures": {
                "revenue_per_customer": expr,
                "twice": "_.revenue_per_customer * 2",
            },
            "joins": {
                "customers": {
                    "model": "customers",
                    "type": "one",
                    "left_on": "customer_id",
                    "right_on": "id",
                },
            },
        },
    }

    model = from_config(
        config,
        tables={"calc_join_orders": orders, "calc_join_customers": customers},
    )["orders"]
    df = model.query(measures=("revenue_per_customer",)).execute()
    assert df["revenue_per_customer"].iloc[0] == pytest.approx(75.0)
    assert model.query(measures=["twice"]).execute()["twice"].iloc[0] == pytest.approx(150.0)

    df = (
        model.query(dimensions=("customer_id",), measures=("orders.revenue_per_customer",))
        .execute()
        .sort_values("customer_id")
    )
    assert df["orders.revenue_per_customer"].tolist() == pytest.approx([60.0, 90.0])


# ---------------------------------------------------------------------------
# Issue #115: .all() for window aggregations in YAML
# ---------------------------------------------------------------------------


def test_yaml_all_window_aggregation(duckdb_conn):
    """Test .all() for percent-of-total in YAML calculated_measures (#115)."""
    tbl = duckdb_conn.create_table(
        "all_window_tbl",
        {"carrier": ["AA", "UA", "DL"], "distance": [100, 200, 300]},
    )

    config = {
        "flights": {
            "table": "all_window_tbl",
            "dimensions": {"carrier": "_.carrier"},
            "measures": {
                "total_distance": "_.distance.sum()",
            },
            "calculated_measures": {
                "pct_of_total": {
                    "expr": "_.total_distance / _.all(_.total_distance) * 100",
                    "description": "Percentage of total distance",
                },
            },
        },
    }

    models = from_config(config, tables={"all_window_tbl": tbl})
    df = models["flights"].query(dimensions=("carrier",), measures=("pct_of_total",)).execute()
    assert len(df) == 3
    assert "pct_of_total" in df.columns
    assert pytest.approx(df["pct_of_total"].sum(), abs=0.01) == 100.0


# ---------------------------------------------------------------------------
# Issue #136: model prefix in with_dimensions/with_measures
# ---------------------------------------------------------------------------


def test_model_prefix_in_with_dimensions(duckdb_conn):
    """Test model prefix works in with_dimensions after join (#136)."""
    from boring_semantic_layer import to_semantic_table

    carriers = duckdb_conn.create_table(
        "carriers_136", {"code": ["AA", "UA"], "name": ["American", "United"]}
    )
    flights = duckdb_conn.create_table(
        "flights_136", {"carrier": ["AA", "UA", "AA"], "distance": [100, 200, 300]}
    )

    carriers_st = to_semantic_table(carriers, name="carriers").with_dimensions(
        code=lambda t: t.code, name=lambda t: t.name
    )
    flights_st = (
        to_semantic_table(flights, name="flights")
        .with_dimensions(carrier=lambda t: t.carrier)
        .with_measures(total_distance=lambda t: t.distance.sum())
    )

    joined = flights_st.join_one(carriers_st, on=lambda l, r: l.carrier == r.code)

    # Model prefix should work in with_dimensions after join
    result = joined.with_dimensions(carrier_name=lambda t: t.carriers.name)
    df = result.group_by("carrier_name").aggregate("total_distance").execute()

    assert len(df) == 2
    assert "carrier_name" in df.columns
    assert set(df["carrier_name"]) == {"American", "United"}
