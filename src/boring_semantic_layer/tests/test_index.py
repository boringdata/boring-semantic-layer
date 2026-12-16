"""
Comprehensive tests for the index() functionality.

Tests cover:
- Basic index operations on SemanticModel
- Index on SemanticJoin (after join_one, join_many, join_cross)
- Index with different selector types (None, string, list, callable)
- Index with custom weights (by parameter)
- Index with sampling
- Index result operations (filter, order_by, limit)
- Edge cases and error handling
"""

import ibis
import pandas as pd
import pytest

from boring_semantic_layer import to_semantic_table
from boring_semantic_layer._xorq import get_ibis_module

# Weight measures that read the table's column list rather than a named column.
COLUMN_SENSITIVE_MEASURES = {
    "last": lambda t: t[t.columns[-1]].max(),
    "numeric_total": lambda t: sum(t[c].sum() for c in t.columns if t[c].type().is_numeric()),
    "width": lambda t: t.count() * 0 + len(t.columns),
}


def column_sensitive_weights(frame: pd.DataFrame) -> dict:
    """The pandas value of each ``COLUMN_SENSITIVE_MEASURES`` entry on ``frame``."""
    return {
        "last": frame[frame.columns[-1]].max(),
        "numeric_total": frame.select_dtypes("number").to_numpy().sum(),
        "width": len(frame.columns),
    }


@pytest.fixture(scope="module")
def con():
    """DuckDB connection for all tests."""
    return ibis.duckdb.connect(":memory:")


@pytest.fixture(scope="module")
def airports_table(con):
    """Create airports test data."""
    airports_df = pd.DataFrame(
        {
            "code": ["JFK", "LAX", "ORD", "ATL", "DFW", "SFO", "SEA", "DEN"],
            "city": [
                "New York",
                "Los Angeles",
                "Chicago",
                "Atlanta",
                "Dallas",
                "San Francisco",
                "Seattle",
                "Denver",
            ],
            "state": ["NY", "CA", "IL", "GA", "TX", "CA", "WA", "CO"],
            "country": ["USA", "USA", "USA", "USA", "USA", "USA", "USA", "USA"],
        }
    )
    return con.create_table("airports", airports_df)


@pytest.fixture(scope="module")
def flights_table(con):
    """Create flights test data."""
    flights_df = pd.DataFrame(
        {
            "flight_id": list(range(1, 31)),
            "carrier": ["AA", "UA", "DL", "WN", "B6", "AA", "UA", "DL", "WN", "B6"] * 3,
            "origin": ["JFK", "LAX", "ORD", "ATL", "DFW", "SFO", "SEA", "DEN", "JFK", "LAX"] * 3,
            "dest": ["LAX", "JFK", "DFW", "SEA", "ORD", "JFK", "ATL", "SFO", "DEN", "ORD"] * 3,
            "distance": [2475, 2475, 802, 2182, 802, 2565, 702, 1019, 1626, 1743] * 3,
        }
    )
    return con.create_table("flights", flights_df)


@pytest.fixture
def airports_semantic(airports_table):
    """Create semantic table for airports."""
    return (
        to_semantic_table(airports_table, name="airports")
        .with_dimensions(
            code=lambda t: t.code,
            city=lambda t: t.city,
            state=lambda t: t.state,
            country=lambda t: t.country,
        )
        .with_measures(
            airport_count=lambda t: t.count(),
        )
    )


@pytest.fixture
def flights_semantic(flights_table):
    """Create semantic table for flights."""
    return (
        to_semantic_table(flights_table, name="flights")
        .with_dimensions(
            carrier=lambda t: t.carrier,
            origin=lambda t: t.origin,
            dest=lambda t: t.dest,
        )
        .with_measures(
            flight_count=lambda t: t.count(),
            total_distance=lambda t: t.distance.sum(),
            avg_distance=lambda t: t.distance.mean(),
        )
    )


class TestBasicIndex:
    """Tests for basic index() operations on SemanticModel."""

    def test_index_all_dimensions(self, airports_semantic):
        """Test indexing all dimensions (selector=None)."""
        result = airports_semantic.index(None).execute()

        assert len(result) > 0
        assert "fieldName" in result.columns
        assert "fieldValue" in result.columns
        assert "fieldType" in result.columns
        assert "weight" in result.columns

        # Should have entries for all dimensions
        field_names = set(result["fieldName"].unique())
        assert "code" in field_names
        assert "city" in field_names
        assert "state" in field_names

    def test_index_specific_dimension_string(self, airports_semantic):
        """Test indexing a specific dimension by string."""
        result = airports_semantic.index("state").execute()

        assert len(result) > 0
        # Should only have 'state' field
        assert result["fieldName"].unique().tolist() == ["state"]
        # Should have one row per unique state
        assert len(result) >= 4  # At least CO, GA, IL, TX, etc.

    def test_index_specific_dimensions_list(self, airports_semantic):
        """Test indexing multiple specific dimensions by list."""
        result = airports_semantic.index(["state", "country"]).execute()

        assert len(result) > 0
        field_names = set(result["fieldName"].unique())
        assert field_names == {"state", "country"}

    def test_index_with_lambda(self, airports_semantic):
        """Test indexing with callable selector."""
        # NOTE: When passing a lambda that returns a list, index() returns all dimensions
        # This behavior is based on how the index implementation works
        result = airports_semantic.index(lambda t: [t.state, t.country]).execute()

        assert len(result) > 0
        # The lambda with list seems to index all dimensions, not just specified ones
        field_names = set(result["fieldName"].unique())
        assert "state" in field_names
        assert "country" in field_names

    def test_index_single_field_lambda(self, airports_semantic):
        """Test indexing single field with lambda."""
        result = airports_semantic.index(lambda t: t.state).execute()

        assert len(result) > 0
        assert result["fieldName"].unique().tolist() == ["state"]

    def test_index_weights_are_counts(self, flights_semantic):
        """Test that default weights are counts of occurrences."""
        result = flights_semantic.index("carrier").execute()

        # Each carrier appears 3 times in our test data (10 carriers * 3 = 30 flights)
        # But we only have 5 unique carriers repeated
        assert len(result) == 5  # AA, UA, DL, WN, B6
        # Each carrier should have weight of 6 (appears 6 times in 30 flights)
        for weight in result["weight"]:
            assert weight == 6


class TestIndexWithCustomWeights:
    """Tests for index() with custom weight measures."""

    def test_index_by_custom_measure(self, flights_semantic):
        """Test indexing with custom measure as weight."""
        result = flights_semantic.index("carrier", by="total_distance").execute()

        assert len(result) > 0
        assert "weight" in result.columns
        # Weight should be total distance, not count
        # Each carrier flies 6 times with varying distances
        assert result["weight"].sum() > 0

    def test_index_multiple_dimensions_custom_weight(self, flights_semantic):
        """Test indexing multiple dimensions with custom weight."""
        result = flights_semantic.index(["origin", "carrier"], by="total_distance").execute()

        assert len(result) > 0
        field_names = set(result["fieldName"].unique())
        assert field_names == {"origin", "carrier"}

    def test_index_numeric_dimension_weighted_by_other_column(self, flights_semantic):
        """A numeric field can be weighted by a measure over another column."""
        model = flights_semantic.with_dimensions(flight_id=lambda t: t.flight_id)
        result = model.index("flight_id", by="total_distance").execute()

        assert result["fieldValue"].tolist() == ["1 to 30"]
        assert result["weight"].tolist() == [16391 * 3]

    @pytest.mark.parametrize(
        ("by", "dtype"),
        [(None, "int64"), ("flight_count", "int64"), ("avg_distance", "float64")],
    )
    @pytest.mark.parametrize("selector", ["carrier", "flight_id", []], ids=str)
    def test_index_weight_dtype_follows_measure(self, flights_semantic, by, dtype, selector):
        """The declared and executed weight dtype is the weight measure's own."""
        model = flights_semantic.with_dimensions(flight_id=lambda t: t.flight_id)
        q = model.index(selector, by=by)

        assert str(q.schema["weight"]) == dtype
        assert str(q.values["weight"].dtype) == dtype
        assert str(q.to_untagged().schema()["weight"]) == dtype
        result = q.execute()
        assert str(result["weight"].dtype) == dtype
        if by == "avg_distance" and selector == "carrier":
            assert dict(zip(result["fieldValue"], result["weight"], strict=True))["DL"] == 910.5

    @pytest.mark.parametrize("by", list(COLUMN_SENSITIVE_MEASURES))
    def test_index_weight_measure_sees_only_model_columns(self, con, by):
        """A weight measure reading ``t.columns`` never sees index()'s value column."""
        df = pd.DataFrame({"cat": ["x", "y", "x"], "n": [5, 7, 9], "cost": [1, 2, 4]})
        model = (
            to_semantic_table(con.create_table("idx_columns", df, overwrite=True), name="m")
            .with_dimensions(cat=lambda t: t.cat, n=lambda t: t.n)
            .with_measures(**COLUMN_SENSITIVE_MEASURES)
        )

        q = model.index("cat", by=by)
        string = q.execute()
        expected = {cat: column_sensitive_weights(rows)[by] for cat, rows in df.groupby("cat")}
        assert dict(zip(string["fieldValue"], string["weight"], strict=True)) == expected
        assert str(string["weight"].dtype) == str(q.schema["weight"]) == "int64"
        numeric = model.index("n", by=by).execute()
        assert numeric["weight"].tolist() == [column_sensitive_weights(df)[by]]


class TestIndexWithSampling:
    """Tests for index() with sampling."""

    def test_index_with_sample(self, flights_semantic):
        """Test indexing with sampling."""
        result = flights_semantic.index("carrier", sample=10).execute()

        # Should still work, just based on sample of 10 rows
        assert len(result) > 0
        assert "weight" in result.columns

    def test_index_sample_affects_weights(self, flights_semantic):
        """Test that sampling affects weight calculations."""
        full_result = flights_semantic.index("carrier").execute()
        sampled_result = flights_semantic.index("carrier", sample=5).execute()

        # Both should have same carriers but potentially different weights
        assert len(full_result) == len(sampled_result)
        # Weights might differ due to sampling
        # (This is a probabilistic test, so we just check structure)
        assert "weight" in sampled_result.columns


class TestIndexOnJoin:
    """Tests for index() on SemanticJoin objects."""

    def test_index_after_join_one(self, flights_semantic, airports_semantic):
        """Test index on SemanticJoin created by join_one."""
        joined = flights_semantic.join_one(airports_semantic, lambda f, a: f.origin == a.code)

        # This should work now (previously failed with AttributeError)
        # Note: When indexing specific field, it doesn't include table prefix in result
        result = joined.index("flights.carrier").execute()

        assert len(result) > 0
        assert "fieldName" in result.columns
        assert "carrier" in result["fieldName"].values

    def test_index_join_with_both_table_dimensions(self, flights_semantic, airports_semantic):
        """Test indexing dimensions from both joined tables."""
        joined = flights_semantic.join_one(airports_semantic, lambda f, a: f.origin == a.code)

        result = joined.index(["flights.carrier", "airports.state"]).execute()

        assert len(result) > 0
        field_names = set(result["fieldName"].unique())
        # Field names in index output don't include table prefix
        assert "carrier" in field_names
        assert "state" in field_names

    def test_index_after_join_many(self, flights_semantic, airports_semantic):
        """Test index after join_many (left join)."""
        joined = flights_semantic.join_many(airports_semantic, lambda f, a: f.origin == a.code)

        result = joined.index("flights.carrier").execute()

        assert len(result) > 0

    def test_index_after_join_cross(self, con):
        """Test index after cross join."""
        # Create small tables for cross join
        small_a = pd.DataFrame({"id": [1, 2], "name": ["A", "B"]})
        small_b = pd.DataFrame({"value": [10, 20]})

        a_table = con.create_table("small_a", small_a)
        b_table = con.create_table("small_b", small_b)

        a_sem = to_semantic_table(a_table, name="a").with_dimensions(name=lambda t: t.name)
        b_sem = to_semantic_table(b_table, name="b").with_dimensions(value=lambda t: t.value)

        # Cross join removed - using cartesian product via join_many with always-true condition
        joined = a_sem.join_many(b_sem, lambda a, b: get_ibis_module(a).literal(True))
        result = joined.index("a.name").execute()

        assert len(result) > 0

    @pytest.mark.parametrize("a_on_left", [True, False], ids=["a_join_b", "b_join_a"])
    def test_index_weighted_by_joined_measure_on_colliding_column(self, con, a_on_left):
        """A joined weight measure reads its own root's column, never a same-named one."""
        a_tbl = con.create_table(
            "idx_cost_a",
            pd.DataFrame({"id": [1, 2], "cost": [1, 2], "n": [5, 7], "cat": ["x", "y"]}),
            overwrite=True,
        )
        b_tbl = con.create_table(
            "idx_cost_b", pd.DataFrame({"id": [1, 2], "cost": [100, 200]}), overwrite=True
        )
        a = (
            to_semantic_table(a_tbl, name="a")
            .with_dimensions(n=lambda t: t.n, cat=lambda t: t.cat)
            .with_measures(total=lambda t: t.cost.sum())
        )
        b = to_semantic_table(b_tbl, name="b").with_measures(total=lambda t: t.cost.sum())
        joined = (
            a.join_one(b, on=lambda l, r: l.id == r.id)
            if a_on_left
            else b.join_one(a, on=lambda l, r: l.id == r.id)
        )

        for by, expected in (("a.total", {"x": 1, "y": 2}), ("b.total", {"x": 100, "y": 200})):
            numeric = joined.index("a.n", by=by).execute()
            assert numeric["weight"].tolist() == [sum(expected.values())], by
            string = joined.index("a.cat", by=by).execute()
            assert dict(zip(string["fieldValue"], string["weight"], strict=True)) == expected, by

    @pytest.mark.parametrize(
        "shape", ["a_join_b", "b_join_a", "a_join_b_join_c", "wrapped_a_join_b"]
    )
    def test_index_joined_conditional_weight_reads_its_own_root(self, con, shape):
        """Predicates nested in a joined weight measure read its own root's columns."""
        a_df = pd.DataFrame(
            {"id": [1, 2, 3], "cost": [1, 2, 3], "n": [5, 7, 9], "cat": ["x", "y", "x"]}
        )
        b_df = pd.DataFrame({"id": [1, 2, 3], "cost": [100, 200, 30]})
        c_df = pd.DataFrame({"id": [1, 2, 3], "cost": [1000, 2000, 3000]})
        a = to_semantic_table(
            con.create_table("idx_cond_a", a_df, overwrite=True), name="a"
        ).with_dimensions(n=lambda t: t.n, cat=lambda t: t.cat)
        b = to_semantic_table(con.create_table("idx_cond_b", b_df, overwrite=True), name="b")
        c = to_semantic_table(con.create_table("idx_cond_c", c_df, overwrite=True), name="c")
        _ = get_ibis_module(b.to_untagged())._
        b = b.with_measures(
            high=lambda t: t.count(where=lambda row: row.cost > 50),
            high_cost=lambda t: t.cost.sum(where=_.cost > 50),
            high_deferred=_.count(where=_.cost > 50),
        )
        c = c.with_measures(
            total=lambda t: t.cost.sum(),
            total_deferred=_.cost.sum(),
            high=lambda t: t.count(where=lambda row: row.cost > 1500),
        )
        on = lambda l, r: l.id == r.id  # noqa: E731
        joined = {
            "a_join_b": lambda: a.join_one(b, on=on),
            "b_join_a": lambda: b.join_one(a, on=on),
            "a_join_b_join_c": lambda: a.join_one(b, on=on).join_one(c, on=on),
            "wrapped_a_join_b": lambda: a.join_one(b, on=on).with_dimensions(big=lambda t: t.n > 5),
        }[shape]()

        # Expected weights computed independently in pandas, per root's own cost.
        rows = a_df.merge(b_df, on="id", suffixes=("", "_b")).merge(
            c_df.rename(columns={"cost": "cost_c"}), on="id"
        )
        b_high = rows[rows["cost_b"] > 50]
        c_high = rows[rows["cost_c"] > 1500]
        expected = {
            "b.high": b_high.groupby("cat").size(),
            "b.high_cost": b_high.groupby("cat")["cost_b"].sum(),
            "b.high_deferred": b_high.groupby("cat").size(),
        }
        if shape == "a_join_b_join_c":
            expected |= {
                "c.total": rows.groupby("cat")["cost_c"].sum(),
                "c.total_deferred": rows.groupby("cat")["cost_c"].sum(),
                "c.high": c_high.groupby("cat").size(),
            }

        for by, per_cat in expected.items():
            numeric = joined.index("a.n", by=by).execute()
            assert numeric["weight"].tolist() == [per_cat.sum()], by
            string = joined.index("a.cat", by=by).execute()
            weights = dict(zip(string["fieldValue"], string["weight"], strict=True))
            assert weights == per_cat.to_dict(), by

    def test_index_joined_weight_measure_sees_only_its_root_columns(self, con):
        """A renamed joined root's measure sees its own columns, not the value column."""
        a_df = pd.DataFrame(
            {"id": [1, 2, 3], "cost": [1, 2, 3], "n": [5, 7, 9], "cat": ["x", "y", "x"]}
        )
        b_df = pd.DataFrame({"id": [1, 2, 3], "cost": [100, 200, 300], "units": [4, 8, 16]})
        a = to_semantic_table(
            con.create_table("idx_columns_a", a_df, overwrite=True), name="a"
        ).with_dimensions(n=lambda t: t.n, cat=lambda t: t.cat)
        b = to_semantic_table(
            con.create_table("idx_columns_b", b_df, overwrite=True), name="b"
        ).with_measures(**COLUMN_SENSITIVE_MEASURES)
        joined = a.join_one(b, on=lambda l, r: l.id == r.id)

        rows = a_df[["id", "cat"]].merge(b_df, on="id")
        for by in COLUMN_SENSITIVE_MEASURES:
            string = joined.index("a.cat", by=f"b.{by}").execute()
            expected = {
                cat: column_sensitive_weights(group[list(b_df.columns)])[by]
                for cat, group in rows.groupby("cat")
            }
            assert dict(zip(string["fieldValue"], string["weight"], strict=True)) == expected, by
            numeric = joined.index("a.n", by=f"b.{by}").execute()
            expected_all = column_sensitive_weights(rows[list(b_df.columns)])[by]
            assert numeric["weight"].tolist() == [expected_all], by

    def test_index_weighted_by_wrapped_join_measure_inside_another_join(self, con):
        """A wrapped join's measure keeps reading its own columns when joined again."""
        a_df = pd.DataFrame(
            {"id": [1, 2, 3], "cost": [1, 2, 3], "n": [5, 7, 9], "cat": ["x", "y", "z"]}
        )
        b_df = pd.DataFrame({"id": [1, 2, 3], "cost": [100, 200, 300]})
        c_df = pd.DataFrame({"id": [1, 2, 3], "cost": [1000, 2000, 3000]})
        a = to_semantic_table(
            con.create_table("idx_wrap_a", a_df, overwrite=True), name="a"
        ).with_dimensions(n=lambda t: t.n, cat=lambda t: t.cat)
        b = to_semantic_table(con.create_table("idx_wrap_b", b_df, overwrite=True), name="b")
        c = to_semantic_table(con.create_table("idx_wrap_c", c_df, overwrite=True), name="c")
        on = lambda l, r: l.id == r.id  # noqa: E731
        wrapped = a.join_one(b, on=on).with_measures(both=lambda t: (t.cost + t.cost_right).sum())

        # Expected weights computed independently in pandas: A's cost plus B's.
        rows = a_df.merge(b_df, on="id", suffixes=("", "_b"))
        per_cat = (rows["cost"] + rows["cost_b"]).groupby(rows["cat"]).sum()
        models = {
            "wrapped": wrapped,
            "c_join_wrapped": c.join_one(wrapped, on=on),
            "wrapped_join_c": wrapped.join_one(c, on=on),
        }
        for shape, model in models.items():
            string = model.index("a.cat", by="both").execute()
            weights = dict(zip(string["fieldValue"], string["weight"], strict=True))
            assert weights == per_cat.to_dict(), shape
            numeric = model.index("a.n", by="both").execute()
            assert numeric["weight"].tolist() == [per_cat.sum()], shape

    def test_index_weighted_by_last_definition_of_duplicate_wrapped_measure(self, con):
        """Two wrapped joins defining ``both``: the last one wins, as in queries."""
        a_df = pd.DataFrame({"id": [1, 2], "cost": [1, 2], "cat": ["x", "y"]})
        b_df = pd.DataFrame({"id": [1, 2], "cost": [100, 200]})
        c_df = pd.DataFrame({"id": [1, 2], "cost": [1000, 2000]})
        d_df = pd.DataFrame({"id": [1, 2], "cost": [10000, 20000], "fee": [10, 20]})
        e_df = pd.DataFrame({"id": [1, 2], "cost": [3, 6]})

        def table(name, df):
            return to_semantic_table(
                con.create_table(f"idx_dup_{name}", df, overwrite=True), name=name
            )

        a = table("a", a_df).with_dimensions(cat=lambda t: t.cat)
        on = lambda l, r: l.id == r.id  # noqa: E731
        w = a.join_one(table("b", b_df), on=on).with_measures(
            both=lambda t: (t.cost + t.cost_right).sum()
        )
        v = (
            table("d", d_df)
            .join_one(table("e", e_df), on=on)
            .with_measures(both=lambda t: t.fee.sum())
        )
        model = table("c", c_df).join_one(w, on=on).join_one(v, on=on)

        result = model.index("a.cat", by="both").execute()
        weights = dict(zip(result["fieldValue"], result["weight"], strict=True))
        assert weights == {"x": 10, "y": 20}

    def test_index_join_with_order_and_limit(self, flights_semantic, airports_semantic):
        """Test index on join with order_by and limit."""
        joined = flights_semantic.join_one(airports_semantic, lambda f, a: f.origin == a.code)

        result = (
            joined.index(["flights.carrier", "airports.state"])
            .order_by(lambda t: t.weight.desc())
            .limit(5)
            .execute()
        )

        assert len(result) == 5
        # Should be ordered by weight descending
        weights = result["weight"].tolist()
        assert weights == sorted(weights, reverse=True)


class TestIndexResultOperations:
    """Tests for operations on index() results."""

    def test_index_then_filter(self, flights_semantic):
        """Test filtering index results."""
        result = flights_semantic.index("carrier").filter(lambda t: t.fieldValue == "AA").execute()

        assert len(result) == 1
        assert result["fieldValue"].iloc[0] == "AA"

    def test_index_then_order_by(self, flights_semantic):
        """Test ordering index results."""
        result = flights_semantic.index("carrier").order_by(lambda t: t.weight.desc()).execute()

        weights = result["weight"].tolist()
        assert weights == sorted(weights, reverse=True)

    def test_index_then_filter_then_order_by(self, flights_semantic):
        """Ordering filtered index results reads the index's columns."""
        result = (
            flights_semantic.index("carrier")
            .filter(lambda t: t.fieldType == "string")
            .order_by(lambda t: t.weight.desc())
            .execute()
        )

        weights = result["weight"].tolist()
        assert weights and weights == sorted(weights, reverse=True)

    def test_index_then_limit(self, airports_semantic):
        """Test limiting index results."""
        result = airports_semantic.index("state").limit(3).execute()

        assert len(result) == 3


class TestIndexAccessMethods:
    """Tests for accessing index results and joined table methods."""

    def test_join_has_to_untagged(self, flights_semantic, airports_semantic):
        """Test that SemanticJoin has to_untagged() method."""
        joined = flights_semantic.join_one(airports_semantic, lambda f, a: f.origin == a.code)

        ibis_table = joined.to_untagged()
        assert ibis_table is not None
        # Should be an Ibis table
        assert hasattr(ibis_table, "execute")

    def test_join_has_as_expr(self, flights_semantic, airports_semantic):
        """Test that SemanticJoin has as_expr() method."""
        joined = flights_semantic.join_one(airports_semantic, lambda f, a: f.origin == a.code)

        expr = joined.as_expr()
        assert expr is not None
        assert expr is joined  # Should return self

    def test_join_has_getitem(self, flights_semantic, airports_semantic):
        """Test that SemanticJoin has __getitem__() method."""
        joined = flights_semantic.join_one(airports_semantic, lambda f, a: f.origin == a.code)

        # Should be able to access dimensions by key
        carrier_dim = joined["flights.carrier"]
        assert carrier_dim is not None

        state_dim = joined["airports.state"]
        assert state_dim is not None

    def test_join_getitem_invalid_key(self, flights_semantic, airports_semantic):
        """Test that __getitem__ raises KeyError for invalid keys."""
        joined = flights_semantic.join_one(airports_semantic, lambda f, a: f.origin == a.code)

        with pytest.raises(KeyError, match="not found in dimensions"):
            _ = joined["nonexistent_field"]


class TestIndexEdgeCases:
    """Tests for edge cases and error conditions."""

    def test_index_empty_result(self, con):
        """Test index on table with no rows - skipped due to DuckDB NULL type limitations."""
        pytest.skip(
            "DuckDB doesn't support creating tables with NULL typed columns from empty DataFrames"
        )

    @pytest.mark.parametrize(
        "selector",
        [lambda t: t.carrier.name("not_a_field"), [], lambda t: []],
        ids=["unknown_alias", "empty_list", "empty_lambda"],
    )
    def test_index_no_matching_field_keeps_schema(self, flights_semantic, selector):
        """A selection naming no field returns an empty result with the index schema."""
        result = flights_semantic.index(selector).execute()

        assert len(result) == 0
        assert list(result.columns) == [
            "fieldName",
            "fieldPath",
            "fieldType",
            "fieldValue",
            "weight",
        ]
        assert str(result["weight"].dtype) == "int64"

    @pytest.mark.parametrize(
        ("measure", "dtype"),
        [
            (lambda t: t.distance.sum(), "int64"),
            (lambda t: t.distance.mean(), "float64"),
            (lambda t: t.distance.cast("decimal(10, 2)").sum(), "decimal(38, 2)"),
        ],
        ids=["int", "float", "decimal"],
    )
    @pytest.mark.parametrize("selector", [[], lambda t: []], ids=["empty_list", "empty_lambda"])
    def test_index_empty_selection_keeps_weight_dtype(
        self, flights_semantic, measure, dtype, selector
    ):
        """An empty selection executes to no rows typed like the weight measure."""
        model = flights_semantic.with_measures(weighted=measure)
        q = model.index(selector, by="weighted")

        assert str(q.schema["weight"]) == dtype
        assert str(q.values["weight"].dtype) == dtype
        assert str(q.to_untagged().schema()["weight"]) == dtype
        result = q.execute()
        assert len(result) == 0
        assert list(result.columns) == [
            "fieldName",
            "fieldPath",
            "fieldType",
            "fieldValue",
            "weight",
        ]
        nonempty = model.index("carrier", by="weighted").execute()
        assert result["weight"].dtype == nonempty["weight"].dtype

    def test_index_single_value(self, con):
        """Test index on dimension with single unique value."""
        single_df = pd.DataFrame({"id": [1, 2, 3], "category": ["A", "A", "A"]})
        single_table = con.create_table("single", single_df)

        single_sem = to_semantic_table(single_table, name="single").with_dimensions(
            category=lambda t: t.category
        )

        result = single_sem.index("category").execute()
        assert len(result) == 1
        assert result["fieldValue"].iloc[0] == "A"
        assert result["weight"].iloc[0] == 3

    def test_index_preserves_dimension_metadata(self, airports_semantic):
        """Test that index preserves field type information."""
        result = airports_semantic.index("state").execute()

        # Should have fieldType column with appropriate type
        assert "fieldType" in result.columns
        assert all(result["fieldType"] == "string")


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
