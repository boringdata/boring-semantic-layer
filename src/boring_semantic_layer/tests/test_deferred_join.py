"""Tests for deferred join_one — dimension lookups joined after aggregation.

When a join_one dimension table's PK matches the join key and no measures
from that table are used, BSL defers the join until after aggregation for
better performance. Results must match the non-deferred path exactly.
"""

import ibis
import pandas as pd
import pytest

from boring_semantic_layer import Dimension, to_semantic_table
from boring_semantic_layer._xorq import ibis as xibis


@xibis.udf.scalar.builtin(name="random")
def _builtin_random() -> float:
    """DuckDB's ``random()`` as a scalar UDF, whose volatility ibis cannot see."""


@pytest.fixture(scope="module")
def con():
    return ibis.duckdb.connect(":memory:")


@pytest.fixture(scope="module")
def lookup_tables(con):
    """Users fact table + cost_centers dimension table."""
    users_df = pd.DataFrame(
        {
            "user_id": [1, 1, 2, 2, 3],
            "cost_center_id": [101, 101, 102, 102, 101],
            "login_date": pd.to_datetime(
                ["2024-01-01", "2024-01-02", "2024-01-01", "2024-01-03", "2024-01-01"]
            ),
        }
    )
    cost_centers_df = pd.DataFrame(
        {
            "cc_id": [101, 102],
            "cc_name": ["Engineering", "Marketing"],
            "location": ["NYC", "SF"],
        }
    )
    return {
        "users": con.create_table("users", users_df),
        "cost_centers": con.create_table("cost_centers", cost_centers_df),
    }


def _make_users_model(tbl):
    return (
        to_semantic_table(tbl, name="users")
        .with_dimensions(
            user_id=Dimension(expr=lambda t: t.user_id, is_entity=True),
            cost_center_id=lambda t: t.cost_center_id,
        )
        .with_measures(login_count=lambda t: t.count())
    )


def _make_cost_centers_model(tbl):
    return to_semantic_table(tbl, name="cost_centers").with_dimensions(
        cc_id=Dimension(expr=lambda t: t.cc_id, is_entity=True),
        cc_name=lambda t: t.cc_name,
        location=lambda t: t.location,
    )


class TestDeferredJoinDetection:
    """Test that deferrable joins are correctly identified."""

    def test_dimension_table_with_pk_is_deferrable(self, lookup_tables):
        """join_one to a dimension table with is_entity PK matching join key is deferrable."""
        users = _make_users_model(lookup_tables["users"])
        cc = _make_cost_centers_model(lookup_tables["cost_centers"])

        joined = users.join_one(cc, on=lambda u, c: u.cost_center_id == c.cc_id)

        # Query only user measures — cost_centers should be deferred
        result = (
            joined.group_by("users.user_id")
            .aggregate("users.login_count")
            .execute()
            .sort_values("users.user_id")
            .reset_index(drop=True)
        )

        # user 1: 2 logins, user 2: 2 logins, user 3: 1 login
        assert list(result["users.user_id"]) == [1, 2, 3]
        assert list(result["users.login_count"]) == [2, 2, 1]

    def test_no_deferral_without_entity(self, lookup_tables):
        """No deferral when dimension table has no is_entity dims."""
        users = _make_users_model(lookup_tables["users"])
        cc_no_pk = to_semantic_table(
            lookup_tables["cost_centers"], name="cost_centers"
        ).with_dimensions(
            cc_id=lambda t: t.cc_id,  # NOT is_entity
            cc_name=lambda t: t.cc_name,
        )

        joined = users.join_one(cc_no_pk, on=lambda u, c: u.cost_center_id == c.cc_id)

        # Should still work via standard path
        result = (
            joined.group_by("users.user_id")
            .aggregate("users.login_count")
            .execute()
            .sort_values("users.user_id")
            .reset_index(drop=True)
        )
        assert list(result["users.login_count"]) == [2, 2, 1]


class TestDeferredJoinWithDimensions:
    """Test that deferred dimensions are correctly added post-aggregation."""

    def test_deferred_dim_added_post_agg(self, lookup_tables):
        """Deferred dimension columns appear in the result via post-agg join."""
        users = _make_users_model(lookup_tables["users"])
        cc = _make_cost_centers_model(lookup_tables["cost_centers"])

        joined = users.join_one(cc, on=lambda u, c: u.cost_center_id == c.cc_id)

        # Include cost_center dims in group-by — should be deferred
        result = (
            joined.group_by("users.user_id", "cost_centers.cc_name")
            .aggregate("users.login_count")
            .execute()
            .sort_values("users.user_id")
            .reset_index(drop=True)
        )

        assert list(result["users.user_id"]) == [1, 2, 3]
        assert list(result["cost_centers.cc_name"]) == [
            "Engineering",
            "Marketing",
            "Engineering",
        ]
        assert list(result["users.login_count"]) == [2, 2, 1]

    def test_multiple_deferred_dims(self, lookup_tables):
        """Multiple dimensions from the deferred table are all added."""
        users = _make_users_model(lookup_tables["users"])
        cc = _make_cost_centers_model(lookup_tables["cost_centers"])

        joined = users.join_one(cc, on=lambda u, c: u.cost_center_id == c.cc_id)

        result = (
            joined.group_by("users.user_id", "cost_centers.cc_name", "cost_centers.location")
            .aggregate("users.login_count")
            .execute()
            .sort_values("users.user_id")
            .reset_index(drop=True)
        )

        assert list(result["cost_centers.cc_name"]) == [
            "Engineering",
            "Marketing",
            "Engineering",
        ]
        assert list(result["cost_centers.location"]) == ["NYC", "SF", "NYC"]


class TestDeferredJoinCorrectness:
    """Verify deferred join results match standard (non-deferred) path."""

    def test_results_match_standard_path(self, lookup_tables):
        """Deferred join produces identical results to the standard join path."""
        users = _make_users_model(lookup_tables["users"])

        # Deferred path: cost_centers WITH is_entity PK
        cc_with_pk = _make_cost_centers_model(lookup_tables["cost_centers"])
        joined_deferred = users.join_one(cc_with_pk, on=lambda u, c: u.cost_center_id == c.cc_id)

        # Standard path: cost_centers WITHOUT is_entity → no deferral
        cc_no_pk = to_semantic_table(
            lookup_tables["cost_centers"], name="cost_centers"
        ).with_dimensions(
            cc_id=lambda t: t.cc_id,
            cc_name=lambda t: t.cc_name,
        )
        joined_standard = users.join_one(cc_no_pk, on=lambda u, c: u.cost_center_id == c.cc_id)

        # Both should produce the same result
        result_deferred = (
            joined_deferred.group_by("users.user_id", "cost_centers.cc_name")
            .aggregate("users.login_count")
            .execute()
            .sort_values("users.user_id")
            .reset_index(drop=True)
        )

        result_standard = (
            joined_standard.group_by("users.user_id", "cost_centers.cc_name")
            .aggregate("users.login_count")
            .execute()
            .sort_values("users.user_id")
            .reset_index(drop=True)
        )

        pd.testing.assert_frame_equal(result_deferred, result_standard)

    def test_scalar_aggregate_with_deferred(self, lookup_tables):
        """Scalar aggregate (no group-by) works with deferred joins."""
        users = _make_users_model(lookup_tables["users"])
        cc = _make_cost_centers_model(lookup_tables["cost_centers"])

        joined = users.join_one(cc, on=lambda u, c: u.cost_center_id == c.cc_id)

        result = joined.aggregate("users.login_count").execute()
        assert result["users.login_count"].iloc[0] == 5

    def test_no_deferral_when_filter_on_deferred_table(self, lookup_tables):
        """Joins must NOT be deferred if a filter references the dimension table."""
        users = _make_users_model(lookup_tables["users"])
        cc = _make_cost_centers_model(lookup_tables["cost_centers"])

        joined = users.join_one(cc, on=lambda u, c: u.cost_center_id == c.cc_id)

        # Filter on the dimension table's column — must not defer
        result = (
            joined.filter(lambda t: t.cc_name == "Engineering")
            .group_by("users.user_id", "cost_centers.cc_name")
            .aggregate("users.login_count")
            .execute()
            .sort_values("users.user_id")
            .reset_index(drop=True)
        )

        # Only Engineering users: user_id 1 (2 logins) and user_id 3 (1 login)
        assert list(result["users.user_id"]) == [1, 3]
        assert list(result["users.login_count"]) == [2, 1]
        assert list(result["cost_centers.cc_name"]) == ["Engineering", "Engineering"]


class TestJoinCardinalitySerialization:
    """Test that join cardinality is included in hashing_tag metadata."""

    def test_cardinality_in_join_metadata(self, lookup_tables):
        """Cardinality is serialized so join_one and join_many get different hashes."""
        from boring_semantic_layer.serialization.context import BSLSerializationContext
        from boring_semantic_layer.serialization.extract import extract_op_tree

        users = _make_users_model(lookup_tables["users"])
        cc = _make_cost_centers_model(lookup_tables["cost_centers"])

        joined = users.join_one(cc, on=lambda u, c: u.cost_center_id == c.cc_id)

        ctx = BSLSerializationContext()
        agg_op = joined.group_by("users.user_id").aggregate("users.login_count").op()
        metadata = extract_op_tree(agg_op, ctx)

        # Walk to find the join metadata
        def find_cardinality(d):
            if isinstance(d, dict):
                if "cardinality" in d:
                    return d["cardinality"]
                for v in d.values():
                    result = find_cardinality(v)
                    if result is not None:
                        return result
            return None

        cardinality = find_cardinality(metadata)
        assert cardinality == "one"

    def test_join_many_cardinality_serialized(self, lookup_tables):
        """join_many cardinality is serialized as 'many'."""
        from boring_semantic_layer.serialization.context import BSLSerializationContext
        from boring_semantic_layer.serialization.extract import extract_op_tree

        users = _make_users_model(lookup_tables["users"])
        cc_with_measures = (
            to_semantic_table(lookup_tables["cost_centers"], name="cost_centers")
            .with_dimensions(
                cc_id=Dimension(expr=lambda t: t.cc_id, is_entity=True),
                cc_name=lambda t: t.cc_name,
            )
            .with_measures(cc_count=lambda t: t.count())
        )

        joined = users.join_many(cc_with_measures, on=lambda u, c: u.cost_center_id == c.cc_id)

        ctx = BSLSerializationContext()
        agg_op = joined.group_by("users.user_id").aggregate("users.login_count").op()
        metadata = extract_op_tree(agg_op, ctx)

        def find_cardinality(d):
            if isinstance(d, dict):
                if "cardinality" in d:
                    return d["cardinality"]
                for v in d.values():
                    result = find_cardinality(v)
                    if result is not None:
                        return result
            return None

        cardinality = find_cardinality(metadata)
        assert cardinality == "many"


# ---------------------------------------------------------------------------
# Edge case tests surfaced by external reviewers
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def snowflake_tables(con):
    """Snowflake schema: orders → regions → countries (chained join_one)."""
    orders_df = pd.DataFrame(
        {
            "order_id": [1, 2, 3, 4, 5],
            "region_id": [10, 20, 10, 20, 10],
            "amount": [100.0, 200.0, 150.0, 300.0, 250.0],
        }
    )
    regions_df = pd.DataFrame(
        {
            "region_id": [10, 20],
            "region_name": ["West", "East"],
            "country_id": [1, 1],
        }
    )
    countries_df = pd.DataFrame(
        {
            "country_id": [1],
            "country_name": ["USA"],
        }
    )
    return {
        "orders": con.create_table("orders_sf", orders_df),
        "regions": con.create_table("regions_sf", regions_df),
        "countries": con.create_table("countries_sf", countries_df),
    }


class TestSnowflakeChainedJoinOne:
    """Edge case: chained join_one in a snowflake schema."""

    def test_snowflake_two_dim_lookups(self, snowflake_tables):
        """orders → regions → countries: both dimension tables deferred correctly."""
        orders = (
            to_semantic_table(snowflake_tables["orders"], name="orders")
            .with_dimensions(
                order_id=Dimension(expr=lambda t: t.order_id, is_entity=True),
                region_id=lambda t: t.region_id,
            )
            .with_measures(total_amount=lambda t: t.amount.sum())
        )
        regions = to_semantic_table(snowflake_tables["regions"], name="regions").with_dimensions(
            region_id=Dimension(expr=lambda t: t.region_id, is_entity=True),
            region_name=lambda t: t.region_name,
            country_id=lambda t: t.country_id,
        )
        countries = to_semantic_table(
            snowflake_tables["countries"], name="countries"
        ).with_dimensions(
            country_id=Dimension(expr=lambda t: t.country_id, is_entity=True),
            country_name=lambda t: t.country_name,
        )

        joined = orders.join_one(regions, on=lambda o, r: o.region_id == r.region_id).join_one(
            countries, on=lambda j, c: j.country_id == c.country_id
        )

        result = (
            joined.group_by("regions.region_name")
            .aggregate("orders.total_amount")
            .execute()
            .sort_values("regions.region_name")
            .reset_index(drop=True)
        )

        assert list(result["regions.region_name"]) == ["East", "West"]
        assert list(result["orders.total_amount"]) == [500.0, 500.0]

    def test_snowflake_results_match_standard(self, snowflake_tables):
        """Snowflake deferred results match the standard (non-deferred) path."""
        orders = (
            to_semantic_table(snowflake_tables["orders"], name="orders")
            .with_dimensions(
                order_id=Dimension(expr=lambda t: t.order_id, is_entity=True),
                region_id=lambda t: t.region_id,
            )
            .with_measures(total_amount=lambda t: t.amount.sum())
        )

        # Deferred: regions WITH is_entity
        regions_deferred = to_semantic_table(
            snowflake_tables["regions"], name="regions"
        ).with_dimensions(
            region_id=Dimension(expr=lambda t: t.region_id, is_entity=True),
            region_name=lambda t: t.region_name,
        )
        # Standard: regions WITHOUT is_entity
        regions_standard = to_semantic_table(
            snowflake_tables["regions"], name="regions"
        ).with_dimensions(
            region_id=lambda t: t.region_id,
            region_name=lambda t: t.region_name,
        )

        joined_deferred = orders.join_one(
            regions_deferred, on=lambda o, r: o.region_id == r.region_id
        )
        joined_standard = orders.join_one(
            regions_standard, on=lambda o, r: o.region_id == r.region_id
        )

        result_d = (
            joined_deferred.group_by("regions.region_name")
            .aggregate("orders.total_amount")
            .execute()
            .sort_values("regions.region_name")
            .reset_index(drop=True)
        )
        result_s = (
            joined_standard.group_by("regions.region_name")
            .aggregate("orders.total_amount")
            .execute()
            .sort_values("regions.region_name")
            .reset_index(drop=True)
        )

        pd.testing.assert_frame_equal(result_d, result_s)


class TestDerivedDimensions:
    """Edge case: deferred dimension is a derived expression, not a direct column."""

    def test_derived_dim_on_deferred_table(self, lookup_tables):
        """Derived dimension (e.g., upper()) on a deferred table falls back gracefully."""
        users = _make_users_model(lookup_tables["users"])

        # Dimension with a derived expression
        cc_derived = to_semantic_table(
            lookup_tables["cost_centers"], name="cost_centers"
        ).with_dimensions(
            cc_id=Dimension(expr=lambda t: t.cc_id, is_entity=True),
            cc_name_upper=lambda t: t.cc_name.upper(),
        )

        joined = users.join_one(cc_derived, on=lambda u, c: u.cost_center_id == c.cc_id)

        # This should still produce correct results — either via deferred path
        # (if the derived dim resolves) or via standard fallback
        result = (
            joined.group_by("users.user_id", "cost_centers.cc_name_upper")
            .aggregate("users.login_count")
            .execute()
            .sort_values("users.user_id")
            .reset_index(drop=True)
        )

        assert list(result["users.user_id"]) == [1, 2, 3]
        assert list(result["users.login_count"]) == [2, 2, 1]
        # Derived dim should have uppercase values
        assert list(result["cost_centers.cc_name_upper"]) == [
            "ENGINEERING",
            "MARKETING",
            "ENGINEERING",
        ]


class TestPrefixedFilterOnDeferredTable:
    """Edge case: filter uses prefixed dimension name from deferred table."""

    def test_prefixed_filter_prevents_deferral(self, lookup_tables):
        """Filter using table.dimension syntax on deferred table still works."""
        users = _make_users_model(lookup_tables["users"])
        cc = _make_cost_centers_model(lookup_tables["cost_centers"])

        joined = users.join_one(cc, on=lambda u, c: u.cost_center_id == c.cc_id)

        # Filter on location (from deferred table) — should fall back to standard path
        result = (
            joined.filter(lambda t: t.location == "NYC")
            .group_by("users.user_id", "cost_centers.cc_name")
            .aggregate("users.login_count")
            .execute()
            .sort_values("users.user_id")
            .reset_index(drop=True)
        )

        # Only NYC cost center (101 = Engineering): user 1 (2 logins), user 3 (1 login)
        assert list(result["users.user_id"]) == [1, 3]
        assert list(result["users.login_count"]) == [2, 1]


NAN = float("nan")


class TestDeferredJoinTotalsAndInlineReductions:
    """t.all(...) totals and mixed inline reductions work on the deferred-join path (#314)."""

    # Users 4 and 5 point at cost centers 103 and 104, which don't exist: a
    # LEFT JOIN gives them NULL cost-center attributes.
    FK_KEYS = ("users.cost_center_id", "cost_centers.cc_name")

    @pytest.fixture(scope="class")
    def tables_314(self, con):
        users_tbl = con.create_table(
            "dj_users_314",
            pd.DataFrame(
                {
                    "user_id": [1, 1, 2, 2, 3, 4, 5],
                    "cost_center_id": [101, 101, 102, 102, 101, 103, 104],
                    "amount": [10, 20, 30, 40, 50, 60, 90],
                }
            ),
        )
        cc_tbl = con.create_table(
            "dj_cc_314",
            pd.DataFrame(
                {
                    "cc_id": [101, 102],
                    "cc_name": ["Engineering", "Marketing"],
                    "budget": [1000, 5000],
                }
            ),
        )
        return users_tbl, cc_tbl

    @pytest.fixture
    def deferred_calls(self, monkeypatch):
        """Record each aggregation that compiles through the deferred-join path."""
        from boring_semantic_layer.ops._core import SemanticAggregateOp

        calls = []
        original = SemanticAggregateOp._to_untagged_with_deferred_joins

        def spy(self, *args, **kwargs):
            calls.append(self)
            return original(self, *args, **kwargs)

        monkeypatch.setattr(SemanticAggregateOp, "_to_untagged_with_deferred_joins", spy)
        return calls

    @staticmethod
    def make_joined(tables, with_entity: bool):
        users_tbl, cc_tbl = tables
        users = (
            to_semantic_table(users_tbl, name="users")
            .with_dimensions(
                user_id=Dimension(expr=lambda t: t.user_id, is_entity=True),
                cost_center_id=lambda t: t.cost_center_id,
            )
            .with_measures(
                login_count=lambda t: t.count(),
            )
            .with_measures(
                login_share=lambda t: t.login_count / t.all(t.login_count),
                inline_pct=lambda t: t.amount.sum() / t.all(t.amount.sum()),
                avg_amt=lambda t: t.amount.sum() / t.login_count,
                all_avg_amt=lambda t: t.all(t.amount.sum() / t.login_count),
                all_logins_per_amt=lambda t: t.all(t.login_count / t.amount.sum()),
            )
        )
        cc = to_semantic_table(cc_tbl, name="cost_centers").with_dimensions(
            cc_id=Dimension(expr=lambda t: t.cc_id, is_entity=with_entity),
            cc_name=lambda t: t.cc_name,
        )
        return users.join_one(cc, on=lambda u, c: u.cost_center_id == c.cc_id)

    @classmethod
    def run(cls, model, *aggs, keys=FK_KEYS, **inline_aggs):
        return (
            model.group_by(*keys)
            .aggregate(*aggs, **inline_aggs)
            .execute()
            .sort_values(list(keys))
            .reset_index(drop=True)
        )

    def test_deferred_join_inline_all_totals_and_mixed_reduction(self, tables_314, deferred_calls):
        aggs = (
            "users.login_share",
            "users.inline_pct",
            "users.avg_amt",
            "users.all_avg_amt",
            "users.all_logins_per_amt",
        )
        deferred_df = self.run(self.make_joined(tables_314, with_entity=True), *aggs)
        assert deferred_calls, "expected the is_entity join to compile through the deferred path"

        deferred_calls.clear()
        standard_df = self.run(self.make_joined(tables_314, with_entity=False), *aggs)
        assert not deferred_calls

        pd.testing.assert_frame_equal(deferred_df, standard_df)
        # Grouped by the foreign key, each unmatched key keeps its own row.
        # 101: 10+20+50 over 3 rows; 102: 30+40 over 2; 103: 60; 104: 90.
        # All rows: 7, amounting to 300.
        assert deferred_df["users.cost_center_id"].tolist() == [101, 102, 103, 104]
        assert deferred_df["users.login_share"].tolist() == pytest.approx(
            [3 / 7, 2 / 7, 1 / 7, 1 / 7]
        )
        assert deferred_df["users.inline_pct"].tolist() == pytest.approx(
            [80 / 300, 70 / 300, 60 / 300, 90 / 300]
        )
        assert deferred_df["users.avg_amt"].tolist() == pytest.approx([80 / 3, 35.0, 60.0, 90.0])
        # Inline reductions inside t.all(...) are read over all rows too.
        assert deferred_df["users.all_avg_amt"].tolist() == pytest.approx([300 / 7] * 4)
        assert deferred_df["users.all_logins_per_amt"].tolist() == pytest.approx([7 / 300] * 4)

    def test_grouping_by_dimension_key_merges_unmatched_keys(self, tables_314, deferred_calls):
        """Grouping by the dimension table's key must not defer.

        The join gives every unmatched foreign key the same NULL key, so
        their rows form one group. Aggregating by the foreign key first
        kept one row per unmatched key, each with its own numbers.
        """
        aggs = ("users.login_count", "users.login_share", "users.inline_pct", "users.avg_amt")
        keys = ("cost_centers.cc_id", "cost_centers.cc_name")
        entity_df = self.run(self.make_joined(tables_314, with_entity=True), *aggs, keys=keys)
        assert not deferred_calls

        # 101: 3 rows amounting to 80; 102: 2 rows, 70; NULL: users 4 and 5,
        # 2 rows amounting to 60+90. All rows: 7, amounting to 300.
        assert entity_df["cost_centers.cc_name"].tolist() == ["Engineering", "Marketing", None]
        assert entity_df["users.login_count"].tolist() == [3, 2, 2]
        assert entity_df["users.login_share"].tolist() == pytest.approx([3 / 7, 2 / 7, 2 / 7])
        assert entity_df["users.inline_pct"].tolist() == pytest.approx(
            [80 / 300, 70 / 300, 150 / 300]
        )
        assert entity_df["users.avg_amt"].tolist() == pytest.approx([80 / 3, 35.0, 75.0])

        standard_df = self.run(self.make_joined(tables_314, with_entity=False), *aggs, keys=keys)
        pd.testing.assert_frame_equal(entity_df, standard_df)

    def test_inline_aggregate_over_dimension_table_column_is_not_deferred(
        self, tables_314, deferred_calls
    ):
        """Deferral drops the dimension table, so an aggregate reading its columns can't defer."""

        def budget_total(t):
            return t.budget.sum()

        entity_df = self.run(
            self.make_joined(tables_314, with_entity=True), budget_total=budget_total
        )
        assert not deferred_calls
        standard_df = self.run(
            self.make_joined(tables_314, with_entity=False), budget_total=budget_total
        )
        pd.testing.assert_frame_equal(entity_df, standard_df)

    @pytest.mark.parametrize(
        ("aggs", "inline", "expected", "defers"),
        [
            pytest.param(("users.total",), {}, [80, 70, 60, 90], True, id="left-only"),
            pytest.param(("per_budget",), {}, [0.08, 0.014, NAN, NAN], False, id="calc"),
            # Reads the dimension table only through ``per_budget``.
            pytest.param(
                ("twice_per_budget",), {}, [0.16, 0.028, NAN, NAN], False, id="calc-of-calc"
            ),
            # Mixes a measure with an inline reduction of a dimension column.
            pytest.param(
                ("inline_budget",), {}, [0.08, 0.014, NAN, NAN], False, id="calc-inline-column"
            ),
            pytest.param(
                (),
                {"ratio": lambda t: t.amount.sum() / t.budget.max()},
                [0.08, 0.014, NAN, NAN],
                False,
                id="inline-mixed",
            ),
        ],
    )
    def test_aggregation_reading_dimension_table_is_not_deferred(
        self, tables_314, deferred_calls, aggs, inline, expected, defers
    ):
        """Anything that reads the dimension table, however indirectly, can't defer."""
        users_tbl, cc_tbl = tables_314
        # No entity dim on users: with entity dims and measures on both
        # sides the join is upgraded to join_many and never considered for
        # deferral.
        users = (
            to_semantic_table(users_tbl, name="users")
            .with_dimensions(cost_center_id=lambda t: t.cost_center_id)
            .with_measures(total=lambda t: t.amount.sum())
        )
        cc = (
            to_semantic_table(cc_tbl, name="cost_centers")
            .with_dimensions(
                cc_id=Dimension(expr=lambda t: t.cc_id, is_entity=True),
                cc_name=lambda t: t.cc_name,
            )
            # max, not sum: the join repeats the budget on every user row.
            .with_measures(budget_max=lambda t: t.budget.max())
        )
        model = (
            users.join_one(cc, on=lambda u, c: u.cost_center_id == c.cc_id)
            .with_measures(
                per_budget=lambda t: t["users.total"] / t["cost_centers.budget_max"],
                inline_budget=lambda t: t["users.total"] / t.budget.max(),
            )
            .with_measures(twice_per_budget=lambda t: t.per_budget * 2)
        )

        df = self.run(model, *aggs, **inline)
        assert bool(deferred_calls) == defers
        # Totals 80, 70, 60, 90 against budgets 1000 and 5000; cost
        # centers 103 and 104 don't exist, so they have no budget.
        name = aggs[0] if aggs else next(iter(inline))
        assert df[name].tolist() == pytest.approx(expected, nan_ok=True)


class TestDeferralFallsBackWhenUnsound:
    """Deferral is an optimisation: whatever it can't reproduce takes the standard path."""

    @pytest.fixture(scope="class")
    def tables(self, con):
        # Facts 3 and 4 have no dimension row.
        facts = con.create_table(
            "dj_guard_facts",
            pd.DataFrame({"k": [1, 1, 2, 3, 4], "x": [10, 20, 70, 100, 200]}),
        )
        dims = con.create_table(
            "dj_guard_dims",
            pd.DataFrame(
                {
                    "id": [1, 2],
                    "label": ["a", "b"],
                    "budget": [1000, 5000],
                    "raw": ["aa", "bb"],
                }
            ),
        )
        return facts, dims

    @pytest.fixture
    def deferred_calls(self, monkeypatch):
        from boring_semantic_layer.ops._core import SemanticAggregateOp

        calls = []
        original = SemanticAggregateOp._to_untagged_with_deferred_joins

        def spy(self, *args, **kwargs):
            calls.append(self)
            return original(self, *args, **kwargs)

        monkeypatch.setattr(SemanticAggregateOp, "_to_untagged_with_deferred_joins", spy)
        return calls

    @staticmethod
    def make_joined(tables, on=lambda u, v: u.k == v.id, entity=True):
        facts, dims = tables
        u = (
            to_semantic_table(facts, name="u")
            # ``fk`` names the join key under another name.
            .with_dimensions(k=lambda t: t.k, fk=lambda t: t.k)
            .with_measures(n=lambda t: t.count())
            .with_measures(p=lambda t: t.n / t.all(t.n))
        )
        v = to_semantic_table(dims, name="v").with_dimensions(
            # Without an entity dimension the join never defers.
            id=Dimension(expr=lambda t: t.id, is_entity=entity),
            label=lambda t: t.label,
            lab=lambda t: t.label.fill_null("unknown"),
            upper=lambda t: t.label.upper(),
            size=lambda t: (t.budget > 2000).ifelse("big", "small"),
            # Read the whole column, not just the matched row.
            budget_share=lambda t: t.budget / t.budget.sum(),
            budget_rank=lambda t: t.budget.rank(),
            # An analytic function with no window around it; constant, so
            # the expected values don't depend on row order.
            budget_lag=lambda t: (t.budget.lag() * 0).fill_null(0),
        )
        return u.join_one(v, on=on)

    @staticmethod
    def run(model, keys, *aggs):
        return model.group_by(*keys).aggregate(*aggs).execute().sort_values(list(keys))

    @pytest.mark.parametrize("left_key", ["u.k", "u.fk"])
    def test_column_dimension_still_defers(self, tables, deferred_calls, left_key):
        df = self.run(self.make_joined(tables), (left_key, "v.label"), "u.n")
        assert deferred_calls
        assert df[left_key].tolist() == [1, 2, 3, 4]
        assert df["v.label"].tolist() == ["a", "b", None, None]
        assert df["u.n"].tolist() == [2, 1, 1, 1]

    @pytest.mark.parametrize("left_key", ["u.k", "u.fk"])
    @pytest.mark.parametrize(
        ("right_key", "expected"),
        [
            ("v.upper", ["A", "B", None, None]),
            # Computed on the joined rows: unmatched facts read a NULL label,
            # so fill_null gives "unknown" and the comparison gives "small".
            ("v.lab", ["a", "b", "unknown", "unknown"]),
            ("v.size", ["small", "big", "small", "small"]),
        ],
        ids=["upper", "fill-null", "if-else"],
    )
    def test_row_wise_right_dimension_defers(
        self, tables, deferred_calls, left_key, right_key, expected
    ):
        """A dimension computed from the matched row alone is computed after the join."""
        df = self.run(self.make_joined(tables), (left_key, right_key), "u.n", "u.p")
        assert deferred_calls
        assert df[left_key].tolist() == [1, 2, 3, 4]
        assert df[right_key].tolist() == expected
        assert df["u.n"].tolist() == [2, 1, 1, 1]
        assert df["u.p"].tolist() == pytest.approx([2 / 5, 1 / 5, 1 / 5, 1 / 5])

        deferred_calls.clear()
        standard = self.run(
            self.make_joined(tables, entity=False), (left_key, right_key), "u.n", "u.p"
        )
        assert not deferred_calls
        pd.testing.assert_frame_equal(df.reset_index(drop=True), standard.reset_index(drop=True))

    @pytest.mark.parametrize("left_key", ["u.k", "u.fk"])
    @pytest.mark.parametrize(
        ("right_key", "expected"),
        [
            # A raw column with no declared dimension.
            ("v.raw", ["aa", "bb", None, None]),
            # Over the joined rows, whose budgets are 1000, 1000, 5000, NULL
            # and NULL: they sum to 7000 and rank 0, 0, 2, 3, 3.
            ("v.budget_share", [1 / 7, 5 / 7, NAN, NAN]),
            ("v.budget_rank", [0, 2, 3, 3]),
            ("v.budget_lag", [0, 0, 0, 0]),
        ],
        ids=["raw-column", "reduction", "window", "analytic"],
    )
    def test_right_key_that_is_not_row_wise_is_not_deferred(
        self, tables, deferred_calls, left_key, right_key, expected
    ):
        df = self.run(self.make_joined(tables), (left_key, right_key), "u.n")
        assert not deferred_calls
        assert df[left_key].tolist() == [1, 2, 3, 4]
        assert df[right_key].tolist() == pytest.approx(expected, nan_ok=True)
        assert df["u.n"].tolist() == [2, 1, 1, 1]

    @staticmethod
    def join_with_dimension(tables, **dimensions):
        facts, dims = tables
        u = (
            to_semantic_table(facts, name="u")
            .with_dimensions(k=lambda t: t.k)
            .with_measures(n=lambda t: t.count())
        )
        v = to_semantic_table(dims, name="v").with_dimensions(
            id=Dimension(expr=lambda t: t.id, is_entity=True), **dimensions
        )
        return u.join_one(v, on=lambda u, v: u.k == v.id)

    def test_unnest_dimension_is_not_deferred(self, con, tables, deferred_calls):
        """``unnest()`` adds rows: computed after aggregating, it splits the groups' counts."""
        model = self.join_with_dimension(
            tables, tag=lambda t: xibis.array([t.label, t.raw]).unnest()
        )
        df = model.group_by("u.k", "v.tag").aggregate("u.n").execute()
        assert not deferred_calls
        facts, dims = tables
        expected = con.raw_sql(
            f"SELECT k, tag, count(*) FROM (SELECT k, unnest([label, raw]) AS tag "
            f"FROM {facts.get_name()} LEFT JOIN {dims.get_name()} ON k = id) "
            "GROUP BY 1, 2 ORDER BY 1, 2 NULLS LAST"
        ).fetchall()
        rows = df.sort_values(["u.k", "v.tag"], na_position="last").itertuples(index=False)
        assert [(k, None if pd.isna(tag) else tag, n) for k, tag, n in rows] == expected

    @pytest.mark.parametrize(
        "volatile",
        [
            lambda t: xibis.random() + t.id.fill_null(0),
            lambda t: _builtin_random() + t.id.fill_null(0),
        ],
        ids=["random", "scalar-udf"],
    )
    def test_volatile_dimension_is_not_deferred(self, tables, deferred_calls, volatile):
        """A volatile value differs per row; computed once per key, it merges groups."""
        model = self.join_with_dimension(tables, r=volatile)
        df = model.group_by("u.k", "v.r").aggregate("u.n").execute()
        assert not deferred_calls
        # Each of the 5 fact rows draws its own value: 5 groups of one row.
        assert df["u.n"].tolist() == [1, 1, 1, 1, 1]

    @pytest.mark.parametrize("name", ["k", "K"], ids=["same-case", "other-case"])
    @pytest.mark.parametrize(
        ("agg", "expected"),
        [
            # Per group of k: rows (x) are 1: (10, 20); 2: (70); 3: (100); 4: (200).
            (lambda t: t.x.max(), [20, 70, 100, 200]),
            (lambda t: t["u.n"], [2, 1, 1, 1]),
            (lambda t: t["u.n"] * 2, [4, 2, 2, 2]),
            (lambda t: t.x.sum() / t["u.n"], [15, 70, 100, 200]),
        ],
        ids=["inline-base", "base-alias", "calc-alias", "mixed-calc"],
    )
    def test_aggregate_named_like_the_join_key_is_not_deferred(
        self, tables, deferred_calls, name, agg, expected
    ):
        """An output named like the left join key column must not replace it.

        Deferral groups by the raw key ``k`` and joins on it after
        aggregating; an aggregate called ``k`` took that column's place, so
        the join matched dimension rows on the aggregated values.
        """
        df = (
            self.make_joined(tables)
            .group_by("u.fk", "v.label")
            .aggregate(**{name: agg})
            .execute()
            .sort_values("u.fk")
        )
        assert not deferred_calls
        assert df["u.fk"].tolist() == [1, 2, 3, 4]
        assert df["v.label"].tolist() == ["a", "b", None, None]
        assert df[name].tolist() == pytest.approx(expected)

    @pytest.mark.parametrize(
        ("measures", "requested", "expected"),
        [
            ({"k": lambda t: t["u.n"] * 2}, "k", [4, 2, 2, 2]),
            ({"K": lambda t: t["u.n"] * 2}, "K", [4, 2, 2, 2]),
            # ``K`` is only a dependency of the requested measure. (A measure
            # ``k`` can't be referenced: ``t.k`` reads the dimension.)
            (
                {"K": lambda t: t.x.max(), "twice": lambda t: t.K * 2},
                "twice",
                [40, 140, 200, 400],
            ),
        ],
        ids=["requested", "requested-other-case", "dependency"],
    )
    def test_measure_named_like_the_join_key_is_not_deferred(
        self, tables, deferred_calls, measures, requested, expected
    ):
        model = self.make_joined(tables)
        for measure_name, fn in measures.items():
            model = model.with_measures(**{measure_name: fn})
        df = self.run(model, ("u.fk", "v.label"), requested)
        assert not deferred_calls
        assert df["u.fk"].tolist() == [1, 2, 3, 4]
        assert df["v.label"].tolist() == ["a", "b", None, None]
        assert df[requested].tolist() == pytest.approx(expected)

    def test_filter_reading_both_tables_is_not_deferred(self, tables, deferred_calls):
        # x > 15 keeps facts 20, 70, 100, 200; budget > 100 keeps the two
        # facts with a dimension row: k=1 (x=20) and k=2 (x=70).
        model = self.make_joined(tables).filter(lambda t: (t.x > 15) & (t.budget > 100))
        df = self.run(model, ("u.fk", "v.label"), "u.n")
        assert not deferred_calls
        assert df["u.fk"].tolist() == [1, 2]
        assert df["v.label"].tolist() == ["a", "b"]
        assert df["u.n"].tolist() == [1, 1]

    def test_filter_on_the_left_table_still_defers(self, tables, deferred_calls):
        model = self.make_joined(tables).filter(lambda t: t.x > 15)
        df = self.run(model, ("u.fk", "v.label"), "u.n")
        assert deferred_calls
        assert df["u.fk"].tolist() == [1, 2, 3, 4]
        assert df["u.n"].tolist() == [1, 1, 1, 1]

    @pytest.mark.parametrize(
        ("on", "groups", "shares"),
        [
            # k >= id: k=1 matches a; k=2, 3 and 4 match a and b. 8 joined rows.
            (
                lambda u, v: u.k >= v.id,
                [(1, "a"), (2, "a"), (2, "b"), (3, "a"), (3, "b"), (4, "a"), (4, "b")],
                [2 / 8, 1 / 8, 1 / 8, 1 / 8, 1 / 8, 1 / 8, 1 / 8],
            ),
            # id % 1 + 1 is 1 for both rows: the two k=1 facts match a and b.
            (
                lambda u, v: u.k == v.id % 1 + 1,
                [(1, "a"), (1, "b"), (2, None), (3, None), (4, None)],
                [2 / 7, 2 / 7, 1 / 7, 1 / 7, 1 / 7],
            ),
        ],
        ids=["inequality", "transformed-key"],
    )
    def test_join_that_is_not_a_field_equijoin_is_not_deferred(
        self, tables, deferred_calls, on, groups, shares
    ):
        df = self.run(self.make_joined(tables, on=on), ("u.fk", "v.label"), "u.p")
        assert not deferred_calls
        assert list(zip(df["u.fk"], df["v.label"], strict=True)) == groups
        assert df["u.p"].tolist() == pytest.approx(shares)
