"""Measures that read derived dimensions on a single model (#310)."""

import ibis
import pytest
from ibis import _

from boring_semantic_layer.api import to_semantic_table


@pytest.fixture
def sales():
    tbl = ibis.memtable(
        {
            "quantity": [10, 20, 30],
            "price": [1.5, 2.0, 2.5],
            "category": ["A", "B", "A"],
        }
    )
    return (
        to_semantic_table(tbl, name="sales")
        .with_dimensions(
            revenue=lambda t: t.quantity * t.price,
            big_revenue=lambda t: t.revenue * 100,
            cat=lambda t: t.category,
        )
        .with_measures(
            total_revenue=lambda t: t.revenue.sum(),
            total_big_revenue=lambda t: t.big_revenue.sum(),
            revenue_share=lambda t: t.total_revenue / t.all(t.total_revenue),
        )
    )


def _records(expr, sort_by):
    return expr.execute().sort_values(sort_by).to_dict("records")


def test_measure_over_derived_dim_grouped_by_other_dim(sales):
    result = _records(sales.group_by("cat").aggregate("total_revenue"), "cat")
    assert result == [
        {"cat": "A", "total_revenue": 90.0},
        {"cat": "B", "total_revenue": 40.0},
    ]


def test_measure_over_derived_dim_ungrouped(sales):
    result = sales.aggregate("total_revenue").execute()
    assert result["total_revenue"].tolist() == [130.0]


def test_measure_over_chained_derived_dims(sales):
    result = _records(sales.group_by("cat").aggregate("total_big_revenue"), "cat")
    assert [r["total_big_revenue"] for r in result] == [9000.0, 4000.0]


def test_calc_measure_over_derived_dim_measure(sales):
    result = _records(sales.group_by("cat").aggregate("revenue_share"), "cat")
    assert [round(r["revenue_share"], 4) for r in result] == [
        round(90 / 130, 4),
        round(40 / 130, 4),
    ]


def test_measure_over_derived_dim_with_filter(sales):
    expr = sales.filter(lambda t: t.cat == "A").aggregate("total_revenue")
    assert expr.execute()["total_revenue"].tolist() == [90.0]


def test_query_api_measure_over_derived_dim(sales):
    result = sales.query(dimensions=["cat"], measures=["total_revenue"]).execute()
    assert sorted(result["total_revenue"].tolist()) == [40.0, 90.0]


def test_derived_dim_name_close_to_column_is_not_a_typo():
    tbl = ibis.memtable({"url": ["https://example.com", None, "https://b.com"]})
    model = (
        to_semantic_table(tbl, name="stories")
        .with_dimensions(url_s=_.url.notnull())
        .with_measures(link_count=_.url_s.sum())
    )
    assert model.aggregate("link_count").execute()["link_count"].tolist() == [2]


def test_calc_measure_with_inline_reduction_over_derived_dim(sales):
    model = sales.with_measures(pct=lambda t: t.revenue.sum() / t.all(t.revenue.sum()))
    result = _records(model.group_by("cat").aggregate("pct"), "cat")
    assert [round(r["pct"], 4) for r in result] == [round(90 / 130, 4), round(40 / 130, 4)]


def test_measure_named_like_dimension_still_resolves_as_measure():
    model = (
        to_semantic_table(ibis.memtable({"q": [2, 3]}), name="s")
        .with_dimensions(revenue=lambda t: t.q * 10)
        .with_measures(revenue=lambda t: t.q.sum(), twice=lambda t: t.revenue * 2)
    )
    assert "twice" in model.get_calculated_measures()
    assert model.aggregate("twice").execute()["twice"].tolist() == [10]


@pytest.mark.timeout(30)
def test_unresolvable_dotted_dimension_name_raises_instead_of_looping():
    model = (
        to_semantic_table(ibis.memtable({"q": [2, 3]}), name="s")
        .with_measures(total=lambda t: t.revenue.sum())
        .with_dimensions(**{"outer.inner.revenue": lambda t: t.q * 10})
    )
    with pytest.raises(AttributeError, match="revenue"):
        model.aggregate("total").execute()


def test_dimension_depending_on_measure_named_dim_does_not_hide_measure():
    model = (
        to_semantic_table(ibis.memtable({"q": [2, 3]}), name="s")
        .with_dimensions(revenue=lambda t: t.q * 10, extra=lambda t: t.revenue + 1)
        .with_measures(revenue=lambda t: t.q.sum(), twice=lambda t: t.revenue * 2)
    )
    assert "twice" in model.get_calculated_measures()
    assert model.aggregate("twice").execute()["twice"].tolist() == [10]


def test_measure_named_dim_not_materialized_through_dependency_at_query_time():
    model = (
        to_semantic_table(ibis.memtable({"q": [2, 3]}), name="s")
        .with_dimensions(revenue=lambda t: t.q * 10, extra=lambda t: t.revenue + 1)
        .with_measures(
            revenue=lambda t: t.q.sum(),
            twice=lambda t: t.revenue * 2,
            extra_total=lambda t: t.extra.sum(),
        )
    )
    assert model.aggregate("twice").execute()["twice"].tolist() == [10]
    # extra depends on a name that is both a dimension and a measure: refuse
    # rather than let the materialized column hide the measure.
    with pytest.raises(AttributeError, match="extra"):
        model.aggregate("twice", "extra_total").execute()


def test_joined_model_flattened_by_as_table_reads_owning_derived_dim():
    sales = to_semantic_table(
        ibis.memtable({"id": [1, 2], "amount": [15, 40]}), name="sales"
    ).with_dimensions(revenue=lambda t: t.amount * 2, big=lambda t: t.revenue * 10)
    categories = to_semantic_table(
        ibis.memtable({"id": [1, 2], "label": ["A", "B"], "revenue": [100, 200]}),
        name="categories",
    ).with_dimensions(label=lambda t: t.label)
    flat = sales.join_one(categories, on="id").as_table()
    model = flat.with_measures(wrapper=lambda t: t["sales.big"].sum())
    # Must resolve sales.big via sales's derived revenue (300/800), never
    # categories' raw "revenue" column (1000/2000).
    result = _records(model.group_by("categories.label").aggregate("wrapper"), "categories.label")
    assert result == [
        {"categories.label": "A", "wrapper": 300},
        {"categories.label": "B", "wrapper": 800},
    ]


# ---------------------------------------------------------------------------
# Issue #315: Measures over derived dimensions on joined models
# ---------------------------------------------------------------------------


def test_joined_join_one_measure_over_derived_dim():
    sales = (
        to_semantic_table(ibis.memtable({"id": [1, 2, 1], "amount": [15, 40, 5]}), name="sales")
        .with_dimensions(
            revenue=lambda t: t.amount * 2,
            big=lambda t: t.revenue * 10,
        )
        .with_measures(
            total_revenue=lambda t: t.revenue.sum(),
            total_big=lambda t: t.big.sum(),
        )
    )
    categories = (
        to_semantic_table(ibis.memtable({"id": [1, 2], "label": ["A", "B"]}), name="categories")
        .with_dimensions(
            label=lambda t: t.label,
            upper_label=lambda t: t.label.upper(),
        )
        .with_measures(label_len_sum=lambda t: t.upper_label.length().sum())
    )
    joined = sales.join_one(categories, on="id")

    # Root measure over derived & chained derived dims, grouped by right dim
    res_root = _records(
        joined.group_by("categories.label").aggregate("sales.total_revenue", "sales.total_big"),
        "categories.label",
    )
    assert res_root == [
        {"categories.label": "A", "sales.total_revenue": 40, "sales.total_big": 400},
        {"categories.label": "B", "sales.total_revenue": 80, "sales.total_big": 800},
    ]

    # Ungrouped
    ungrouped = joined.aggregate("sales.total_big").execute()
    assert ungrouped["sales.total_big"].tolist() == [1200]

    # Right-side measure over derived dim, grouped by root
    res_right = _records(
        joined.group_by("sales.id").aggregate("categories.label_len_sum"),
        "sales.id",
    )
    assert res_right == [
        {"sales.id": 1, "categories.label_len_sum": 1},
        {"sales.id": 2, "categories.label_len_sum": 1},
    ]


def test_joined_join_many_preagg_over_derived_dim():
    orders = (
        to_semantic_table(
            ibis.memtable({"order_id": [1, 2], "customer_id": [10, 20], "amount": [100, 200]}),
            name="orders",
        )
        .with_dimensions(
            net=lambda t: t.amount * 0.9,
            net_scaled=lambda t: t.net * 2,
        )
        .with_measures(
            total_net=lambda t: t.net_scaled.sum(),
            avg_net=lambda t: t.net.mean(),
            distinct_net=lambda t: t.net.nunique(),
        )
    )
    items = (
        to_semantic_table(
            ibis.memtable({"order_id": [1, 1, 2], "qty": [2, 3, 5]}),
            name="items",
        )
        .with_dimensions(doubled_qty=lambda t: t.qty * 2)
        .with_measures(total_doubled_qty=lambda t: t.doubled_qty.sum())
    )
    joined = orders.join_many(items, on="order_id")

    res = _records(
        joined.group_by("orders.customer_id").aggregate(
            "orders.total_net", "orders.avg_net", "orders.distinct_net", "items.total_doubled_qty"
        ),
        "orders.customer_id",
    )
    assert res[0]["orders.total_net"] == pytest.approx(180.0)
    assert res[0]["orders.avg_net"] == pytest.approx(90.0)
    assert res[0]["orders.distinct_net"] == 1
    assert res[0]["items.total_doubled_qty"] == 10
    assert res[1]["orders.total_net"] == pytest.approx(360.0)
    assert res[1]["items.total_doubled_qty"] == 10


def test_joined_deferred_join_over_derived_dim():
    from boring_semantic_layer import Dimension

    sales = (
        to_semantic_table(
            ibis.memtable({"id": [1, 2, 1], "cat_id": [10, 20, 10], "amount": [15, 40, 5]}),
            name="sales",
        )
        .with_dimensions(
            id=Dimension(expr=lambda t: t.id, is_entity=True),
            revenue=lambda t: t.amount * 2,
            big=lambda t: t.revenue * 10,
        )
        .with_measures(total_big=lambda t: t.big.sum())
    )
    categories = to_semantic_table(
        ibis.memtable({"cat_id": [10, 20], "label": ["A", "B"]}),
        name="categories",
    ).with_dimensions(
        cat_id=Dimension(expr=lambda t: t.cat_id, is_entity=True),
        label=lambda t: t.label,
    )
    joined = sales.join_one(categories, on="cat_id")
    res = _records(
        joined.group_by("sales.id", "categories.label").aggregate("sales.total_big"),
        "sales.id",
    )
    assert res == [
        {"sales.id": 1, "categories.label": "A", "sales.total_big": 400},
        {"sales.id": 2, "categories.label": "B", "sales.total_big": 800},
    ]


def test_joined_ownership_and_foreign_raw_column_isolation():
    sales = (
        to_semantic_table(ibis.memtable({"id": [1, 2], "amount": [15, 40]}), name="sales")
        .with_dimensions(revenue=lambda t: t.amount * 2, big=lambda t: t.revenue * 10)
        .with_measures(
            n=lambda t: t.count(),
            total_big=lambda t: t.big.sum(),
        )
    )
    categories = (
        to_semantic_table(
            ibis.memtable({"id": [1, 2], "label": ["A", "B"], "revenue": [100, 200]}),
            name="categories",
        )
        .with_dimensions(
            label=lambda t: t.label,
            revenue=lambda t: t.revenue * 3,
            big=lambda t: t.revenue * 5,
        )
        .with_measures(cat_total_big=lambda t: t.big.sum())
    )
    joined = sales.join_one(categories, on="id")

    # 1. Both models declare revenue & big; each measure reads its own model's
    # chain. categories.big reads categories' raw revenue column (500/1000), as
    # it does on the standalone model, not its revenue dimension.
    res = _records(
        joined.group_by("categories.label").aggregate(
            "sales.total_big", "categories.cat_total_big"
        ),
        "categories.label",
    )
    assert res == [
        {"categories.label": "A", "sales.total_big": 300, "categories.cat_total_big": 500},
        {"categories.label": "B", "sales.total_big": 800, "categories.cat_total_big": 1000},
    ]

    # 2. Short-name measure lookup also respects owning model's derived dims.
    res_short = _records(
        joined.group_by("categories.label").aggregate("total_big", "cat_total_big"),
        "categories.label",
    )
    assert res_short == [
        {"categories.label": "A", "total_big": 300, "cat_total_big": 500},
        {"categories.label": "B", "total_big": 800, "cat_total_big": 1000},
    ]

    # 3. Grouping by sales.big while categories is NOT pruned still computes sales.big = 300/800.
    res_gb = _records(
        joined.group_by("categories.label", "sales.big").aggregate("sales.n"),
        "categories.label",
    )
    assert res_gb == [
        {"categories.label": "A", "sales.big": 300, "sales.n": 1},
        {"categories.label": "B", "sales.big": 800, "sales.n": 1},
    ]


def test_joined_derived_dim_reads_raw_column_before_same_named_dimension():
    # A dimension that names both a raw column and a dimension reads the raw
    # column, on its own and once joined; grouping by it must not break the
    # join between the pre-aggregated leaf and the grouped keys.
    categories = (
        to_semantic_table(
            ibis.memtable({"id": [1, 2], "label": ["A", "B"], "revenue": [100, 200]}),
            name="categories",
        )
        .with_dimensions(
            label=lambda t: t.label,
            revenue=lambda t: t.revenue * 3,
            big=lambda t: t.revenue * 5,
        )
        .with_measures(cat_rev=lambda t: t.revenue.sum(), cat_big=lambda t: t.big.sum())
    )
    sales = to_semantic_table(
        ibis.memtable({"id": [1, 2], "amount": [15, 40]}), name="sales"
    ).with_dimensions(amount=lambda t: t.amount)
    expected = [
        {"label": "A", "big": 500, "cat_rev": 100, "cat_big": 500},
        {"label": "B", "big": 1000, "cat_rev": 200, "cat_big": 1000},
    ]
    assert (
        _records(categories.group_by("label", "big").aggregate("cat_rev", "cat_big"), "label")
        == expected
    )
    for joined in (sales.join_one(categories, on="id"), categories.join_one(sales, on="id")):
        res = _records(
            joined.group_by("categories.label", "categories.big").aggregate(
                "categories.cat_rev", "categories.cat_big"
            ),
            "categories.label",
        )
        assert res == [
            {
                "categories.label": row["label"],
                "categories.big": row["big"],
                "categories.cat_rev": row["cat_rev"],
                "categories.cat_big": row["cat_big"],
            }
            for row in expected
        ]


def test_joined_wrapper_measure_named_like_leaf_measure_keeps_its_own_expression():
    sales = to_semantic_table(
        ibis.memtable({"id": [1, 2, 1], "amount": [15, 40, 5]}), name="sales"
    ).with_measures(total=lambda t: t.amount.sum())
    categories = to_semantic_table(
        ibis.memtable({"id": [1, 2], "label": ["A", "B"]}), name="categories"
    ).with_dimensions(label=lambda t: t.label)
    for join in ("join_one", "join_many"):
        joined = getattr(sales, join)(categories, on="id").with_measures(
            total=lambda t: t["sales.amount"].max()
        )
        res = _records(
            joined.group_by("categories.label").aggregate("total", "sales.total"),
            "categories.label",
        )
        assert res == [
            {"categories.label": "A", "total": 15, "sales.total": 20},
            {"categories.label": "B", "total": 40, "sales.total": 40},
        ]


def test_joined_measure_cannot_silently_read_foreign_raw_column():
    sales = to_semantic_table(
        ibis.memtable({"id": [1, 2], "amount": [15, 40]}), name="sales"
    ).with_measures(bad=lambda t: t.revenue.sum())
    categories = to_semantic_table(
        ibis.memtable({"id": [1, 2], "label": ["A", "B"], "revenue": [100, 200]}),
        name="categories",
    ).with_dimensions(label=lambda t: t.label)
    joined = sales.join_one(categories, on="id")
    with pytest.raises((AttributeError, KeyError)):
        joined.group_by("categories.label").aggregate("sales.bad").execute()


def test_joined_upstream_filter_does_not_shadow_derived_dim():
    sales = (
        to_semantic_table(ibis.memtable({"id": [1, 2], "amount": [15, 40]}), name="sales")
        .with_dimensions(revenue=lambda t: t.amount * 2, big=lambda t: t.revenue * 10)
        .with_measures(total_big=lambda t: t.big.sum())
    )
    categories = to_semantic_table(
        ibis.memtable({"id": [1, 2], "label": ["A", "B"], "revenue": [100, 200]}),
        name="categories",
    ).with_dimensions(label=lambda t: t.label, revenue=lambda t: t.revenue)
    joined = sales.join_one(categories, on="id")
    res = (
        joined.filter(lambda t: t["categories.revenue"] > 50)
        .group_by("categories.label")
        .aggregate("sales.total_big")
        .execute()
        .sort_values("categories.label")
        .to_dict("records")
    )
    assert res == [
        {"categories.label": "A", "sales.total_big": 300},
        {"categories.label": "B", "sales.total_big": 800},
    ]


def test_joined_wrapper_measures_on_join_one_and_join_many():
    sales = to_semantic_table(
        ibis.memtable({"id": [1, 2], "amount": [15, 40]}), name="sales"
    ).with_dimensions(revenue=lambda t: t.amount * 2, big=lambda t: t.revenue * 10)
    categories = to_semantic_table(
        ibis.memtable({"id": [1, 2], "label": ["A", "B"], "revenue": [100, 200]}),
        name="categories",
    ).with_dimensions(label=lambda t: t.label)

    j_one = sales.join_one(categories, on="id").with_measures(
        wrapper=lambda t: t["sales.big"].sum()
    )
    res_one = _records(j_one.group_by("categories.label").aggregate("wrapper"), "categories.label")
    assert res_one == [
        {"categories.label": "A", "wrapper": 300},
        {"categories.label": "B", "wrapper": 800},
    ]

    j_many = sales.join_many(categories, on="id").with_measures(
        wrapper=lambda t: t["sales.big"].sum()
    )
    res_many = _records(
        j_many.group_by("categories.label").aggregate("wrapper"), "categories.label"
    )
    assert res_many == [
        {"categories.label": "A", "wrapper": 300},
        {"categories.label": "B", "wrapper": 800},
    ]

    # Fan-out join_many (multiple categories rows per sales.id) must still infer
    # ownership on `sales` and avoid double-counting.
    categories_fanout = to_semantic_table(
        ibis.memtable({"id": [1, 1, 2], "label": ["A", "A", "B"]}),
        name="categories",
    ).with_dimensions(label=lambda t: t.label)
    res_fanout_bracket = _records(
        sales.join_many(categories_fanout, on="id")
        .with_measures(wrapper=lambda t: t["sales.big"].sum())
        .group_by("categories.label")
        .aggregate("wrapper"),
        "categories.label",
    )
    assert res_fanout_bracket == [
        {"categories.label": "A", "wrapper": 300},
        {"categories.label": "B", "wrapper": 800},
    ]


def test_joined_measure_named_like_dim_does_not_hide_measure():
    sales = (
        to_semantic_table(ibis.memtable({"id": [1, 2], "q": [2, 3]}), name="sales")
        .with_dimensions(revenue=lambda t: t.q * 10, extra=lambda t: t.revenue + 1)
        .with_measures(revenue=lambda t: t.q.sum(), twice=lambda t: t.revenue * 2)
    )
    cats = to_semantic_table(
        ibis.memtable({"id": [1, 2], "label": ["A", "B"]}), name="cats"
    ).with_dimensions(label=lambda t: t.label)
    joined = sales.join_one(cats, on="id")
    res = _records(joined.group_by("cats.label").aggregate("sales.twice"), "cats.label")
    assert res == [
        {"cats.label": "A", "sales.twice": 4},
        {"cats.label": "B", "sales.twice": 6},
    ]


def test_joined_right_side_physical_column_collision():
    sales = to_semantic_table(
        ibis.memtable({"id": [1, 2], "amount": [10, 20]}), name="sales"
    ).with_dimensions(id=lambda t: t.id)
    categories = (
        to_semantic_table(ibis.memtable({"id": [1, 2], "amount": [100, 200]}), name="categories")
        .with_dimensions(rev=lambda t: t.amount * 2, big_rev=lambda t: t.rev * 10)
        .with_measures(total_big_rev=lambda t: t.big_rev.sum())
    )
    joined = sales.join_one(categories, on="id")
    res = _records(joined.group_by("sales.id").aggregate("categories.total_big_rev"), "sales.id")
    assert res == [
        {"sales.id": 1, "categories.total_big_rev": 2000},
        {"sales.id": 2, "categories.total_big_rev": 4000},
    ]


def test_joined_derived_dim_measure_serialization_roundtrip():
    pytest.importorskip("xorq")
    from boring_semantic_layer.serialization import from_tagged, to_tagged

    sales = (
        to_semantic_table(ibis.memtable({"id": [1, 2], "amount": [15, 40]}), name="sales")
        .with_dimensions(revenue=lambda t: t.amount * 2, big=lambda t: t.revenue * 10)
        .with_measures(total_big=lambda t: t.big.sum())
    )
    categories = to_semantic_table(
        ibis.memtable({"id": [1, 2], "label": ["A", "B"], "revenue": [100, 200]}),
        name="categories",
    ).with_dimensions(label=lambda t: t.label)
    q = (
        sales.join_one(categories, on="id")
        .group_by("categories.label")
        .aggregate("sales.total_big")
    )
    rebuilt = from_tagged(to_tagged(q))
    res = rebuilt.execute().sort_values("categories.label").to_dict("records")
    assert res == [
        {"categories.label": "A", "sales.total_big": 300},
        {"categories.label": "B", "sales.total_big": 800},
    ]


def test_joined_dot_prefix_calc_mixing_inline_reduction_over_derived_dim_and_measure_ref():
    from ibis import _

    stories = (
        to_semantic_table(
            ibis.memtable({"id": [1, 2], "story_type": ["ask", "show"]}),
            name="stories",
        )
        .with_dimensions(id=_.id, story_type=_.story_type)
        .with_measures(story_count=_.count())
    )
    comments = (
        to_semantic_table(
            ibis.memtable({"id": [10, 11, 12], "story_id": [1, 1, 2], "parent_id": [0, 10, 0]}),
            name="comments",
        )
        .with_dimensions(
            story_id=_.story_id,
            is_top_level=(_.parent_id == 0).cast("int64"),
        )
        .with_measures(cnt=_.count())
    )
    joined_one = stories.join_one(comments, lambda s, c: s.id == c.story_id).with_measures(
        top_level_share=lambda t: t.comments.is_top_level.sum() / t.comments.cnt,
        top_level_share_deferred=_.comments.is_top_level.sum() / _.comments.cnt,
    )
    res_one = _records(
        joined_one.group_by("stories.story_type").aggregate(
            "top_level_share", "top_level_share_deferred"
        ),
        "stories.story_type",
    )
    assert res_one[0]["stories.story_type"] == "ask"
    assert res_one[0]["top_level_share"] == pytest.approx(0.5)
    assert res_one[0]["top_level_share_deferred"] == pytest.approx(0.5)
    assert res_one[1]["stories.story_type"] == "show"
    assert res_one[1]["top_level_share"] == pytest.approx(1.0)
    assert res_one[1]["top_level_share_deferred"] == pytest.approx(1.0)

    # Also verify join_many preagg path materializes derived dim deps in _apply_calc_specs
    joined_many = stories.join_many(comments, lambda s, c: s.id == c.story_id).with_measures(
        top_level_share=lambda t: t.comments.is_top_level.sum() / t.comments.cnt,
        top_level_share_deferred=_.comments.is_top_level.sum() / _.comments.cnt,
    )
    res_many = _records(
        joined_many.group_by("stories.story_type").aggregate(
            "top_level_share", "top_level_share_deferred"
        ),
        "stories.story_type",
    )
    # Same shares as join_one: ask has top flags [1, 0], show [1]. The inline
    # SUM must stay per group, not a grand total over all comments.
    assert res_many[0]["stories.story_type"] == "ask"
    assert res_many[0]["top_level_share"] == pytest.approx(0.5)
    assert res_many[0]["top_level_share_deferred"] == pytest.approx(0.5)
    assert res_many[1]["stories.story_type"] == "show"
    assert res_many[1]["top_level_share"] == pytest.approx(1.0)
    assert res_many[1]["top_level_share_deferred"] == pytest.approx(1.0)


def test_joined_filtered_with_measures_and_with_dimensions_dot_access():
    from ibis import _

    stories = (
        to_semantic_table(
            ibis.memtable({"id": [1, 2], "score": [20, 80], "story_type": ["ask", "show"]}),
            name="stories",
        )
        .with_dimensions(
            id=_.id,
            story_type=_.story_type,
            doubled_score=_.score * 2,
        )
        .with_measures(story_count=_.count())
    )
    comments = (
        to_semantic_table(
            ibis.memtable({"id": [10, 11, 12], "story_id": [1, 2, 2], "parent_id": [0, 0, 11]}),
            name="comments",
        )
        .with_dimensions(
            story_id=_.story_id,
            is_top_level=(_.parent_id == 0).cast("int64"),
        )
        .with_measures(cnt=_.count())
    )
    joined = (
        stories.join_many(comments, lambda s, c: s.id == c.story_id)
        .with_dimensions(
            high_score_deferred=_.stories.doubled_score > 100,
            high_score_lambda=lambda t: t.stories.doubled_score > 100,
        )
        .filter(_.stories.score > 10)
        .with_measures(
            top_comments=_.comments.is_top_level.sum(),
        )
    )
    res = _records(
        joined.group_by("high_score_deferred", "high_score_lambda").aggregate("top_comments"),
        "high_score_deferred",
    )
    assert res == [
        {"high_score_deferred": False, "high_score_lambda": False, "top_comments": 1},
        {"high_score_deferred": True, "high_score_lambda": True, "top_comments": 1},
    ]


def test_joined_deferred_join_filter_on_undeclared_raw_column():
    from ibis import _

    from boring_semantic_layer import Dimension

    sales = (
        to_semantic_table(
            ibis.memtable({"id": [1, 2, 3], "cat_id": [10, 20, 10], "raw_score": [10, 80, 90]}),
            name="sales",
        )
        .with_dimensions(id=Dimension(expr=_.id, is_entity=True))
        .with_measures(cnt=_.count())
    )
    categories = to_semantic_table(
        ibis.memtable({"cat_id": [10, 20], "label": ["A", "B"]}),
        name="categories",
    ).with_dimensions(
        cat_id=Dimension(expr=_.cat_id, is_entity=True),
        label=_.label,
    )
    joined = sales.join_one(categories, on="cat_id")

    res_def = _records(
        joined.filter(_.sales.raw_score > 50).group_by("categories.label").aggregate("sales.cnt"),
        "categories.label",
    )
    assert res_def == [
        {"categories.label": "A", "sales.cnt": 1},
        {"categories.label": "B", "sales.cnt": 1},
    ]

    res_lam = _records(
        joined.filter(lambda t: t.sales.raw_score > 50)
        .group_by("categories.label")
        .aggregate("sales.cnt"),
        "categories.label",
    )
    assert res_lam == [
        {"categories.label": "A", "sales.cnt": 1},
        {"categories.label": "B", "sales.cnt": 1},
    ]


def test_joined_dot_prefix_calc_with_all_and_bracket_derived_dim():
    from ibis import _

    stories = (
        to_semantic_table(
            ibis.memtable({"id": [1, 2], "story_type": ["ask", "show"]}),
            name="stories",
        )
        .with_dimensions(id=_.id, story_type=_.story_type)
        .with_measures(story_count=_.count())
    )
    comments = (
        to_semantic_table(
            ibis.memtable({"id": [10, 11, 12], "story_id": [1, 1, 2], "parent_id": [0, 10, 0]}),
            name="comments",
        )
        .with_dimensions(
            story_id=_.story_id,
            is_top_level=(_.parent_id == 0).cast("int64"),
        )
        .with_measures(cnt=_.count())
    )
    joined = stories.join_one(comments, lambda s, c: s.id == c.story_id).with_measures(
        share_of_all=lambda t: (
            t.comments.is_top_level.sum().cast("float64") / t.all(t.comments.cnt)
        ),
        bracket_top_sum=_.comments["is_top_level"].sum(),
        bracket_top_sum_lambda=lambda t: t["comments"]["is_top_level"].sum(),
    )
    res = _records(
        joined.group_by("stories.story_type").aggregate(
            "share_of_all", "bracket_top_sum", "bracket_top_sum_lambda"
        ),
        "stories.story_type",
    )
    assert res[0]["stories.story_type"] == "ask"
    assert res[0]["share_of_all"] == pytest.approx(1 / 3)
    assert res[0]["bracket_top_sum"] == 1
    assert res[0]["bracket_top_sum_lambda"] == 1
    assert res[1]["stories.story_type"] == "show"
    assert res[1]["share_of_all"] == pytest.approx(1 / 3)
    assert res[1]["bracket_top_sum"] == 1
    assert res[1]["bracket_top_sum_lambda"] == 1


def _left_and_doubling_right(left_cols):
    left = to_semantic_table(ibis.memtable(left_cols), name="l").with_dimensions(id=_.id)
    right = (
        to_semantic_table(ibis.memtable({"id": [1, 2], "score": [10, 20]}), name="b")
        .with_dimensions(tw=_.score * 2)
        .with_measures(bsum=_.tw.sum(), braw=_.score.sum())
    )
    return left.join_one(right, on="id")


@pytest.mark.parametrize(
    "left_cols",
    [
        {"id": [1, 2], "score": [5, 6]},
        # An existing ``score_right`` pushes b's ``score`` to ``score_right2``.
        {"id": [1, 2], "score": [5, 6], "score_right": [99, 88]},
    ],
    ids=["right", "right2"],
)
def test_joined_filter_before_as_table_keeps_measure_owner(left_cols):
    joined = _left_and_doubling_right(left_cols)
    kept = joined.filter(_["l.id"] > 0)
    # SELECT SUM(score * 2) FROM b = 60; never the left scores (22).
    assert joined.as_table().aggregate("b.bsum").execute()["b.bsum"].tolist() == [60]
    assert kept.as_table().aggregate("b.bsum").execute()["b.bsum"].tolist() == [60]
    by_tw = _records(kept.as_table().group_by("b.tw").aggregate("b.bsum"), "b.tw")
    assert by_tw == [{"b.tw": 20, "b.bsum": 20}, {"b.tw": 40, "b.bsum": 40}]
    tmp = _records(
        kept.with_dimensions(tmp=lambda t: t["b.tw"]).group_by("tmp").aggregate("b.bsum"),
        "tmp",
    )
    assert tmp == [{"tmp": 20, "b.bsum": 20}, {"tmp": 40, "b.bsum": 40}]


@pytest.mark.parametrize("join", ["join_one", "join_many"])
def test_joined_aliased_aggregate_is_not_replaced_by_same_named_leaf_measure(join):
    left = to_semantic_table(ibis.memtable({"id": [1, 1, 2]}), name="a")
    right = (
        to_semantic_table(ibis.memtable({"id": [1, 2], "score": [10, 20]}), name="b")
        .with_dimensions(score=_.score)
        .with_measures(braw=_.score.sum())
    )
    joined = getattr(left, join)(right, on="id")

    def scalar(expr, name):
        return expr.execute()[name].tolist()

    # Joined rows: (1,10), (1,10), (2,20) -> COUNT(*) = 3, MAX(score) = 20.
    assert scalar(joined.aggregate(braw=lambda t: t.count()), "braw") == [3]
    assert scalar(joined.aggregate(braw=lambda t: t["b.score"].max()), "braw") == [20]
    # A bare reference still means the leaf measure at its own grain (30).
    assert scalar(joined.aggregate("braw"), "braw") == [30]


def test_joined_as_table_keeps_fan_out_protection():
    # a.id = [1, 1, 2] fans each b row out: the flattened join holds b's
    # (1, 10) twice, so a flat SUM(score * 2) would be 80, not 60.
    joined = _left_and_doubling_right({"id": [1, 1, 2]})

    def scalar(expr, name):
        return expr.execute()[name].tolist()

    assert scalar(joined.aggregate("b.bsum"), "b.bsum") == [60]
    flat = joined.as_table()
    assert scalar(flat.aggregate("b.bsum"), "b.bsum") == [60]
    assert scalar(flat.aggregate("b.braw"), "b.braw") == [30]
    wrapper = flat.with_measures(w=lambda t: t["b.tw"].sum())
    assert scalar(wrapper.aggregate("w"), "w") == [60]
    filtered = joined.filter(_["l.id"] > 1).as_table()
    assert scalar(filtered.aggregate("b.bsum"), "b.bsum") == [40]
    assert scalar(joined.filter(_["l.id"] > 0).as_table().aggregate("b.bsum"), "b.bsum") == [60]


def test_joined_calc_inline_reductions_preaggregate_per_group():
    # Each story's tags fan its comments out; inline reductions inside a calc
    # must still aggregate comments at their own grain, per group.
    stories = to_semantic_table(
        ibis.memtable({"id": [1, 2, 3], "kind": ["ask", "show", "ask"]}), name="stories"
    ).with_dimensions(kind=_.kind)
    comments = (
        to_semantic_table(
            ibis.memtable({"sid": [1, 1, 2, 3], "top": [1, 0, 1, 1], "score": [4, 6, 8, 10]}),
            name="comments",
        )
        .with_dimensions(sid=_.sid, is_top=_.top * 1, score=_.score)
        .with_measures(cnt=_.count(), share=lambda t: t.is_top.sum() / t.cnt)
    )
    tags = (
        to_semantic_table(ibis.memtable({"sid": [1, 1, 1, 2, 3]}), name="tags")
        .with_dimensions(sid=_.sid)
        .with_measures(tcnt=_.count())
    )
    joined = stories.join_many(comments, lambda s, c: s.id == c.sid).join_many(
        tags, lambda s, g: s.id == g.sid
    )

    def by_kind(**calcs):
        q = joined.with_measures(**calcs).group_by("stories.kind").aggregate(*calcs)
        return {r["stories.kind"]: r for r in _records(q, "stories.kind")}

    # DuckDB, stories JOIN comments GROUP BY kind:
    #   SUM(top) / COUNT(*)             -> ask 2/3,  show 1
    #   SUM(score) / COUNT(*)           -> ask 20/3, show 8
    #   AVG(score) + COUNT(*)           -> ask 29/3, show 9
    #   SUM(top) / (SELECT SUM(top))    -> ask 2/3,  show 1/3
    res = by_kind(
        share=lambda t: t.comments.is_top.sum() / t.comments.cnt,
        per=lambda t: t["comments.score"].sum() / t["comments.cnt"],
        avg_plus=lambda t: t.comments.score.mean() + t.comments.cnt,
        of_all=lambda t: t.comments.is_top.sum() / t.all(t.comments.is_top.sum()),
    )
    assert res["ask"]["share"] == pytest.approx(2 / 3)
    assert res["show"]["share"] == pytest.approx(1.0)
    assert res["ask"]["per"] == pytest.approx(20 / 3)
    assert res["show"]["per"] == pytest.approx(8.0)
    assert res["ask"]["avg_plus"] == pytest.approx(29 / 3)
    assert res["show"]["avg_plus"] == pytest.approx(9.0)
    assert res["ask"]["of_all"] == pytest.approx(2 / 3)
    assert res["show"]["of_all"] == pytest.approx(1 / 3)

    # A calc declared on the comments model keeps its per-group meaning.
    leaf = _records(joined.group_by("stories.kind").aggregate("comments.share"), "stories.kind")
    assert [r["comments.share"] for r in leaf] == pytest.approx([2 / 3, 1.0])

    # Filters still apply before the lifted reduction (score > 5 keeps 6, 8, 10).
    filtered = _records(
        joined.with_measures(share=lambda t: t.comments.is_top.sum() / t.comments.cnt)
        .filter(_.comments.score > 5)
        .group_by("stories.kind")
        .aggregate("share"),
        "stories.kind",
    )
    assert [r["share"] for r in filtered] == pytest.approx([0.5, 1.0])


def _fanned_out_join(join):
    # a.id = [1, 1, 2] joins b's (1, 10) twice: joined rows are
    # (1, x, 10), (1, x, 10), (2, y, 20).
    left = (
        to_semantic_table(ibis.memtable({"id": [1, 1, 2], "g": ["x", "x", "y"]}), name="a")
        .with_dimensions(id=_.id, g=_.g)
        .with_measures(ac=_.count())
    )
    right = (
        to_semantic_table(ibis.memtable({"id": [1, 2], "score": [10, 20]}), name="b")
        .with_dimensions(score=_.score, tw=_.score * 2)
        .with_measures(braw=_.score.sum(), bsum=_.tw.sum())
    )
    return getattr(left, join)(right, on="id")


@pytest.mark.parametrize("join", ["join_one", "join_many"])
@pytest.mark.parametrize("flatten", [False, True], ids=["direct", "as_table"])
def test_joined_qualified_alias_keeps_its_explicit_expression(join, flatten):
    joined = _fanned_out_join(join)
    model = joined.as_table() if flatten else joined

    def scalar(expr, name="b.braw"):
        return expr.execute()[name].tolist()

    # SELECT COUNT(*), MAX(b.score) FROM a JOIN b USING (id) -> 3, 20.
    # A qualified output name only names the result; it must not swap the
    # expression for the stored measure b.braw = SUM(b.score) = 30.
    assert scalar(model.aggregate(**{"b.braw": lambda t: t.count()})) == [3]
    assert scalar(model.aggregate(**{"b.braw": lambda t: t["b.score"].max()})) == [20]
    by_g = _records(
        model.group_by("a.g").aggregate(**{"b.braw": lambda t: t.count()}),
        "a.g",
    )
    assert by_g == [{"a.g": "x", "b.braw": 2}, {"a.g": "y", "b.braw": 1}]
    # A bare reference still names the stored leaf measure: SUM(b.score) = 30.
    assert scalar(model.aggregate("b.braw")) == [30]
    assert scalar(model.aggregate("braw"), "braw") == [30]


@pytest.mark.parametrize("join", ["join_one", "join_many"])
@pytest.mark.parametrize("flatten", [False, True], ids=["direct", "as_table"])
def test_joined_qualified_measure_override_keeps_its_own_expression(join, flatten):
    joined = _fanned_out_join(join)
    model = joined.as_table() if flatten else joined

    def scalar(expr, name="b.braw"):
        return expr.execute()[name].tolist()

    # A relation-only override counts joined rows: COUNT(*) = 3.
    counted = model.with_measures(**{"b.braw": lambda t: t.count()})
    assert scalar(counted.aggregate("b.braw")) == [3]
    by_g = _records(counted.group_by("a.g").aggregate("b.braw"), "a.g")
    assert by_g == [{"a.g": "x", "b.braw": 2}, {"a.g": "y", "b.braw": 1}]
    # An override reading only b keeps b's grain: SELECT MAX(score) FROM b = 20,
    # SELECT 2 * SUM(score) FROM b = 60 (the fanned-out join would give 80).
    maxed = model.with_measures(**{"b.braw": lambda t: t["b.score"].max()})
    assert scalar(maxed.aggregate("b.braw")) == [20]
    doubled = model.with_measures(**{"b.braw": lambda t: t["b.score"].sum() * 2})
    assert scalar(doubled.aggregate("b.braw")) == [60]
    # Untouched leaf measures keep their stored definition.
    assert scalar(counted.aggregate("b.bsum"), "b.bsum") == [60]


def test_joined_order_by_before_as_table_keeps_fan_out_protection():
    joined = _left_and_doubling_right({"id": [1, 1, 2]})

    def scalar(expr, name):
        return expr.execute()[name].tolist()

    ordered = joined.order_by("l.id").as_table()
    # SELECT SUM(score * 2), SUM(score) FROM b -> 60, 30 (fanned out: 80, 40).
    assert scalar(ordered.aggregate("b.bsum"), "b.bsum") == [60]
    assert scalar(ordered.aggregate("b.braw"), "b.braw") == [30]
    by_tw = _records(ordered.group_by("b.tw").aggregate("b.bsum"), "b.tw")
    assert by_tw == [{"b.tw": 20, "b.bsum": 20}, {"b.tw": 40, "b.bsum": 40}]
    filtered = joined.filter(_["l.id"] > 1).order_by("l.id").as_table()
    assert scalar(filtered.aggregate("b.bsum"), "b.bsum") == [40]


def test_joined_limit_before_as_table_refuses_join_measures():
    joined = _left_and_doubling_right({"id": [1, 1, 2]})
    limited = joined.limit(3).as_table()
    # limit() keeps an arbitrary subset of fanned-out joined rows; the join's
    # measures cannot be pre-aggregated over it, so they must not return
    # the fanned-out 80 silently.
    for name in ("b.bsum", "b.braw"):
        with pytest.raises(ValueError, match="limit"):
            limited.aggregate(name).execute()
    # Explicit expressions still aggregate the limited joined rows.
    assert limited.aggregate(n=lambda t: t.count()).execute()["n"].tolist() == [3]


@pytest.mark.parametrize("join", ["join_one", "join_many"])
def test_joined_qualified_measure_override_survives_serialization(join):
    pytest.importorskip("xorq")
    from boring_semantic_layer.serialization import from_tagged, to_tagged

    counted = _fanned_out_join(join).with_measures(**{"b.braw": lambda t: t.count()})
    # SELECT COUNT(*) FROM a JOIN b USING (id) = 3, not SUM(b.score) = 30.
    restored = from_tagged(to_tagged(counted))
    assert restored.aggregate("b.braw").execute()["b.braw"].tolist() == [3]
    query = from_tagged(to_tagged(counted.aggregate("b.braw", "b.bsum")))
    assert query.execute().to_dict("records") == [{"b.braw": 3, "b.bsum": 60}]


def _scored_models():
    a = (
        to_semantic_table(
            ibis.memtable({"id": [1, 1, 2], "score": [5, 6, 7], "g": ["x", "x", "y"]}), name="a"
        )
        .with_dimensions(id=_.id, g=_.g, score=_.score)
        .with_measures(ac=_.count())
    )
    b = (
        to_semantic_table(ibis.memtable({"id": [1, 2], "score": [10, 20]}), name="b")
        .with_dimensions(score=_.score)
        .with_measures(bc=_.count())
    )
    return a, b


# DuckDB over a(id, score, g) = (1, 5, x), (1, 6, x), (2, 7, y) and
# b(id, score) = (1, 10), (2, 20), per a.g:
#   SUM(b.score) over b's rows that join a           -> x 10,  y 20
#   that share of SUM(b.score) over all of them (30)  -> x 1/3, y 2/3
#   COUNT(a rows), SUM(a.score)                       -> x 2/11, y 1/7
_CALC_CASES = {
    "pct": (lambda t: t.b.score.sum() / t.all(t.b.score.sum()), {"x": 1 / 3, "y": 2 / 3}),
    "cross": (lambda t: t.b.score.sum() / t.a.ac, {"x": 5.0, "y": 20.0}),
    "mix": (lambda t: t.b.score.sum() + t.b.bc, {"x": 11.0, "y": 21.0}),
    "twot": (lambda t: t.b.score.sum() + t.a.score.sum() + t.a.ac, {"x": 23.0, "y": 28.0}),
}


@pytest.mark.parametrize("join", ["join_one", "join_many"])
@pytest.mark.parametrize("case", sorted(_CALC_CASES))
@pytest.mark.parametrize("siblings", [(), ("b.bc",)], ids=["alone", "with_sibling"])
def test_joined_calc_value_does_not_depend_on_sibling_outputs(join, case, siblings):
    a, b = _scored_models()
    calc, expected = _CALC_CASES[case]
    q = getattr(a, join)(b, on="id").with_measures(w=calc).group_by("a.g")
    rows = _records(q.aggregate("w", *siblings), "a.g")
    assert {r["a.g"]: r["w"] for r in rows} == pytest.approx(expected)


def test_joined_inline_reduction_over_several_tables_refuses_unrelated_fan_out():
    a, b = _scored_models()
    c = (
        to_semantic_table(ibis.memtable({"id": [1, 1, 1, 2], "z": [1, 2, 3, 4]}), name="c")
        .with_dimensions(z=_.z)
        .with_measures(cc=_.count())
    )
    k = a.join_one(b, on="id").join_many(c, on="id")
    # The reduction reads a and b only, yet c's rows repeat every a-b row:
    # over the joined rows it is 332 for x, while a JOIN b gives
    # 10 * (5 + 6) + 2 = 112. It must raise rather than pick one silently.
    q = k.with_measures(w=lambda t: (t.b.score * t.a.score).sum() + t.a.ac)
    with pytest.raises(ValueError, match="fan"):
        q.group_by("a.g").aggregate("w").execute()
    # Reading every table that fans the join out stays allowed:
    # SELECT g, SUM(b.score * c.z) FROM a JOIN b USING (id) JOIN c USING (id)
    # GROUP BY g -> x 2 * 10 * (1 + 2 + 3) = 120, y 20 * 4 = 80.
    ok = k.with_measures(w=lambda t: (t.b.score * t.c.z).sum())
    rows = _records(ok.group_by("a.g").aggregate("w"), "a.g")
    assert {r["a.g"]: r["w"] for r in rows} == {"x": 120, "y": 80}
