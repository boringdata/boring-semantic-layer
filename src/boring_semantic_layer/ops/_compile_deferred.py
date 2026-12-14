"""Compile strategy: aggregate first, LEFT JOIN deferred dimension tables.

``op`` is the aggregate op being compiled; its owner plan supplies what
each aggregated column computes.
"""

from __future__ import annotations

from ._core import (
    SemanticJoinOp,
    SemanticTableOp,
    _augment_dimensions_with_raw_columns,
    _compile_aggregation,
    _DeferrableJoin,
    _filter_scope,
    _get_merged_fields,
    _join_leaves,
    _JoinTreeInfo,
    _mutate_dimensions_with_dependencies,
    _resolve_expr,
    _to_untagged,
    _unwrap,
)


def to_untagged_with_deferred_joins(
    op,
    all_roots: list,
    join_op: SemanticJoinOp,
    join_tree_info: _JoinTreeInfo,
    deferrable: list[_DeferrableJoin],
    filters: list | None = None,
    plan=None,
):
    """Aggregate first, then LEFT JOIN deferred dimension tables.

    For ``join_one`` dimension lookups where the right table's PK matches
    the join key and no measures from the right table are used, we can:
    1. Strip deferred tables from the join tree
    2. Add join keys to GROUP BY so they survive aggregation
    3. Aggregate on the core (non-deferred) tables
    4. LEFT JOIN deferred dimension tables onto the aggregated result
    """
    filters = filters or []
    deferred_names = {d.table_name for d in deferrable}

    merged_dimensions = _get_merged_fields(all_roots, "dimensions", source=join_op)
    merged_dimensions = _augment_dimensions_with_raw_columns(
        merged_dimensions, op.keys, all_roots, join_op
    )

    # --- 1. Rebuild join tree without deferred tables ---
    def strip_deferred(node):
        """Remove deferred right-side tables from the join tree."""
        if not isinstance(node, SemanticJoinOp):
            return node
        # Recurse left
        new_left = strip_deferred(node.left)
        # If right side is a deferred table, return just the left
        if isinstance(node.right, SemanticTableOp) and node.right.name in deferred_names:
            return new_left
        return SemanticJoinOp(
            left=new_left,
            right=node.right,
            how=node.how,
            on=node.on,
            cardinality=node.cardinality,
        )

    core_join = strip_deferred(join_op)

    # --- 2. Build core table and aggregate ---
    if isinstance(core_join, SemanticJoinOp):
        core_tbl = core_join.to_untagged(parent_requirements=None)
    else:
        core_tbl = _to_untagged(core_join)

    # Resolve group-by dimensions on the core table
    core_group_keys = []
    for k in op.keys:
        if k in deferred_names or any(k.startswith(f"{dn}.") for dn in deferred_names):
            # Skip deferred table's own dimensions from group-by
            # (they'll be added via post-agg join)
            continue
        core_group_keys.append(k)

    # Add left-side join keys to group-by so they survive aggregation
    for d in deferrable:
        for jk in d.join_keys_left:
            if jk not in core_group_keys and jk in core_tbl.columns:
                core_group_keys.append(jk)

    # Resolve dimensions for group-by on the core table
    core_tbl = _mutate_dimensions_with_dependencies(
        core_tbl,
        [k for k in core_group_keys if k in merged_dimensions],
        merged_dimensions,
    )

    # Apply filters — loudly. Filters referencing deferred tables were
    # already excluded from deferral by _find_deferrable_joins, so a
    # filter that fails to resolve here is a genuine error, not a
    # cross-table predicate awaiting another mechanism.
    core_leaves = _join_leaves(core_join)
    if filters:
        for i, pred in enumerate(filters):
            pred_fn = _unwrap(pred)
            try:
                scope = _filter_scope(core_tbl, merged_dimensions, core_join, core_leaves)
                pred_expr = _resolve_expr(pred_fn, scope)
            except Exception as exc:
                raise ValueError(
                    f"Filter #{i} does not resolve against the aggregation "
                    "source table; it would be silently ignored. Check the "
                    "dimension/column name, or qualify it with a table "
                    'prefix (e.g. t["orders.status"]).'
                ) from exc
            core_tbl = core_tbl.filter(pred_expr)

    # The plan's reductions read only the core models (deferral requires
    # it); the core join may name their colliding columns differently.
    agg_specs = {column: plan.on_join(column, core_leaves) for column in plan.reductions}
    result = _compile_aggregation(
        core_tbl,
        core_group_keys,
        agg_specs,
        dict(plan.calcs),
        known_measures=frozenset(agg_specs) | frozenset(plan.calcs),
        requested_measures=None,
        is_post_agg=False,
    )

    # --- 3. LEFT JOIN deferred dimension tables ---
    for d in deferrable:
        dim_tbl = _to_untagged(d.table_op)

        # Reuse the original join predicate to preserve key pairing
        # (avoids mismatch from independently sorting left/right keys)
        join_preds = d.on_predicate(result, dim_tbl)

        # _find_deferrable_joins defers only dimensions computed from one
        # row of the dimension table. Each is selected from the LEFT JOIN,
        # which rebinds its columns to the joined rows, so it is computed
        # after the join: an unmatched key reads NULL inputs, as in the
        # joined rows (``label.fill_null("unknown")`` gives "unknown").
        right_dims = d.table_op.get_dimensions()
        dim_exprs = [
            right_dims[dim_name.split(".", 1)[1]](dim_tbl).name(dim_name)
            for dim_name in d.deferred_dims
        ]

        if dim_exprs:
            joined = result.left_join(dim_tbl, join_preds)
            result = joined.select([result, *dim_exprs])

    return plan.finish(result)


# -- helpers for _to_untagged_with_preagg --------------------------------
