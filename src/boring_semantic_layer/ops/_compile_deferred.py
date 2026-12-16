"""Compile strategy: aggregate first, LEFT JOIN deferred dimension tables.

Extracted verbatim from
``SemanticAggregateOp._to_untagged_with_deferred_joins``.
"""

from __future__ import annotations

from ..measure_scope import MeasureScope
from ._core import (
    SemanticJoinOp,
    SemanticTableOp,
    _augment_dimensions_with_raw_columns,
    _build_aggregation_plan,
    _build_root_column_renames,
    _compile_aggregation,
    _DeferrableJoin,
    _find_all_root_models,
    _get_merged_fields,
    _JoinTreeInfo,
    _mutate_dimensions_with_dependencies,
    _mutate_measure_dimension_deps,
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
    merged_base_measures = _get_merged_fields(all_roots, "measures", source=join_op)
    merged_calc_measures = _get_merged_fields(all_roots, "calc_measures", source=join_op)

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
    if filters:
        from ..convert import _Resolver

        if isinstance(core_join, SemanticTableOp) and core_join.name:
            core_root_renames = {core_join.name: {c: c for c in core_tbl.columns}}
        else:
            core_roots = _find_all_root_models(core_join)
            core_root_renames = _build_root_column_renames(core_roots, core_join)

        for i, pred in enumerate(filters):
            pred_fn = _unwrap(pred)
            try:
                resolver = _Resolver(
                    core_tbl,
                    merged_dimensions,
                    root_renames=core_root_renames,
                )
                pred_expr = _resolve_expr(pred_fn, resolver)
            except Exception as exc:
                raise ValueError(
                    f"Filter #{i} does not resolve against the aggregation "
                    "source table; it would be silently ignored. Check the "
                    "dimension/column name, or qualify it with a table "
                    'prefix (e.g. t["orders.status"]).'
                ) from exc
            core_tbl = core_tbl.filter(pred_expr)

    # Build aggregation expressions
    scope = MeasureScope(
        _tbl=core_tbl,
        _known=list(merged_base_measures.keys()) + list(merged_calc_measures.keys()),
    )
    plan = _build_aggregation_plan(
        aggs=op.aggs,
        keys=tuple(core_group_keys),
        scope=scope,
        is_post_agg=False,
        merged_base_measures=merged_base_measures,
        merged_calc_measures=merged_calc_measures,
        tbl=core_tbl,
    )
    core_tbl = _mutate_measure_dimension_deps(
        core_tbl,
        plan.agg_specs,
        merged_dimensions,
        calc_specs=plan.calc_specs,
        known_measures=(*merged_base_measures, *merged_calc_measures),
    )

    # Execute aggregation and calc compilation via _compile_aggregation so
    # inline reductions, windowed t.all(...) totals, and calc-of-calc chains
    # behave identically to the non-deferred path (#314).
    known = (
        frozenset(merged_base_measures)
        | frozenset(merged_calc_measures)
        | frozenset(plan.agg_specs)
        | frozenset(plan.calc_specs)
    )
    result = _compile_aggregation(
        core_tbl,
        list(plan.group_by_cols),
        dict(plan.agg_specs),
        dict(plan.calc_specs),
        known_measures=known,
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

    # --- 4. Select only originally requested columns ---
    original_cols = list(op.keys) + list(op.aggs.keys())
    # Add deferred dim names (they were requested)
    for d in deferrable:
        for dd in d.deferred_dims:
            if dd not in original_cols:
                original_cols.append(dd)
    # Also keep calc measure names
    if plan.calc_specs:
        for cm in plan.calc_specs:
            if cm not in original_cols:
                original_cols.append(cm)

    available = frozenset(result.columns)
    select_cols = [c for c in original_cols if c in available]
    if select_cols and set(select_cols) != available:
        result = result.select([result[c] for c in select_cols])

    return result


# -- helpers for _to_untagged_with_preagg --------------------------------
