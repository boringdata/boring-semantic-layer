"""One owner plan per aggregate over a joined model.

The plan resolves, once, what every requested name means and which rows it
aggregates:

- ``aggregate("name")`` is a stored measure. A measure stored on one of the
  joined models (the same object the model declared) aggregates that
  model's own rows and reads its fields in its own namespace.
- ``aggregate(alias=expr)`` is the expression as written over the joined
  rows. Its alias only names the output: an alias equal to a stored
  measure's name gets its own column, so it never replaces the measure.
- A measure declared on the join (``with_measures`` on a joined model)
  aggregates the rows of the one model whose fields it reads; with no
  field (``t.count()``) it counts the joined rows.
- Reductions written inside calculated measures are lifted out once, with
  the same owner rule, so the calculation itself only combines aggregated
  columns.

Routing (pre-aggregation or the joined rows) and every execution path read
this plan instead of inferring owners again from names.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

from .._xorq import FrozenDict
from ..calc_analyzer import _walk as _walk_calc_expr
from ..calc_compiler import _to_op, evaluate_calc_lambda, lift_inline_reductions
from ..fieldref import suffix_matches
from ..measure_scope import MeasureScope
from ._core import (
    CalcMeasure,
    Measure,
    _AggregationPlan,
    _classify_measure,
    _compile_aggregation,
    _detect_bare_name_lambda,
    _FieldHomes,
    _get_merged_fields,
    _join_leaf_lineage,
    _join_leaves,
    _resolve_short_name,
    _unnamed_join_leaves,
    _unwrap,
)
from ._namespace import JoinLeaf, JoinScope, LeafScope, in_join_namespace


@dataclass(frozen=True)
class Reduction:
    """One aggregated column and the rows it aggregates.

    ``owner`` is the model whose rows it aggregates, or ``None`` for the
    joined rows. ``expr`` is the reduction over the plan's flattened join;
    a stored measure that is not an ibis reduction (nested arrays) keeps
    ``measure`` instead, evaluated on each table.
    """

    owner: str | None
    reads: frozenset
    expr: Any = None
    measure: Any = None


def _is_field(node, rel) -> bool:
    return type(node).__name__ == "Field" and node.rel == rel


def _is_ibis_value(value) -> bool:
    return hasattr(value, "op") and callable(value.op)


def _is_reduction(value) -> bool:
    """Whether ``value`` is one reduction (of either ibis flavor)."""
    return any(cls.__name__ == "Reduction" for cls in type(_to_op(value)).__mro__)


def _measure_column(scope, name: str):
    measure_column = getattr(type(scope), "measure_column", None)
    if measure_column is not None:
        return scope.measure_column(name)
    return scope[name]


def _virtual_fields(expr, vt, totals_vt) -> set:
    """The aggregated columns (and their totals) ``expr`` reads."""
    vt_op, totals_op = _to_op(vt), _to_op(totals_vt)
    return {
        node
        for node in _walk_calc_expr(_to_op(expr))
        if _is_field(node, vt_op) or _is_field(node, totals_op)
    }


def _calc_over_columns(expr, vt, totals_vt, calc: CalcMeasure) -> CalcMeasure:
    """A calculated measure that only combines aggregated columns.

    ``expr`` was built (and its inline reductions lifted) over the plan's
    virtual tables; each compile path evaluates the calculation against its
    own, so the rebuilt lambda swaps in that scope's columns.
    """
    totals_op = _to_op(totals_vt)
    fields = _virtual_fields(expr, vt, totals_vt)
    refs = frozenset(f.name for f in fields)

    def over_columns(scope):
        subs = {}
        for field in fields:
            column = _measure_column(scope, field.name)
            subs[field] = _to_op(scope.all(column) if field.rel == totals_op else column)
        return _to_op(expr).replace(subs).to_expr() if subs else expr

    return CalcMeasure(
        expr=over_columns,
        description=calc.description,
        requires_unnest=calc.requires_unnest,
        depends_on=refs,
        prefer_known=refs,
        metadata=calc.metadata,
    )


@dataclass(frozen=True)
class OwnerPlan:
    joined: Any  # the full flattened join
    lineage: Mapping[str, Mapping[str, str]]  # model -> raw column -> name on ``joined``
    leaves: Mapping[str, JoinLeaf]
    reductions: Mapping[str, Reduction]
    calcs: Mapping[str, CalcMeasure]
    outputs: Mapping[str, str]  # requested name -> plan column
    keys: tuple[str, ...]

    @property
    def needs_preaggregation(self) -> bool:
        """Whether any reduction must not run on the joined rows."""
        if any(leaf.cardinality in ("many", "cross") for leaf in self.leaves.values()):
            return True
        return any(
            r.owner is not None and self.leaves[r.owner].cardinality != "root"
            for r in self.reductions.values()
        )

    def reads(self) -> frozenset:
        """Models read by the reductions; ``None`` marks a column of no named model."""
        return frozenset().union(*(r.reads for r in self.reductions.values()))

    def on_join(self, column: str, leaves: Mapping[str, JoinLeaf] | None = None) -> Callable:
        """The column's reduction over a table holding the join's columns.

        ``leaves`` names the models' columns on that table when they differ
        from the plan's join: a join pruned of, or without, some models
        renames its colliding columns differently.
        """
        r = self.reductions[column]
        leaves = leaves or self.leaves
        if r.expr is None:
            if r.owner is None:
                return lambda t: r.measure(t)
            leaf = leaves[r.owner]
            return lambda t: r.measure(LeafScope(t, leaf.columns, leaf.dims, leaf.name))
        rename = {
            physical: leaves[model].columns[raw]
            for model, leaf in self.leaves.items()
            if model in leaves
            for raw, physical in leaf.columns.items()
            if leaves[model].columns.get(raw, physical) != physical
        }
        return self._rebind(r.expr, rename)

    def on_model(self, column: str) -> Callable:
        """The column's reduction over its owner's own rows."""
        r = self.reductions[column]
        if r.expr is None:
            return lambda t: r.measure(t)
        leaf = self.leaves[r.owner]
        return self._rebind(r.expr, {physical: raw for raw, physical in leaf.columns.items()})

    def _rebind(self, expr, rename: Mapping[str, str]) -> Callable:
        """``expr`` moved from the plan's join onto ``t``, its columns renamed."""
        joined = self.joined
        joined_op = _to_op(joined)

        def spec(t):
            target = _to_op(t)
            if target == joined_op:
                return expr
            subs = {
                joined[physical].op(): t[name].op()
                for physical, name in rename.items()
                if physical in joined.columns and name in t.columns
            }
            subs[joined_op] = target
            return _to_op(expr).replace(subs).to_expr()

        return spec

    def aggregation_plan(self, spec: Callable[[str], Callable]) -> _AggregationPlan:
        return _AggregationPlan(
            agg_specs=FrozenDict({c: spec(c) for c in self.reductions}),
            calc_specs=FrozenDict(self.calcs),
            requested_measures=tuple(dict.fromkeys(self.outputs.values())),
            group_by_cols=self.keys,
        )

    def aggregate(self, tbl, keys, leaves: Mapping[str, JoinLeaf] | None = None):
        """Every column of the plan over ``tbl``, which holds the join's columns (see ``on_join``)."""
        plan = self.aggregation_plan(lambda column: self.on_join(column, leaves))
        return _compile_aggregation(
            tbl,
            list(keys),
            dict(plan.agg_specs),
            dict(plan.calc_specs),
            known_measures=frozenset(plan.agg_specs) | frozenset(plan.calc_specs),
            requested_measures=list(plan.requested_measures),
        )

    def finish(self, result):
        """Name the plan's columns as requested."""
        columns = [result[k] for k in self.keys]
        taken = set(self.keys)
        for name, column in self.outputs.items():
            columns.append(result[column].name(name))
            taken.update((name, column))
        for name in self.calcs:
            if name not in taken and not name.startswith("__bsl_") and name in result.columns:
                columns.append(result[name])
                taken.add(name)
        return result.select(columns)


_RESERVED_PREFIX = "__bsl_out_"


class _PlanBuilder:
    def __init__(self, op, join_op, all_roots):
        self.keys = tuple(op.keys)
        leaf_lineage, _columns = _join_leaf_lineage(join_op)
        self.lineage = {leaf.name: columns for leaf, columns in leaf_lineage if leaf.name}
        self.leaves = _join_leaves(join_op, lineage=self.lineage)
        unnamed = _unnamed_join_leaves(join_op, leaf_lineage)
        self.homes = _FieldHomes([*self.leaves.values(), *unnamed])
        self.joined = join_op.to_untagged(parent_requirements=None)
        self.base = dict(_get_merged_fields(all_roots, "measures"))
        self.stored_calcs = dict(_get_merged_fields(all_roots, "calc_measures"))
        self.dims = dict(_get_merged_fields(all_roots, "dimensions", source=join_op))
        self.column_owner = {
            physical: name
            for name, leaf in self.leaves.items()
            for physical in leaf.columns.values()
        }
        self.reductions: dict[str, Reduction] = {}
        self.calcs: dict[str, CalcMeasure] = {}
        self.local: list[str] = []
        self.requested: frozenset[str] = frozenset()
        self.resolving: set[str] = set()

    # -- names ---------------------------------------------------------

    def stored_names(self) -> frozenset[str]:
        return frozenset(self.base) | frozenset(self.stored_calcs) | frozenset(self.keys)

    def known(self) -> frozenset[str]:
        return self.stored_names() | frozenset(self.local)

    def in_use(self) -> frozenset[str]:
        return self.known() | frozenset(self.reductions) | frozenset(self.calcs) | self.requested

    def names_stored(self, name: str) -> bool:
        """Whether ``name``, qualified or short, names a stored measure."""
        stored = (*self.base, *self.stored_calcs)
        return name in stored or bool(suffix_matches(name, stored))

    def dtype(self, name: str):
        reduction = self.reductions.get(name)
        if reduction is not None and reduction.expr is not None:
            return reduction.expr.type()
        if name in self.keys:
            try:
                if name in self.joined.columns:
                    return self.joined[name].type()
                return self.dims[name](self.joined).type()
            except Exception:
                return "string"
        return "float64"

    def declared_home(self, name: str, kind: str) -> JoinLeaf | None:
        """The model that declared stored field ``name``, if one of the join's models did."""
        value = (self.base if kind == "measures" else self.stored_calcs)[name]
        return self.homes.home(kind, name, value)

    def stored_home(self, name: str, kind: str) -> str | None:
        """The named model whose rows stored field ``name`` aggregates, if any.

        A model without a name has no key to aggregate its own rows: its
        fields read the joined rows, like a field declared on the join.
        """
        home = self.declared_home(name, kind)
        return None if home is None else home.name

    # -- reads and owners ------------------------------------------------

    def reads(self, expr) -> frozenset:
        joined_op = _to_op(self.joined)
        return frozenset(
            self.column_owner.get(node.name)
            for node in _walk_calc_expr(_to_op(expr))
            if _is_field(node, joined_op)
        )

    def check_unnamed_reads(self, name: str, kind: str, expr) -> None:
        """Refuse a field of a model without a name that reads another model's column.

        Such a field is evaluated over the flattened join, where a bare
        column name reads whichever model kept that name: a column the
        model shares with another model was renamed on its side.
        """
        home = self.declared_home(name, kind)
        if home is None or home.name is not None:
            return
        own = frozenset(home.columns.values())
        joined_op = _to_op(self.joined)
        foreign = sorted(
            {
                node.name
                for node in _walk_calc_expr(_to_op(expr))
                if _is_field(node, joined_op) and node.name not in own
            }
        )
        if foreign:
            raise ValueError(
                f"Measure {name!r} belongs to a joined model with no name and reads "
                f"{', '.join(map(repr, foreign))}, which another joined model also has: "
                "on the joined rows that name reads the other model's column. Name the "
                "model (to_semantic_table(table, name=...)) so its measures read its "
                "own columns."
            )

    def joined_reduction(self, name: str, expr, check_fan_out: bool) -> Reduction:
        reads = self.reads(expr)
        if check_fan_out:
            self.check_fan_out(name, reads)
        owner = next(iter(reads)) if len(reads) == 1 else None
        return Reduction(owner=owner, reads=reads, expr=expr)

    def check_fan_out(self, name: str, reads: frozenset) -> None:
        models = sorted(m for m in reads if m is not None)
        if len(models) < 2:
            return
        fanning = sorted(
            n
            for n, leaf in self.leaves.items()
            if n not in models and leaf.cardinality in ("many", "cross")
        )
        if fanning:
            raise ValueError(
                f"Measure {name!r} reduces columns of several models "
                f"({', '.join(models)}) together, so it reads the joined rows, "
                f"but the join also fans out through {', '.join(fanning)}, which "
                "repeats those rows. Declare one measure per model and combine "
                "them in a calculated measure, or join only the models it reads."
            )

    # -- stored fields -----------------------------------------------------

    def need(self, name: str) -> None:
        """Add stored field ``name`` (and what it depends on) to the plan."""
        if name in self.reductions or name in self.calcs or name in self.resolving:
            return
        if name in self.base:
            self.add_measure(name, self.base[name])
        elif name in self.stored_calcs:
            calc = self.stored_calcs[name]
            if isinstance(calc, CalcMeasure):
                self.resolving.add(name)
                try:
                    self.calcs[name] = self.lift(
                        name, calc, self.stored_home(name, "calc_measures")
                    )
                finally:
                    self.resolving.discard(name)

    def add_measure(self, name: str, measure: Measure) -> None:
        """Add stored base measure ``name``.

        A measure one model declared is one reduction over that model's rows.
        One declared on the join is evaluated in the join's namespace; each
        reduction it combines aggregates the rows of the one model it reads
        (the joined rows when it reads none), like a calculation's.
        """
        owner = self.stored_home(name, "measures")
        if owner is not None:
            self.reductions[name] = self.owned_reduction(owner, measure)
            return
        fn = in_join_namespace(measure.expr, self.leaves, dims=self.dims)
        expr, vt, totals_vt = evaluate_calc_lambda(fn, self.joined, frozenset())
        if not _is_ibis_value(expr):
            raise ValueError(f"Measure {name!r} declared on the join must be an ibis reduction.")
        self.check_unnamed_reads(name, "measures", expr)
        if _is_reduction(expr):
            self.reductions[name] = self.joined_reduction(name, expr, check_fan_out=True)
            return
        calc = CalcMeasure(
            expr=measure.expr, description=measure.description, metadata=measure.metadata
        )
        self.calcs[name] = self.lift_reductions(name, calc, expr, vt, totals_vt, home=None)

    def owned_reduction(self, owner: str, measure: Measure) -> Reduction:
        leaf = self.leaves[owner]
        if getattr(measure, "requires_unnest", ()):
            return Reduction(owner=owner, reads=frozenset({owner}), measure=measure)
        value = measure(LeafScope(self.joined, leaf.columns, leaf.dims, owner))
        if not _is_ibis_value(value):
            return Reduction(owner=owner, reads=frozenset({owner}), measure=measure)
        return Reduction(owner=owner, reads=frozenset({owner}), expr=value)

    # -- calculated measures -------------------------------------------------

    def lift(
        self, name: str, calc: CalcMeasure, home: str | None, joined_rows: bool = False
    ) -> CalcMeasure:
        """Lift the reductions written inside ``calc`` into the plan.

        They aggregate ``home``'s rows for a calculation stored on a model,
        the joined rows for one written inline in the request
        (``joined_rows``), and else the rows of the one model they read.
        """
        fn = in_join_namespace(calc.expr, self.leaves, home=home, dims=self.dims)
        # A stored calculation reads stored measures, never the query's aliases.
        local = frozenset(self.local) if joined_rows else frozenset()
        known = self.stored_names() | local
        priority = frozenset(calc.prefer_known) | local
        expr, vt, totals_vt = evaluate_calc_lambda(
            fn, self.joined, known, dict.fromkeys(known, "float64"), priority
        )
        for ref in sorted({f.name for f in _virtual_fields(expr, vt, totals_vt)}):
            self.need(ref)
        schema = {n: self.dtype(n) for n in known}
        expr, vt, totals_vt = evaluate_calc_lambda(fn, self.joined, known, schema, priority)
        if not joined_rows:
            self.check_unnamed_reads(name, "calc_measures", expr)
        return self.lift_reductions(name, calc, expr, vt, totals_vt, home, joined_rows)

    def lift_reductions(
        self, name, calc, expr, vt, totals_vt, home: str | None, joined_rows: bool = False
    ) -> CalcMeasure:
        """Add each reduction ``expr`` reads from the join as a column; ``calc`` combines them."""
        expr, vt, totals_vt, lifted = lift_inline_reductions(
            expr,
            vt,
            self.joined,
            totals_virtual_agg_tbl=totals_vt,
            group_keys=self.keys,
            reserved_names=self.in_use() | {name},
        )
        for column, reduction in lifted.items():
            if home is not None:
                self.reductions[column] = Reduction(
                    owner=home, reads=frozenset({home}), expr=reduction
                )
            elif joined_rows:
                self.reductions[column] = self.on_joined_rows(reduction)
            else:
                self.reductions[column] = self.joined_reduction(name, reduction, check_fan_out=True)
        return _calc_over_columns(expr, vt, totals_vt, calc)

    def on_joined_rows(self, expr) -> Reduction:
        return Reduction(owner=None, reads=self.reads(expr), expr=expr)

    # -- the request -----------------------------------------------------------

    def inline_column(self, alias: str) -> str:
        """The column of an inline expression: its alias, unless that names a stored measure.

        Names compare without case: backends such as DuckDB resolve quoted
        names regardless of case, so ``__BSL_OUT_X`` would clash with
        ``__bsl_out_x``.
        """
        stored = {name.casefold() for name in (*self.base, *self.stored_calcs)}
        if not self.names_stored(alias) and alias.casefold() not in stored:
            return alias
        taken = {name.casefold() for name in self.in_use()}
        column = _RESERVED_PREFIX + re.sub(r"[^0-9A-Za-z_]", "_", alias)
        while column.casefold() in taken:
            column += "_"
        return column

    def inline(self, alias: str, fn) -> str:
        column = self.inline_column(alias)
        scope = MeasureScope(
            _tbl=self.joined,
            _known=tuple(self.known()),
            _prefer_known=tuple(self.local),
        )
        kind, value = _classify_measure(fn, scope, alias, namespace=(self.leaves, self.dims))
        if kind == "calc":
            self.calcs[column] = self.lift(column, value, home=None, joined_rows=True)
        else:
            expr = value(JoinScope(self.joined, self.leaves, self.joined, dims=self.dims))
            if _is_ibis_value(expr):
                self.reductions[column] = self.on_joined_rows(expr)
            else:
                self.reductions[column] = Reduction(owner=None, reads=frozenset(), measure=value)
        if column == alias:
            self.local.append(alias)
        return column

    def build(self, aggs) -> OwnerPlan:
        self.requested = frozenset(aggs)
        outputs: dict[str, str] = {}
        for alias, wrapped in aggs.items():
            fn = _unwrap(wrapped)
            ref = _detect_bare_name_lambda(fn)
            stored = (
                _resolve_short_name(ref, self.base, self.stored_calcs) if ref is not None else None
            )
            if stored is not None:
                self.need(stored)
                outputs[alias] = stored
            else:
                outputs[alias] = self.inline(alias, fn)
        return OwnerPlan(
            joined=self.joined,
            lineage=self.lineage,
            leaves=self.leaves,
            reductions=self.reductions,
            calcs=self.calcs,
            outputs=outputs,
            keys=self.keys,
        )


def build_owner_plan(op, join_op, all_roots) -> OwnerPlan:
    """Resolve every requested name of aggregate ``op`` over ``join_op``."""
    return _PlanBuilder(op, join_op, all_roots).build(op.aggs)
