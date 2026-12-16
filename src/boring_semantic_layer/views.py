"""First-class semantic views: SemanticView, BoundSemanticView, and CREATE VIEW SQL export."""

from __future__ import annotations

import importlib
from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import Any

import ibis
from attrs import evolve, field, frozen
from ibis.common.collections import FrozenDict

from .errors import DefinitionError, QueryError
from .nested_compile import get_ibis_module
from .ops import (
    SemanticAggregateOp,
    SemanticFilterOp,
    SemanticGroupByOp,
    SemanticIndexOp,
    SemanticJoinOp,
    SemanticLimitOp,
    SemanticOrderByOp,
    SemanticProjectOp,
    SemanticTableOp,
    SemanticUnnestOp,
    _CallableWrapper,
    _is_deferred,
    _normalize_to_name,
    _rebind_to_canonical_backend,
    _unwrap,
)
from .ops._values import _ensure_wrapped

_UNSET = object()


def _freeze_value(val: Any) -> Any:
    """Recursively convert nested containers/callables into hashable equivalents."""
    if isinstance(val, _CallableWrapper):
        return val
    if callable(val) or _is_deferred(val):
        return _ensure_wrapped(val)
    if isinstance(val, FrozenDict):
        return FrozenDict({k: _freeze_value(v) for k, v in val.items()})
    if isinstance(val, Mapping):
        return FrozenDict({k: _freeze_value(v) for k, v in val.items()})
    if isinstance(val, (list, tuple)):
        return tuple(_freeze_value(v) for v in val)
    if isinstance(val, set):
        return frozenset(_freeze_value(v) for v in val)
    return val


def _unfreeze_value(val: Any) -> Any:
    """Convert frozen containers/_CallableWrapper back to plain Python objects."""
    if isinstance(val, _CallableWrapper):
        return val.unwrap
    if isinstance(val, (FrozenDict, Mapping)):
        return {k: _unfreeze_value(v) for k, v in val.items()}
    if isinstance(val, tuple):
        return [_unfreeze_value(v) for v in val]
    return val


def _to_json_safe(val: Any) -> Any:
    """Convert a frozen field value to a JSON-serializable structure."""
    if isinstance(val, _CallableWrapper):
        inner = val.unwrap
        name = getattr(inner, "__name__", None)
        return f"<callable:{name}>" if name else "<callable>"
    if callable(val) or _is_deferred(val):
        name = getattr(val, "__name__", None)
        return f"<callable:{name}>" if name else "<callable>"
    if isinstance(val, (FrozenDict, Mapping)):
        return {str(k): _to_json_safe(v) for k, v in val.items()}
    if isinstance(val, (list, tuple)):
        return [_to_json_safe(v) for v in val]
    return val


def _to_str_tuple(val: Any) -> tuple[str, ...]:
    if val is None:
        return ()
    if isinstance(val, str):
        return (val,)
    return tuple(_normalize_to_name(v) for v in val)


def _to_frozen_tuple(val: Any) -> tuple[Any, ...]:
    if val is None:
        return ()
    return tuple(_freeze_value(v) for v in val)


def _to_order_tuple(val: Any) -> tuple[Any, ...]:
    if val is None:
        return ()
    result = []
    for item in val:
        if isinstance(item, (list, tuple)) and len(item) == 2 and isinstance(item[0], str):
            result.append((item[0], str(item[1])))
        elif isinstance(item, str):
            result.append(item)
        else:
            result.append(_freeze_value(item))
    return tuple(result)


def _to_frozen_dict(val: Any) -> FrozenDict[str, Any]:
    if val is None:
        return FrozenDict()
    if isinstance(val, FrozenDict):
        return FrozenDict({k: _freeze_value(v) for k, v in val.items()})
    if isinstance(val, Mapping):
        return FrozenDict({k: _freeze_value(v) for k, v in val.items()})
    raise DefinitionError(f"Expected a mapping, got {type(val).__name__}")


def _wrap_optional_callable(val: Any) -> _CallableWrapper | None:
    if val is None:
        return None
    if isinstance(val, _CallableWrapper):
        return val
    if callable(val) or _is_deferred(val):
        return _ensure_wrapped(val)
    raise DefinitionError(
        f"SemanticView 'expr' must be a callable or Deferred, got {type(val).__name__}"
    )


def _dedupe_extend(existing: Sequence[str], additions: Iterable[str]) -> tuple[str, ...]:
    seen = set(existing)
    out = list(existing)
    for item in additions:
        name = _normalize_to_name(item)
        if name not in seen:
            seen.add(name)
            out.append(name)
    return tuple(out)


@frozen(kw_only=True, slots=True)
class SemanticView:
    """A named, reusable semantic query definition or callable view.

    Can be defined either declaratively (using ``dimensions``, ``measures``,
    ``filters``, ``having``, ``order_by``, ``limit``, ``time_grain``,
    ``time_grains``, ``time_range``) or procedurally via ``expr`` (a callable
    taking a ``SemanticTable`` and returning a derived ``SemanticTable``).
    """

    dimensions: tuple[str, ...] = field(default=(), converter=_to_str_tuple)
    measures: tuple[str, ...] = field(default=(), converter=_to_str_tuple)
    filters: tuple[Any, ...] = field(default=(), converter=_to_frozen_tuple)
    having: tuple[Any, ...] = field(default=(), converter=_to_frozen_tuple)
    order_by: tuple[Any, ...] = field(default=(), converter=_to_order_tuple)
    limit: int | None = None
    time_grain: str | None = None
    time_grains: FrozenDict[str, str] = field(factory=FrozenDict, converter=_to_frozen_dict)
    time_range: FrozenDict[str, str] = field(factory=FrozenDict, converter=_to_frozen_dict)
    expr: _CallableWrapper | None = field(default=None, converter=_wrap_optional_callable)
    description: str | None = None
    metadata: FrozenDict[str, Any] = field(
        factory=FrozenDict, converter=_to_frozen_dict, eq=False, hash=False
    )
    # Set by _with_prefix() when a join inherits this view and parts of it
    # can't be re-scoped: (originating model name, names of those parts).
    _unscoped: tuple[Any, ...] = field(default=(), alias="_unscoped", eq=False, repr=False)

    def __attrs_post_init__(self) -> None:
        has_declarative = any(
            (
                bool(self.dimensions),
                bool(self.measures),
                bool(self.filters),
                bool(self.having),
                bool(self.order_by),
                self.limit is not None,
                self.time_grain is not None,
                bool(self.time_grains),
                bool(self.time_range),
            )
        )
        if self.expr is not None and has_declarative:
            raise DefinitionError(
                "SemanticView cannot combine 'expr' with declarative fields "
                "(dimensions, measures, filters, having, order_by, limit, "
                "time_grain, time_grains, time_range)."
            )
        if self.expr is None and not has_declarative:
            raise DefinitionError(
                "SemanticView cannot be empty: provide either 'expr' or at least one "
                "declarative field (dimensions, measures, filters, having, order_by, "
                "limit, time_grain, time_grains, time_range)."
            )
        if self.time_grain is not None and self.time_grains:
            raise DefinitionError(
                "SemanticView cannot specify both 'time_grain' and 'time_grains'."
            )
        if self.limit is not None and (isinstance(self.limit, bool) or self.limit < 0):
            raise DefinitionError(
                f"SemanticView 'limit' must be a non-negative integer, got {self.limit!r}"
            )

    def to_json(self) -> dict[str, Any]:
        result: dict[str, Any] = {}
        if self.description is not None:
            result["description"] = self.description
        if self.expr is not None:
            result["type"] = "callable"
        else:
            if self.dimensions:
                result["dimensions"] = list(self.dimensions)
            if self.measures:
                result["measures"] = list(self.measures)
            if self.filters:
                result["filters"] = _to_json_safe(self.filters)
            if self.having:
                result["having"] = _to_json_safe(self.having)
            if self.order_by:
                result["order_by"] = _to_json_safe(self.order_by)
            if self.limit is not None:
                result["limit"] = self.limit
            if self.time_grain is not None:
                result["time_grain"] = self.time_grain
            if self.time_grains:
                result["time_grains"] = dict(self.time_grains)
            if self.time_range:
                result["time_range"] = dict(self.time_range)
        if self.metadata:
            result["metadata"] = _to_json_safe(self.metadata)
        return result

    def __hash__(self) -> int:
        return hash(
            (
                self.dimensions,
                self.measures,
                self.filters,
                self.having,
                self.order_by,
                self.limit,
                self.time_grain,
                self.time_grains,
                self.time_range,
                self.expr,
                self.description,
            )
        )

    def _with_prefix(self, prefix: str | None) -> SemanticView:
        """Re-scope a view that a join inherits from model ``prefix``.

        Field names, dict filters and string order keys gain the prefix.
        Callables, Deferreds and string expressions can't be re-scoped: on
        the join they would read unprefixed names from the joined table,
        where another model's column of the same name can win. They are
        recorded in ``_unscoped``, and binding the view raises. A model
        without a name (``prefix`` None) gives no prefix at all: the whole
        view is recorded as ``(None, ())``.
        """
        if self._unscoped:
            return self
        if prefix is None:
            return evolve(self, _unscoped=(None, ()))
        unscoped = _unscoped_parts(self)
        view = self
        if self.expr is None:
            view = evolve(
                self,
                dimensions=tuple(_prefix_field(d, prefix) for d in self.dimensions),
                measures=tuple(_prefix_field(m, prefix) for m in self.measures),
                filters=tuple(_prefix_filter_spec(f, prefix) for f in self.filters),
                having=tuple(_prefix_filter_spec(h, prefix) for h in self.having),
                order_by=tuple(_prefix_order_item(o, prefix) for o in self.order_by),
                time_grains=FrozenDict(
                    {_prefix_field(k, prefix): v for k, v in self.time_grains.items()}
                ),
            )
        return evolve(view, _unscoped=(prefix, unscoped)) if unscoped else view


def _unscoped_parts(view: SemanticView) -> tuple[str, ...]:
    """Name the parts of ``view`` that ``_with_prefix()`` can't re-scope."""
    if view.expr is not None:
        return ("expr",)
    parts = [f"filters[{i}]" for i, f in enumerate(view.filters) if not isinstance(f, Mapping)]
    parts += [f"having[{i}]" for i, h in enumerate(view.having) if not isinstance(h, Mapping)]
    parts += [f"order_by[{i}]" for i, o in enumerate(view.order_by) if not _is_simple_order_key(o)]
    return tuple(parts)


def _prefix_field(name: str, prefix: str) -> str:
    return name if "." in name else f"{prefix}.{name}"


def _prefix_filter_spec(spec: Any, prefix: str) -> Any:
    if isinstance(spec, (FrozenDict, Mapping)):
        updated = dict(spec)
        if "conditions" in updated and isinstance(updated["conditions"], (list, tuple)):
            updated["conditions"] = tuple(
                _prefix_filter_spec(c, prefix) for c in updated["conditions"]
            )
        if "field" in updated and isinstance(updated["field"], str):
            updated["field"] = _prefix_field(updated["field"], prefix)
        return FrozenDict(updated)
    return spec


def _prefix_order_item(item: Any, prefix: str) -> Any:
    if isinstance(item, str):
        return _prefix_field(item, prefix)
    if isinstance(item, tuple) and len(item) == 2 and isinstance(item[0], str):
        return (_prefix_field(item[0], prefix), item[1])
    return item


def _create_view(val: SemanticView | Mapping[str, Any] | Callable) -> SemanticView:
    """Coerce a SemanticView, dict/Mapping, or callable into a SemanticView."""
    if isinstance(val, SemanticView):
        return val
    if isinstance(val, Mapping):
        try:
            return SemanticView(**val)
        except TypeError as exc:
            raise DefinitionError(f"Invalid SemanticView specification: {exc}") from exc
    if callable(val) or _is_deferred(val):
        return SemanticView(expr=val)
    raise DefinitionError(
        f"View definition must be a SemanticView, Mapping, or callable, got {type(val).__name__}"
    )


def _normalize_order_key_for_op(key: Any) -> Any:
    """Convert a view order_by spec into an argument accepted by SemanticTable.order_by()."""
    key = _unwrap(key)
    if isinstance(key, tuple) and len(key) == 2 and isinstance(key[0], str):
        field_name, direction = key
        norm_dir = direction.lower()
        if norm_dir in ("desc", "descending"):
            return ibis.desc(field_name)
        if norm_dir in ("asc", "ascending"):
            return field_name
        raise QueryError(
            f"Invalid order_by direction {direction!r} for field {field_name!r}. "
            "Valid directions: 'asc', 'ascending', 'desc', 'descending'"
        )
    return key


def _is_simple_order_key(key: Any) -> bool:
    return isinstance(key, str) or (
        isinstance(key, tuple)
        and len(key) == 2
        and isinstance(key[0], str)
        and isinstance(key[1], str)
    )


def _all_simple_order_keys(keys: Sequence[Any]) -> bool:
    return all(_is_simple_order_key(k) for k in keys)


def _step_name(op: Any) -> str:
    return ".limit()" if isinstance(op, SemanticLimitOp) else ".order_by()"


def _limit_below(op: Any) -> Any:
    """Return the first SemanticLimitOp between ``op`` and its aggregation, if any."""
    while op is not None and not isinstance(op, SemanticAggregateOp):
        if isinstance(op, SemanticLimitOp):
            return op
        op = getattr(op, "source", None)
    return None


def _check_refinable_chain(name: str, base: Any, chain: Sequence[Any], overrides: bool) -> None:
    """Refuse refinements a callable view's chain can't take without changing its rows.

    HAVING goes right below the trailing order_by/limit steps, so a limit
    under them (e.g. ``.limit(5).mutate(...)``) would filter after the limit.
    An order_by/limit override replaces the trailing steps, which is faithful
    only when they read ``.order_by(...)* .limit(n)?``.
    """
    if _limit_below(base) is not None:
        raise QueryError(
            f"Cannot refine callable view {name!r} with having, order_by or limit: "
            "it applies a .limit() before its last step, so the refinement would act "
            "on the limited rows. End the callable with its .order_by(...).limit(...)."
        )
    limits = [i for i, step in enumerate(chain) if isinstance(step, SemanticLimitOp)]
    if overrides and (len(limits) > 1 or (limits and limits[0] != len(chain) - 1)):
        steps = "".join(_step_name(step) for step in chain)
        raise QueryError(
            f"Cannot override order_by or limit on callable view {name!r}: it ends "
            f"with {steps}, which has no single trailing .order_by(...).limit(n) to "
            "replace. End the callable with at most one .limit(), after its .order_by()."
        )


def _reject_measure_filter(spec: Any, source: Any, query_mod: Any) -> None:
    """Point a dict ``.filter()`` on a measure (not a column) at ``.having()``."""
    raw = spec.filter if isinstance(spec, query_mod.Filter) else spec
    if not isinstance(raw, dict):
        return
    measures = set(source.get_measures()) | set(source.get_calculated_measures())
    dims = set(source.get_dimensions())
    physical = set(source.to_untagged().columns)
    model_name = getattr(source, "name", None)
    for field_name in query_mod._extract_filter_fields(raw):
        name = query_mod._normalize_field_name(field_name, measures | dims, model_name)
        if name in measures and name not in dims and name.rsplit(".", 1)[-1] not in physical:
            raise QueryError(
                f"Cannot .filter() on measure {name!r}: a bound view's .filter() runs "
                "before aggregation. Use .having() to filter on a measure."
            )


_SEMANTIC_OPS = (
    SemanticTableOp,
    SemanticJoinOp,
    SemanticFilterOp,
    SemanticProjectOp,
    SemanticGroupByOp,
    SemanticAggregateOp,
    SemanticUnnestOp,
    SemanticOrderByOp,
    SemanticLimitOp,
    SemanticIndexOp,
)


def _callable_view_query(name: str, res: Any) -> Any:
    """Check that callable view ``name`` returned a semantic query.

    A semantic op (``t.index(...)``, ``t.op()``) is wrapped in its
    expression class. Then the guard ``.execute()`` runs refuses a definition
    (a model, a filter-only chain): exported as DDL, it would publish the
    raw table with every undeclared column.
    """
    expr_mod = importlib.import_module("boring_semantic_layer.expr")
    if isinstance(res, _SEMANTIC_OPS):
        res = expr_mod._wrap_semantic_op(res)
    if not isinstance(res, expr_mod.SemanticTable):
        raise QueryError(
            f"Callable view {name!r} must return a semantic table expression, such "
            f"as t.group_by(...).aggregate(...), got {type(res).__name__}."
        )
    expr_mod._ensure_executable(res)
    return res


def _replay_step(expr: Any, step: Any) -> Any:
    """Re-apply a peeled order_by/limit step to ``expr``."""
    if isinstance(step, SemanticLimitOp):
        return expr.limit(step.n, offset=step.offset)
    return expr.order_by(*(_unwrap(k) for k in step.keys))


@frozen(slots=True)
class BoundSemanticView:
    """A ``SemanticView`` bound to a ``SemanticTable``, supporting immutable refinement and execution."""

    source: Any
    name: str
    spec: SemanticView
    _extra_filters: tuple[Any, ...] = ()
    _extra_having: tuple[Any, ...] = ()
    _order_by_override: Any = _UNSET
    _limit_override: Any = _UNSET
    _dimensions_override: tuple[str, ...] | None = None
    _measures_override: tuple[str, ...] | None = None
    _time_grain_override: str | None = None
    _time_grains_override: FrozenDict[str, str] | None = None
    _time_range_override: FrozenDict[str, str] | None = None

    def __attrs_post_init__(self) -> None:
        if self.spec._unscoped:
            prefix, parts = self.spec._unscoped
            if prefix is None:
                raise QueryError(
                    f"View {self.name!r} is inherited through a join from a model without "
                    "a name, so the join can't re-scope it to that model: it would read "
                    "unprefixed names from the joined table, where another model's column "
                    "of the same name can win. Name the model (to_semantic_table(table, "
                    f"name=...)) to inherit it as '<name>.{self.name}', or define the view "
                    "on the join instead, with prefixed names."
                )
            raise QueryError(
                f"View {self.name!r} is inherited from model {prefix!r} through a join, "
                f"and its {', '.join(parts)} can't be re-scoped to {prefix!r}: a "
                "callable, Deferred or string expression would read unprefixed names "
                "from the joined table, where another model's column of the same name "
                "can win. Inherited views re-scope field names, dict filters and string "
                "order keys only. Define this view on the join instead, with prefixed "
                f"names ('{prefix}.<field>', or t.{prefix}.<field> in a lambda)."
            )

    @property
    def description(self) -> str | None:
        return self.spec.description

    @property
    def json_definition(self) -> dict[str, Any]:
        return self.spec.to_json()

    @property
    def dimensions(self) -> tuple[str, ...]:
        if self._dimensions_override is not None:
            return self._dimensions_override
        return self.spec.dimensions

    @property
    def measures(self) -> tuple[str, ...]:
        if self._measures_override is not None:
            return self._measures_override
        return self.spec.measures

    @property
    def schema(self):
        return self.to_query().schema

    def _replace(self, **changes: Any) -> BoundSemanticView:
        return evolve(self, **{k.lstrip("_"): v for k, v in changes.items()})

    def _ensure_declarative(self, feature: str) -> None:
        if self.spec.expr is not None:
            raise QueryError(
                f"Cannot refine {feature!r} on callable view {self.name!r}: "
                "callable views only support pre-agg filters, having, order_by, and limit."
            )

    def filter(self, *preds: Any) -> BoundSemanticView:
        """Append pre-aggregation filter predicates."""
        frozen_preds = tuple(_freeze_value(p) for p in preds)
        return self._replace(_extra_filters=(*self._extra_filters, *frozen_preds))

    def having(self, *preds: Any) -> BoundSemanticView:
        """Append post-aggregation (HAVING) filter predicates."""
        frozen_preds = tuple(_freeze_value(p) for p in preds)
        return self._replace(_extra_having=(*self._extra_having, *frozen_preds))

    def order_by(self, *keys: Any) -> BoundSemanticView:
        """Replace the view's ordering."""
        return self._replace(_order_by_override=_to_order_tuple(keys))

    def limit(self, n: int | None) -> BoundSemanticView:
        """Replace (or clear with ``None``) the view's row limit."""
        if n is not None and (isinstance(n, bool) or n < 0):
            raise QueryError(f"limit must be a non-negative integer or None, got {n!r}")
        return self._replace(_limit_override=n)

    def group_by(self, *keys: str | Any) -> BoundSemanticView:
        """Extend the view's grouping dimensions."""
        self._ensure_declarative("dimensions")
        flat: list[str] = []
        for k in keys:
            if isinstance(k, (list, tuple)):
                flat.extend(_normalize_to_name(item) for item in k)
            else:
                flat.append(_normalize_to_name(k))
        new_dims = _dedupe_extend(self.dimensions, flat)
        return self._replace(_dimensions_override=new_dims)

    def aggregate(self, *measure_names: str, **aliased: Any) -> BoundSemanticView:
        """Extend the view's measures."""
        self._ensure_declarative("measures")
        if aliased:
            raise QueryError(
                "Aliased measures are not supported on BoundSemanticView.aggregate(); "
                "pass declared measure names."
            )
        new_meas = _dedupe_extend(self.measures, measure_names)
        return self._replace(_measures_override=new_meas)

    agg = aggregate

    def refine(
        self,
        *,
        filters: Sequence[Any] | None = None,
        having: Sequence[Any] | None = None,
        time_range: Mapping[str, str] | None = None,
        time_grain: str | None = None,
        time_grains: Mapping[str, str] | None = None,
        dimensions: Sequence[str] | None = None,
        add_dimensions: Sequence[str] | None = None,
        measures: Sequence[str] | None = None,
        add_measures: Sequence[str] | None = None,
        order_by: Sequence[Any] | None = None,
        limit: Any = _UNSET,
    ) -> BoundSemanticView:
        """Return a new BoundSemanticView with refined query parameters."""
        if self.spec.expr is not None:
            for feat, val in (
                ("dimensions", dimensions),
                ("dimensions", add_dimensions),
                ("measures", measures),
                ("measures", add_measures),
                ("time_range", time_range),
                ("time_grain", time_grain),
                ("time_grains", time_grains),
            ):
                if val is not None:
                    self._ensure_declarative(feat)

        if time_grain is not None and time_grains is not None:
            raise QueryError("Cannot specify both 'time_grain' and 'time_grains'.")

        changes: dict[str, Any] = {}
        if filters is not None:
            changes["_extra_filters"] = (
                *self._extra_filters,
                *(_freeze_value(f) for f in filters),
            )
        if having is not None:
            changes["_extra_having"] = (
                *self._extra_having,
                *(_freeze_value(h) for h in having),
            )
        dims = _to_str_tuple(dimensions) if dimensions is not None else self.dimensions
        if add_dimensions is not None:
            dims = _dedupe_extend(dims, add_dimensions)
        if dimensions is not None or add_dimensions is not None:
            changes["_dimensions_override"] = dims

        meas = _to_str_tuple(measures) if measures is not None else self.measures
        if add_measures is not None:
            meas = _dedupe_extend(meas, add_measures)
        if measures is not None or add_measures is not None:
            changes["_measures_override"] = meas

        if time_range is not None:
            changes["_time_range_override"] = _to_frozen_dict(time_range)
        if time_grain is not None:
            changes["_time_grain_override"] = time_grain
            changes["_time_grains_override"] = FrozenDict()
        if time_grains is not None:
            changes["_time_grains_override"] = _to_frozen_dict(time_grains)
            changes["_time_grain_override"] = None
        if order_by is not None:
            changes["_order_by_override"] = _to_order_tuple(order_by)
        if limit is not _UNSET:
            if limit is not None and (isinstance(limit, bool) or limit < 0):
                raise QueryError(f"limit must be a non-negative integer or None, got {limit!r}")
            changes["_limit_override"] = limit

        return self._replace(**changes)

    def to_query(self):
        """Compile this view (with all refinements) into a SemanticTable expression."""
        query_mod = importlib.import_module("boring_semantic_layer.query")
        _normalize_filter = query_mod._normalize_filter
        _normalize_post_agg_filter = query_mod._normalize_post_agg_filter

        # .filter() predicates always run on the source, before aggregation:
        # query(filters=...) would route a dict naming a measure to HAVING.
        filtered_source = self.source
        for pred in self._extra_filters:
            spec = _unfreeze_value(pred)
            _reject_measure_filter(spec, self.source, query_mod)
            filtered_source = filtered_source.filter(_normalize_filter(spec))

        if self.spec.expr is not None:
            fn_view = _unwrap(self.spec.expr)
            res = (
                fn_view.resolve(filtered_source)
                if _is_deferred(fn_view)
                else fn_view(filtered_source)
            )
            res = _callable_view_query(self.name, res)

            overrides = self._order_by_override is not _UNSET or self._limit_override is not _UNSET
            if not (self._extra_having or overrides):
                return res

            # Peel the trailing order_by/limit steps (innermost first), insert
            # HAVING below them, then rebuild without reordering any step.
            chain: list[Any] = []
            op = res.op()
            while isinstance(op, (SemanticLimitOp, SemanticOrderByOp)):
                chain.insert(0, op)
                op = op.source
            _check_refinable_chain(self.name, op, chain, overrides)
            base_expr = self.source._from_op(op)

            if self._extra_having:
                model_name = getattr(self.source, "name", None)
                known_dims = set(self.source.get_dimensions())
                known_meas = set(self.source.get_measures()) | set(
                    self.source.get_calculated_measures()
                )
                known_fields = known_dims | known_meas
                for h_spec in self._extra_having:
                    h_fn = _normalize_post_agg_filter(
                        _unfreeze_value(h_spec), known_fields, model_name
                    )
                    base_expr = base_expr.filter(h_fn)

            if not overrides:
                for step in chain:
                    base_expr = _replay_step(base_expr, step)
                return base_expr

            # _check_refinable_chain() ensured the chain is order_by* limit?.
            last_limit = chain[-1] if chain and isinstance(chain[-1], SemanticLimitOp) else None
            if self._order_by_override is not _UNSET:
                if self._order_by_override:
                    order_keys = [_normalize_order_key_for_op(k) for k in self._order_by_override]
                    base_expr = base_expr.order_by(*order_keys)
            else:
                for step in chain:
                    if isinstance(step, SemanticOrderByOp):
                        base_expr = _replay_step(base_expr, step)

            if self._limit_override is _UNSET:
                if last_limit is not None:
                    base_expr = _replay_step(base_expr, last_limit)
            elif self._limit_override is not None:
                offset = last_limit.offset if last_limit is not None else 0
                base_expr = base_expr.limit(self._limit_override, offset=offset)
            elif last_limit is not None and last_limit.offset:
                raise QueryError(
                    f"Cannot clear the limit of callable view {self.name!r}: it ends with "
                    f".limit({last_limit.n}, offset={last_limit.offset}), and an offset "
                    "needs a limit. Pass a row count to .limit() instead."
                )

            return base_expr

        # Declarative view
        dims = list(self.dimensions)
        meas = list(self.measures)
        all_filters = [_unfreeze_value(f) for f in self.spec.filters]
        all_having = [_unfreeze_value(h) for h in (*self.spec.having, *self._extra_having)]

        eff_time_range = (
            dict(self._time_range_override)
            if self._time_range_override is not None
            else (dict(self.spec.time_range) if self.spec.time_range else None)
        )

        if self._time_grains_override is not None:
            eff_time_grains = dict(self._time_grains_override) or None
            eff_time_grain = self._time_grain_override
        elif self._time_grain_override is not None:
            eff_time_grain = self._time_grain_override
            eff_time_grains = None
        else:
            eff_time_grain = self.spec.time_grain
            eff_time_grains = dict(self.spec.time_grains) if self.spec.time_grains else None

        eff_order_by = (
            self._order_by_override if self._order_by_override is not _UNSET else self.spec.order_by
        )
        eff_limit = self._limit_override if self._limit_override is not _UNSET else self.spec.limit

        simple_order = _all_simple_order_keys(eff_order_by)
        query_order_by = (
            [(k, "asc") if isinstance(k, str) else k for k in eff_order_by]
            if (eff_order_by and simple_order)
            else None
        )

        res = filtered_source.query(
            dimensions=dims or None,
            measures=meas or None,
            filters=all_filters or None,
            having=all_having or None,
            order_by=query_order_by,
            limit=eff_limit if simple_order else None,
            time_grain=eff_time_grain,
            time_grains=eff_time_grains,
            time_range=eff_time_range,
        )

        if eff_order_by and not simple_order:
            order_keys = [_normalize_order_key_for_op(k) for k in eff_order_by]
            res = res.order_by(*order_keys)
            if eff_limit is not None:
                res = res.limit(eff_limit)

        return res

    # Delegated execution & export methods
    def to_untagged(self):
        return self.to_query().to_untagged()

    def execute(self, **kwargs):
        return self.to_query().execute(**kwargs)

    def to_pandas(self, **kwargs):
        return self.to_query().to_pandas(**kwargs)

    def to_polars(self, **kwargs):
        return self.to_query().to_polars(**kwargs)

    def to_pyarrow(self, **kwargs):
        return self.to_query().to_pyarrow(**kwargs)

    def sql(self, **kwargs):
        return self.to_query().sql(**kwargs)

    def to_sql(self, **kwargs):
        # Alias of sql(): the underlying table's to_sql() does not exist on
        # xorq-vendored tables.
        return self.sql(**kwargs)

    def compile(self, **kwargs):
        return self.to_query().compile(**kwargs)

    def chart(
        self,
        spec: dict[str, Any] | None = None,
        backend: str = "echarts",
        format: str = "static",
    ):
        return self.to_query().chart(spec=spec, backend=backend, format=format)

    def to_create_view_sql(
        self,
        sql_name: str | None = None,
        *,
        dialect: str | None = None,
        or_replace: bool = False,
    ) -> str:
        """Render a CREATE VIEW DDL statement for this bound view."""
        return render_create_view_sql(
            self,
            view_name=self.name if sql_name is None else sql_name,
            dialect=dialect,
            or_replace=or_replace,
        )

    def __repr__(self) -> str:
        return f"BoundSemanticView(name={self.name!r}, spec={self.spec!r})"


def _quote_ident(ident: str, dialect: str) -> str:
    if dialect == "bigquery":
        # GoogleSQL quoted identifiers take string-literal escapes, not doubling.
        escaped = ident.replace("\\", "\\\\").replace("`", "\\`")
        return f"`{escaped}`"
    if dialect in ("databricks", "spark", "mysql"):
        escaped = ident.replace("`", "``")
        return f"`{escaped}`"
    escaped = ident.replace('"', '""')
    return f'"{escaped}"'


def _quote_qualified_name(name: str, dialect: str) -> str:
    parts = name.split(".")
    if not name or any(not p for p in parts):
        raise ValueError(f"Invalid view name: {name!r}")
    return ".".join(_quote_ident(part, dialect) for part in parts)


def _escape_sql_str(value: str, dialect: str) -> str:
    if dialect in ("bigquery", "databricks", "spark", "mysql"):
        # BigQuery rejects '' and raw newlines in a quoted string, and Spark
        # reads 'a''b' as two adjacent literals ("ab"): use backslash escapes.
        escaped = value.replace("\\", "\\\\").replace("'", "\\'")
        return escaped.replace("\n", "\\n").replace("\r", "\\r")
    if dialect == "snowflake":
        return value.replace("\\", "\\\\").replace("'", "''")
    return value.replace("'", "''")


def _canonical_dialect(name: str) -> str:
    d = name.lower()
    if d == "postgresql":
        return "postgres"
    if d in ("pyspark", "spark2"):
        return "spark"
    return d


def _backend_dialect(expr: Any) -> str | None:
    """The dialect of the backend ``expr`` is bound to, or None when unbound."""
    try:
        untagged = expr.to_untagged() if hasattr(expr, "to_untagged") else expr
        backend = untagged._find_backend(use_default=False)
    except Exception:
        return None
    name = getattr(backend, "name", None) if backend is not None else None
    return _canonical_dialect(name) if name else None


def _normalize_dialect(dialect: str | None, expr: Any) -> str:
    if dialect is not None:
        return _canonical_dialect(dialect)
    return _backend_dialect(expr) or "duckdb"


def _qualified_tables(expr: Any) -> list[str]:
    """The physical tables ``expr`` reads under a catalog or database qualifier."""
    names = set()
    for node in expr.op().find(lambda n: getattr(n, "namespace", None) is not None):
        ns = node.namespace
        if ns.catalog or ns.database:
            names.add(".".join(p for p in (ns.catalog, ns.database, node.name) if p))
    return sorted(names)


def _collect_column_descriptions(
    source: Any,
    output_columns: Sequence[str],
    overrides: Mapping[str, str] | None = None,
) -> dict[str, str]:
    descriptions: dict[str, str] = {}
    if source is not None:
        dims = source.get_dimensions() if hasattr(source, "get_dimensions") else {}
        meas = source.get_measures() if hasattr(source, "get_measures") else {}
        calc = (
            source.get_calculated_measures() if hasattr(source, "get_calculated_measures") else {}
        )
        field_sources = (dims, meas, calc)
        for col in output_columns:
            for mapping in field_sources:
                if col in mapping:
                    desc = getattr(mapping[col], "description", None)
                    if desc:
                        descriptions[col] = desc
                    break
    if overrides:
        for col, desc in overrides.items():
            if desc:
                descriptions[col] = desc
    return descriptions


def render_create_view_sql(
    target: BoundSemanticView | Any,
    view_name: str | None = None,
    *,
    dialect: str | None = None,
    or_replace: bool = False,
    description: str | None = None,
    column_descriptions: Mapping[str, str] | None = None,
) -> str:
    """Render a multi-dialect ``CREATE VIEW`` DDL statement with semantic comments.

    Supports ``duckdb`` / ``postgres`` (``COMMENT ON VIEW`` / ``COMMENT ON COLUMN``),
    ``bigquery`` (``OPTIONS(description=...)``), ``snowflake`` / ``databricks`` / ``spark``
    (inline ``COMMENT`` clauses), and ``sqlite`` / fallback (header ``--`` comments).

    ``dialect`` defaults to the model's backend. Another dialect needs table
    names that dialect can resolve: a model bound to a connection reads
    catalog-qualified tables (DuckDB's ``"memory"."main"."flights"``), so
    exporting it to another dialect raises ``ValueError``. Build the model
    over an unbound ``ibis.table(schema, name=...)`` for portable DDL.
    """
    if isinstance(target, BoundSemanticView):
        query_expr = target.to_query()
        source = target.source
        eff_name = target.name if view_name is None else view_name
        eff_desc = description if description is not None else target.description
    else:
        if isinstance(target, _SEMANTIC_OPS):
            # A bare op (``model.op()``) must meet the same guard as its expression.
            target = importlib.import_module("boring_semantic_layer.expr")._wrap_semantic_op(target)
        query_expr = target
        source = target
        eff_name = (
            (getattr(target, "name", None) or "semantic_view") if view_name is None else view_name
        )
        eff_desc = description if description is not None else getattr(target, "description", None)

    # The same guard as .sql()/.execute(): exporting a definition (a raw
    # model, a filter-only or unaggregated chain) would publish the raw table.
    expr_mod = importlib.import_module("boring_semantic_layer.expr")
    if isinstance(query_expr, expr_mod.SemanticTable):
        expr_mod._ensure_executable(query_expr)

    eff_dialect = _normalize_dialect(dialect, query_expr)
    untagged = query_expr.to_untagged() if hasattr(query_expr, "to_untagged") else query_expr
    output_columns = list(getattr(untagged, "columns", ()))
    col_descs = _collect_column_descriptions(source, output_columns, column_descriptions)

    rebound = _rebind_to_canonical_backend(untagged)
    source_dialect = _backend_dialect(query_expr)
    if source_dialect is not None and source_dialect != eff_dialect:
        qualified = _qualified_tables(rebound)
        if qualified:
            raise ValueError(
                f"Cannot export {eff_name!r} as {eff_dialect} DDL: its query reads "
                f"{', '.join(qualified)}, qualified for the model's {source_dialect} "
                f"connection, which a {eff_dialect} database would not resolve. Export "
                f"with dialect={source_dialect!r}, or build the model over an unbound "
                "table (ibis.table(schema, name=...)) for unqualified table names in "
                "any dialect."
            )
    ibis_mod = get_ibis_module(rebound)
    to_sql_dialect = "pyspark" if eff_dialect == "spark" else eff_dialect
    select_sql = str(ibis_mod.to_sql(rebound, dialect=to_sql_dialect)).strip().rstrip(";")
    qualified_view = _quote_qualified_name(eff_name, eff_dialect)
    create_kw = "CREATE OR REPLACE VIEW" if or_replace else "CREATE VIEW"

    if eff_dialect in ("duckdb", "postgres"):
        stmts = [f"{create_kw} {qualified_view} AS\n{select_sql};"]
        if eff_desc:
            stmts.append(
                f"COMMENT ON VIEW {qualified_view} IS '{_escape_sql_str(eff_desc, eff_dialect)}';"
            )
        for col in output_columns:
            if col in col_descs:
                quoted_col = _quote_ident(col, eff_dialect)
                stmts.append(
                    f"COMMENT ON COLUMN {qualified_view}.{quoted_col} "
                    f"IS '{_escape_sql_str(col_descs[col], eff_dialect)}';"
                )
        return "\n".join(stmts)

    if eff_dialect == "bigquery":
        parts = [f"{create_kw} {qualified_view}"]
        if col_descs and output_columns:
            col_lines = []
            for col in output_columns:
                qcol = _quote_ident(col, eff_dialect)
                if col in col_descs:
                    escaped = _escape_sql_str(col_descs[col], eff_dialect)
                    col_lines.append(f"  {qcol} OPTIONS(description='{escaped}')")
                else:
                    col_lines.append(f"  {qcol}")
            parts.append("(\n" + ",\n".join(col_lines) + "\n)")
        if eff_desc:
            parts.append(f"OPTIONS(description='{_escape_sql_str(eff_desc, eff_dialect)}')")
        parts.append(f"AS\n{select_sql};")
        return "\n".join(parts)

    if eff_dialect in ("snowflake", "databricks", "spark"):
        parts = [f"{create_kw} {qualified_view}"]
        if col_descs and output_columns:
            col_lines = []
            for col in output_columns:
                qcol = _quote_ident(col, eff_dialect)
                if col in col_descs:
                    escaped = _escape_sql_str(col_descs[col], eff_dialect)
                    col_lines.append(f"  {qcol} COMMENT '{escaped}'")
                else:
                    col_lines.append(f"  {qcol}")
            parts.append("(\n" + ",\n".join(col_lines) + "\n)")
        if eff_desc:
            escaped_desc = _escape_sql_str(eff_desc, eff_dialect)
            if eff_dialect == "snowflake":
                parts.append(f"COMMENT = '{escaped_desc}'")
            else:
                parts.append(f"COMMENT '{escaped_desc}'")
        parts.append(f"AS\n{select_sql};")
        return "\n".join(parts)

    if eff_dialect == "sqlite" and or_replace:
        raise ValueError("SQLite does not support CREATE OR REPLACE VIEW (or_replace=True).")

    # sqlite / fallback: header comments
    header: list[str] = []
    if eff_desc:
        for line in eff_desc.splitlines():
            header.append(f"-- {line}")
    for col in output_columns:
        if col in col_descs:
            lines = col_descs[col].splitlines() or [""]
            col_label = " ".join(col.splitlines())  # a newline would end the comment
            header.append(f"-- {col_label}: {lines[0]}")
            for extra_line in lines[1:]:
                header.append(f"--   {extra_line}")
    ddl = f"{create_kw} {qualified_view} AS\n{select_sql};"
    if header:
        return "\n".join([*header, ddl])
    return ddl
