"""Value types of the semantic model: Dimension, Measure, CalcMeasure.

Plus the hashability wrapper for user callables and the dimension proxies
their evaluation uses.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterable, Mapping
from difflib import get_close_matches
from typing import Any

from attrs import field, frozen
from ibis.common.deferred import Deferred
from ibis.expr import types as ir


def _is_deferred(expr) -> bool:
    # Duck-type check: works for both ibis and xorq Deferred objects
    return hasattr(expr, "_resolver") and hasattr(expr, "resolve")


@frozen
class _CallableWrapper:
    """Hashable wrapper for Callable and Deferred.

    Both raw callables (lambda) and user Deferred (_.foo) are not hashable
    and cannot be stored in FrozenDict. This wrapper provides hashability
    using identity-based hashing.
    """

    _fn: Any

    def __call__(self, *args, **kwargs):
        return self._fn(*args, **kwargs)

    def __hash__(self):
        # should this be dask.base.tokenize()?
        return hash(id(self._fn))

    @property
    def unwrap(self):
        return self._fn


def _ensure_wrapped(fn: Any) -> _CallableWrapper:
    """Wrap Callable or Deferred for hashability."""
    return fn if isinstance(fn, _CallableWrapper) else _CallableWrapper(fn)


def _reject_bool_resolution(result: Any, source: Any) -> None:
    """Reject expressions that resolved to a Python bool.

    A bool here almost always means a comparison mixed plain-ibis and
    xorq-vendored objects (e.g. ``t.col == ibis.literal(...)`` where ``t``
    is xorq-backed): both ``__eq__`` implementations return
    ``NotImplemented`` for the foreign type, so Python falls back to
    identity comparison and yields a plain ``False``.  Left unchecked, that
    compiles into a constant predicate and silently returns wrong results.
    """
    if isinstance(result, bool):
        raise TypeError(
            f"Expression {source!r} resolved to the Python bool {result!r} "
            "instead of an ibis expression. This usually means a comparison "
            "mixed plain-ibis and xorq-vendored objects (e.g. "
            "`t.col == ibis.literal(...)` against a xorq-backed table). "
            "Compare against plain Python values instead (`t.col == 'AA'`) "
            "or build the literal with the table's own ibis flavor: "
            "`from boring_semantic_layer.nested_compile import get_ibis_module; "
            "get_ibis_module(t).literal(...)`. For a deliberately constant "
            "predicate, return `get_ibis_module(t).literal(True)` rather "
            "than a Python bool."
        )


def _format_column_error(e: AttributeError, table: ir.Table) -> str:
    """Format a helpful error message for missing column errors."""
    # Extract the column name from the error
    match = re.search(r"has no attribute ['\"]([^'\"]+)['\"]", str(e))
    missing_col = match.group(1) if match else "unknown"

    # Get available columns
    available_cols = list(table.columns) if hasattr(table, "columns") else []

    # Build error message
    parts = [f"Dimension expression references non-existent column '{missing_col}'."]

    if len(available_cols) > 20:
        parts.append(f"Table has {len(available_cols)} columns. First 15: {available_cols[:15]}")
    elif available_cols:
        parts.append(f"Available columns: {available_cols}")
    else:
        parts.append(f"No columns available in {type(table).__name__} object")

    # Suggest similar column names
    suggestions = get_close_matches(missing_col, available_cols, n=3, cutoff=0.6)
    if suggestions:
        parts[-1] += f". Did you mean: {suggestions}?"

    # Add helpful tip
    example = suggestions[0] if suggestions else "column_name"
    parts.append(
        f"\n\nTip: Check that your dimension expression uses the correct column name. "
        f"For example: lambda t: t.{example}"
    )

    return " ".join(parts)


class _DimPrefixProxy:
    """Resolves ``proxy.column`` to ``dims["prefix.column"](table)`` or a materialized column."""

    __slots__ = ("_tbl", "_dims", "_prefix")

    def __init__(self, tbl, dims: dict, prefix: str):
        object.__setattr__(self, "_tbl", tbl)
        object.__setattr__(self, "_dims", dims)
        object.__setattr__(self, "_prefix", prefix)

    def _resolve(self, name: str):
        full_name = f"{self._prefix}.{name}"
        # A declared dimension wins over a physical column that another
        # joined model happens to name literally "prefix.name".
        if full_name in self._dims:
            return self._dims[full_name](self._tbl)
        if hasattr(self._tbl, "columns") and full_name in self._tbl.columns:
            return self._tbl[full_name]
        return None

    def __getattr__(self, name: str):
        if name.startswith("_"):
            raise AttributeError(name)
        resolved = self._resolve(name)
        if resolved is not None:
            return resolved
        full_name = f"{self._prefix}.{name}"
        raise AttributeError(
            f"No dimension '{full_name}' found. "
            f"Available dimensions with prefix '{self._prefix}.': "
            f"{[k for k in self._dims if k.startswith(self._prefix + '.')]}"
        )

    def __getitem__(self, name: str):
        resolved = self._resolve(name)
        if resolved is not None:
            return resolved
        full_name = f"{self._prefix}.{name}"
        raise KeyError(f"No dimension '{full_name}' found.")


class _DimensionTableProxy:
    """Proxy that wraps an ibis table to support model-prefix navigation.

    Allows dimension lambdas like ``lambda t: t.flights.carrier`` to work on
    joined tables by resolving ``t.flights.carrier`` through the merged
    dimension map (``dims["flights.carrier"](table)``).
    """

    __slots__ = ("_tbl", "_dims")

    def __init__(self, tbl, dims: dict):
        object.__setattr__(self, "_tbl", tbl)
        object.__setattr__(self, "_dims", dims)

    def __getattr__(self, name: str):
        prefix = f"{name}."
        if any(k.startswith(prefix) for k in self._dims) or (
            hasattr(self._tbl, "columns") and any(c.startswith(prefix) for c in self._tbl.columns)
        ):
            return _DimPrefixProxy(self._tbl, self._dims, name)
        return getattr(self._tbl, name)

    def __getitem__(self, name: str):
        if name in self._dims:
            return self._dims[name](self._tbl)
        return self._tbl[name]

    @property
    def columns(self):
        return self._tbl.columns


class _RootLexicalScope:
    """Lexical scope binding a leaf model's dimensions and measures to its own columns.

    On a joined table, bare references inside a leaf model's ``Dimension``,
    ``Measure``, or ``CalcMeasure`` must resolve strictly against that leaf's
    own raw columns (mapped through join collision aliases like ``_right``)
    and its own declared dimensions — never against another joined model's
    raw columns or dimensions (#315).
    """

    __slots__ = (
        "_allow_prefixed",
        "_blocked_dims",
        "_column_renames",
        "_include_dims_in_columns",
        "_prefix",
        "_raw_column_order",
        "_raw_columns",
        "_resolving",
        "_root_dims",
        "_table",
    )

    def __init__(
        self,
        table: Any,
        raw_columns: Iterable[str],
        root_dims: Mapping[str, Any],
        column_renames: Mapping[str, str] | None = None,
        resolving: tuple[str, ...] = (),
        blocked_dims: frozenset[str] = frozenset(),
        prefix: str | None = None,
        allow_prefixed: bool = False,
        include_dims_in_columns: bool = False,
    ) -> None:
        raw_order = tuple(dict.fromkeys(raw_columns))
        object.__setattr__(self, "_table", table)
        object.__setattr__(self, "_raw_column_order", raw_order)
        object.__setattr__(self, "_raw_columns", frozenset(raw_order))
        object.__setattr__(self, "_root_dims", dict(root_dims))
        object.__setattr__(self, "_column_renames", dict(column_renames or {}))
        object.__setattr__(self, "_resolving", tuple(resolving))
        object.__setattr__(self, "_blocked_dims", frozenset(blocked_dims))
        object.__setattr__(self, "_prefix", prefix)
        object.__setattr__(self, "_allow_prefixed", allow_prefixed)
        object.__setattr__(self, "_include_dims_in_columns", include_dims_in_columns)

    def _get_raw_column(self, col_name: str):
        mapped = self._column_renames.get(col_name, col_name)
        if _is_deferred(self._table):
            return getattr(self._table, mapped) if mapped.isidentifier() else self._table[mapped]
        if hasattr(self._table, "columns"):
            if mapped in self._table.columns:
                return self._table[mapped]
            if col_name in self._table.columns:
                return self._table[col_name]
        return self._table[mapped]

    def _resolve_dim(self, dim_name: str):
        dim_fn = self._root_dims[dim_name]
        child_scope = _RootLexicalScope(
            self._table,
            self._raw_column_order,
            self._root_dims,
            self._column_renames,
            resolving=(*self._resolving, dim_name),
            blocked_dims=self._blocked_dims,
            prefix=self._prefix,
            allow_prefixed=self._allow_prefixed,
            include_dims_in_columns=self._include_dims_in_columns,
        )
        if isinstance(dim_fn, Dimension):
            return dim_fn(child_scope, _dims=self._root_dims)
        if _is_deferred(dim_fn):
            return dim_fn.resolve(child_scope)
        if callable(dim_fn):
            return dim_fn(child_scope)
        return dim_fn

    def _lookup(self, name: str, *, for_item: bool = False):
        local_name = name
        if self._allow_prefixed and self._prefix and name.startswith(f"{self._prefix}."):
            local_name = name.split(".", 1)[1]

        if self._resolving:
            # Raw columns win over same-named dimensions, as on a single
            # model: ``big = t.revenue * 5`` reads the raw ``revenue`` even
            # when a ``revenue`` dimension redefines it.
            if local_name in self._raw_columns:
                return self._get_raw_column(local_name)
            if local_name in self._resolving:
                cycle = " -> ".join([*self._resolving, local_name])
                raise ValueError(f"Circular dimension dependency detected: {cycle}")
            if local_name in self._blocked_dims:
                if for_item:
                    raise KeyError(name)
                raise AttributeError(f"'Table' object has no attribute {name!r}")
            if local_name in self._root_dims:
                return self._resolve_dim(local_name)
        else:
            if local_name in self._raw_columns:
                return self._get_raw_column(local_name)
            if not for_item and local_name not in self._root_dims and hasattr(ir.Table, name):
                return getattr(self._table, name)
            if local_name in self._blocked_dims:
                if for_item:
                    raise KeyError(name)
                raise AttributeError(f"'Table' object has no attribute {name!r}")
            if local_name in self._root_dims:
                return self._resolve_dim(local_name)

        if self._allow_prefixed and self._prefix and not for_item and name == self._prefix:
            return self

        if _is_deferred(self._table):
            if not for_item and hasattr(ir.Table, name):
                return getattr(self._table, name)
            if for_item:
                raise KeyError(name)
            raise AttributeError(f"'Table' object has no attribute {name!r}")

        if hasattr(self._table, "columns") and name in self._table.columns:
            # Never fall through to a foreign column on the joined table.
            if for_item:
                raise KeyError(name)
            raise AttributeError(f"'Table' object has no attribute {name!r}")

        if for_item:
            raise KeyError(name)
        return getattr(self._table, name)

    def __getattr__(self, name: str):
        if name.startswith("__") and name.endswith("__"):
            raise AttributeError(name)
        return self._lookup(name, for_item=False)

    def __getitem__(self, name: str):
        return self._lookup(name, for_item=True)

    @property
    def columns(self):
        if self._include_dims_in_columns or self._allow_prefixed:
            base_cols = list(
                dict.fromkeys(
                    [
                        *self._raw_column_order,
                        *(d for d in self._root_dims if d not in self._blocked_dims),
                    ]
                )
            )
        else:
            base_cols = list(self._raw_column_order)
        if self._allow_prefixed and self._prefix:
            prefixed_cols = [f"{self._prefix}.{c}" for c in base_cols]
            return tuple(dict.fromkeys([*base_cols, *prefixed_cols]))
        return tuple(base_cols)

    def op(self):
        return self._table.op()

    def schema(self):
        return self._table.schema()


@frozen(kw_only=True, slots=True)
class Dimension:
    expr: Callable[[ir.Table], ir.Value] | Deferred
    description: str | None = None
    is_entity: bool = False
    is_time_dimension: bool = False
    is_event_timestamp: bool = False
    smallest_time_grain: str | None = None
    derived_dimensions: tuple[str, ...] = ()
    metadata: Mapping[str, Any] = field(factory=dict, eq=False, hash=False)

    def __call__(self, table: ir.Table, _dims: dict | None = None) -> ir.Value:
        try:
            result = self.expr.resolve(table) if _is_deferred(self.expr) else self.expr(table)
        except AttributeError as e:
            # Retry with a prefix-aware proxy for joined tables where
            # model prefixes are used (e.g., lambda t: t.flights.carrier or _.flights.carrier)
            if _dims and (_is_deferred(self.expr) or callable(self.expr)):
                try:
                    proxy = _DimensionTableProxy(table, _dims)
                    proxy_result = (
                        self.expr.resolve(proxy) if _is_deferred(self.expr) else self.expr(proxy)
                    )
                except (AttributeError, KeyError) as proxy_err:
                    # Preserve explicit prefix-proxy errors (e.g. missing
                    # "model.field") to avoid silent fallback to unprefixed
                    # columns, but keep normal missing-column errors on the
                    # original table so they get the helpful formatter below.
                    msg = proxy_err.args[0] if proxy_err.args else str(proxy_err)
                    if isinstance(msg, str) and msg.startswith("No dimension '"):
                        raise
                except Exception:
                    pass
                else:
                    _reject_bool_resolution(proxy_result, self.expr)
                    return proxy_result
            # Provide helpful error for missing columns
            if "'Table' object has no attribute" in str(
                e
            ) or "'Join' object has no attribute" in str(e):
                raise AttributeError(_format_column_error(e, table)) from e
            raise
        else:
            _reject_bool_resolution(result, self.expr)
            return result

    def to_json(self) -> Mapping[str, Any]:
        base = {"description": self.description}
        if self.is_entity:
            base["is_entity"] = True
        if self.is_event_timestamp:
            base["is_event_timestamp"] = True
        if self.is_time_dimension:
            base["smallest_time_grain"] = self.smallest_time_grain
        if self.derived_dimensions:
            base["derived_dimensions"] = list(self.derived_dimensions)
        if self.metadata:
            base.update(self.metadata)
        return base

    def __hash__(self) -> int:
        return hash(
            (
                self.description,
                self.is_entity,
                self.is_event_timestamp,
                self.is_time_dimension,
                self.smallest_time_grain,
                self.derived_dimensions,
            ),
        )


@frozen(kw_only=True, slots=True)
class Measure:
    expr: Callable[[ir.Table], ir.Value] | Deferred
    description: str | None = None
    requires_unnest: tuple[str, ...] = ()  # Internal: Arrays that must be unnested
    original_expr: Any = field(default=None, eq=False, hash=False)
    metadata: Mapping[str, Any] = field(factory=dict, eq=False, hash=False)

    def __call__(self, table: ir.Table) -> ir.Value:
        result = self.expr.resolve(table) if _is_deferred(self.expr) else self.expr(table)
        _reject_bool_resolution(result, self.expr)
        return result

    @property
    def locality(self) -> str | None:
        """Derive locality from requires_unnest (most nested level)."""
        return self.requires_unnest[-1] if self.requires_unnest else None

    def to_json(self) -> Mapping[str, Any]:
        base = {"description": self.description}
        if self.locality:
            base["locality"] = self.locality
        if self.requires_unnest:
            base["requires_unnest"] = list(self.requires_unnest)
        if self.metadata:
            base.update(self.metadata)
        return base

    def __hash__(self) -> int:
        return hash((self.description, self.requires_unnest))


@frozen(kw_only=True, slots=True)
class CalcMeasure:
    """Stored representation of a calc (post-aggregation) measure.

    Holds the user's original lambda — the analyzer-classified ibis
    expression is recomputed from the lambda at query time against the
    actual base table. ``depends_on`` is captured at classification time
    so the planner can auto-include base-measure dependencies in
    aggregations even when the user did not request them explicitly.
    """

    expr: Any  # callable | Deferred
    description: str | None = None
    requires_unnest: tuple[str, ...] = ()
    depends_on: frozenset[str] = field(factory=frozenset, converter=frozenset)
    prefer_known: frozenset[str] = field(factory=frozenset, converter=frozenset)
    base_table_transform: Callable[[Any], Any] | None = field(default=None, eq=False, hash=False)
    metadata: Mapping[str, Any] = field(factory=dict, eq=False, hash=False)

    def to_json(self) -> Mapping[str, Any]:
        base = {"description": self.description}
        if self.requires_unnest:
            base["requires_unnest"] = list(self.requires_unnest)
        if self.metadata:
            base.update(self.metadata)
        return base

    def __hash__(self) -> int:
        return hash((self.description, self.requires_unnest, self.depends_on, self.prefer_known))
