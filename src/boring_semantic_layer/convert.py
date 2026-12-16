"""Dimension-resolving table proxies used by filter/join/aggregate lowering.

Historically this module also registered ``ibis.expr.sql.convert`` handlers
for every semantic op — a parallel, drifted copy of the real ``to_untagged``
lowering in ``ops.py`` with no remaining caller. Those handlers are gone;
only the resolver proxies survive.
"""

from __future__ import annotations

from collections.abc import Callable

from attrs import field, frozen
from ibis.expr import types as ir

from .measure_scope import _has_prefixed_columns


class _PrefixProxy:
    """Proxy for chained attribute access like t.airports.state.

    When accessing t.airports on a joined model, returns this proxy
    which tracks the prefix and resolves t.airports.state to the
    dimension named "airports.state".

    Only supports single-depth: prefix.column (e.g., "airports.state").
    """

    __slots__ = ("_resolver", "_prefix")

    def __init__(self, resolver: _Resolver, prefix: str):
        object.__setattr__(self, "_resolver", resolver)
        object.__setattr__(self, "_prefix", prefix)

    def _resolve(self, name: str):
        full_name = f"{self._prefix}.{name}"
        t = self._resolver._t

        # 1. Declared dimension in _dims. Before aggregation it wins over a
        #    physical column that is literally named "prefix.name" on another
        #    joined model; post-aggregation resolvers carry no dimensions.
        if full_name in self._resolver._dims:
            return self._resolver._dims[full_name](t).name(full_name)

        # 2. Materialized prefixed column on the table (e.g., post-agg HAVING)
        if hasattr(t, "columns") and full_name in t.columns:
            return t[full_name]

        # 3. Undeclared raw column resolved collision-safely via _root_renames
        root_map = self._resolver._root_renames.get(self._prefix)
        if root_map is not None and name in root_map:
            mapped = root_map[name]
            if hasattr(t, "columns") and mapped in t.columns:
                return t[mapped]

        return None

    def __getattr__(self, name: str):
        if name.startswith("_"):
            raise AttributeError(name)
        resolved = self._resolve(name)
        if resolved is not None:
            return resolved
        full_name = f"{self._prefix}.{name}"
        raise AttributeError(
            f"No column or dimension '{full_name}' found on model '{self._prefix}'."
        )

    def __getitem__(self, name: str):
        resolved = self._resolve(name)
        if resolved is not None:
            return resolved
        full_name = f"{self._prefix}.{name}"
        raise KeyError(f"No column or dimension '{full_name}' found on model '{self._prefix}'.")


@frozen
class _Resolver:
    """Resolver for dimensions in filter/join predicates.

    Provides attribute access to dimensions and raw table columns,
    resolving dimension functions to named expressions.

    Supports chained access for joined models:
    - t.state -> resolves "state" dimension
    - t.airports.state -> resolves "airports.state" dimension
    """

    _t: ir.Table
    _dims: dict[str, Callable] = field(factory=dict)
    _root_renames: dict[str, dict[str, str]] = field(factory=dict)

    def _is_prefix(self, name: str) -> bool:
        """Whether ``name`` navigates a model prefix (``t.airports.state``)."""
        prefix_pattern = f"{name}."
        if any(k.startswith(prefix_pattern) for k in self._dims) or _has_prefixed_columns(
            self._t, name
        ):
            return True
        if name not in self._root_renames:
            return False
        # On an unjoined model, an exact raw column wins over the model name.
        return len(self._root_renames) > 1 or name not in getattr(self._t, "columns", ())

    def __getattr__(self, name: str):
        # Direct match in dims
        if name in self._dims:
            return self._dims[name](self._t).name(name)

        # Check if name is a table prefix (e.g., "airports" in "airports.state")
        if self._is_prefix(name):
            return _PrefixProxy(resolver=self, prefix=name)

        # Fallback to raw table column
        return getattr(self._t, name)

    def __getitem__(self, name: str):
        # Materialized columns win (e.g. prefixed columns already present
        # on a post-aggregation result, where the dimension lambda would
        # be stale). Fall back to declared dimensions so bracket access
        # also resolves prefixed names like t["orders.status"] on tables
        # that don't carry them as literal columns yet.
        try:
            return getattr(self._t, name)
        except AttributeError:
            if name in self._dims:
                return self._dims[name](self._t).name(name)
            if self._is_prefix(name):
                return _PrefixProxy(resolver=self, prefix=name)
            raise


@frozen
class _AggResolver:
    """Resolver for dimensions and measures in aggregate operations.

    Provides attribute access to both dimensions and measures,
    handling prefixed names from joins (e.g., "table__column").
    """

    _t: ir.Table
    _dims: dict[str, Callable]
    _meas: dict[str, Callable]

    def __getattr__(self, key: str):
        if key in self._dims:
            return self._dims[key](self._t)
        if key in self._meas:
            return self._meas[key](self._t)
        return getattr(self._t, key)

    def __getitem__(self, key: str):
        # Materialized columns win (a stale dim/measure lambda must not
        # shadow a column that already exists on the result); fall back
        # to declared dims/measures for prefixed names like
        # t["orders.total"] that aren't literal columns yet.
        try:
            return getattr(self._t, key)
        except AttributeError:
            if key in self._dims:
                return self._dims[key](self._t)
            if key in self._meas:
                return self._meas[key](self._t)
            raise
