"""Name resolution on joined models.

A joined model flattens its models into one table whose columns may be
renamed (``score`` becomes ``score_right``) and may collide (two models
with an ``id``). Two scopes give an expression the namespace it was
written in:

- :class:`LeafScope` is one model's namespace over a physical table, either
  the model's own table or the flattened join. A bare name reads the
  model's raw column first, then its dimension, as on the standalone model.
  Other models' columns are not visible.
- :class:`JoinScope` is the join's namespace. ``t.model.x``,
  ``t["model.x"]`` and ``t["model"]["x"]`` read model ``x``'s declared
  dimension, else its raw column; everything else goes to the scope it
  wraps (measures, ``t.all``, table methods).
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class JoinLeaf:
    """One model of a join: its op, its columns on the flattened join, its dimensions."""

    name: str
    op: Any
    columns: Mapping[str, str]  # raw column -> name on the flattened join
    dims: Mapping[str, Any]
    cardinality: str  # "root" | "one" | "many" | "cross"


def _evaluate(value, scope):
    if hasattr(value, "_resolver") and hasattr(value, "resolve"):
        return value.resolve(scope)
    if callable(value):
        return value(scope)
    return value


class LeafScope:
    """One model's namespace over ``tbl``.

    ``columns`` maps the model's raw column names to their names on ``tbl``.
    """

    __slots__ = ("_tbl", "_columns", "_dims", "_name", "_resolving")

    def __init__(self, tbl, columns: Mapping[str, str], dims: Mapping[str, Any], name=None):
        object.__setattr__(self, "_tbl", tbl)
        object.__setattr__(self, "_columns", columns)
        object.__setattr__(self, "_dims", dims)
        object.__setattr__(self, "_name", name)
        object.__setattr__(self, "_resolving", frozenset())

    def _nested(self, name: str) -> LeafScope:
        nested = LeafScope(self._tbl, self._columns, self._dims, self._name)
        object.__setattr__(nested, "_resolving", self._resolving | {name})
        return nested

    @property
    def columns(self):
        return list(self._columns)

    def column(self, name: str):
        return self._tbl[self._columns[name]]

    def dimension(self, name: str):
        """Evaluate dimension ``name``; inside it, ``name`` reads the raw column."""
        return _evaluate(self._dims[name], self._nested(name))

    def field(self, name: str):
        """A qualified read: the declared dimension, else the raw column."""
        if name in self._dims and name not in self._resolving:
            return self.dimension(name)
        if name in self._columns:
            return self.column(name)
        raise AttributeError(f"No column or dimension '{self._name}.{name}'")

    def _lookup(self, name: str):
        if name in self._columns:
            return self.column(name)
        if name in self._dims and name not in self._resolving:
            return self.dimension(name)
        if name in getattr(self._tbl, "columns", ()):
            raise AttributeError(
                f"{name!r} is not a column or dimension of model {self._name!r}; "
                "qualify a column of another model (e.g. t.other.column) in a "
                "measure declared on the join."
            )
        return None

    def __getattr__(self, name: str):
        if name.startswith("__"):
            raise AttributeError(name)
        found = self._lookup(name)
        if found is not None:
            return found
        return getattr(self._tbl, name)

    def __getitem__(self, name):
        if isinstance(name, str):
            found = self._lookup(name)
            if found is not None:
                return found
            raise KeyError(f"No column or dimension {name!r} on model {self._name!r}")
        return self._tbl[name]


class _ModelView:
    """``t.model`` inside a :class:`JoinScope`."""

    __slots__ = ("_scope", "_model")

    def __init__(self, scope: JoinScope, model: str):
        object.__setattr__(self, "_scope", scope)
        object.__setattr__(self, "_model", model)

    def __getattr__(self, name: str):
        if name.startswith("__"):
            raise AttributeError(name)
        return self._scope.model_field(self._model, name)

    def __getitem__(self, name: str):
        return self._scope.model_field(self._model, name)


def _known_measures(inner) -> frozenset[str]:
    known = getattr(inner, "known_measures", None)
    if known is None:
        known = getattr(inner, "known_set", None)
    return frozenset(known or ())


class JoinScope:
    """The join's namespace over ``inner``, whose table is ``tbl``.

    ``home`` names the model that declared the expression (a calculated
    measure stored on a joined model): its bare names then read that model's
    fields, never another model's same-named column.
    """

    __slots__ = ("_inner", "_leaves", "_tbl", "_home", "_known", "_dims")

    def __init__(
        self,
        inner,
        leaves: Mapping[str, JoinLeaf],
        tbl,
        home: str | None = None,
        dims: Mapping[str, Any] | None = None,
    ):
        object.__setattr__(self, "_inner", inner)
        object.__setattr__(self, "_leaves", leaves)
        object.__setattr__(self, "_tbl", tbl)
        object.__setattr__(self, "_home", home)
        object.__setattr__(self, "_known", _known_measures(inner))
        object.__setattr__(self, "_dims", dims or {})

    @property
    def columns(self):
        """The columns a positional read sees: ``home``'s own, in its order."""
        if self._home is not None:
            return list(self._leaves[self._home].columns)
        return self._tbl.columns

    def leaf_scope(self, model: str) -> LeafScope:
        leaf = self._leaves[model]
        return LeafScope(self._tbl, leaf.columns, leaf.dims, model)

    def model_field(self, model: str, name: str):
        qualified = f"{model}.{name}"
        if qualified in self._known:
            return self._inner[qualified]
        return self.leaf_scope(model).field(name)

    def _home_field(self, name: str):
        """A bare name in a measure declared on model ``home``."""
        inner, home = self._inner, self._home
        measure_field = getattr(inner, "measure_field", None)
        if measure_field is not None:
            found = measure_field(name, priority_only=True)
            if found is not None:
                return found
        leaf = self._leaves[home]
        if name in leaf.columns:
            return self.leaf_scope(home).column(name)
        qualified = f"{home}.{name}"
        if name in leaf.dims and qualified not in self._known:
            return self.leaf_scope(home).dimension(name)
        if qualified in self._known:
            return inner[qualified]
        if measure_field is not None:
            found = measure_field(name)
            if found is not None:
                return found
        if name in leaf.dims:
            return self.leaf_scope(home).dimension(name)
        if name in getattr(self._tbl, "columns", ()):
            raise AttributeError(
                f"{name!r} is not a column or dimension of model {home!r}; "
                f"measures declared on {home!r} cannot read other models' columns."
            )
        return None

    def _declared_dimension(self, name: str):
        """A dimension declared on the joined model itself, read by bare name."""
        dim = self._dims.get(name)
        if dim is None or name in getattr(self._tbl, "columns", ()):
            return None
        return dim(self._tbl)

    def __getattr__(self, name: str):
        if name.startswith("__"):
            raise AttributeError(name)
        if name in self._leaves and name not in self._known:
            return _ModelView(self, name)
        if self._home is not None and not name.startswith("_"):
            found = self._home_field(name)
            if found is not None:
                return found
        try:
            return getattr(self._inner, name)
        except AttributeError:
            found = self._declared_dimension(name)
            if found is None:
                raise
            return found

    def __getitem__(self, name):
        if isinstance(name, str) and name not in self._known:
            if name in self._leaves:
                return _ModelView(self, name)
            model, dot, rest = name.partition(".")
            if dot and model in self._leaves:
                return self.model_field(model, rest)
            if self._home is not None:
                found = self._home_field(name)
                if found is not None:
                    return found
        try:
            return self._inner[name]
        except (AttributeError, KeyError):
            found = self._declared_dimension(name) if isinstance(name, str) else None
            if found is None:
                raise
            return found


def in_join_namespace(
    fn,
    leaves: Mapping[str, JoinLeaf],
    home: str | None = None,
    dims: Mapping[str, Any] | None = None,
):
    """Wrap ``fn`` (a callable or Deferred) to run in the join's namespace."""

    def wrapped(scope):
        return _evaluate(fn, JoinScope(scope, leaves, _table_of(scope), home, dims))

    return wrapped


def _table_of(scope):
    """The physical table under a scope (the scope itself for a plain table)."""
    for attr in ("tbl", "_t"):
        if hasattr(type(scope), attr):
            return getattr(scope, attr)
    return scope
