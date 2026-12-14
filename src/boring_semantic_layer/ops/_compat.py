"""xorq/plain-ibis backend interop for the semantic ops.

Conversion of user tables into the xorq-vendored flavor, and rebinding of
DatabaseTable backends so composed expressions share one connection.
"""

from __future__ import annotations

import copy
import logging
from collections.abc import Mapping

logger = logging.getLogger(__name__)


def _patch_xorq_sortkey_compat():
    """Register a map_ibis handler so ibis SortKey → xorq SortKey.

    ibis 11 uses ``SortKey.expr``, ibis 12 renamed it to ``SortKey.arg``,
    while xorq's vendored ibis keeps ``SortKey.expr``.  Handle both.
    """
    from ibis.expr.operations.sortkeys import SortKey as IbisSortKey

    from .._xorq import SortKey as XorqSortKey
    from .._xorq import map_ibis

    if IbisSortKey in map_ibis.registry:
        return  # already patched

    @map_ibis.register(IbisSortKey)
    def _map_sort_key(val, kwargs=None):
        # ibis 12 uses .arg, ibis 11 uses .expr
        sort_expr = getattr(val, "arg", None) or val.expr
        return XorqSortKey(
            expr=map_ibis(sort_expr, None),
            ascending=val.ascending,
            nulls_first=val.nulls_first,
        )


def _ensure_xorq_table(table):
    """Convert plain ibis Table to xorq-vendored ibis if possible.

    This is the single boundary between user-supplied ibis tables and
    BSL's internal xorq representation. ``SemanticModel`` calls it once
    at construction so internal code paths can assume xorq tables when
    the backend is supported, and a plain ibis fallback otherwise.

    Falls back to returning the plain ibis table when the backend is not
    supported by xorq (e.g. Databricks). Idempotent: calling it on a
    xorq-vendored table is a cheap no-op.
    """
    _patch_xorq_sortkey_compat()
    if "xorq.vendor.ibis" not in type(table).__module__:
        try:
            from .._xorq import from_ibis

            return from_ibis(table)
        except Exception as exc:
            logger.debug(
                "xorq conversion unavailable for %s table (%s); continuing on the plain-ibis path.",
                type(table).__name__,
                exc,
            )
            return table
    return table


def _connection_identity(backend) -> tuple:
    """Identify the physical connection a backend reads from.

    ``from_ibis()`` mints a fresh ``Backend`` wrapper per call but reuses the
    caller's DBAPI connection object, so wrapper identity says nothing about
    which database a table lives in while connection identity does. Backends
    that expose no ``con`` fall back to their own identity, which makes
    rebinding a no-op for them rather than a guess.
    """
    con = getattr(backend, "con", None)
    if con is None:
        return ("backend", id(backend))
    return ("con", id(con))


def _rebind_to_backend(expr, target_backend):
    """Rebind ``DatabaseTable`` ops in *expr* that share *target_backend*'s connection.

    Low-level primitive shared with ``serialization.reconstruct``.
    No-op on plain ibis expressions or when xorq is unavailable for any
    reason; callers must pass a xorq-vendored ``target_backend``.

    Tables belonging to a *different* connection are left alone. Rebinding
    those used to repoint them at the canonical backend without checking,
    so joining two same-schema databases (prod and staging, or two shards)
    silently read every column from whichever one happened to be first.
    Leaving them untouched lets the engine raise its own multiple-backends
    error instead of returning plausible numbers from the wrong database.
    """
    try:
        from .._xorq import relations as xorq_rel
    except Exception:
        return expr

    target_identity = _connection_identity(target_backend)
    foreign: set[str] = set()

    def _recreate(op, _kwargs, **overrides):
        kwargs = dict(zip(op.__argnames__, op.__args__, strict=False))
        if _kwargs:
            kwargs.update(_kwargs)
        kwargs.update(overrides)
        return op.__recreate__(kwargs)

    def replacer(op, _kwargs):
        if isinstance(op, xorq_rel.DatabaseTable) and op.source is not target_backend:
            if _connection_identity(op.source) == target_identity:
                return _recreate(op, _kwargs, source=target_backend)
            foreign.add(op.name)
        if _kwargs:
            return _recreate(op, _kwargs)
        return op

    rebound = expr.op().replace(replacer).to_expr()
    if foreign:
        logger.warning(
            "Expression spans more than one database connection; tables %s were "
            "left bound to their own backend. A query mixing them will fail in "
            "the engine — read them through a single connection (or ATTACH one "
            "database to the other) if they are meant to be joined.",
            sorted(foreign),
        )
    return rebound


def _rebind_to_canonical_backend(expr):
    """Rebind divergent ``DatabaseTable`` backends in *expr* to share one.

    ``from_ibis()`` creates a distinct ``Backend`` per call, so expressions
    built by composing separately-converted tables contain multiple
    backends. Picking the first ``DatabaseTable``'s source as canonical
    and rebinding the rest eliminates "Multiple backends found" errors
    at execution time.

    No-op on plain ibis expressions (not xorq-vendored).
    """
    from .._xorq import HAS_XORQ

    # Without xorq there is only one backend, so there is nothing to rebind.
    if not HAS_XORQ:
        return expr

    try:
        from .._xorq import relations as xorq_rel
        from .._xorq import walk_nodes
    except Exception:
        return expr

    try:
        db_tables = list(walk_nodes((xorq_rel.DatabaseTable,), expr))
    except Exception:
        return expr

    canonical = db_tables[0].source if db_tables else None
    if canonical is None:
        return expr

    return _rebind_to_backend(expr, canonical)


def _is_plain_or_xorq_table(obj) -> bool:
    import ibis as _plain_ibis

    from .._xorq import Table as XorqTable

    if not isinstance(obj, (_plain_ibis.expr.types.Table, XorqTable)):
        return False
    # Semantic tables subclass ibis.Table but wrap a Semantic*Op, not a physical table.
    return not type(obj.op()).__name__.startswith("Semantic")


def _leaf_table_op_types() -> tuple[type, ...]:
    import ibis as _plain_ibis

    from .._xorq import relations as xorq_rel

    plain_rel = _plain_ibis.expr.operations.relations
    types = [plain_rel.UnboundTable, plain_rel.DatabaseTable]
    for cls in (xorq_rel.UnboundTable, xorq_rel.DatabaseTable):
        if cls not in types:
            types.append(cls)
    return tuple(types)


def _refuse_unrebindable(node, target) -> None:
    """Refuse a relation that reads from its own connection and has no table name.

    A ``con.sql(...)`` result carries the connection it runs on but is not a
    named table, so bind() cannot look it up in *target*; leaving it in place
    would silently read the original source. It stays only when *target* is
    a backend on that same connection.
    """
    import ibis as _plain_ibis

    from .._xorq import BaseBackend as XorqBaseBackend

    source = getattr(node, "source", None)
    if not isinstance(source, (_plain_ibis.backends.BaseBackend, XorqBaseBackend)):
        return
    if callable(getattr(target, "table", None)) and _connection_identity(
        source
    ) == _connection_identity(target):
        return
    raise ValueError(
        f"Cannot bind {type(node).__name__}: it reads from its own {source.name!r} "
        "connection and has no table name to look up in the binding target. "
        "Build the model on the target connection instead (for raw SQL, "
        "to_semantic_table(target_con.sql(...)))."
    )


def _dtype_family(dtype) -> str:
    # Backends report one logical type with a different width, precision,
    # scale, timezone or nullability (DuckDB's TIMESTAMP is ``timestamp(6)``),
    # so compare the kind of type, not its parameters.
    if dtype.is_integer():
        return "integer"
    if dtype.is_floating():
        return "floating"
    return type(dtype).__name__


def _same_type_kind(expected, actual) -> bool:
    """Compare kinds as ``_dtype_family`` does, down through array, map and struct members."""
    if _dtype_family(expected) != _dtype_family(actual):
        return False
    if expected.is_array():
        return _same_type_kind(expected.value_type, actual.value_type)
    if expected.is_map():
        return _same_type_kind(expected.key_type, actual.key_type) and _same_type_kind(
            expected.value_type, actual.value_type
        )
    if expected.is_struct():
        return set(expected.names) == set(actual.names) and all(
            _same_type_kind(expected[name], actual[name]) for name in expected.names
        )
    return True


def _check_bound_schema(node, tbl) -> None:
    """Refuse a table that lacks a column, or changes a column's type, that *node* declares."""
    expected = node.schema
    actual = tbl.schema()
    missing = [name for name in expected.names if name not in actual]
    mismatched = [
        f"{name!r} (expected {expected[name]}, got {actual[name]})"
        for name in expected.names
        if name in actual and not _same_type_kind(expected[name], actual[name])
    ]
    if not missing and not mismatched:
        return
    problems = []
    if missing:
        problems.append(f"missing column(s) {', '.join(map(repr, missing))}")
    if mismatched:
        problems.append(f"type mismatch for {', '.join(mismatched)}")
    raise ValueError(f"Cannot bind table {node.name!r}: {'; '.join(problems)}.")


# Each table bind() has resolved, as its qualified name parts (catalog,
# database, name; unset parts dropped), mapped to the mapping key that bound it.
_Seen = dict[tuple[str, ...], str | None]


def _qualified_parts(node) -> tuple[str, ...]:
    ns = getattr(node, "namespace", None)
    parts = (getattr(ns, "catalog", None), getattr(ns, "database", None), node.name)
    return tuple(part for part in parts if part)


def _candidate_keys(parts: tuple[str, ...]) -> list[str]:
    """The mapping keys that name the table *parts*, most qualified first: a.orders, orders."""
    return [".".join(parts[i:]) for i in range(len(parts))]


def _display_name(parts: tuple[str, ...]) -> str:
    # Quote a part that itself contains a dot, so a table literally named
    # "a.orders" reads apart from table orders in database a.
    return ".".join(f'"{part}"' if "." in part else part for part in parts)


def _mapping_key(parts: tuple[str, ...], target: Mapping, seen: _Seen) -> str:
    """Pick the most qualified key of *target* naming *parts*; refuse one that names two tables."""
    qualified = _display_name(parts)
    key = next((k for k in _candidate_keys(parts) if k in target), None)
    if key is None:
        available = ", ".join(sorted(repr(k) for k in target)) or "none"
        raise KeyError(f"Table {qualified!r} not found in binding mapping (available: {available})")
    for other, other_key in seen.items():
        if other == parts:
            continue
        # Compare whole key strings: splitting a key on dots would read the
        # table literally named "a.orders" as table orders in database a.
        shared = key if key in _candidate_keys(other) else other_key
        if shared in _candidate_keys(parts) and shared in _candidate_keys(other):
            other_name = _display_name(other)
            if ".".join(other) == ".".join(parts):
                fix = "No mapping key can tell them apart; bind to a backend instead."
            else:
                fix = (
                    "Key the mapping by qualified name instead "
                    f"({'.'.join(other)!r}, {'.'.join(parts)!r})."
                )
            raise ValueError(
                f"Mapping key {shared!r} is ambiguous: it names both {other_name!r} and "
                f"{qualified!r}. {fix}"
            )
    return key


def _catalog_on_target(node, target) -> str | None:
    """The catalog to look *node* up under on backend *target*.

    A bound table whose catalog is its own connection's default (a DuckDB
    file stem, ``memory``) keeps that catalog only where *target* has it, so
    the lookup lands in *target*'s default catalog instead. Any other catalog
    is kept, and *target* resolves the table or refuses it.
    """
    catalog = getattr(getattr(node, "namespace", None), "catalog", None)
    source = getattr(node, "source", None)
    if catalog is None or source is None:
        return catalog
    try:
        source_default = source.current_catalog
    except Exception:
        source_default = None  # unknown, so keep the catalog
    if catalog != source_default:
        return catalog
    try:
        on_target = catalog in target.list_catalogs()
    except Exception:
        on_target = False
    return catalog if on_target else None


def _resolve_table_node(
    node,
    target,
    seen: _Seen,
    *,
    convert_to_xorq: bool = True,
):
    parts = _qualified_parts(node)
    key = _mapping_key(parts, target, seen) if isinstance(target, Mapping) else None
    seen.setdefault(parts, key)

    if callable(getattr(target, "table", None)):
        # Keep the database (schema): a.orders and b.orders are different
        # tables on any connection, so dropping it would read whichever
        # orders the target's default schema holds.
        catalog = _catalog_on_target(node, target)
        database = getattr(getattr(node, "namespace", None), "database", None)
        if catalog is not None and database is not None:
            tbl = target.table(node.name, database=(catalog, database))
        elif catalog is not None:
            tbl = target.table(node.name, database=(catalog, None))
        elif database is not None:
            tbl = target.table(node.name, database=database)
        else:
            tbl = target.table(node.name)
    elif isinstance(target, Mapping):
        tbl = target[key]
        if not _is_plain_or_xorq_table(tbl):
            raise TypeError(
                f"Mapping value for table {key!r} must be an ibis or xorq Table, "
                f"got {type(tbl).__name__!r}."
            )
    elif _is_plain_or_xorq_table(target):
        # Distinct qualified tables (a.orders, b.orders) are distinct tables
        # even when they share a name; the same table twice is a self-join.
        if len(seen) > 1:
            names = ", ".join(sorted(repr(_display_name(p)) for p in seen))
            raise ValueError(
                f"Cannot bind multi-table expression ({names}) to a single Table; "
                "pass a backend or a Mapping[str, Table] instead."
            )
        tbl = target
    else:
        raise TypeError(
            f"Cannot bind to {type(target).__name__!r}; "
            "expected a backend with .table(), a Mapping[str, Table], or a Table."
        )

    _check_bound_schema(node, tbl)
    return _ensure_xorq_table(tbl) if convert_to_xorq else tbl


def _is_xorq_op(op) -> bool:
    # By base class, not module: xorq's own relations (RemoteTable, CachedNode)
    # live in xorq.expr.relations but subclass the vendored ibis Node.
    from .._xorq import HAS_XORQ, Node

    return HAS_XORQ and isinstance(op, Node)


def _bind_table_expr(table, target, _seen: _Seen | None = None):
    """Rebind UnboundTable and DatabaseTable nodes in *table* to *target*.

    *target* may be a backend with ``.table()``, a ``Mapping[str, Table]``,
    or a single ``Table`` (when *table* references at most one distinct table,
    counting catalog and database). ``InMemoryTable`` / ``MemTable`` nodes are
    left untouched, and a ``con.sql(...)`` result raises unless *target* is
    its own connection.
    """
    seen = _seen if _seen is not None else {}
    leaf_types = _leaf_table_op_types()
    root_op = table.op()

    if isinstance(root_op, leaf_types):
        return _resolve_table_node(root_op, target, seen, convert_to_xorq=True)

    is_xorq_expr = _is_xorq_op(root_op)

    def replacer(node, _kwargs):
        if isinstance(node, leaf_types):
            bound_tbl = _resolve_table_node(
                node,
                target,
                seen,
                convert_to_xorq=is_xorq_expr,
            )
            bound_op = bound_tbl.op()
            bound_is_xorq = _is_xorq_op(bound_op)
            if is_xorq_expr != bound_is_xorq:
                expr_flavor = "xorq" if is_xorq_expr else "plain-ibis"
                bound_flavor = "xorq" if bound_is_xorq else "plain-ibis"
                raise TypeError(
                    f"Cannot rebind compound {expr_flavor} table expression to {bound_flavor} "
                    f"table {node.name!r}."
                )
            return bound_op
        _refuse_unrebindable(node, target)
        if _kwargs:
            kwargs = dict(zip(node.__argnames__, node.__args__, strict=False))
            kwargs.update(_kwargs)
            return node.__recreate__(kwargs)
        return node

    return root_op.replace(replacer).to_expr()


# Semantic ops whose only relation child is ``source``.
_SOURCE_OPS = frozenset(
    {
        "SemanticFilterOp",
        "SemanticProjectOp",
        "SemanticGroupByOp",
        "SemanticOrderByOp",
        "SemanticLimitOp",
        "SemanticUnnestOp",
        "SemanticIndexOp",
    }
)


def _recreate(op, **overrides):
    """Rebuild *op* with *overrides*, carrying every other field over unchanged.

    Copying ``__args__`` instead of naming each field keeps ``bind()`` from
    silently dropping a field that an op gains later.
    """
    kwargs = dict(zip(op.__argnames__, op.__args__, strict=True))
    kwargs.update(overrides)
    return type(op)(**kwargs)


def _bind_nest_specs(aggs, target, seen: _Seen):
    """Rebind the semantic query each ``nest=`` entry compiles on its own.

    A ``NestAggSpec`` keeps its inner aggregation as a plain attribute, not a
    child link of the op, so rebinding the aggregate's ``source`` alone would
    leave every nested array reading the original tables.
    """
    from ._values import _CallableWrapper

    def nest_spec(fn):
        spec = fn.unwrap if isinstance(fn, _CallableWrapper) else fn
        # Matched by name like the ops below: ``_core`` defines it and imports this module.
        return spec if type(spec).__name__ == "NestAggSpec" else None

    if not any(nest_spec(fn) for fn in aggs.values()):
        return aggs
    bound = {}
    for name, fn in aggs.items():
        spec = nest_spec(fn)
        if spec is not None:
            # Copy the spec so struct fields, ordering, limit and HAVING carry over.
            fn = copy.copy(spec)
            fn.inner_op = _bind_semantic_op(spec.inner_op, target, seen)
        bound[name] = fn
    return bound


def _bind_semantic_op(op, target, _seen: _Seen | None = None):
    """Recursively rebind all underlying table nodes in a Semantic*Op tree."""
    seen = _seen if _seen is not None else {}
    op_name = type(op).__name__

    if op_name == "SemanticTableOp":
        if op._source_join is not None:
            bound_join = _bind_semantic_op(op._source_join, target, seen)
            return _recreate(op, table=bound_join.to_untagged(), _source_join=bound_join)
        return _recreate(op, table=_bind_table_expr(op.table, target, seen))

    if op_name == "SemanticJoinOp":
        return _recreate(
            op,
            left=_bind_semantic_op(op.left, target, seen),
            right=_bind_semantic_op(op.right, target, seen),
        )

    if op_name == "SemanticAggregateOp":
        return _recreate(
            op,
            source=_bind_semantic_op(op.source, target, seen),
            aggs=_bind_nest_specs(op.aggs, target, seen),
        )

    if op_name in _SOURCE_OPS:
        return _recreate(op, source=_bind_semantic_op(op.source, target, seen))

    raise TypeError(f"Cannot bind semantic operation of type {op_name!r}")
