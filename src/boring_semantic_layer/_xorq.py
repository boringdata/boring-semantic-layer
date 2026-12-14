"""Single import point for the xorq surface used by BSL.

All BSL modules should import xorq symbols from this shim. If xorq renames
or moves something, only this file needs to change.

This shim does NOT replace the plain ``ibis`` package (PyPI ibis-framework).
BSL coexists with both flavors: use ``import ibis`` for the plain side, and
this module for the ``xorq.vendor.ibis`` side.

When xorq is not installed, this shim falls back to plain ``ibis-framework``
equivalents. Xorq-only features (``to_tagged``, ``from_tagged``, tagging,
caching) remain gated behind explicit ``ImportError`` checks in their
respective modules.
"""

from __future__ import annotations

import ibis as _plain_ibis

try:
    import xorq.api as api
    from xorq.api import selectors
    from xorq.common.utils.graph_utils import to_node
    from xorq.common.utils.node_utils import replace_nodes, walk_nodes
    from xorq.expr.builders import TagHandler
    from xorq.expr.relations import CachedNode, Read, RemoteTable, Tag
    from xorq.vendor import ibis
    from xorq.vendor.ibis import _
    from xorq.vendor.ibis.backends import BaseBackend
    from xorq.vendor.ibis.backends.profiles import Profile
    from xorq.vendor.ibis.common.collections import FrozenDict, FrozenOrderedDict
    from xorq.vendor.ibis.common.deferred import (
        Attr,
        BinaryOperator,
        Call,
        Deferred,
        Item,
        Just,
        JustUnhashable,
        Mapping,
        Sequence,
        UnaryOperator,
        Variable,
    )
    from xorq.vendor.ibis.common.graph import Graph
    from xorq.vendor.ibis.config import Config
    from xorq.vendor.ibis.expr import operations, types
    from xorq.vendor.ibis.expr.format import fmt, render_fields
    from xorq.vendor.ibis.expr.operations import relations
    from xorq.vendor.ibis.expr.operations.core import Node
    from xorq.vendor.ibis.expr.operations.generic import Literal
    from xorq.vendor.ibis.expr.operations.relations import (
        DatabaseTable,
        Field,
        JoinChain,
        JoinReference,
    )
    from xorq.vendor.ibis.expr.operations.sortkeys import SortKey
    from xorq.vendor.ibis.expr.schema import Schema
    from xorq.vendor.ibis.expr.types import Expr, Table
    from xorq.vendor.ibis.expr.types.generic import Column
    from xorq.vendor.ibis.expr.types.groupby import GroupedTable

    HAS_XORQ = True

    # Plain-ibis interop (from_ibis / map_ibis) is OPTIONAL: xorq's
    # `ibis_utils` module imports the plain ibis-framework stack (`ibis`,
    # `packaging`, `pyarrow_hotfix`) at module scope. When that stack is
    # absent — a minimal env with only xorq + BSL installed — the import
    # fails, and before this guard existed it took the ENTIRE xorq branch
    # down with it: HAS_XORQ read False with xorq fully importable, the
    # plain-ibis fallback shims ran against xorq objects, and `to_tagged`
    # died with "'Table' object has no attribute 'replace'". Only the two
    # interop symbols may degrade when plain ibis is missing.
    try:
        from xorq.common.utils.ibis_utils import from_ibis, map_ibis
    except ImportError:

        def from_ibis(table):
            raise ImportError(
                "from_ibis requires the plain ibis-framework stack; "
                "install with: pip install ibis-framework packaging pyarrow_hotfix"
            )

        class _MapIbisXorqStub:
            """Registry-only stand-in (same contract as the no-xorq stub):
            lets _patch_xorq_sortkey_compat() register handlers; calling it
            without plain ibis installed is an error."""

            def __init__(self):
                self.registry = {}

            def register(self, type_):
                def decorator(fn):
                    self.registry[type_] = fn
                    return fn

                return decorator

            def __call__(self, *args, **kwargs):
                raise ImportError(
                    "map_ibis requires the plain ibis-framework stack; "
                    "install with: pip install ibis-framework packaging pyarrow_hotfix"
                )

        map_ibis = _MapIbisXorqStub()

except ImportError:
    import ibis
    from ibis import selectors
    from ibis.backends import BaseBackend
    from ibis.common.collections import FrozenDict, FrozenOrderedDict
    from ibis.common.deferred import (
        Attr,
        BinaryOperator,
        Call,
        Deferred,
        Item,
        Just,
        JustUnhashable,
        Mapping,
        Sequence,
        UnaryOperator,
        Variable,
    )
    from ibis.common.graph import Graph
    from ibis.config import Config
    from ibis.expr import operations, types
    from ibis.expr.format import fmt, render_fields
    from ibis.expr.operations import relations
    from ibis.expr.operations.core import Node
    from ibis.expr.operations.generic import Literal
    from ibis.expr.operations.relations import (
        DatabaseTable,
        Field,
        JoinChain,
        JoinReference,
    )
    from ibis.expr.operations.sortkeys import SortKey
    from ibis.expr.schema import Schema
    from ibis.expr.types import Expr, Table
    from ibis.expr.types.generic import Column
    from ibis.expr.types.groupby import GroupedTable

    api = ibis
    _ = ibis._

    HAS_XORQ = False

    # Xorq-only symbols: None sentinels so isinstance checks return False and
    # call sites that are already gated (to_tagged, from_tagged, tag_handler)
    # will fail with a clear AttributeError rather than a confusing NameError.
    TagHandler = None
    CachedNode = None
    Read = None
    RemoteTable = None
    Tag = None
    Profile = None

    def from_ibis(table):
        """Identity: without xorq, plain-ibis tables stay as plain ibis."""
        return table

    class _MapIbisStub:
        """Stub for xorq's map_ibis singledispatch mechanism.

        Allows _patch_xorq_sortkey_compat() to register a handler without
        error; the handler body never runs because map_ibis() is only called
        by xorq internals during xorq-table conversion, which doesn't happen
        when xorq is absent.
        """

        def __init__(self):
            self.registry = {}

        def register(self, type_):
            def decorator(fn):
                self.registry[type_] = fn
                return fn

            return decorator

        def __call__(self, *args, **kwargs):
            raise ImportError(
                "xorq is required for map_ibis; "
                "install with: pip install 'boring-semantic-layer[xorq]'"
            )

    map_ibis = _MapIbisStub()

    def to_node(maybe_expr):
        """Convert an expression or node to a Node."""
        if isinstance(maybe_expr, Node):
            return maybe_expr
        if isinstance(maybe_expr, Expr):
            return maybe_expr.op()
        raise ValueError(f"Cannot convert {type(maybe_expr).__name__!r} to an expression node")

    def replace_nodes(replacer, node):
        """Replace nodes in the tree via ibis ``Node.replace``.

        The xorq replacer signature is ``(node, kwargs) -> node``; ibis passes
        ``None`` for kwargs when no children changed, which we normalise to
        ``{}`` to match xorq's contract. Accepts an expression or a node —
        ``.replace`` lives on ``Node``, so an ``Expr`` is normalised first
        (xorq's native ``replace_nodes`` accepts both; this shim must too).
        """
        node = to_node(node)
        return node.replace(lambda n, kwargs: replacer(n, kwargs if kwargs is not None else {}))

    def walk_nodes(*args, **kwargs):
        # Defined so the shim's symbol surface stays symmetric: every name the
        # xorq branch exports is importable from this branch too, so the
        # function-local ``from ._xorq import walk_nodes`` at xorq-gated call
        # sites resolves. Those call sites all bail on ``HAS_XORQ`` first, so the
        # body never runs without xorq; the raise is a clear signal if a future
        # un-gated caller ever reaches it.
        raise ImportError(
            "xorq is required for walk_nodes; "
            "install with: pip install 'boring-semantic-layer[xorq]'"
        )


__all__ = [
    "Attr",
    "BaseBackend",
    "BinaryOperator",
    "CachedNode",
    "Call",
    "Column",
    "Config",
    "DatabaseTable",
    "Deferred",
    "Expr",
    "Field",
    "FrozenDict",
    "FrozenOrderedDict",
    "Graph",
    "GroupedTable",
    "HAS_XORQ",
    "Item",
    "JoinChain",
    "JoinReference",
    "Just",
    "JustUnhashable",
    "Literal",
    "Mapping",
    "Node",
    "Profile",
    "Read",
    "RemoteTable",
    "Schema",
    "Sequence",
    "SortKey",
    "Table",
    "Tag",
    "TagHandler",
    "UnaryOperator",
    "Variable",
    "_",
    "api",
    "fmt",
    "from_ibis",
    "ibis",
    "map_ibis",
    "operations",
    "relations",
    "render_fields",
    "replace_nodes",
    "selectors",
    "to_node",
    "types",
    "walk_nodes",
    "get_ibis_module",
    "null_safe_equal",
]


def _unwrap_table_proxy(obj):
    for _ in range(8):
        if not type(obj).__module__.startswith("boring_semantic_layer"):
            return obj
        inner = getattr(obj, "_t", None)
        if inner is None:
            resolver = getattr(obj, "_resolver", None)
            inner = getattr(resolver, "_t", None) if resolver is not None else None
        if inner is None:
            return obj
        obj = inner
    return obj


def get_ibis_module(table):
    """Return the ibis module that built ``table`` (regular vs xorq-vendored).

    BSL coexists with both flavors of ibis. Picking the right module avoids
    cross-flavor literal/struct construction errors. Filter and dimension
    callables receive resolver proxies rather than the table itself, so
    unwrap those first — otherwise flavor detection would report plain ibis
    for a xorq-backed table.
    """
    table = _unwrap_table_proxy(table)
    if type(table).__module__.startswith("xorq.vendor.ibis"):
        return ibis
    return _plain_ibis


def null_safe_equal(left, right):
    """Return equality that also matches two NULL values.

    xorq/DataFusion currently misplans multiple ``identical_to`` join
    predicates by folding an integer key into a boolean ``AND``. Expressing
    the same semantics with ordinary equality and explicit NULL checks keeps
    multi-key joins portable across the plain-ibis and xorq backends.
    """
    return (left == right) | (left.isnull() & right.isnull())
