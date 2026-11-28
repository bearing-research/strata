"""The names a pandas call reads that its code does not show."""

from __future__ import annotations

import ast

import cellgraph as cg

# DataFrame.query and DataFrame.eval read ``@name`` from the caller's scope; top-level
# pd.eval refuses ``@`` and reads the expression's bare names instead.
_EXPRESSION_METHODS = frozenset({"query", "eval"})
_PANDAS_MODULES = frozenset({"pd", "pandas"})
# Every keyword those calls take; another one, or a ``**`` splat, means the call is
# some other library's (BigQuery's ``client.query(sql, job_config=...)`` writes ``@param``).
_PANDAS_KEYWORDS = frozenset(
    {
        "expr",
        "parser",
        "engine",
        "local_dict",
        "global_dict",
        "resolvers",
        "level",
        "target",
        "inplace",
    }
)
# Given one of these, the names come from the mappings, not the cell.
_OWN_SCOPE = frozenset({"local_dict", "global_dict", "resolvers"})


def expression_reads(call: ast.Call) -> list[str] | None:
    """The names a literal pandas ``query`` or ``eval`` expression reads, else None.

    Any receiver counts (``df.query``): the analysis cannot know a type, and an extra
    edge costs a run where a missed one gives a wrong result. ``pd.eval`` and
    ``pandas.eval`` read the expression's bare names.
    """
    func = call.func
    if not isinstance(func, ast.Attribute) or func.attr not in _EXPRESSION_METHODS:
        return None
    keywords = {k.arg for k in call.keywords}
    if not keywords <= _PANDAS_KEYWORDS or keywords & _OWN_SCOPE:
        return None
    if len(call.args) == 1 and "expr" not in keywords:
        expr: ast.expr | None = call.args[0]
    elif not call.args:
        expr = next((k.value for k in call.keywords if k.arg == "expr"), None)
    else:
        return None
    text = cg.string_literal(expr)
    if text is None:
        return None
    module = isinstance(func.value, ast.Name) and func.value.id in _PANDAS_MODULES
    if module and func.attr == "eval":
        return _bare_names(text)
    return cg.at_names(text)


def _bare_names(text: str) -> list[str] | None:
    try:
        tree = ast.parse(text)
    except SyntaxError:
        return None
    names = (
        n.id for n in ast.walk(tree) if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Load)
    )
    return list(dict.fromkeys(names))
