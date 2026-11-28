"""What Strata knows about particular libraries, one package per library.

Each package's ``analysis`` module runs on the server and reads source only: the
library need not be installed there.
"""

from __future__ import annotations

import ast

import cellgraph as cg

from strata.notebook.integrations.pandas.analysis import expression_reads

# Every Python analysis passes these, so the DAG and the key read the same names.
# A new reader changes the keys of the cells it matches, which then run once.
CALL_READERS: tuple[cg.CallReader, ...] = (expression_reads,)


def with_call_reads(source: str) -> str:
    """*source* with each name a reader gives written as a bare read at its call.

    As cellgraph does before its scope passes, so a scope check of Strata's own (the
    code export's) sees the same names. *source* must parse.
    """
    tree = ast.parse(source)
    changed = False
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        names = [name for reader in CALL_READERS for name in reader(node) or ()]
        if names:
            loads: list[ast.expr] = [ast.Name(id=n, ctx=ast.Load()) for n in dict.fromkeys(names)]
            node.keywords.append(ast.keyword(arg=None, value=ast.Tuple(elts=loads, ctx=ast.Load())))
            changed = True
    return ast.unparse(tree) if changed else source
