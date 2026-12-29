"""Reads from the code of a branching function which tasks it can follow."""

from __future__ import annotations

import ast
from collections.abc import Iterator

#: The tasks followed in one run. Empty when the function returns None or an empty list.
Followed = frozenset[str]

_LISTS = (ast.List, ast.Tuple, ast.Set, ast.ListComp, ast.SetComp, ast.GeneratorExp)
_FUNCTIONS = (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda, ast.ClassDef)


def literal_returns(function: ast.AST) -> tuple[Followed, ...] | None:
    """Every result the function can return, or None when one of them is not a literal."""
    results: list[Followed] = []
    for value in _returned(function):
        followed = _literal(value)
        if followed is None:
            return None
        if followed not in results:
            results.append(followed)
    return tuple(results) or None


def returns_several(function: ast.AST) -> bool:
    """Whether the function visibly returns a list that can hold more than one task."""
    lists = {
        target.id
        for node in _own_nodes(function)
        if isinstance(node, (ast.Assign, ast.AnnAssign)) and isinstance(node.value, _LISTS)
        for target in (node.targets if isinstance(node, ast.Assign) else [node.target])
        if isinstance(target, ast.Name)
    }
    return any(_is_several(value, lists) for value in _returned(function))


def _is_several(value: ast.expr | None, lists: set[str]) -> bool:
    if isinstance(value, (ast.List, ast.Tuple, ast.Set)):
        return len(value.elts) > 1 or any(isinstance(item, ast.Starred) for item in value.elts)
    if isinstance(value, ast.Name):
        return value.id in lists
    return isinstance(value, _LISTS)


def _literal(value: ast.expr | None) -> Followed | None:
    if value is None:
        return frozenset()
    try:
        result = ast.literal_eval(value)
    except (ValueError, TypeError):
        return None
    if result is None:
        return frozenset()
    if isinstance(result, str):
        return frozenset({result})
    if isinstance(result, (list, tuple, set)) and all(isinstance(item, str) for item in result):
        return frozenset(result)
    return None


def _returned(function: ast.AST) -> Iterator[ast.expr | None]:
    """What each return statement returns, with ``a if x else b`` taken apart."""
    for node in _own_nodes(function):
        if isinstance(node, ast.Return):
            values = [node.value]
            while values:
                value = values.pop(0)
                if isinstance(value, ast.IfExp):
                    values += [value.body, value.orelse]
                else:
                    yield value


def _own_nodes(function: ast.AST) -> Iterator[ast.AST]:
    """The nodes of a function in the order of the code, without functions inside it."""
    for node in ast.iter_child_nodes(function):
        if not isinstance(node, _FUNCTIONS):
            yield node
            yield from _own_nodes(node)
