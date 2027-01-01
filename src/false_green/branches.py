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
    if _reaches_the_end(function) and frozenset() not in results:
        results.append(frozenset())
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


def _reaches_the_end(function: ast.AST) -> bool:
    """Whether the function can end without a return statement, and so return None."""
    return isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef)) and not _leaves(
        function.body
    )


def _leaves(body: list[ast.stmt]) -> bool:
    """Whether this block always ends in a return or raise."""
    return any(_always_leaves(statement) for statement in body)


def _always_leaves(statement: ast.stmt) -> bool:
    match statement:
        case ast.Return() | ast.Raise():
            return True
        case ast.If():
            return _leaves(statement.body) and _leaves(statement.orelse)
        case ast.With() | ast.AsyncWith():
            return _leaves(statement.body)
        case ast.Try():
            handlers = all(_leaves(handler.body) for handler in statement.handlers)
            tried = _leaves(statement.body) or _leaves(statement.orelse)
            return _leaves(statement.finalbody) or (tried and handlers)
        case ast.While(test=ast.Constant(value=True)):
            return not any(isinstance(node, ast.Break) for node in _own_nodes(statement))
        case ast.Match():
            last = statement.cases[-1]
            catches_all = isinstance(last.pattern, ast.MatchAs) and last.pattern.pattern is None
            everything = catches_all and last.guard is None
            return everything and all(_leaves(case.body) for case in statement.cases)
    return False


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
