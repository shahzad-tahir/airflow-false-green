import ast
import textwrap

import pytest

from false_green.branches import literal_returns, returns_several


def function(body):
    return ast.parse("def choose(x):\n" + textwrap.indent(textwrap.dedent(body), "    ")).body[0]


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        ("return 'a'", [{"a"}]),
        ("return 'a' if x else 'b'", [{"a"}, {"b"}]),
        ("if x:\n    return ['a', 'b']\nreturn None", [{"a", "b"}, set()]),
        ("if x:\n    return\nreturn []", [set()]),
        ("if x:\n    return 'a'", [{"a"}, set()]),
        ("if x:\n    return 'a'\nelse:\n    raise ValueError", [{"a"}]),
        ("try:\n    return 'a'\nexcept KeyError:\n    return 'b'", [{"a"}, {"b"}]),
        ("try:\n    return 'a'\nexcept KeyError:\n    print(x)", [{"a"}, set()]),
        ("with x:\n    return 'a'", [{"a"}]),
        ("for y in x:\n    return 'a'", [{"a"}, set()]),
        ("while True:\n    return 'a'", [{"a"}]),
        ("while True:\n    if x:\n        break\n    return 'a'", [{"a"}, set()]),
        (
            "match x:\n    case 1:\n        return 'a'\n    case _:\n        return 'b'",
            [{"a"}, {"b"}],
        ),
        ("match x:\n    case 1:\n        return 'a'", [{"a"}, set()]),
        ("def inner():\n    return x\nreturn 'a'", [{"a"}]),
        ("if x:\n    return 'a'\nreturn f'load_{x}'", None),
        ("return [x, 'b']", None),
        ("raise ValueError", None),
    ],
)
def test_literal_returns(body, expected):
    result = literal_returns(function(body))
    assert result == (None if expected is None else tuple(map(frozenset, expected)))


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        ("return [x, 'b']", True),
        ("return ['a', *x]", True),
        ("return [f'load_{y}' for y in x]", True),
        ("return x if x else ['a', x]", True),
        ("found = []\nfound.append(x)\nreturn found", True),
        ("found: list[str] = []\nreturn found", True),
        ("return [x]", False),
        ("return x", False),
        ("return f'load_{x}'", False),
        ("other = [1]\nreturn x", False),
    ],
)
def test_returns_several(body, expected):
    assert returns_several(function(body)) == expected
