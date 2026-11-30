"""Static DF-08 findings: code written against a parameter file's text instead of the bound arguments.

The platform binds the parameter file before ``run()`` (development guide DF-08): table URIs arrive absolute and
pinned, outputs carry their write mode, and the working directory while a run executes is not the project root.
The patterns below only hold against the file's text. The execution-plan check reports the ones that fail while the
plan resolves; these findings also cover operators and branches that fail only once the run executes.
"""
from __future__ import annotations

import ast
from pathlib import Path, PurePosixPath

from .platform_environment import read_bounded
from .schema import diagnostic

CODE_DIRS = frozenset({'flows', 'operators'})
MAX_FINDINGS = 64
URI_PREFIX = ('绑定后的表 uri 是绝对路径，startswith("data/") 这类判断永远不成立；位置是否在 data/ 下由平台检查，'
              '删除这项判断，把 uri 直接交给读写接口（DF-08）。')
PARAMETER_FILE = '代码不读取参数文件 {path}：平台把它解析后作为 run() 的入参传入，请从入参取值（DF-08）。'
DATA_PATH = ('不要用 __file__ 或当前目录拼接数据路径：运行时的当前目录不是项目根目录，数据位置应在参数文件中声明，'
             '由平台解析后作为入参传入（DF-08）。')
_DATA_DIRS = frozenset({'data', 'runs', 'logs'})
_CWD_CALLS = frozenset({'os.getcwd', 'getcwd', 'Path.cwd', 'pathlib.Path.cwd'})
_DIRNAME_CALLS = frozenset({'os.path.dirname', 'path.dirname', 'dirname'})
_PATH_CALLS = frozenset({'os.path.join', 'path.join', 'Path', 'pathlib.Path', 'PurePath', 'PurePosixPath', 'open'})
_MAX_BYTES = 512 * 1024


def _normalized(text):
    text = text.strip().replace('\\', '/')
    while text.startswith('./'):
        text = text[2:]
    return text


def _dotted(node):
    parts = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    if isinstance(node, ast.Name):
        parts.append(node.id)
        return '.'.join(reversed(parts))
    return None


def _call_name(node):
    return _dotted(node.func) if isinstance(node, ast.Call) else None


def _docstrings(tree):
    found = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)) and node.body:
            first = node.body[0]
            if isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant) and isinstance(first.value.value, str):
                found.add(id(first.value))
    return found


def _names_uri(node):
    for child in ast.walk(node):
        if isinstance(child, ast.Subscript) and isinstance(child.slice, ast.Constant) and child.slice.value == 'uri':
            return True
        if isinstance(child, ast.Name) and 'uri' in child.id.lower():
            return True
        if isinstance(child, ast.Attribute) and 'uri' in child.attr.lower():
            return True
        if (isinstance(child, ast.Call) and isinstance(child.func, ast.Attribute) and child.func.attr == 'get'
                and child.args and isinstance(child.args[0], ast.Constant) and child.args[0].value == 'uri'):
            return True
    return False


def _data_prefix_check(node):
    if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == 'startswith'
            and node.args and _names_uri(node.func.value)):
        return False
    values = node.args[0].elts if isinstance(node.args[0], ast.Tuple) else [node.args[0]]
    for value in values:
        if isinstance(value, ast.Constant) and isinstance(value.value, str):
            text = _normalized(value.value)
            if text == 'data' or text.startswith('data/'):
                return True
    return False


def _chain(node):
    """Operands of an ``a / b / c`` path chain, left to right."""
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Div):
        return [*_chain(node.left), node.right]
    return [node]


def _joined_suffix(operands):
    """The trailing string constants of path operands joined with '/'."""
    tail = []
    for operand in reversed(operands):
        if not (isinstance(operand, ast.Constant) and isinstance(operand.value, str)):
            break
        tail.append(_normalized(operand.value).strip('/'))
    return '/'.join(reversed(tail))


def _climbs(node):
    """Directory levels an expression climbs from a file: .parent, .parents[i], dirname(), '..'."""
    count = 0
    for child in ast.walk(node):
        if isinstance(child, ast.Attribute) and child.attr == 'parent':
            count += 1
        elif isinstance(child, ast.Subscript) and isinstance(child.value, ast.Attribute) and child.value.attr == 'parents':
            index = child.slice.value if isinstance(child.slice, ast.Constant) and type(child.slice.value) is int else 1
            count += index + 1
        elif _call_name(child) in _DIRNAME_CALLS:
            count += 1
        elif isinstance(child, ast.Constant) and child.value == '..':
            count += 1
    return count


def _origin(node, tainted):
    """('cwd', 0) or ('file', climbs) when an expression is built from the current directory or ``__file__``."""
    kind, inherited = None, 0
    for child in ast.walk(node):
        if isinstance(child, ast.Name) and child.id == '__file__':
            kind = kind or 'file'
        elif _call_name(child) in _CWD_CALLS:
            kind = 'cwd'
        elif isinstance(child, ast.Name) and child.id in tainted:
            source, climbs = tainted[child.id]
            kind = 'cwd' if 'cwd' in (kind, source) else 'file'
            inherited = max(inherited, climbs)
    return None if kind is None else (kind, inherited + _climbs(node))


def _tainted_names(tree):
    tainted = {}
    assigns = [n for n in ast.walk(tree) if isinstance(n, (ast.Assign, ast.AnnAssign)) and n.value is not None]
    for _ in range(4):
        changed = False
        for node in assigns:
            origin = _origin(node.value, tainted)
            if origin is None:
                continue
            for target in (node.targets if isinstance(node, ast.Assign) else [node.target]):
                if not isinstance(target, ast.Name):
                    continue
                previous = tainted.get(target.id)
                merged = origin if previous is None else (
                    'cwd' if 'cwd' in (previous[0], origin[0]) else 'file', max(previous[1], origin[1]))
                if merged != previous:
                    tainted[target.id], changed = merged, True
        if not changed:
            break
    return tainted


def _file_findings(tree, parameter_files):
    docstrings = _docstrings(tree)
    tainted = _tainted_names(tree)
    parents = {id(child): node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}

    def strings(node):
        return [c.value for c in ast.walk(node)
                if isinstance(c, ast.Constant) and isinstance(c.value, str) and id(c) not in docstrings]

    def names_parameter_file(text):
        text = _normalized(text).strip('/')
        return next((p for p in parameter_files if text == p or text.endswith('/' + p)), None)

    for node in ast.walk(tree):
        line = getattr(node, 'lineno', None)
        if _data_prefix_check(node):
            yield line, URI_PREFIX
        top_chain = (isinstance(node, ast.BinOp) and isinstance(node.op, ast.Div)
                     and not (isinstance(parents.get(id(node)), ast.BinOp) and isinstance(parents[id(node)].op, ast.Div)))
        name = _call_name(node)
        path_call = isinstance(node, ast.Call) and (name in _PATH_CALLS or isinstance(node.func, ast.Attribute)
                                                    and node.func.attr == 'joinpath')
        if parameter_files:
            # Only path-building and path-holding uses count; a message that merely mentions the file does not.
            text = None
            if top_chain:
                text = _joined_suffix(_chain(node))
            elif path_call:
                text = _joined_suffix(node.args[:1] if name == 'open' else node.args)
            elif (isinstance(node, ast.Assign) and isinstance(node.value, ast.Constant)
                    and isinstance(node.value.value, str)):
                text = node.value.value
            found = names_parameter_file(text) if text else None
            if found:
                yield line, PARAMETER_FILE.format(path=found)
        if top_chain or path_call:
            if any(_normalized(value).split('/', 1)[0] in _DATA_DIRS for value in strings(node)):
                origin = _origin(node, tainted)
                if origin is not None and (origin[0] == 'cwd' or origin[1] >= 2):
                    yield line, DATA_PATH


def check_binding_usage(root, paths, *, parameter_files=()):
    """DF-08 findings for the ``flows/`` and ``operators/`` Python sources among ``paths`` (relative POSIX paths)."""
    root = Path(root)
    registered = sorted({_normalized(p).strip('/') for p in parameter_files if isinstance(p, str) and p})
    findings, seen = [], set()
    for rel in paths:
        parts = PurePosixPath(rel).parts
        if not parts or parts[0] not in CODE_DIRS or not rel.endswith('.py'):
            continue
        try:
            tree = ast.parse(read_bounded(root / rel, _MAX_BYTES), filename=rel)
        except (OSError, ValueError, SyntaxError, RecursionError):
            continue  # unreadable or invalid sources are reported by the checks that own them
        for line, detail in sorted(set(_file_findings(tree, registered)), key=lambda item: (item[0] or 0, item[1])):
            key = (rel, line, detail)
            if key in seen:
                continue
            seen.add(key)
            findings.append(diagnostic('DF-08', rel, detail, line=line))
            if len(findings) >= MAX_FINDINGS:
                return findings
    return findings


__all__ = ['CODE_DIRS', 'DATA_PATH', 'PARAMETER_FILE', 'URI_PREFIX', 'check_binding_usage']
