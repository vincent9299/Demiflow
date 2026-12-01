"""D15 static checks using a separate protected Git policy and immutable source objects.

The checker interprets a closed subset of source AST and never imports the
analyzed Python tree. Its output is raw evidence for the protected verifier.
"""
from __future__ import annotations

import argparse
import ast
from collections import defaultdict
from dataclasses import dataclass, field
import hashlib
import importlib.util
import json
from pathlib import Path
import re
import sys

# Resolve the scanner next to this protected program even under Python -I.
_DIAG_SPEC = importlib.util.spec_from_file_location(
    "_demiflow_protected_architecture_diagnostics", Path(__file__).resolve().with_name("architecture_diagnostics.py"))
diag = importlib.util.module_from_spec(_DIAG_SPEC)
sys.modules[_DIAG_SPEC.name] = diag
_DIAG_SPEC.loader.exec_module(diag)

POLICY_PATH = "operator-static-policy.json"
POLICY_SCHEMA = "demiflow.operator-static-policy.v2"
EVIDENCE_SCHEMA = "demiflow.operator-static-evidence.v1"
_ROLES = {"common", "operator", "contract", "assembly", "authority", "domain", "other"}
_DIRECTORY_FILE = re.compile(r"demiflow/(?:[A-Za-z_][A-Za-z_0-9]*/)*[A-Za-z_][A-Za-z_0-9]*\.py\Z")
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z_0-9]*\Z")
_REFERENCE = re.compile(r"demiflow(?:\.[A-Za-z_][A-Za-z_0-9]*)*(?::[A-Za-z_][A-Za-z_0-9.]*)?\Z")
_DEFINITION = re.compile(r"demiflow(?:\.[A-Za-z_][A-Za-z_0-9]*)*:(?:<module>|[A-Za-z_][A-Za-z_0-9]*(?:\.[A-Za-z_][A-Za-z_0-9]*)*)\Z")
_DYNAMIC = {"importlib:import_module", "builtins:__import__"}
_MAX_TRACE = 32
_MAX_EVIDENCE_ITEMS = 128


def _policy_error(message):
    raise diag.DiagnosticError("static_policy", message)


def _fields(value, keys, message):
    if type(value) is not dict or set(value) != set(keys):
        _policy_error(message)


def _unique_object(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        _policy_error("Duplicate protected policy key")
    return result


def _bounded_entries(value, patterns):
    if type(value) is not list or len(value) > 20000:
        _policy_error("Invalid protected policy list")
    entries = set()
    for entry in value:
        if (type(entry) is not list or len(entry) != len(patterns)
                or any(type(item) is not str or not pattern.fullmatch(item)
                       for item, pattern in zip(entry, patterns))):
            _policy_error("Invalid protected policy entry")
        entries.add(tuple(entry))
    if len(entries) != len(value):
        _policy_error("Duplicate protected policy entry")
    return entries


def _owner(value, *, default=False):
    _fields(value, ("module_id", "role"), "Invalid definition ownership")
    if (type(value["module_id"]) is not str or type(value["role"]) is not str
            or value["module_id"] not in {f"{n:02}" for n in range(1, 17)}
            or value["role"] not in _ROLES):
        _policy_error("Unknown module or role in definition ownership")
    if default and value["role"] == "assembly":
        _policy_error("Assembly ownership requires an exact function definition")
    return value


def _metadata(repo, args, budget):
    with diag.GitReader(repo, args, budget) as reader:
        return reader.output(budget.limits.metadata_bytes)


def _git_common_dir(repo, budget):
    value = _metadata(repo, ["rev-parse", "--path-format=absolute", "--git-common-dir"], budget)
    return Path(value.decode().strip()).resolve(strict=True)


def _protected_policy(repository, commit, budget, record):
    identity = diag.fixed_inputs(repository, commit, commit, budget)["base"]
    record.update(identity)
    raw_path = _metadata(repository, ["ls-tree", "-z", "-l", identity["tree_sha"], "--", POLICY_PATH], budget)
    entries = list(filter(None, raw_path.split(b"\0")))
    if len(entries) != 1:
        _policy_error("Missing fixed protected static policy")
    meta, raw_name = entries[0].split(b"\t", 1)
    mode, kind, oid, _ = meta.decode("ascii").split()
    if mode not in ("100644", "100755") or kind != "blob" or raw_name.decode() != POLICY_PATH:
        _policy_error("Protected static policy must be a regular Git blob")
    with diag.GitReader(repository, ["cat-file", "--batch"], budget) as reader:
        observed, raw = reader.object(oid, min(1 << 20, budget.limits.blob_bytes))
    if observed != "blob":
        _policy_error("Protected static policy object differs")
    record.update(blob_sha=oid, sha256=hashlib.sha256(raw).hexdigest())
    policy = json.loads(raw, object_pairs_hook=_unique_object)
    if type(policy) is not dict or policy.get("schema") != POLICY_SCHEMA:
        _policy_error("Static policy v2 is required; v1 is not function-level evidence")
    _fields(policy, ("schema", "owners", "definitions", "allowed_edges", "identity_fields", "identity_symbols",
                     "authority_fields", "operator_calls", "narrow_ports", "ports"), "Protected static policy has unexpected fields")
    if type(policy["owners"]) is not dict:
        _policy_error("Unknown static policy schema or missing owner map")
    owners = policy["owners"]
    if not 0 < len(owners) <= budget.limits.modules or any(
            not _DIRECTORY_FILE.fullmatch(path) for path in owners):
        _policy_error("Protected owners must identify exact source paths and known roles")
    owners = {path: _owner(value, default=True) for path, value in owners.items()}
    definitions = policy["definitions"]
    if (type(definitions) is not dict or len(definitions) > budget.limits.rows
            or any(not _DEFINITION.fullmatch(key) for key in definitions)):
        _policy_error("Invalid qualified definition ownership")
    definitions = {key: _owner(value) for key, value in definitions.items()}
    if policy["ports"] != []:
        _policy_error("Port capability proofs are not implemented; no port exception is admitted")
    edges = _bounded_entries(policy["allowed_edges"], (_DEFINITION, _REFERENCE))
    return {"owners": owners, "definitions": definitions, "edges": edges,
            "identity_fields": {key for key, in _bounded_entries(policy["identity_fields"], (_IDENTIFIER,))},
            "identity_symbols": {key for key, in _bounded_entries(policy["identity_symbols"], (_REFERENCE,))},
            "authority_fields": {key for key, in _bounded_entries(policy["authority_fields"], (_IDENTIFIER,))},
            "operator_calls": {key for key, in _bounded_entries(policy["operator_calls"], (_REFERENCE,))},
            "narrow_ports": {key for key, in _bounded_entries(policy["narrow_ports"], (_REFERENCE,))}}


@dataclass(frozen=True, order=True)
class Ref:
    module: str
    symbol: str = ""

    @property
    def text(self):
        return self.module + (":" + self.symbol if self.symbol else "")

    def attribute(self, name, modules):
        module = self.module + "." + name
        if not self.symbol and module in modules:
            return Ref(module)
        return Ref(self.module, ".".join(filter(None, (self.symbol, name))))


def _internal(name):
    return name == "demiflow" or name.startswith("demiflow.")


def _from_ref(origin, symbol, modules):
    module = origin + "." + symbol
    return Ref(module) if module in modules else Ref(origin, symbol)


def _closed_export_value(node, bindings, budget, depth=0, evaluated=None):
    """Interpret only bounded literal export tables, never candidate Python."""
    budget.check()
    evaluated = [0] if evaluated is None else evaluated
    evaluated[0] += 1
    budget.admit('rows', evaluated[0])
    if depth >= _MAX_TRACE:
        raise ValueError('Export table exceeds the closed expression depth')
    evaluate = lambda item, env=bindings: _closed_export_value(item, env, budget, depth + 1, evaluated)
    if isinstance(node, ast.Constant) and (type(node.value) in (str, int, float, bool) or node.value is None):
        return node.value
    if isinstance(node, ast.Name) and node.id in bindings:
        return bindings[node.id]
    if isinstance(node, ast.Subscript):
        value, key = evaluate(node.value), evaluate(node.slice)
        if type(value) is not dict or type(key) is not str or key not in value:
            raise ValueError('Export projection requires a literal mapping key')
        return value[key]
    if isinstance(node, (ast.Tuple, ast.List)):
        budget.admit('rows', len(node.elts))
        return tuple(evaluate(item) for item in node.elts)
    if isinstance(node, ast.Dict):
        result = {}
        for key, value in zip(node.keys, node.values):
            additions = evaluate(value) if key is None else {evaluate(key): evaluate(value)}
            if type(additions) is not dict or result.keys() & additions.keys():
                raise ValueError('Export table is not an unambiguous literal mapping')
            result.update(additions)
            budget.admit('rows', len(result))
        return result
    if isinstance(node, ast.DictComp) and len(node.generators) == 1:
        clause, = node.generators
        if not isinstance(clause.target, ast.Name) or clause.ifs or clause.is_async:
            raise ValueError('Export comprehension is not closed')
        values = evaluate(clause.iter)
        if type(values) is not tuple:
            raise ValueError('Export comprehension requires a literal sequence')
        result = {}
        for item in values:
            env = {**bindings, clause.target.id: item}
            key, value = evaluate(node.key, env), evaluate(node.value, env)
            if key in result:
                raise ValueError('Duplicate export')
            result[key] = value
            budget.admit('rows', len(result))
        return result
    raise ValueError('Export table contains an unproved expression')


def _proven_lazy_exports(meta, tree, budget):
    """Follow closed facade implementations, not a table that merely claims exports.

    Both the actual getter and its immutable declaration must match. Unknown
    loaders, table mutations and shadowed importer/builtins retain the ordinary
    unresolved-import failure. No policy exemption or filename grants trust.
    """
    if not meta['is_package']:
        return {}, set()
    getters = [node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == '__getattr__']
    if len(getters) != 1:
        return {}, set()
    getter, = getters
    prefix = '''def __getattr__(name):
    if name not in _EXPORTS:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module_name, attribute = _EXPORTS[name]
'''
    tails = [
        '''    value = getattr(_import_module(module_name, __name__), attribute)
    globals()[name] = value
    return value
''',
        '''    module = _import_module(module_name, __name__)
    value = module if attribute is None else getattr(module, attribute)
    globals()[name] = value
    return value
''',
    ]
    forms = [ast.parse(prefix + tail).body[0] for tail in tails]
    direct = ast.parse('''def __getattr__(name):
    if name not in __all__:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = getattr(_import_module('.pipeline', __name__), name)
    globals()[name] = value
    return value
''').body[0]
    shape = ast.dump(getter, include_attributes=False)
    is_direct = shape == ast.dump(direct, include_attributes=False)
    if not is_direct and all(shape != ast.dump(form, include_attributes=False) for form in forms):
        return {}, set()
    assignments = {}
    importer = []
    for node in tree.body:
        if isinstance(node, ast.ImportFrom):
            for alias in node.names:
                if alias.asname == '_import_module':
                    importer.append((node.module, node.level, alias.name))
        elif isinstance(node, ast.Assign):
            if len(node.targets) != 1 or not isinstance(node.targets[0], ast.Name):
                return {}, set()
            name = node.targets[0].id
            if name in assignments or any(isinstance(part, ast.Call) for part in ast.walk(node.value)):
                return {}, set()
            assignments[name] = node
        elif isinstance(node, ast.Expr):
            # __all__.append does not change a getter guarded by _EXPORTS.
            value = node.value
            append = (not is_direct and isinstance(value, ast.Call) and not value.keywords
                and isinstance(value.func, ast.Attribute) and value.func.attr == 'append'
                and isinstance(value.func.value, ast.Name) and value.func.value.id == '__all__'
                and len(value.args) == 1 and isinstance(value.args[0], ast.Constant)
                and type(value.args[0].value) is str)
            if not append and not (isinstance(value, ast.Constant) and type(value.value) is str):
                return {}, set()
        elif not isinstance(node, (ast.FunctionDef, ast.Import, ast.Pass)):
            return {}, set()
    if importer != [('importlib', 0, 'import_module')]:
        return {}, set()
    table = assignments.get('__all__' if is_direct else '_EXPORTS')
    if table is None:
        return {}, set()
    protected = {'_import_module', '__name__', 'getattr', 'globals', 'AttributeError', '__getattr__'}
    getter_nodes = set(ast.walk(getter))
    table_nodes = set(ast.walk(table))
    directories = [value for value in tree.body if isinstance(value, ast.FunctionDef) and value.name == '__dir__']
    directory_form = ast.parse('''def __dir__():
    return sorted(set(globals()) | set(__all__))
''').body[0]
    directory_nodes = set()
    if len(directories) == 1 and ast.dump(directories[0], include_attributes=False) == ast.dump(directory_form, include_attributes=False):
        directory_nodes = set(ast.walk(directories[0]))
    for node in ast.walk(tree):
        if isinstance(node, ast.Name) and node.id in protected and isinstance(node.ctx, (ast.Store, ast.Del)):
            return {}, set()
        if (isinstance(node, (ast.FunctionDef, ast.ClassDef)) and node.name in protected and node is not getter):
            return {}, set()
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            for alias in node.names:
                bound = alias.asname or alias.name.split('.')[0]
                if bound in protected and not (isinstance(node, ast.ImportFrom)
                        and node.module == 'importlib' and node.level == 0
                        and alias.name == 'import_module' and alias.asname == '_import_module'):
                    return {}, set()
        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
                and node.func.id == 'globals' and node not in getter_nodes and node not in directory_nodes):
            return {}, set()
        # No alias or mutation of the dispatch table may escape this getter.
        if (isinstance(node, ast.Name) and node.id == ('__all__' if is_direct else '_EXPORTS')
                and node not in getter_nodes and node not in table_nodes):
            if not is_direct or node not in directory_nodes:
                # A passive _EXPORTS comprehension in the original direct
                # facade is metadata only; it must itself evaluate closed.
                other = assignments.get('_EXPORTS') if is_direct else None
                if other is None or node not in set(ast.walk(other)):
                    return {}, set()
    try:
        bindings = {}
        if '__all__' in assignments:
            bindings['__all__'] = _closed_export_value(assignments['__all__'].value, {}, budget)
        values = _closed_export_value(table.value, bindings, budget)
        if is_direct:
            if type(values) is not tuple:
                raise ValueError('Direct facade requires closed names')
            values = {name: ('.pipeline', name) for name in values}
            if '_EXPORTS' in assignments:
                _closed_export_value(assignments['_EXPORTS'].value, bindings, budget)
        if type(values) is not dict:
            raise ValueError('Facade requires closed mapping')
        exports = {}
        for name, pair in values.items():
            if (type(name) is not str or not _IDENTIFIER.fullmatch(name)
                    or type(pair) is not tuple or len(pair) != 2 or type(pair[0]) is not str
                    or pair[1] is not None and (type(pair[1]) is not str or not _IDENTIFIER.fullmatch(pair[1]))):
                raise ValueError('Invalid facade target')
            target, attribute = pair
            if target.startswith('.'):
                target = diag.relative_name(target.lstrip('.'), len(target) - len(target.lstrip('.')), meta['module'])
            if not _internal(target):
                raise ValueError('Facade target is outside the closed internal module set')
            exports[name] = [Ref(target, attribute or '')]
    except (ValueError, TypeError):
        return {}, set()
    return exports, {node.lineno for node in getter_nodes if isinstance(node, ast.Call)}


def _proven_manifest_exports(meta, tree, budget, load_literal):
    """Prove the entire facade and its passive imported table from Git blobs."""
    body = [node for node in tree.body if not (isinstance(node, ast.Expr)
            and isinstance(node.value, ast.Constant) and type(node.value.value) is str)]
    if len(body) != 6 or not isinstance(body[1], ast.ImportFrom):
        return {}, set()
    declaration = body[1]
    if len(declaration.names) != 1 or declaration.names[0].asname is not None:
        return {}, set()
    symbol = declaration.names[0].name
    if symbol in {'import_module', 'getattr', 'globals', 'tuple', 'set', 'sorted',
                  'AttributeError', '_EXPORTS', '__all__', '__getattr__', '__dir__'}:
        return {}, set()
    if not isinstance(body[2], ast.Assign):
        return {}, set()
    projection = body[2].value
    base = projection
    while isinstance(base, ast.Subscript) and isinstance(base.slice, ast.Constant) and type(base.slice.value) is str:
        base = base.value
    if not isinstance(base, ast.Name) or base.id != symbol:
        return {}, set()
    expected = ast.parse('''from importlib import import_module
from ._surface import SURFACE
_EXPORTS = SURFACE
__all__ = tuple(_EXPORTS)
def __getattr__(name):
    if name not in _EXPORTS:
        raise AttributeError(name)
    module, member = _EXPORTS[name]
    value = getattr(import_module(module), member)
    globals()[name] = value
    return value
def __dir__():
    return sorted(set(globals()) | set(__all__))
''').body
    expected[1], expected[2].value = declaration, projection
    if any(ast.dump(a, include_attributes=False) != ast.dump(b, include_attributes=False)
           for a, b in zip(body, expected)):
        return {}, set()
    package = meta['module'] if meta['is_package'] else meta['module'].rpartition('.')[0]
    origin = diag.relative_name(declaration.module, declaration.level, package)
    if not _internal(origin):
        return {}, set()
    try:
        values = _closed_export_value(projection, {symbol: load_literal(origin, symbol)}, budget)
        if type(values) is not dict:
            raise ValueError('Facade requires a literal export mapping')
        exports = {}
        for name, pair in values.items():
            if (type(name) is not str or not _IDENTIFIER.fullmatch(name)
                    or type(pair) is not tuple or len(pair) != 2
                    or any(type(item) is not str for item in pair)
                    or not _internal(pair[0]) or not _IDENTIFIER.fullmatch(pair[1])):
                raise ValueError('Facade has an invalid literal target')
            exports[name] = [Ref(*pair)]
        return exports, {node.lineno for node in ast.walk(body[4]) if isinstance(node, ast.Call)}
    except (ValueError, TypeError, KeyError):
        return {}, set()


@dataclass
class Scope:
    parent: Scope | None = None
    bindings: dict = field(default_factory=lambda: defaultdict(list))
    nodes: list = field(default_factory=list)
    module: str = ""
    qualified: str = ""

    @property
    def definition(self):
        return self.module + ":" + (self.qualified or "<module>")

    def lookup(self, name):
        if name in self.bindings:
            return self, self.bindings[name]
        if self.parent is not None:
            return self.parent.lookup(name)
        return self, []


def _scopes(tree, package, modules, budget, *, module):
    root = Scope(module=module)
    scopes = [root]
    remaining = [(tree, root)]
    while remaining:
        node, scope = remaining.pop()
        budget.check()
        scope.nodes.append(node)
        if isinstance(node, ast.Import):
            for alias in node.names:
                name = alias.asname or alias.name.split(".")[0]
                scope.bindings[name].append(Ref(alias.name if alias.asname else name))
        elif isinstance(node, ast.ImportFrom):
            origin = diag.relative_name(node.module, node.level, package)
            for alias in node.names:
                if alias.name != "*":
                    scope.bindings[alias.asname or alias.name].append(_from_ref(origin, alias.name, modules))
        elif isinstance(node, (ast.Assign, ast.AnnAssign, ast.NamedExpr)):
            def bind(target, value):
                if isinstance(target, ast.Name):
                    scope.bindings[target.id].append(value)
                elif isinstance(target, (ast.Tuple, ast.List)):
                    literal = isinstance(value, (ast.Tuple, ast.List)) and len(target.elts) == len(value.elts)
                    for index, child in enumerate(target.elts):
                        bind(child, value.elts[index] if literal else value)
                elif isinstance(target, ast.Starred):
                    bind(target.value, value)
            for target in node.targets if isinstance(node, ast.Assign) else (node.target,):
                bind(target, node.value)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda, ast.ClassDef)):
            name = getattr(node, "name", f"<lambda@{node.lineno}:{node.col_offset}>")
            qualified = ".".join(filter(None, (scope.qualified, name)))
            if hasattr(node, "name"):
                scope.bindings[node.name].append(Ref(module, qualified))
            inner = Scope(scope, module=module, qualified=qualified)
            scopes.append(inner)
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
                arguments = node.args
                for arg in (*arguments.posonlyargs, *arguments.args, *arguments.kwonlyargs,
                            arguments.vararg, arguments.kwarg):
                    if arg is not None:
                        # A type annotation is not the runtime origin of a value.
                        inner.bindings[arg.arg].append(None)
            body = node.body if isinstance(node.body, list) else [node.body]
            body_nodes = set(body)
            remaining.extend((child, inner) for child in reversed(body))
            remaining.extend((child, scope) for child in ast.iter_child_nodes(node) if child not in body_nodes)
        else:
            remaining.extend((child, scope) for child in reversed(list(ast.iter_child_nodes(node))))
    return scopes


def _index_definitions(tree, module, budget):
    """Index actual lexical definitions, including class members, without execution."""
    result = {"<module>": {"kind": "module", "line": 1}}
    pending = [(tree, "")]
    while pending:
        node, parent = pending.pop()
        budget.check()
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Lambda)):
            name = getattr(node, "name", f"<lambda@{node.lineno}:{node.col_offset}>")
            qualified = ".".join(filter(None, (parent, name)))
            if qualified in result:
                raise diag.DiagnosticError("static_definition", "Ambiguous definition: " + module + ":" + qualified)
            result[qualified] = {"kind": "class" if isinstance(node, ast.ClassDef) else "function", "line": node.lineno}
            # Defaults/decorators execute in the enclosing scope, not the body.
            body = node.body if isinstance(node.body, list) else [node.body]
            pending.extend((child, qualified) for child in body)
            pending.extend((child, parent) for child in ast.iter_child_nodes(node) if child not in body)
            continue
        if isinstance(node, (ast.Assign, ast.AnnAssign, ast.NamedExpr)):
            targets = node.targets if isinstance(node, ast.Assign) else (node.target,)
            for target in targets:
                for part in ast.walk(target):
                    if isinstance(part, ast.Name) and isinstance(part.ctx, ast.Store):
                        qualified = ".".join(filter(None, (parent, part.id)))
                        previous = result.get(qualified)
                        if previous and previous["kind"] != "value":
                            raise diag.DiagnosticError("static_definition", "Shadowed definition: " + module + ":" + qualified)
                        result[qualified] = {"kind": "value", "line": part.lineno}
        pending.extend((child, parent) for child in ast.iter_child_nodes(node))
        budget.admit("rows", len(result))
    return result


def _literal_import(node, package):
    first = node.args[0] if node.args else next((kw.value for kw in node.keywords if kw.arg == "name"), None)
    if not isinstance(first, ast.Constant) or type(first.value) is not str:
        return None
    name = first.value
    if not name.startswith("."):
        return name
    selected = node.args[1] if len(node.args) > 1 else next(
        (kw.value for kw in node.keywords if kw.arg == "package"), None)
    if isinstance(selected, ast.Constant) and type(selected.value) is str:
        package = selected.value
    elif selected is not None and not (isinstance(selected, ast.Name) and selected.id == "__package__"):
        return None
    return diag.relative_name(name.lstrip("."), len(name) - len(name.lstrip(".")), package) or None


def _expression(expr, scope, modules, package, budget, visited=frozenset()):
    budget.check()
    if isinstance(expr, Ref):
        return {expr}
    if len(visited) >= _MAX_TRACE:
        raise diag.DiagnosticError("static_trace", "Static alias following exceeds its bound")
    if isinstance(expr, ast.Name):
        hold, aliases = scope.lookup(expr.id)
        key = (id(hold), expr.id)
        if key in visited:
            return set()
        if not aliases and expr.id in ("__import__", "getattr", "isinstance", "issubclass"):
            return {Ref("builtins", expr.id)}
        return {ref for value in aliases for ref in _expression(value, hold, modules, package, budget, visited | {key})}
    if isinstance(expr, ast.Attribute):
        return {ref.attribute(expr.attr, modules) for ref in
                _expression(expr.value, scope, modules, package, budget, visited)}
    if isinstance(expr, ast.Call):
        called = _expression(expr.func, scope, modules, package, budget, visited)
        if any(ref.text in _DYNAMIC for ref in called):
            name = _literal_import(expr, package)
            return {Ref(name)} if name else set()
        if (Ref("builtins", "getattr") in called and len(expr.args) in (2, 3) and not expr.keywords
                and isinstance(expr.args[1], ast.Constant) and type(expr.args[1].value) is str):
            result = {ref.attribute(expr.args[1].value, modules) for ref in
                      _expression(expr.args[0], scope, modules, package, budget, visited)}
            if len(expr.args) == 3:
                result.update(_expression(expr.args[2], scope, modules, package, budget, visited))
            return result
    return set()


def _trace(ref, modules, exports, budget):
    pending = [(ref, ())]
    while pending:
        candidate, path = pending.pop()
        budget.check()
        if candidate in path or len(path) >= _MAX_TRACE:
            yield None, (*path, candidate)
            continue
        path = (*path, candidate)
        symbol, _, remainder = candidate.symbol.partition(".")
        known = exports.get(candidate.module, {})
        if not _internal(candidate.module):
            yield candidate, path
            continue
        if (candidate.module in modules and not remainder and symbol not in known
                and symbol in {'__name__', '__package__', '__file__', '__doc__'}):
            yield candidate, path
            continue
        if candidate.module not in modules or symbol and symbol not in known:
            yield None, path
            continue
        aliases = known.get(symbol, ())
        if not aliases:
            if not candidate.symbol or candidate.symbol in modules[candidate.module]["definitions"]:
                yield candidate, path
            else:
                yield None, path
        else:
            for alias in reversed(aliases):
                for attribute in remainder.split(".") if remainder else ():
                    alias = alias.attribute(attribute, modules)
                pending.append((alias, path))


class Findings:
    def __init__(self, budget):
        self.budget = budget
        self.items = {}

    def add(self, rule, path, line, actual, expected, chain=(), *, caller=""):
        key = (rule, path, line, actual, tuple(chain), caller)
        if key not in self.items:
            self.budget.admit("rows", len(self.items) + 1)
            self.items[key] = {"rule": rule, "file": path, "line": line, "actual": actual,
                               "expected": expected, "chain": list(chain)}
            if caller:
                self.items[key]["caller"] = caller

    def ordered(self):
        selected = []
        size = 0
        for key in sorted(self.items)[:_MAX_EVIDENCE_ITEMS]:
            row = self.items[key]
            bounded = {**row, "actual": _evidence_text(row["actual"]), "expected": _evidence_text(row["expected"]),
                       "chain": [_evidence_text(step) for step in row["chain"]]}
            if "caller" in row:
                bounded["caller"] = _evidence_text(row["caller"])
            size += len(json.dumps(bounded).encode("utf-8"))
            if size > self.budget.limits.report_bytes // 4:
                break
            selected.append(bounded)
        return selected


def _evidence_text(value):
    if len(value) <= 256:
        return value
    digest = hashlib.sha256(value.encode("utf-8", "replace")).hexdigest()
    return f"{value[:192]}… (sha256={digest})"


def _ownership(definition, path, policy):
    module, _, name = definition.partition(":")
    while name:
        explicit = policy["definitions"].get(module + ":" + name)
        if explicit and (name == definition.partition(":")[2] or explicit["role"] != "assembly"):
            return explicit
        name = name.rpartition(".")[0]
    return policy["owners"].get(path)


def _caller(meta, line):
    return meta["callers"].get(line, meta["module"] + ":<module>")


def _check_edge(source, line, ref, modules, exports, policy, findings, budget, *, caller):
    for target, trace in _trace(ref, modules, exports, budget):
        chain = tuple(item.text for item in trace)
        if target is None:
            findings.add("unresolved_export", source, line, ref.text,
                         "resolvable original runtime definition", chain, caller=caller)
            continue
        if not _internal(target.module):
            continue  # External package imports have their own build-dependency checks.
        destination = modules[target.module]["path"]
        if target.module + ":" + (target.symbol or "<module>") == caller:
            continue
        origin = _ownership(caller, source, policy)
        owner = _ownership(target.module + ":" + (target.symbol or "<module>"), destination, policy)
        if origin is None or owner is None:
            continue  # The missing protected ownership is reported separately.
        role, target_role = origin["role"], owner["role"]
        common = origin["module_id"] in {"03", "04", "06", "07", "08", "09", "11", "13", "14", "15"}
        domain = owner["module_id"] == "10" or target_role in {"operator", "domain"}
        context = "caller=" + caller + "; "
        if (origin["module_id"] == "16" or role == "contract") and (
                owner["module_id"] != "16" or target_role != "contract"):
            findings.add("contract_runtime_dependency", source, line, target.text,
                         context + "neutral contracts cannot acquire runtime or domain implementations", chain, caller=caller)
        elif (common or role in {"common", "authority", "assembly"}) and domain:
            findings.add("common_domain_dependency", source, line, target.text,
                         context + "an exact port proof is required; ordinary allow edges cannot authorize domain access", chain, caller=caller)
        elif (origin["module_id"] == "10" or role in {"operator", "domain"}) and (
                target_role == "authority" or owner["module_id"] in {"01", "03", "07", "08", "13", "14", "15"}):
            findings.add("operator_authority", source, line, target.text,
                         context + "operator receives only its narrow capability port", chain, caller=caller)
        elif (caller, target.text) not in policy["edges"]:
            findings.add("edge_not_allowed", source, line, target.text,
                         context + "exact caller and original target in protected allowed edges", chain, caller=caller)


def _provenance(expressions, scope, modules, package, field_names, budget, *, narrow_ports=None):
    """Follow local aliases and literal carriers at the point being used."""
    pending = [(expr, scope) for expr in expressions]
    seen, fields, refs = set(), set(), set()
    while pending:
        budget.check()
        expr, current = pending.pop()
        key = (id(expr), id(current))
        if key in seen:
            continue
        seen.add(key)
        budget.admit("rows", len(seen))
        if isinstance(expr, ast.Name):
            holder, aliases = current.lookup(expr.id)
            pending.extend((value, holder) for value in aliases)
        elif isinstance(expr, ast.Attribute):
            if expr.attr in field_names:
                fields.add(expr.attr)
            refs.update(_expression(expr, current, modules, package, budget))
        elif isinstance(expr, ast.Subscript):
            if isinstance(expr.slice, ast.Constant) and type(expr.slice.value) is str and expr.slice.value in field_names:
                fields.add(expr.slice.value)
        elif isinstance(expr, ast.Dict):
            pending.extend((value, current) for value in (*expr.keys, *expr.values))
        elif isinstance(expr, (ast.Tuple, ast.List, ast.Set)):
            pending.extend((value, current) for value in expr.elts)
        elif isinstance(expr, ast.Starred):
            pending.append((expr.value, current))
        elif isinstance(expr, ast.Call):
            constructors = _expression(expr.func, current, modules, package, budget)
            refs.update(constructors)
            refs.update(_expression(expr, current, modules, package, budget))
            if (Ref("builtins", "getattr") in constructors and len(expr.args) >= 2
                    and isinstance(expr.args[1], ast.Constant) and type(expr.args[1].value) is str
                    and expr.args[1].value in field_names):
                fields.add(expr.args[1].value)
            # Only an exact, protected narrow wrapper can intentionally capture a
            # wider authority without carrying it across the operator call.
            if narrow_ports is not None and (not constructors or
                    any(ref.text not in narrow_ports for ref in constructors)):
                pending.extend((value, current) for value in (*expr.args, *(kw.value for kw in expr.keywords)))
        elif isinstance(expr, Ref):
            refs.add(expr)
    return fields, refs


def _predicate_inputs(expr):
    if isinstance(expr, (ast.Name, ast.Attribute, ast.Call, ast.Subscript)):
        yield expr
    elif isinstance(expr, ast.UnaryOp) and isinstance(expr.op, ast.Not):
        yield from _predicate_inputs(expr.operand)
    elif isinstance(expr, ast.BoolOp):
        for value in expr.values:
            yield from _predicate_inputs(value)


def _branch_inputs(node, called):
    if isinstance(node, ast.Compare):
        return [node.left, *node.comparators]
    if isinstance(node, ast.Match):
        parts = [node.subject]
        for case in node.cases:
            for pattern in ast.walk(case.pattern):
                if isinstance(pattern, ast.MatchValue):
                    parts.append(pattern.value)
                elif isinstance(pattern, ast.MatchClass):
                    parts.append(pattern.cls)
        return parts
    if isinstance(node, ast.Subscript) and isinstance(node.ctx, ast.Load):
        return [node.slice]
    if isinstance(node, (ast.If, ast.IfExp, ast.While)):
        return list(_predicate_inputs(node.test))
    if isinstance(node, ast.Call):
        if any(ref.text in ("builtins:isinstance", "builtins:issubclass") for ref in called):
            return node.args
        if isinstance(node.func, ast.Attribute) and node.func.attr in ("get", "pop", "setdefault"):
            return node.args[:1]
    return []


def _behavior_facts(meta, node, scope, called, modules, package, policy, behavior, budget):
    path = meta["path"]
    owner = _ownership(scope.definition, path, policy)
    role = owner["role"] if owner else None
    common = owner and owner["module_id"] in {"03", "04", "06", "07", "08", "09", "11", "13", "14", "15"}
    if common or role in ("common", "authority", "assembly"):
        parts = _branch_inputs(node, called)
        if parts:
            fields, refs = _provenance(parts, scope, modules, package, policy["identity_fields"], budget)
            if fields or refs:
                behavior.append(("identity", path, node.lineno, fields, refs, (), scope.definition))
    if ((common or role in ("common", "authority", "assembly")) and policy["operator_calls"]
            and isinstance(node, ast.Call) and any(_internal(ref.module) for ref in called)):
        fields, refs = _provenance([*node.args, *(kw.value for kw in node.keywords)], scope,
                                   modules, package, policy["authority_fields"], budget,
                                   narrow_ports=policy["narrow_ports"])
        if fields or refs:
            behavior.append(("authority", path, node.lineno, fields, refs, called, scope.definition))


def _definition_targets(refs, modules, exports, budget):
    for ref in sorted(refs):
        if _internal(ref.module):
            yield from ((target, tuple(step.text for step in chain))
                        for target, chain in _trace(ref, modules, exports, budget) if target is not None)


def _check_behavior(behavior, modules, exports, policy, findings, budget):
    for kind, path, line, fields, refs, called, caller in behavior:
        budget.check()
        if kind == "identity":
            expected = "generic control dispatches on common capabilities, not concrete domain identity"
            for name in sorted(fields):
                findings.add("common_identity_dispatch", path, line, "field:" + name, expected, caller=caller)
            for target, chain in _definition_targets(refs, modules, exports, budget):
                if target.text in policy["identity_symbols"]:
                    findings.add("common_identity_dispatch", path, line, target.text, expected, chain, caller=caller)
        elif any(target.text in policy["operator_calls"] for target, _ in
                 _definition_targets(called, modules, exports, budget)):
            expected = "operator call receives only its narrow capability port"
            for name in sorted(fields):
                findings.add("operator_authority", path, line, "field:" + name, expected, caller=caller)
            for target, chain in _definition_targets(refs, modules, exports, budget):
                owner = _ownership(target.module + ":" + (target.symbol or "<module>"),
                                   modules[target.module]["path"], policy) if target.module in modules else None
                if owner and owner["role"] == "authority":
                    findings.add("operator_authority", path, line, target.text, expected, chain, caller=caller)


def _collect_module(meta, tree, modules, budget, rows, exports, uses, behavior, policy, findings, load_literal):
    module = meta["module"]
    path = meta["path"]
    package = module if meta["is_package"] else module.rpartition(".")[0]
    scopes = _scopes(tree, package, modules, budget, module=module)
    root = scopes[0]
    meta["definitions"] = _index_definitions(tree, module, budget)
    meta["callers"] = {}
    for scope in scopes:
        for node in scope.nodes:
            if hasattr(node, "lineno"):
                meta["callers"][node.lineno] = scope.definition
    exports[module] = {name: sorted({origin for value in bindings for origin in
                                    _expression(value, root, modules, package, budget)
                                    if origin != Ref(module, name)})
                       for name, bindings in root.bindings.items()}
    lazy, proved = _proven_lazy_exports(meta, tree, budget)
    if not lazy:
        lazy, proved = _proven_manifest_exports(meta, tree, budget, load_literal)
    # Normal module attributes win over __getattr__; a table cannot relabel an
    # eagerly bound implementation as a harmless lazy contract.
    for name, targets in lazy.items():
        exports[module].setdefault(name, targets)
    uses.extend((path, 1, ref, root.definition) for targets in lazy.values() for ref in targets)
    prefixes = {node.value for scope in scopes for node in scope.nodes if isinstance(node, ast.Attribute)}
    for scope in scopes:
        for node in scope.nodes:
            budget.check()
            if isinstance(node, ast.ImportFrom) and any(alias.name == "*" for alias in node.names):
                findings.add("unresolved_export", path, node.lineno, "*", "explicit runtime import identities")
            if isinstance(node, (ast.Name, ast.Attribute)) and isinstance(node.ctx, ast.Load) and node not in prefixes:
                for ref in _expression(node, scope, modules, package, budget):
                    if _internal(ref.module):
                        uses.append((path, node.lineno, ref, scope.definition))
            called = ()
            if isinstance(node, ast.Call):
                called = _expression(node.func, scope, modules, package, budget)
                if node.lineno not in proved and any(ref.text in _DYNAMIC for ref in called):
                    name = _literal_import(node, package)
                    if name is None:
                        findings.add("unresolved_dynamic", path, node.lineno, "computed importer",
                                     "literal runtime import with a resolvable identity")
                    elif _internal(name):
                        uses.append((path, node.lineno, Ref(name), scope.definition))
                if node.lineno not in proved and Ref("builtins", "getattr") in called and node.args:
                    receiver = _expression(node.args[0], scope, modules, package, budget)
                    if any(_internal(ref.module) for ref in receiver):
                        actual = _expression(node, scope, modules, package, budget)
                        if not actual:
                            findings.add("unresolved_dynamic", path, node.lineno, "computed internal attribute",
                                         "literal reference to an exact runtime definition")
                        else:
                            uses.extend((path, node.lineno, ref, scope.definition) for ref in actual if _internal(ref.module))
            _behavior_facts(meta, node, scope, called, modules, package, policy, behavior, budget)
            budget.admit("rows", len(uses) + len(behavior) + sum(map(len, rows.values())))
    return {(path, line) for line in proved}


def _validate_policy_definitions(modules, exports, policy, findings, budget):
    """Policy declarations are claims to verify, including unused port names."""
    def declared(reference, *, assembly=False):
        module, _, name = reference.partition(":")
        meta = modules.get(module)
        found = meta and meta["definitions"].get(name)
        if not found or assembly and found["kind"] != "function":
            findings.add("invalid_policy_definition", meta["path"] if meta else POLICY_PATH, 1,
                         reference, "an existing original qualified function/definition in the fixed candidate")
            return False
        return True

    for reference, owner in policy["definitions"].items():
        declared(reference, assembly=owner["role"] == "assembly")
    for caller, _ in policy["edges"]:
        declared(caller)

    def resolved(reference):
        module, _, name = reference.partition(":")
        original = None
        for target, _ in _trace(Ref(module, name), modules, exports, budget):
            if target is None or original is not None and original != target:
                break
            original = target
        else:
            if original is not None:
                return original.text
        findings.add("invalid_policy_definition", POLICY_PATH, 1, reference,
                     "one existing original runtime definition, including unused policy entries")
        return reference

    policy["edges"] = {(caller, resolved(target)) for caller, target in sorted(policy["edges"])}
    for key in ("identity_symbols", "operator_calls", "narrow_ports"):
        policy[key] = {resolved(reference) for reference in sorted(policy[key])}


def _scan(repository, fixed, policy, findings, budget):
    modules, counts = diag.modules_at(repository, fixed, budget, include_vendor=True)
    rows = {kind: [] for kind in ("static", "literal_dynamic", "symbols", "unresolved_dynamic")}
    exports, uses, behavior, proved_lazy = {}, [], [], set()
    definition_count = 0
    with diag.GitReader(repository, ["cat-file", "--batch"], budget) as reader:
        def load_literal(module, symbol):
            meta = modules.get(module)
            if meta is None:
                raise ValueError('Missing passive declaration module')
            kind, raw = reader.object(meta['oid'], budget.limits.blob_bytes)
            if kind != 'blob' or len(raw) != meta['bytes']:
                raise diag.DiagnosticError('git_protocol', 'Passive declaration differs from fixed tree')
            bindings = {}
            for node in diag.source_ast(meta, raw).body:
                if isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant) and type(node.value.value) is str:
                    continue
                if (not isinstance(node, ast.Assign) or len(node.targets) != 1
                        or not isinstance(node.targets[0], ast.Name) or node.targets[0].id in bindings):
                    raise ValueError('Imported export table is not a closed passive declaration')
                bindings[node.targets[0].id] = _closed_export_value(node.value, bindings, budget)
            return bindings[symbol]
        for meta in modules.values():
            if meta["path"] not in policy["owners"]:
                findings.add("unclassified_file", meta["path"], 1, "no protected owner",
                             "exact source ownership in the protected policy")
            kind, raw = reader.object(meta["oid"], budget.limits.blob_bytes)
            if kind != "blob" or len(raw) != meta["bytes"]:
                raise diag.DiagnosticError("git_protocol", "Source object does not match fixed tree")
            tree = diag.source_ast(meta, raw)
            diag.scan_source(meta, raw, modules, rows, budget, tree=tree, include_vendor=True)
            proved_lazy.update(_collect_module(meta, tree, modules, budget, rows, exports, uses, behavior, policy, findings, load_literal))
            definition_count += len(meta["definitions"])
            budget.admit("rows", definition_count)
    _validate_policy_definitions(modules, exports, policy, findings, budget)
    for category in ("static", "literal_dynamic", "symbols", "unresolved_dynamic"):
        for row in rows[category]:
            # A guard spelled TYPE_CHECKING can be rebound by candidate source.
            # Scan these declared dependencies conservatively as well.
            if category == "unresolved_dynamic":
                if (row['path'], row['line']) in proved_lazy:
                    continue
                findings.add("unresolved_dynamic", row["path"], row["line"], row["reason"],
                             "literal runtime import with a resolvable identity")
            else:
                if category == "symbols":
                    name, separator, symbol = row["raw"].partition(":")
                    # A plain dotted data identifier (for example a wire schema)
                    # is not a code reference. Explicit module:symbol values
                    # and actual module names still resolve through the same
                    # boundary. Imports/getattr above remain fail-closed even
                    # when the missing target happens to resemble a schema.
                    if not separator and name not in modules:
                        continue
                else:
                    name = row["raw"] if _internal(row["raw"]) else row["dst"] or row["raw"]
                    symbol = next(iter(row.get("names", ())), "")
                if _internal(name) and symbol != "*":
                    _check_edge(row["path"], row["line"], Ref(name, symbol), modules, exports, policy, findings, budget,
                                caller=_caller(modules[row["src"]], row["line"]))
    for path, line, ref, caller in uses:
        _check_edge(path, line, ref, modules, exports, policy, findings, budget, caller=caller)
    _check_behavior(behavior, modules, exports, policy, findings, budget)
    return {**counts, "modules": len(modules)}


def check_static(repository, base, candidate, policy_repository, policy_commit, *, limits=diag.Limits()):
    """Return unsigned raw evidence for the independent D15 check publisher."""
    budget = diag.Budget(limits)
    result = {"schema": EVIDENCE_SCHEMA, "status": "failed", "inputs": {},
              "policy": {}, "scan": {}, "violations": []}
    findings = Findings(budget)
    try:
        repo, trusted = Path(repository), Path(policy_repository)
        diag.fixed_inputs(repo, base, candidate, budget, result["inputs"])
        if _git_common_dir(repo, budget) == _git_common_dir(trusted, budget):
            _policy_error("Protected policy must come from a separate Git repository")
        policy = _protected_policy(trusted, policy_commit, budget, result["policy"])
        result["scan"] = _scan(repo, result["inputs"]["candidate"], policy, findings, budget)
        result["status"] = "failed" if findings.items else "passed"
    except (diag.DiagnosticError, OSError, ValueError, RecursionError) as exc:
        result["error"] = diag.error_record(exc)
    result["violation_count"] = len(findings.items)
    result["violations"] = findings.ordered()
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repository", required=True, type=Path)
    parser.add_argument("--base", required=True)
    parser.add_argument("--candidate", required=True)
    parser.add_argument("--policy-repository", required=True, type=Path)
    parser.add_argument("--policy-commit", required=True)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args(argv)
    if args.output.resolve().is_relative_to(args.repository.resolve()):
        parser.error("Raw evidence output must be outside the candidate repository")
    result = check_static(args.repository, args.base, args.candidate, args.policy_repository, args.policy_commit)
    diag.write_json(args.output, result, diag.Limits().report_bytes, diag.Budget())
    return 0 if result["status"] == "passed" else 1


if __name__ == "__main__":
    sys.exit(main())
