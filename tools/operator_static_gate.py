"""D15 static checks using a separate protected Git policy and immutable source objects.

The checker interprets a closed subset of source AST and never imports the
analyzed Python tree. Its output is raw evidence for the protected verifier.
"""
from __future__ import annotations

import argparse
import ast
import builtins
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
_PRODUCTION_SPEC = importlib.util.spec_from_file_location(
    "_demiflow_protected_production_proofs", Path(__file__).resolve().with_name("operator_production_proofs.py"))
production = importlib.util.module_from_spec(_PRODUCTION_SPEC)
_PRODUCTION_SPEC.loader.exec_module(production)

POLICY_PATH = "operator-static-policy.json"
POLICY_SCHEMA = "demiflow.operator-static-policy.v2"
EVIDENCE_SCHEMA = "demiflow.operator-static-evidence.v1"
_ROLES = {"common", "operator", "contract", "assembly", "authority", "domain", "other", "application"}
_DIRECTORY_FILE = re.compile(r"demiflow/(?:[A-Za-z_][A-Za-z_0-9]*/)*[A-Za-z_][A-Za-z_0-9]*\.py\Z")
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z_0-9]*\Z")
_REFERENCE = re.compile(r"demiflow(?:\.[A-Za-z_][A-Za-z_0-9]*)*(?::[A-Za-z_][A-Za-z_0-9.]*)?\Z")
_DEFINITION = re.compile(r"demiflow(?:\.[A-Za-z_][A-Za-z_0-9]*)*:(?:<module>|(?:[A-Za-z_][A-Za-z_0-9]*|<lambda@[0-9]+:[0-9]+>)(?:\.(?:[A-Za-z_][A-Za-z_0-9]*|<setter>|<overload@[0-9]+>|<lambda@[0-9]+:[0-9]+>))*)\Z")
_DYNAMIC = {"importlib:import_module", "builtins:__import__"}
_SOURCE_LOADERS = {"builtins:eval", "builtins:exec", "builtins:compile", "runpy:run_path", "runpy:run_module",
                   "importlib.util:spec_from_file_location", "importlib.util:spec_from_loader",
                   "importlib.machinery:SourceFileLoader", "importlib.machinery:SourcelessFileLoader",
                   "pickle:load", "pickle:loads", "cloudpickle:load", "cloudpickle:loads", "marshal:loads"}
_SOURCE_LOADER_PATHS = {item.replace(":", ".") for item in _SOURCE_LOADERS}
_MAX_TRACE = 32
_MAX_EVIDENCE_ITEMS = 128
_PHASES = {"declare", "assemble", "bind", "invoke", "finish", "snapshot", "restore", "detach", "target"}
_DIGEST = re.compile(r"[0-9a-f]{64}\Z")
_EXTERNAL_REFERENCE = re.compile(r"(?:ray|datafusion)(?:\.[A-Za-z_][A-Za-z_0-9]*)*(?::[A-Za-z_][A-Za-z_0-9.]*)?\Z")
_OPTIONAL_FEATURES = {"ray-core", "ray-jobs", "workbench-sql"}
# Separate syntax retention from evidence/edge rows. Source is parsed one module
# at a time; only exact policy proof targets survive the indexing pass.
_MAX_SOURCE_NODES = 4 * 1024**2
_MAX_PROOF_NODES = 256 * 1024
_MAX_POLICY_BYTES = 4 * 1024**2
_BUNDLE_SCHEMA = "demiflow.operator-static-policy-bundle.v1"
_SHARD_PATH = re.compile(r"edges/[a-z0-9_-]{1,64}\.json\Z")


def _children(node):
    """The direct child nodes in ast.iter_child_nodes order, computed once per node.

    Every pass over a tree only attaches attributes; none adds, removes or reorders a node.
    """
    try:
        return node._gate_children
    except AttributeError:
        found = node._gate_children = tuple(ast.iter_child_nodes(node))
        return found


def _nodes(tree):
    """Every node of a tree in ast.walk (breadth-first) order, computed once per tree."""
    try:
        return tree._gate_nodes
    except AttributeError:
        found, index = [tree], 0
        while index < len(found):
            found.extend(_children(found[index]))
            index += 1
        tree._gate_nodes = found = tuple(found)
        return found


def _syntax_budget(count, maximum, kind, budget):
    budget.check()
    if count > maximum:
        raise diag.DiagnosticError("budget_" + kind, f"{kind}: {count} exceeds {maximum}")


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


def _bounded_entries(value, patterns, *, maximum=20000):
    if type(value) is not list or len(value) > maximum:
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
    keys = ("module_id", "role", "phase") if type(value) is dict and "phase" in value else ("module_id", "role")
    _fields(value, keys, "Invalid definition ownership")
    if (type(value["module_id"]) is not str or type(value["role"]) is not str
            or value["module_id"] not in {*(f"{n:02}" for n in range(1, 17)), "application"}
            or value["role"] not in _ROLES):
        _policy_error("Unknown module or role in definition ownership")
    if (value["module_id"] == "application") != (value["role"] == "application"):
        _policy_error("Application scope cannot acquire an engine role")
    if default and value["role"] == "assembly":
        _policy_error("Assembly ownership requires an exact function definition")
    if "phase" in value and (default or type(value["phase"]) is not str or value["phase"] not in _PHASES):
        _policy_error("A lifecycle phase requires an exact protected function")
    return value


def _shape(value, budget, depth=0):
    """Validate the small, non-executable capability description language."""
    budget.check()
    if depth >= _MAX_TRACE or type(value) is not dict:
        _policy_error("Capability shape exceeds its closed bound")
    kind = value.get("kind")
    if kind == "literal":
        _fields(value, ("kind",), "Invalid literal shape")
    elif kind == "capability":
        _fields(value, ("kind", "name"), "Invalid capability shape")
        if type(value["name"]) is not str or not _IDENTIFIER.fullmatch(value["name"]):
            _policy_error("Capability requires an exact protected name")
    elif kind == "record":
        _fields(value, ("kind", "fields"), "Invalid record shape")
        fields = value["fields"]
        if type(fields) is not dict or any(type(k) is not str or not _IDENTIFIER.fullmatch(k) for k in fields):
            _policy_error("Record requires exact finite fields")
        budget.admit("rows", len(fields))
        for child in fields.values():
            _shape(child, budget, depth + 1)
    elif kind == "callback":
        _fields(value, ("kind", "result"), "Invalid callback shape")
        _shape(value["result"], budget, depth + 1)
    elif kind == "partial":
        _fields(value, ("kind", "target", "arguments", "captures", "result"), "Invalid bounded partial shape")
        if type(value["target"]) is not str or not _DEFINITION.fullmatch(value["target"]):
            _policy_error("Partial requires an original exact target")
        for key in ("arguments", "captures"):
            if type(value[key]) is not dict or any(not _IDENTIFIER.fullmatch(k) for k in value[key]):
                _policy_error("Partial requires finite named invocation arguments and captures")
            budget.admit("rows", len(value[key]))
            for shape in value[key].values():
                _shape(shape, budget, depth + 1)
        if value["arguments"].keys() & value["captures"].keys():
            _policy_error("Partial invocation cannot replace a bound capture")
        _shape(value["result"], budget, depth + 1)
    else:
        _policy_error("Unknown capability proof shape")


def _port_policy(ports, capabilities, budget):
    if type(ports) is not list or type(capabilities) is not dict:
        _policy_error("Ports and capability producers must be finite declarations")
    budget.admit("rows", len(ports) + len(capabilities))
    selected = {}
    for value in ports:
        _fields(value, ("caller", "callee", "phase", "arguments", "result", "ast_sha256", "module_sha256"),
                "Port proof is incomplete; unproved ports are not implemented")
        if (type(value["caller"]) is not str or not _DEFINITION.fullmatch(value["caller"])
                or type(value["callee"]) is not str or not _DEFINITION.fullmatch(value["callee"])
                or type(value["phase"]) is not str or value["phase"] not in _PHASES):
            _policy_error("Port requires exact caller, callee and lifecycle phase")
        key = (value["caller"], value["callee"])
        if key in selected:
            _policy_error("Duplicate exact port")
        selected[key] = value
    for name, value in capabilities.items():
        if type(name) is not str or not _DEFINITION.fullmatch(name):
            _policy_error("Capability producer must be an original definition")
        _fields(value, ("arguments", "result", "ast_sha256", "module_sha256"), "Invalid capability producer proof")
    for value in (*selected.values(), *capabilities.values()):
        for key in ("ast_sha256", "module_sha256"):
            if type(value[key]) is not str or not _DIGEST.fullmatch(value[key]):
                _policy_error("A producer/port requires reviewed AST and module identities")
        args = value["arguments"]
        if type(args) is not dict or any(type(k) is not str or not _IDENTIFIER.fullmatch(k) for k in args):
            _policy_error("Arguments must identify the original parameter names")
        budget.admit("rows", len(args))
        for shape in (*args.values(), value["result"]):
            _shape(shape, budget)
    return selected, capabilities


def _metadata(repo, args, budget):
    with diag.GitReader(repo, args, budget) as reader:
        return reader.output(budget.limits.metadata_bytes)


def _optional_policy(profile, entries, budget):
    if (type(profile) is not list or any(type(item) is not str or item not in _OPTIONAL_FEATURES for item in profile)
            or len(set(profile)) != len(profile) or type(entries) is not list):
        _policy_error("Build profile requires distinct explicit optional features")
    budget.admit("rows", len(entries))
    selected = {}
    for proof in entries:
        _fields(proof, ("caller", "target", "feature", "ast_sha256", "module_sha256"),
                "Optional dependency requires an exact reviewed entry and target")
        if (type(proof["caller"]) is not str or not _DEFINITION.fullmatch(proof["caller"])
                or type(proof["target"]) is not str or not _EXTERNAL_REFERENCE.fullmatch(proof["target"])
                or type(proof["feature"]) is not str or proof["feature"] not in _OPTIONAL_FEATURES
                or any(type(proof[k]) is not str or not _DIGEST.fullmatch(proof[k])
                       for k in ("ast_sha256", "module_sha256"))):
            _policy_error("Invalid exact optional dependency proof")
        key = (proof["caller"], proof["target"])
        if key in selected:
            _policy_error("Duplicate optional dependency proof")
        selected[key] = proof
    return set(profile), selected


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
    if type(policy) is dict and policy.get("schema") == _BUNDLE_SCHEMA:
        _fields(policy, ("schema", "policy", "edge_shards"), "Invalid fixed policy bundle")
        parts, policy = policy["edge_shards"], policy["policy"]
        if (type(parts) is not list or not 1 <= len(parts) <= 16 or type(policy) is not dict
                or policy.get("allowed_edges") != []):
            _policy_error("Bundle requires bounded shards and no inline edges")
        seen, combined, total = set(), [], len(raw)
        record["edge_shards"] = []
        for part in parts:
            _fields(part, ("path", "sha256"), "Invalid fixed edge shard")
            path, digest = part["path"], part["sha256"]
            if (type(path) is not str or not _SHARD_PATH.fullmatch(path) or path in seen
                    or type(digest) is not str or not _DIGEST.fullmatch(digest)):
                _policy_error("Edge shards require distinct exact paths and digests")
            seen.add(path)
            listing = _metadata(repository, ["ls-tree", "-z", "-l", identity["tree_sha"], "--", path], budget)
            items = list(filter(None, listing.split(b"\0")))
            if len(items) != 1:
                _policy_error("Missing fixed edge shard")
            header, name = items[0].split(b"\t", 1)
            mode, kind, object_id, size = header.decode("ascii").split()
            if mode not in ("100644", "100755") or kind != "blob" or name.decode() != path:
                _policy_error("Edge shard must be a regular fixed Git blob")
            total += int(size)
            _syntax_budget(total, _MAX_POLICY_BYTES, "policy_bytes", budget)
            with diag.GitReader(repository, ["cat-file", "--batch"], budget) as reader:
                observed, contents = reader.object(object_id, min(1 << 20, budget.limits.blob_bytes))
            if observed != "blob" or hashlib.sha256(contents).hexdigest() != digest:
                _policy_error("Fixed edge shard digest differs")
            entries = json.loads(contents, object_pairs_hook=_unique_object)
            _bounded_entries(entries, (_DEFINITION, _REFERENCE), maximum=budget.limits.rows)
            if len(combined) + len(entries) > budget.limits.rows:
                _policy_error("Combined edges exceed the fixed dependency row bound")
            combined.extend(entries)
            record["edge_shards"].append({"path": path, "blob_sha": object_id, "sha256": digest})
        policy["allowed_edges"] = combined
    if type(policy) is not dict or policy.get("schema") != POLICY_SCHEMA:
        _policy_error("Static policy v2 is required; v1 is not function-level evidence")
    fields = ("schema", "owners", "definitions", "allowed_edges", "identity_fields", "identity_symbols",
                     "authority_fields", "operator_calls", "narrow_ports", "ports", "capabilities",
                     "build_profile", "optional_imports")
    _fields(policy, (*fields, *(key for key in ("application_interfaces", "application_catalog", "production", "optional_closure") if key in policy)),
            "Protected static policy has unexpected fields")
    application = _bounded_entries(policy.get("application_interfaces", []), (_REFERENCE, _DEFINITION))
    catalog = policy.get("application_catalog")
    if catalog is not None:
        _fields(catalog, ("module_sha256", "modules"), "Exact published catalog required")
        if (type(catalog["module_sha256"]) is not str or not _DIGEST.fullmatch(catalog["module_sha256"])
                or type(catalog["modules"]) is not list or len(catalog["modules"]) > 64
                or any(type(name) is not str or not _REFERENCE.fullmatch(name) or ":" in name for name in catalog["modules"])
                or len(set(catalog["modules"])) != len(catalog["modules"])):
            _policy_error("Invalid finite public catalog")
    try:
        certificates = production.parse(policy.get("production"))
        optional_closure = production.parse_optional(policy.get("optional_closure"))
    except (ValueError, TypeError, KeyError) as exc:
        _policy_error(str(exc))
    if type(policy["owners"]) is not dict:
        _policy_error("Unknown static policy schema or missing owner map")
    owners = policy["owners"]
    if not 0 < len(owners) <= budget.limits.modules or any(
            not _DIRECTORY_FILE.fullmatch(path) for path in owners):
        _policy_error("Protected owners must identify exact source paths and known roles")
    owners = {path: _owner(value, default=True) for path, value in owners.items()}
    for path, owner in owners.items():
        if owner["module_id"] == "application" and not (
                path.startswith(("demiflow/forge/", "demiflow/workbench/", "demiflow/data_tools/"))
                or path in {"demiflow/cli.py", "demiflow/__main__.py"}):
            _policy_error("Application scope is limited to the original product/CLI paths")
    definitions = policy["definitions"]
    if (type(definitions) is not dict or len(definitions) > budget.limits.rows
            or any(not _DEFINITION.fullmatch(key) for key in definitions)):
        _policy_error("Invalid qualified definition ownership")
    definitions = {key: _owner(value) for key, value in definitions.items()}
    ports, capabilities = _port_policy(policy["ports"], policy["capabilities"], budget)
    profile, optional = _optional_policy(policy["build_profile"], policy["optional_imports"], budget)
    edges = _bounded_entries(policy["allowed_edges"], (_DEFINITION, _REFERENCE), maximum=budget.limits.rows)
    return {"owners": owners, "definitions": definitions, "edges": edges, "application": application,
            "certificates": certificates,
            "optional_closure": optional_closure, "application_catalog": catalog,
            "ports": ports, "capabilities": capabilities, "calls": [], "approved_calls": set(),
            "approved_imports": set(), "port_callers": {caller for caller, _ in ports},
            "profile": profile, "optional": optional, "dynamic_calls": [], "alias_calls": [],
            "dependency_uses": {}, "sql_entries": set(),
            "proof_modules": {reference.partition(":")[0] for reference, _ in optional} |
                             {reference.partition(":")[0] for reference in capabilities} |
                             {reference.partition(":")[0] for pair in ports for reference in pair},
            "proof_nodes": 0,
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
    for node in _nodes(tree):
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


@dataclass(frozen=True)
class _FiniteMembers:
    expression: ast.AST


def _member_names(expr, scope, budget, *, sequence=False, depth=0):
    """Only immutable literal tuples and single local aliases form an enum."""
    budget.check()
    if depth >= _MAX_TRACE:
        return None
    if isinstance(expr, ast.Constant) and type(expr.value) is str and not sequence:
        return {expr.value} if _IDENTIFIER.fullmatch(expr.value) else None
    if isinstance(expr, _FiniteMembers):
        return _member_names(expr.expression, scope, budget, sequence=True, depth=depth + 1)
    if isinstance(expr, ast.Name):
        holder, values = scope.lookup(expr.id)
        if len(values) == 1:
            return _member_names(values[0], holder, budget, sequence=sequence, depth=depth + 1)
    if sequence and isinstance(expr, ast.Tuple) and expr.elts:
        budget.admit("rows", len(expr.elts))
        members = set()
        for item in expr.elts:
            actual = _member_names(item, scope, budget, depth=depth + 1)
            if actual is None:
                return None
            members.update(actual)
        return members
    return None


@dataclass(frozen=True)
class _TypeOnly:
    reference: str


def _static_types(tree):
    """Separate nonexecuting type syntax from runtime bindings, fail closed.

    Only an unshadowed original typing.TYPE_CHECKING binding makes its positive
    arm inactive. Future annotations are syntax, never capability producers.
    The original runtime body and the guard's else arm remain scanned.
    """
    direct, namespaces = set(), set()
    future = False
    for node in tree.body:
        if isinstance(node, ast.ImportFrom) and node.level == 0:
            if node.module == "typing":
                direct.update(a.asname or a.name for a in node.names if a.name == "TYPE_CHECKING")
            elif node.module == "__future__":
                future |= any(a.name == "annotations" for a in node.names)
        elif isinstance(node, ast.Import):
            namespaces.update(a.asname or a.name for a in node.names if a.name == "typing")
    if not future and not direct and not namespaces:
        return
    imports, stores, escaped, guards = defaultdict(list), set(), set(), []
    namespace_mutation = False
    def mark(node):
        for child in ast.walk(node):
            child._gate_type_only = True
    for node in _nodes(tree):
        if future:
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.returns:
                mark(node.returns)
            elif isinstance(node, ast.arg) and node.annotation:
                mark(node.annotation)
            elif isinstance(node, ast.AnnAssign):
                mark(node.annotation)
        if not direct and not namespaces:
            continue
        if isinstance(node, ast.ImportFrom):
            for alias in node.names:
                imports[alias.asname or alias.name].append((node.module, alias.name, node.level))
        elif isinstance(node, ast.Import):
            for alias in node.names:
                imports[alias.asname or alias.name.split(".")[0]].append((alias.name, "", 0))
        elif isinstance(node, ast.Name) and isinstance(node.ctx, (ast.Store, ast.Del)):
            stores.add(node.id)
        elif isinstance(node, ast.arg):
            stores.add(node.arg)
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            stores.add(node.name)
        elif isinstance(node, ast.If):
            guards.append(node)
        if isinstance(node, ast.Attribute) and isinstance(node.ctx, (ast.Store, ast.Del)) and isinstance(node.value, ast.Name):
            escaped.add(node.value.id)
        if isinstance(node, ast.Call):
            namespace_mutation |= isinstance(node.func, ast.Name) and node.func.id in {"globals", "locals", "exec", "eval"}
            if namespaces:
                escaped.update(part.id for arg in (*node.args, *(kw.value for kw in node.keywords))
                               for part in ast.walk(arg) if isinstance(part, ast.Name) and part.id in namespaces)
    if namespace_mutation:
        return
    names = {name for name in direct if name not in stores and imports[name] == [("typing", "TYPE_CHECKING", 0)]}
    modules = {name for name in namespaces if name not in stores | escaped and imports[name] == [("typing", "", 0)]}
    for node in guards:
        if (isinstance(node.test, ast.Name) and node.test.id in names or
                isinstance(node.test, ast.Attribute) and node.test.attr == "TYPE_CHECKING"
                and isinstance(node.test.value, ast.Name) and node.test.value.id in modules):
            for child in node.body:
                mark(child)


def _definition_forms(tree, budget):
    """Name real descriptors and typing stubs without last-definition wins.

    Synthetic members identify syntax only. They do not grant reflection,
    construction, a port phase, or any capability to a decorated function.
    """
    if getattr(tree, "_gate_forms", False):
        return
    tree._gate_forms = True
    _static_types(tree)
    candidates = []
    for holder in _nodes(tree):
        if isinstance(holder, ast.If):
            left = {n.name: n for n in holder.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))}
            right = {n.name: n for n in holder.orelse if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))}
            for name in left.keys() & right.keys():
                # Both bodies remain scanned and both possible bindings remain
                # in Scope. This names syntax; it does not select a runtime arm.
                if sum(getattr(n, "name", None) == name for n in holder.body) != 1 or sum(
                        getattr(n, "name", None) == name for n in holder.orelse) != 1:
                    continue
                for node in (left[name], right[name]):
                    node._gate_name = name + f".__branch_{node.lineno}_{node.col_offset}"
        if isinstance(holder, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            groups = defaultdict(list)
            for node in holder.body:
                if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    groups[node.name].append(node)
            repeated = {name: nodes for name, nodes in groups.items() if len(nodes) > 1}
            if repeated:
                candidates.append((holder, repeated))
    # Index conditional syntax once per module, rather than repeatedly
    # traversing every enclosing function body (which grows quadratically).
    conditional = defaultdict(lambda: defaultdict(list))
    pending = [(tree, None, False)]
    while pending:
        child, holder, guarded = pending.pop()
        if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)):
            if isinstance(holder, (ast.FunctionDef, ast.AsyncFunctionDef)):
                conditional[holder][child.name].append((child, guarded))
            holder, guarded = child, False
        elif isinstance(child, (ast.ClassDef, ast.Lambda)):
            holder, guarded = child, False
        pending.extend((n, holder, guarded or isinstance(child, ast.If)) for n in _children(child))
    for groups in conditional.values():
        for name, entries in groups.items():
            if len(entries) > 1 and all(guarded for _, guarded in entries):
                for node, _ in entries:
                    node._gate_name = name + f".__branch_{node.lineno}_{node.col_offset}"
    if not candidates:
        return
    overloads = {alias.asname or alias.name for node in tree.body
                 if isinstance(node, ast.ImportFrom) and node.module == "typing" and node.level == 0
                 for alias in node.names if alias.name == "overload"}
    # A local/global rebind can replace the decorator before a class is built.
    stores = {n.id for n in _nodes(tree) if isinstance(n, ast.Name) and isinstance(n.ctx, (ast.Store, ast.Del))}
    stores |= {n.name for n in _nodes(tree) if isinstance(n, (ast.FunctionDef, ast.ClassDef))}
    overloads -= stores
    property_safe = "property" not in stores and not any(
        (a.asname or a.name.split(".")[0]) == "property"
        for n in _nodes(tree) if isinstance(n, (ast.Import, ast.ImportFrom)) for a in n.names)
    for holder, groups in candidates:
        budget.check()
        for name, nodes in groups.items():
            def decorator(node, expected):
                return len(node.decorator_list) == 1 and ast.dump(node.decorator_list[0]) == ast.dump(ast.parse(expected, mode="eval").body)
            if (property_safe and isinstance(holder, ast.ClassDef) and len(nodes) == 2
                    and decorator(nodes[0], "property") and decorator(nodes[1], name + ".setter")):
                nodes[1]._gate_name = name + ".<setter>"
                nodes[1]._gate_no_binding = True
                nodes[1].decorator_list[0]._gate_descriptor = True
            elif (not nodes[-1].decorator_list and all(
                    len(n.decorator_list) == 1 and isinstance(n.decorator_list[0], ast.Name)
                    and n.decorator_list[0].id in overloads
                    and len(n.body) == 1 and (isinstance(n.body[0], ast.Pass) or
                        isinstance(n.body[0], ast.Expr) and isinstance(n.body[0].value, ast.Constant)
                        and n.body[0].value.value is Ellipsis) for n in nodes[:-1])):
                for i, node in enumerate(nodes[:-1]):
                    node._gate_name = name + f".<overload@{i}>"
                    node._gate_no_binding = True


def _scopes(tree, package, modules, budget, *, module):
    _definition_forms(tree, budget)
    root = Scope(module=module)
    scopes = [root]
    remaining = [(tree, root)]
    while remaining:
        node, scope = remaining.pop()
        budget.check()
        if getattr(node, "_gate_type_only", False):
            # Preserve a denial marker: a later runtime use must not inherit
            # the type import's target or disappear as an unknown local name.
            for child in ast.walk(node):
                if isinstance(child, ast.ImportFrom):
                    origin = diag.relative_name(child.module, child.level, package)
                    for alias in child.names:
                        scope.bindings[alias.asname or alias.name].append(_TypeOnly(origin + ":" + alias.name))
            continue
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
        elif isinstance(node, ast.For) and isinstance(node.target, ast.Name):
            scope.bindings[node.target.id].append(_FiniteMembers(node.iter))
        elif isinstance(node, (ast.AugAssign, ast.Delete)):
            targets = node.targets if isinstance(node, ast.Delete) else (node.target,)
            for target in targets:
                if isinstance(target, ast.Name):
                    scope.bindings[target.id].append(None)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda, ast.ClassDef)):
            name = getattr(node, "_gate_name", getattr(node, "name", f"<lambda@{node.lineno}:{node.col_offset}>"))
            qualified = ".".join(filter(None, (scope.qualified, name)))
            if hasattr(node, "name") and not getattr(node, "_gate_no_binding", False):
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
            remaining.extend((child, scope) for child in _children(node) if child not in body_nodes)
        else:
            remaining.extend((child, scope) for child in reversed(list(_children(node))))
    for scope in scopes:
        for name, values in scope.bindings.items():
            if any(not isinstance(value, _TypeOnly) for value in values):
                scope.bindings[name] = [value for value in values if not isinstance(value, _TypeOnly)]
    return scopes


def _index_definitions(tree, module, budget, ambiguous=None):
    """Index actual lexical definitions, including class members, without execution."""
    _definition_forms(tree, budget)
    result = {"<module>": {"kind": "module", "line": 1}}
    pending = [(tree, "")]
    function_scopes = set()
    while pending:
        node, parent = pending.pop()
        budget.check()
        if getattr(node, "_gate_type_only", False):
            continue
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Lambda)):
            name = getattr(node, "_gate_name", getattr(node, "name", f"<lambda@{node.lineno}:{node.col_offset}>"))
            qualified = ".".join(filter(None, (parent, name)))
            if not isinstance(node, ast.ClassDef):
                function_scopes.add(qualified)
            if (qualified in result and not result[qualified].get("reset_none")
                    and not (parent in function_scopes and result[qualified]["kind"] == "value")):
                if ambiguous is None:
                    raise diag.DiagnosticError("static_definition", "Ambiguous definition: " + module + ":" + qualified)
                ambiguous.add(qualified)
            result[qualified] = {"kind": "class" if isinstance(node, ast.ClassDef) else "function", "line": node.lineno, "node": node}
            # Defaults/decorators execute in the enclosing scope, not the body.
            body = node.body if isinstance(node.body, list) else [node.body]
            pending.extend((child, qualified) for child in body)
            pending.extend((child, parent) for child in _children(node) if child not in body)
            continue
        if isinstance(node, (ast.Assign, ast.AnnAssign, ast.NamedExpr)):
            targets = node.targets if isinstance(node, ast.Assign) else (node.target,)
            for target in targets:
                for part in ast.walk(target):
                    if isinstance(part, ast.Name) and isinstance(part.ctx, ast.Store):
                        qualified = ".".join(filter(None, (parent, part.id)))
                        previous = result.get(qualified)
                        reset_none = isinstance(node.value, ast.Constant) and node.value.value is None
                        if previous and previous["kind"] != "value" and (reset_none or parent in function_scopes):
                            continue  # Definition identity survives clearing a closure cell.
                        if previous and previous["kind"] != "value":
                            if ambiguous is None:
                                raise diag.DiagnosticError("static_definition", "Shadowed definition: " + module + ":" + qualified)
                            ambiguous.add(qualified)
                        result[qualified] = {"kind": "value", "line": part.lineno, "reset_none": reset_none}
        pending.extend((child, parent) for child in _children(node))
        budget.admit("rows", len(result))
    # Function locals are lexical bindings, not resolvable module attributes.
    # They remain in Scope for alias/escape proof and collision detection above.
    result = {name: value for name, value in result.items()
              if name in (ambiguous or ()) or value["kind"] != "value" or name.rpartition(".")[0] not in function_scopes}
    for name in ambiguous or ():
        result[name] = {"kind": "ambiguous", "line": result[name]["line"]}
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
        if not aliases and expr.id in ("__import__", "getattr", "isinstance", "issubclass", "eval", "exec", "compile"):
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
        if Ref("builtins", "getattr") in called and len(expr.args) in (2, 3) and not expr.keywords:
            members = _member_names(expr.args[1], scope, budget)
            receivers = _expression(expr.args[0], scope, modules, package, budget, visited)
            budget.admit("rows", len(members or ()) * len(receivers))
            result = {ref.attribute(member, modules) for member in members or () for ref in receivers}
            if len(expr.args) == 3:
                result.update(_expression(expr.args[2], scope, modules, package, budget, visited))
            return result
    return set()


# Constructors of plain data, and the attributes every class or function has. Nothing here can
# produce or reach a package definition, so a member of such a value depends only on the value.
_PLAIN_FACTORIES = frozenset({"dict", "list", "set", "frozenset", "tuple", "object", "bytes", "bytearray",
                              "str", "int", "float", "bool", "range"})
_CLASS_ATTRIBUTES = frozenset({"__module__", "__qualname__", "__name__", "__doc__", "__new__", "__init__"})
_FUNCTION_ATTRIBUTES = frozenset({"__code__", "__name__", "__qualname__", "__doc__", "__module__",
                                  "__defaults__", "__kwdefaults__"})


def _plain_data(node, depth=0):
    """Constants and literal containers of constants: nothing a constructor could expose as a package object."""
    if depth > 8:
        return False
    if isinstance(node, ast.Constant):
        return True
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, (ast.USub, ast.UAdd)):
        return isinstance(node.operand, ast.Constant)
    if isinstance(node, (ast.Tuple, ast.List, ast.Set)):
        return all(_plain_data(item, depth + 1) for item in node.elts)
    if isinstance(node, ast.Dict):
        return all(key is not None and _plain_data(key, depth + 1) for key in node.keys) and all(
            _plain_data(value, depth + 1) for value in node.values)
    return False


def _plain_call(node):
    """A call whose every argument is plain data, with no * or ** expansion."""
    return (all(not isinstance(item, ast.Starred) and _plain_data(item) for item in node.args)
            and all(item.arg is not None and _plain_data(item.value) for item in node.keywords))


def _outside_package(references, modules, exports, budget, depth):
    """Every branch ends outside the package, or at a definition already proved to hold an outside value."""
    if not references or depth >= _MAX_TRACE:
        return False
    for reference in references:
        for target, _ in _trace(reference, modules, exports, budget, depth + 1):
            if target is None:
                return False
            if _internal(target.module) and not _holds_outside_value(target, modules, exports, budget, depth + 1):
                return False
    return True


def _stored_into(modules, exports, budget):
    """Original definitions that some module assigns an attribute or item of, or passes to setattr.

    None until every module is indexed: before that a store in a later module is still unseen.
    """
    known = getattr(budget, "_gate_stored_into", None)
    if known is None:
        if any("definitions" not in meta for meta in modules.values()):
            return None
        known = budget._gate_stored_into = set()
        for meta in modules.values():
            for reference in meta.get("stored_into", ()):
                known.update(target for target, _ in _trace(reference, modules, exports, budget, 1) if target is not None)
                budget.admit("rows", len(known))
    return known


def _holds_outside_value(ref, modules, exports, budget, depth):
    """A once-bound value built from literals or by an outside callable, or a function whose every
    decorator is outside the package: its attributes belong to that outside object. A store into it
    anywhere in the package could install a package definition, so such a value proves nothing."""
    definition = modules.get(ref.module, {}).get("definitions", {}).get(ref.symbol)
    if not definition:
        return False
    stored = _stored_into(modules, exports, budget)
    if stored is None or ref in stored:
        return False
    if definition["kind"] == "value":
        origin = definition.get("origin")
        return origin == "literal" or bool(origin) and origin[0] == "call" and _outside_package(
            origin[1], modules, exports, budget, depth)
    if definition["kind"] == "function":
        decorators = definition.get("decorators")
        return bool(decorators) and all(_outside_package(item, modules, exports, budget, depth) for item in decorators)
    return False


def _member_owners(candidate, modules, exports, budget, depth):
    """Where a member of a known definition really lives: None when that cannot be proved.

    Returns the references to follow instead. The definition itself is returned when the member
    belongs to an object from outside the package or to the language; the class member is returned
    when the value is an instance of a package class or the member is inherited from a package base.
    """
    definitions = modules[candidate.module]["definitions"]
    parts = candidate.symbol.split(".")
    for size in range(len(parts) - 1, 0, -1):
        head, rest = ".".join(parts[:size]), parts[size:]
        definition = definitions.get(head)
        if definition is None:
            continue
        holder = Ref(candidate.module, head)
        if definition["kind"] == "value":
            if _holds_outside_value(holder, modules, exports, budget, depth):
                return [holder]
            origin = definition.get("origin")
            if origin and origin[0] in ("call", "instance") and len(origin[1]) == 1:
                constructed = [target for target, _ in _trace(next(iter(origin[1])), modules, exports, budget, depth + 1)]
                if len(constructed) == 1 and constructed[0] is not None and _internal(constructed[0].module) and modules[
                        constructed[0].module]["definitions"].get(constructed[0].symbol, {}).get("kind") == "class":
                    member = constructed[0]
                    for name in rest:
                        member = member.attribute(name, modules)
                    return [member]
            return None
        if definition["kind"] == "function":
            if len(rest) == 1 and rest[0] in _FUNCTION_ATTRIBUTES or _holds_outside_value(
                    holder, modules, exports, budget, depth):
                return [holder]
            return None
        if definition["kind"] == "class":
            bases = definition.get("bases")
            if bases is None:
                return None
            if len(rest) == 1 and (rest[0] in _CLASS_ATTRIBUTES or rest[0] == "__dataclass_fields__" and definition.get("dataclass")):
                return [holder]
            # With one base the nearest definer along the chain is the member. With several bases the
            # owner depends on the method resolution order, which is not modelled: stay unresolved.
            if len(bases) != 1:
                return None
            targets = [target for target, _ in _trace(bases[0], modules, exports, budget, depth + 1)]
            if len(targets) != 1 or targets[0] is None or not _internal(targets[0].module):
                return None
            member = targets[0]
            for name in rest:
                member = member.attribute(name, modules)
            return [member]
        return None
    return None


def _trace(ref, modules, exports, budget, depth=0):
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
            definition = modules[candidate.module]["definitions"].get(candidate.symbol)
            if not candidate.symbol or definition and definition["kind"] != "ambiguous":
                yield candidate, path
                continue
            owners = None if definition or depth >= _MAX_TRACE else _member_owners(candidate, modules, exports, budget, depth)
            if owners is None:
                yield None, path
            else:
                pending.extend((owner, path) for owner in owners)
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


def _external_kind(reference):
    name = reference.replace(":", ".")
    if name == "ray" or name.startswith("ray."):
        if any(name == prefix or name.startswith(prefix + ".") for prefix in
               ("ray.data", "ray.util.queue", "ray.dashboard", "ray.job_config")):
            return "forbidden-ray-execution"
        if name == "ray.job_submission" or name.startswith("ray.job_submission."):
            return "ray-jobs"
        return "ray-core"
    if name == "datafusion" or name.startswith("datafusion."):
        return "workbench-sql"
    return None


def _optional_owner(caller, path, owner, feature):
    if not owner or owner["module_id"] in {"10", "16"} or owner["role"] in {"domain", "operator", "contract"}:
        return False
    if feature == "ray-core":
        return owner["module_id"] == "08" and (path == "demiflow/resources/ray.py" or
            path.startswith(("demiflow/execution/hosts/", "demiflow/execution/host/")))
    if feature == "ray-jobs":
        return (owner["module_id"] == "08" and path == "demiflow/execution/hosts/ray.py"
                and caller == "demiflow.execution.hosts.ray:RayPipelineBackend._run_impl")
    return (feature == "workbench-sql" and path == "demiflow/workbench/analysis/query.py"
            and caller == "demiflow.workbench.analysis.query:_execute")


def _validate_optional_proofs(modules, exports, policy, findings, budget):
    for (caller, target), proof in policy["optional"].items():
        proof["valid"] = False
        module, _, name = caller.partition(":")
        meta = modules.get(module)
        try:
            if not meta:
                raise _Unproved("optional caller module does not exist")
            found = meta["definitions"].get(name)
            node = meta.get("tree") if name == "<module>" else found and found.get("node")
            if not isinstance(node, (ast.Module, ast.FunctionDef)):
                raise _Unproved("optional entry must be an original exact module or function")
            if name != "<module>" and any(actual != Ref(module, name)
                    for actual, _ in _trace(Ref(module, name), modules, exports, budget)):
                raise _Unproved("optional entry is an alias")
            feature = _external_kind(target)
            closure = policy.get("optional_closure")
            dormant_entry = production.optional_entry(closure, feature, caller, target)
            if (feature != proof["feature"] or feature not in policy["profile"] and not dormant_entry
                    or not _optional_owner(caller, meta["path"], _ownership(caller, meta["path"], policy), feature)):
                raise _Unproved("optional feature, exact adapter owner or opt-in profile differs")
            if (meta["source_sha256"] != proof["module_sha256"] or
                    hashlib.sha256(ast.dump(node, include_attributes=False).encode()).hexdigest() != proof["ast_sha256"]):
                raise _Unproved("optional entry AST or complete module changed")
            proof["valid"] = True
        except _Unproved as exc:
            findings.add("invalid_optional_proof", POLICY_PATH, 1, target, str(exc), caller=caller)


def _check_external(source, line, target, caller, policy, findings, chain):
    feature = _external_kind(target.text)
    if feature is None:
        return
    proof = policy["optional"].get((caller, target.text))
    origin = _ownership(caller, source, policy)
    if feature == "workbench-sql":
        policy["sql_entries"].add(caller)
    dormant_entry = feature in {"ray-core", "ray-jobs"} and production.dormant(
        policy.get("optional_closure"), caller, target.text, line, feature)
    if (feature not in policy["profile"] and not dormant_entry or not _optional_owner(caller, source, origin, feature)
            or proof is None or not proof["valid"]):
        findings.add("external_execution_dependency", source, line, target.text,
                     "exact reviewed optional 08 Ray Core or explicit workbench SQL entry; no engine DataFusion, Ray Data or queue",
                     chain, caller=caller)


def _check_edge(source, line, ref, modules, exports, policy, findings, budget, *, caller, use_id=None, imported=False):
    for target, trace in _trace(ref, modules, exports, budget):
        chain = tuple(item.text for item in trace)
        entry_owner = _ownership(caller, source, policy)
        if entry_owner and entry_owner["module_id"] != "application" and any(
                item.module in modules and policy["owners"].get(modules[item.module]["path"], {}).get("module_id") == "application"
                for item in trace):
            findings.add("engine_application_dependency", source, line, ref.text,
                         "engine cannot load application modules, including neutral reexports", chain, caller=caller)
        if target is None:
            findings.add("unresolved_export", source, line, ref.text,
                         "resolvable original runtime definition", chain, caller=caller)
            continue
        if not _internal(target.module):
            _check_external(source, line, target, caller, policy, findings, chain)
            continue
        destination = modules[target.module]["path"]
        if not production.optional_incoming(policy.get("optional_closure"), caller, target.text, line):
            findings.add("unproved_optional_activation", source, line, target.text,
                         "only the original guarded 08 selector may activate the complete RayCore closure", chain, caller=caller)
        production.check_consumer(policy.get("certificates", ()), caller, target.text,
            lambda kind, detail: findings.add("invalid_production_consumer", source, line, kind, detail, caller=caller))
        dependency = (caller, target.module + ":" + (target.symbol or "<module>"))
        policy["dependency_uses"].setdefault(dependency, (source, line))
        budget.admit("rows", len(policy["dependency_uses"]))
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
        if owner["module_id"] == "application" and origin["module_id"] != "application":
            findings.add("engine_application_dependency", source, line, target.text,
                         "engine cannot acquire product/CLI implementations", chain, caller=caller)
        elif origin["module_id"] == "application" and owner["module_id"] != "application" and (
                ref.text, target.text) not in policy.get("valid_application", set()):
            findings.add("application_private_dependency", source, line, target.text,
                         "application must enter an exact original public interface", chain, caller=caller)
        elif (origin["module_id"] == "16" or role == "contract") and (
                owner["module_id"] != "16" or target_role != "contract"):
            findings.add("contract_runtime_dependency", source, line, target.text,
                         context + "neutral contracts cannot acquire runtime or domain implementations", chain, caller=caller)
        elif (common or role in {"common", "authority", "assembly"}) and domain and not (
                (caller, use_id, target.text) in policy["approved_calls"] or
                imported and (caller, target.text) in policy["approved_imports"]):
            findings.add("common_domain_dependency", source, line, target.text,
                         context + "an exact port proof is required; ordinary allow edges cannot authorize domain access", chain, caller=caller)
        elif (origin["module_id"] == "10" or role in {"operator", "domain"}) and (
                target_role == "authority" or owner["module_id"] in {"01", "03", "07", "08", "13", "14", "15"}):
            findings.add("operator_authority", source, line, target.text,
                         context + "operator receives only its narrow capability port", chain, caller=caller)
        elif (caller, target.text) not in policy["edges"] and not (
                (caller, use_id, target.text) in policy["approved_calls"] or
                imported and (caller, target.text) in policy["approved_imports"]):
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
            selected = [(expr.value, current)]
            projected = set()
            while selected:
                carrier, holder = selected.pop()
                budget.check()
                key = (id(carrier), id(holder))
                if key in projected:
                    continue
                projected.add(key)
                budget.admit("rows", len(projected))
                if isinstance(carrier, ast.Name):
                    original, values = holder.lookup(carrier.id)
                    selected.extend((value, original) for value in values)
                elif isinstance(carrier, ast.Dict):
                    for name, value in zip(carrier.keys, carrier.values):
                        if (not isinstance(expr.slice, ast.Constant) or not isinstance(name, ast.Constant)
                                or expr.slice.value == name.value):
                            pending.append((value, holder))
        elif isinstance(expr, ast.Dict):
            pending.extend((value, current) for value in (*expr.keys, *expr.values))
        elif isinstance(expr, (ast.Tuple, ast.List, ast.Set)):
            pending.extend((value, current) for value in expr.elts)
        elif isinstance(expr, (ast.UnaryOp, ast.BoolOp, ast.BinOp, ast.Compare, ast.IfExp)):
            pending.extend((value, current) for value in _children(expr))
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
            if narrow_ports is None or (not constructors or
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
    elif isinstance(expr, (ast.Compare, ast.IfExp, ast.BinOp)):
        for child in _children(expr):
            yield from _predicate_inputs(child)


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


def _behavior_facts(meta, node, scope, called, modules, package, policy, behavior, budget, exports, *, owner):
    path = meta["path"]
    role = owner["role"] if owner else None
    common = owner and owner["module_id"] in {"03", "04", "06", "07", "08", "09", "11", "13", "14", "15"}
    if common or role in ("common", "authority", "assembly"):
        parts = _branch_inputs(node, called)
        if parts:
            fields, refs = _provenance(parts, scope, modules, package, policy["identity_fields"], budget)
            if fields or refs:
                behavior.append(("identity", path, node.lineno, fields, refs, (), scope.definition, None))
    if ((common or role in ("common", "authority", "assembly")) and policy["operator_calls"]
            and isinstance(node, ast.Call) and any(target.text in policy["operator_calls"]
                for target, _ in _definition_targets(called, modules, exports, budget))):
        fields, refs = _provenance([*node.args, *(kw.value for kw in node.keywords)], scope,
                                   modules, package, policy["authority_fields"], budget,
                                   narrow_ports=policy["narrow_ports"])
        if fields or refs:
            behavior.append(("authority", path, node.lineno, fields, refs, called, scope.definition, id(node.func)))


def _definition_targets(refs, modules, exports, budget):
    for ref in sorted(refs):
        if _internal(ref.module):
            yield from ((target, tuple(step.text for step in chain))
                        for target, chain in _trace(ref, modules, exports, budget) if target is not None)


def _check_behavior(behavior, modules, exports, policy, findings, budget):
    for kind, path, line, fields, refs, called, caller, use_id in behavior:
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
            # An exact, fully proved port may carry a bounded prebound callback
            # whose protected creator retains authority. A field-name alarm
            # is not stronger evidence than the complete source certificate.
            # The particular AST call is required; another call on the same
            # line, or an ordinary allowed edge, cannot inherit this result.
            if any((caller, use_id, target.text) in policy["approved_calls"] for target, _ in
                   _definition_targets(called, modules, exports, budget)):
                continue
            expected = "operator call receives only its narrow capability port"
            for name in sorted(fields):
                findings.add("operator_authority", path, line, "field:" + name, expected, caller=caller)
            for target, chain in _definition_targets(refs, modules, exports, budget):
                owner = _ownership(target.module + ":" + (target.symbol or "<module>"),
                                   modules[target.module]["path"], policy) if target.module in modules else None
                if owner and owner["role"] == "authority":
                    findings.add("operator_authority", path, line, target.text, expected, chain, caller=caller)


def _index_module(meta, tree, modules, budget, exports, findings, load_literal):
    module, path = meta["module"], meta["path"]
    package = module if meta["is_package"] else module.rpartition(".")[0]
    scopes = _scopes(tree, package, modules, budget, module=module)
    root = scopes[0]
    ambiguous = set()
    meta["definitions"] = _index_definitions(tree, module, budget, ambiguous)
    for name in sorted(ambiguous):
        findings.add("ambiguous_definition", path, meta["definitions"][name]["line"], module + ":" + name,
                     "one original definition; decorators/overloads/rebindings require an explicit finite model")
    meta["scopes"] = {scope.qualified or "<module>": scope for scope in scopes}
    for scope in scopes:
        for node in scope.nodes:
            if isinstance(node, ast.ClassDef):
                qualified = ".".join(filter(None, (scope.qualified, node.name)))
                # A metaclass or arbitrary decorator can replace a named member.
                # Only the standard passive dataclass decorator is understood.
                meta["definitions"][qualified]["reflection_safe"] = not node.bases and not node.keywords and all(
                    isinstance(decorator, ast.Name) and scope.lookup(decorator.id)[1] == [Ref("dataclasses", "dataclass")]
                    for decorator in node.decorator_list)
    stored = set()
    for scope in scopes:
        for part in scope.nodes:
            receiver = None
            if isinstance(part, (ast.Attribute, ast.Subscript)) and isinstance(part.ctx, (ast.Store, ast.Del)):
                receiver = part.value
            elif (isinstance(part, ast.Call) and isinstance(part.func, ast.Name) and part.func.id in ("setattr", "delattr")
                  and part.args and not scope.lookup(part.func.id)[1]):
                receiver = part.args[0]
            if receiver is not None:
                stored.update(_expression(receiver, scope, modules, package, budget))
                # A name bound in this module is its own definition, whatever built its value.
                while isinstance(receiver, (ast.Attribute, ast.Subscript)):
                    receiver = receiver.value
                if isinstance(receiver, ast.Name):
                    holder, values = scope.lookup(receiver.id)
                    owner = meta["definitions"].get(holder.qualified) if holder.qualified else {"kind": "module"}
                    if values and owner and owner["kind"] in ("module", "class"):
                        stored.add(Ref(module, ".".join(filter(None, (holder.qualified, receiver.id)))))
    meta["stored_into"] = stored
    # Facts for resolving a member of a definition: how a once-bound value is built, which
    # callables decorate a function, and the bases of a class with no metaclass or unknown decorator.
    for scope in scopes:
        holder = meta["definitions"].get(scope.qualified) if scope.qualified else {"kind": "module"}
        if holder and holder["kind"] in ("module", "class"):
            for name, bindings in scope.bindings.items():
                found = meta["definitions"].get(".".join(filter(None, (scope.qualified, name))))
                if not found or found["kind"] != "value" or len(bindings) != 1 or not isinstance(bindings[0], ast.AST):
                    continue
                value = bindings[0]
                if isinstance(value, (ast.Constant, ast.Dict, ast.List, ast.Tuple, ast.Set)):
                    found["origin"] = "literal"
                elif isinstance(value, ast.Call) and _plain_call(value):
                    # An outside object may expose what it was given (SimpleNamespace(fn=...),
                    # functools.partial(...).func), so only plain-data arguments prove anything.
                    if (isinstance(value.func, ast.Name) and value.func.id in _PLAIN_FACTORIES
                            and not scope.lookup(value.func.id)[1]):
                        found["origin"] = "literal"
                    else:
                        found["origin"] = ("call", frozenset(_expression(value.func, scope, modules, package, budget)))
                elif isinstance(value, ast.Call):
                    # A package class built from arbitrary arguments is still that class.
                    found["origin"] = ("instance", frozenset(_expression(value.func, scope, modules, package, budget)))
        for node in scope.nodes:
            qualified = ".".join(filter(None, (scope.qualified, getattr(node, "name", ""))))
            found = meta["definitions"].get(qualified) if hasattr(node, "name") else None
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and found and found["kind"] == "function":
                # A decorator given anything but plain data could attach that object to its result.
                if all(not isinstance(item, ast.Call) or _plain_call(item) for item in node.decorator_list):
                    found["decorators"] = tuple(frozenset(_expression(
                        item.func if isinstance(item, ast.Call) else item, scope, modules, package, budget))
                        for item in node.decorator_list)
            elif isinstance(node, ast.ClassDef) and found and found["kind"] == "class":
                decorators = [scope.lookup(item.id)[1] == [Ref("dataclasses", "dataclass")] if isinstance(item, ast.Name)
                              else isinstance(item, ast.Call) and isinstance(item.func, ast.Name)
                              and scope.lookup(item.func.id)[1] == [Ref("dataclasses", "dataclass")]
                              for item in node.decorator_list]
                bases = [{Ref("builtins", base.id)} if isinstance(base, ast.Name) and not scope.lookup(base.id)[1]
                         and isinstance(getattr(builtins, base.id, None), type)
                         else _expression(base, scope, modules, package, budget) for base in node.bases]
                if not node.keywords and all(decorators) and all(len(base) == 1 for base in bases):
                    found["bases"] = tuple(next(iter(base)) for base in bases)
                    found["dataclass"] = bool(decorators)
    meta["package"] = package
    meta["type_only_lines"] = {n.lineno for n in _nodes(tree)
                               if getattr(n, "_gate_type_only", False) and isinstance(n, (ast.Import, ast.ImportFrom))}
    if module == "demiflow.forge.platform":
        values = [n.value for n in tree.body if isinstance(n, ast.Assign)
                  and len(n.targets) == 1 and isinstance(n.targets[0], ast.Name)
                  and n.targets[0].id == "PUBLIC_MODULES"]
        try:
            names = ast.literal_eval(values[0]) if len(values) == 1 else None
            meta["public_catalog"] = list(names) if type(names) is tuple and all(type(n) is str for n in names) else None
            meta["public_catalog_lines"] = {n.lineno for n in ast.walk(values[0]) if isinstance(n, ast.Constant)} if len(values) == 1 else set()
        except (ValueError, TypeError):
            meta["public_catalog"] = None
    meta["import_lines"] = {node.lineno for scope in scopes for node in scope.nodes
                            if isinstance(node, (ast.Import, ast.ImportFrom))}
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
    meta["lazy_uses"] = tuple(ref for targets in lazy.values() for ref in targets)
    meta["proved_lazy"] = proved
    meta["tree"] = tree
    return scopes


def _collect_module(meta, tree, modules, budget, rows, exports, uses, behavior, policy, findings, load_literal):
    module, path = meta["module"], meta["path"]
    if "scopes" not in meta:
        scopes = _index_module(meta, tree, modules, budget, exports, findings, load_literal)
    else:
        scopes = list(meta["scopes"].values())
    package, proved = meta["package"], meta["proved_lazy"]
    metadata_proved = set()
    uses.extend((path, 1, ref, module + ":<module>", None) for ref in meta["lazy_uses"])
    prefixes = {node.value for scope in scopes for node in scope.nodes if isinstance(node, ast.Attribute)}
    for scope in scopes:
        owner = _ownership(scope.definition, path, policy)
        check_behavior = owner and (owner["module_id"] in {"03", "04", "06", "07", "08", "09", "11", "13", "14", "15"}
                                    or owner["role"] in {"common", "authority", "assembly"})
        for node in scope.nodes:
            budget.check()
            if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load):
                _, bindings = scope.lookup(node.id)
                if any(isinstance(value, _TypeOnly) for value in bindings):
                    findings.add("type_only_runtime_reference", path, node.lineno, node.id,
                                 "a static type import cannot provide a runtime value", caller=scope.definition)
            if isinstance(node, ast.Import):
                uses.extend((path, node.lineno, Ref(alias.name), scope.definition, None)
                            for alias in node.names if not _internal(alias.name))
            elif isinstance(node, ast.ImportFrom):
                origin = diag.relative_name(node.module, node.level, package)
                if not _internal(origin):
                    uses.extend((path, node.lineno, _from_ref(origin, alias.name, modules), scope.definition, None)
                                for alias in node.names if alias.name != "*")
            if isinstance(node, ast.ImportFrom) and any(alias.name == "*" for alias in node.names):
                findings.add("unresolved_export", path, node.lineno, "*", "explicit runtime import identities")
            if (isinstance(node, (ast.Name, ast.Attribute)) and isinstance(node.ctx, ast.Load)
                    and node not in prefixes and not getattr(node, "_gate_descriptor", False)):
                for ref in _expression(node, scope, modules, package, budget):
                    uses.append((path, node.lineno, ref, scope.definition, id(node)))
            called = ()
            if isinstance(node, ast.Call):
                route = production.metadata_route(policy.get("certificates", ()), scope.definition, node)
                passive = production.metadata_route(policy.get("certificates", ()), scope.definition, node, passive=True)
                if passive:
                    policy["approved_calls"].add((scope.definition, id(node.func), passive))
                    policy["approved_imports"].add((scope.definition, passive))
                if route:
                    metadata_proved.add(node.lineno)
                    uses.extend((path, node.lineno, Ref(*ref.split(":", 1)), scope.definition, id(node.func)) for ref in route)
                called = _expression(node.func, scope, modules, package, budget)
                if node.lineno not in proved and not route and any(_internal(ref.module) for ref in called):
                    policy["alias_calls"].append((meta, node, scope, called))
                if scope.definition in policy["port_callers"]:
                    budget.admit("rows", len(policy["calls"]) + 1)
                    policy["calls"].append((meta, node, scope))
                if node.lineno not in proved and not route and any(ref.text in _DYNAMIC for ref in called):
                    policy["dynamic_calls"].append((meta, node, scope, "import"))
                    name = _literal_import(node, package)
                    if name is None:
                        findings.add("unresolved_dynamic", path, node.lineno, "computed importer",
                                     "literal runtime import with a resolvable identity")
                    else:
                        uses.append((path, node.lineno, Ref(name), scope.definition, id(node)))
                if node.lineno not in proved and not route and Ref("builtins", "getattr") in called:
                    policy["dynamic_calls"].append((meta, node, scope, "attribute"))
                    uses.extend((path, node.lineno, ref, scope.definition, id(node)) for ref in
                                _expression(node, scope, modules, package, budget))
                if (any(ref.text.replace(":", ".") in _SOURCE_LOADER_PATHS for ref in called)
                        and not production.loader_site(policy.get("certificates", ()), scope.definition, node)):
                    findings.add("unresolved_dynamic", path, node.lineno, "runtime source execution",
                                 "a mechanically verified closed route, not arbitrary source execution", caller=scope.definition)
                if not called and not route and isinstance(node.func, (ast.Call, ast.Subscript)):
                    policy["dynamic_calls"].append((meta, node, scope, "computed-call"))
            if check_behavior:
                _behavior_facts(meta, node, scope, called, modules, package, policy, behavior, budget, exports, owner=owner)
            budget.admit("rows", len(uses) + len(behavior) + sum(map(len, rows.values())))
    return {(path, line) for line in proved | metadata_proved}


def _validate_policy_definitions(modules, exports, policy, findings, budget):
    """Policy declarations are claims to verify, including unused port names."""
    def declared(reference, *, assembly=False):
        module, _, name = reference.partition(":")
        meta = modules.get(module)
        found = meta and meta["definitions"].get(name)
        if not found or found["kind"] == "ambiguous" or assembly and found["kind"] != "function":
            findings.add("invalid_policy_definition", meta["path"] if meta else POLICY_PATH, 1,
                         reference, "an existing original qualified function/definition in the fixed candidate")
            return False
        return True

    for reference, owner in policy["definitions"].items():
        declared(reference, assembly=owner["role"] == "assembly")
        module = reference.partition(":")[0]
        if owner["module_id"] == "application" and modules.get(module, {}).get("path") not in {
                path for path, value in policy["owners"].items() if value["module_id"] == "application"}:
            findings.add("invalid_policy_definition", POLICY_PATH, 1, reference,
                         "engine definitions cannot be reclassified as applications")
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
    policy["valid_application"] = set()
    public_modules = {"demiflow", "demiflow.data", "demiflow.pipeline", "demiflow.objects",
                      "demiflow.errors", "demiflow.agent", "demiflow.operator_llm", "demiflow.execution",
                      "demiflow.execution.host.control", "demiflow.execution.host.inspection"}
    # The two existing host facades serve platform consumers rather than the
    # business SDK catalog. Each exported object still needs an exact protected
    # application pair, a proven reexport and its original owner/edge checks.
    catalog = policy.get("application_catalog")
    if catalog is not None:
        meta = modules.get("demiflow.forge.platform", {})
        if meta.get("source_sha256") != catalog["module_sha256"] or meta.get("public_catalog") != catalog["modules"]:
            findings.add("invalid_application_catalog", POLICY_PATH, 1, "PUBLIC_MODULES",
                         "exact original published catalog and complete module pin")
        else:
            public_modules.update(catalog["modules"])
            policy["valid_catalog"] = True
    for public, original in policy.get("application", ()):
        mod, _, name = public.partition(":")
        meta = modules.get(mod)
        # Published facades or individually declared public SDK definitions;
        # a private engine module is not made public by writing it in policy.
        public_module = mod in public_modules
        public_name = bool(name) and all(part and not part.startswith("_") for part in name.split("."))
        if (not meta or not public_module or not public_name or resolved(public) != original
                or not declared(original)):
            findings.add("invalid_application_interface", POLICY_PATH, 1, public,
                         "exact published facade and its original public definition")
        else:
            policy["valid_application"].add((public, original))


class _Unproved(ValueError):
    pass


def _function(reference, modules, *, allow_lambda=False):
    module, _, name = reference.partition(":")
    meta = modules.get(module)
    found = meta and meta["definitions"].get(name)
    if not found or not isinstance(found.get("node"), (ast.FunctionDef, ast.Lambda) if allow_lambda else ast.FunctionDef):
        raise _Unproved("proof target is not an original synchronous function")
    node = found["node"]
    if getattr(node, "decorator_list", ()) or node.args.vararg or node.args.kwarg:
        raise _Unproved("decorated or variadic proof targets are not supported")
    return meta, node


def _signature(node):
    positional = [arg.arg for arg in (*node.args.posonlyargs, *node.args.args)]
    keyword = [arg.arg for arg in node.args.kwonlyargs]
    defaults = dict(zip(positional[len(positional) - len(node.args.defaults):], node.args.defaults))
    defaults.update((key, value) for key, value in zip(keyword, node.args.kw_defaults) if value is not None)
    return positional, keyword, defaults


def _validate_port_proofs(modules, exports, policy, findings, budget):
    """An independent policy attests exact implementations, never just names."""
    for reference, proof in (*policy["capabilities"].items(),
                             *((callee, proof) for (_, callee), proof in policy["ports"].items())):
        proof["valid"] = False
        try:
            meta, node = _function(reference, modules)
            target = Ref(*reference.split(":", 1))
            if any(actual != target for actual, _ in _trace(target, modules, exports, budget)):
                raise _Unproved("proof names an alias rather than the original definition")
            if (hashlib.sha256(ast.dump(node, include_attributes=False).encode()).hexdigest() != proof["ast_sha256"]
                    or meta["source_sha256"] != proof["module_sha256"]):
                raise _Unproved("reviewed implementation or module bindings changed")
            positional, keyword, _ = _signature(node)
            if set(proof["arguments"]) != set((*positional, *keyword)):
                raise _Unproved("argument proof does not match every original parameter")
            if "caller" in proof:
                _function(proof["caller"], modules, allow_lambda=True)
                owner = policy["definitions"].get(proof["caller"])
                if owner is None or owner.get("phase") != proof["phase"]:
                    raise _Unproved("phase is not the exact protected caller phase")
            proof["valid"] = True
        except _Unproved as exc:
            findings.add("invalid_port_proof", POLICY_PATH, 1, reference, str(exc), caller=proof.get("caller", ""))


def _captures_alias(expr, scope, aliases, budget):
    for part in ast.walk(expr):
        budget.check()
        if isinstance(part, ast.Name) and (id(scope.lookup(part.id)[0]), part.id) in aliases:
            return True
    return False


def _alias_family(name, holder, modules, budget):
    """Include aliases in nested scopes, retaining each lexical binding identity."""
    aliases = {(id(holder), name)}
    scopes = modules[holder.module]["scopes"]
    def carries(value, scope):
        if isinstance(value, ast.AST):
            return _captures_alias(value, scope, aliases, budget)
        if isinstance(value, Ref) and value.module == holder.module:
            closure = scopes.get(value.symbol)
            if closure is not None and closure is not holder:
                return any(_captures_alias(node, closure, aliases, budget) for node in closure.nodes)
        return False
    changed = True
    while changed:
        changed = False
        for scope in scopes.values():
            for candidate, values in scope.bindings.items():
                budget.check()
                key = (id(scope), candidate)
                if key not in aliases and any(carries(value, scope) for value in values):
                    aliases.add(key)
                    budget.admit("rows", len(aliases))
                    changed = True
    return aliases


class _ArgumentProof:
    """Bounded origin tracing for literal values, attested results and closures.

    Producers are independent-policy trust roots pinned to both their exact AST
    and module bytes. Their returned shapes are reviewed claims, not inferred
    from annotations. Local values still have to come from actual calls with
    proven arguments. Unsupported control/data flow fails closed.
    """
    def __init__(self, modules, exports, policy, budget):
        self.modules, self.exports, self.policy, self.budget = modules, exports, policy, budget
        self.steps = 0
        self.stable = set()
        self.active_target = None

    def admit(self, depth):
        self.steps += 1
        self.budget.admit("rows", self.steps)
        if depth >= _MAX_TRACE:
            raise _Unproved("argument proof exceeds its closed depth")

    def target(self, expr, scope):
        def bound(value, current, depth=0):
            self.admit(depth)
            if isinstance(value, Ref):
                return
            if isinstance(value, ast.Name):
                holder, aliases = current.lookup(value.id)
                if len(aliases) != 1 or aliases[0] is None:
                    raise _Unproved("callee binding has unknown or multiple origins")
                return bound(aliases[0], holder, depth + 1)
            if isinstance(value, ast.Attribute):
                return bound(value.value, current, depth + 1)
            raise _Unproved("callee is not a closed reference")
        bound(expr, scope)
        meta = self.modules[scope.module]
        references = _expression(expr, scope, self.modules, meta["package"], self.budget)
        original = None
        for reference in references:
            for target, _ in _trace(reference, self.modules, self.exports, self.budget):
                if target is None or original is not None and original != target:
                    raise _Unproved("call does not resolve to one original callee")
                original = target
        if original is None:
            raise _Unproved("call has an unproved dynamic callee")
        return original.text

    def stable_binding(self, name, holder):
        """Do not preserve a capability fact across a mutation or unknown escape."""
        key = (holder.definition, name)
        if key in self.stable:
            return
        aliases = _alias_family(name, holder, self.modules, self.budget)
        # Include aliases and literal carriers so box['cap'].field = wide does
        # not leave the original name looking unchanged. Conservative rejection
        # is intentional for data flow outside this small proof language.
        def captured(expr, scope):
            return _captures_alias(expr, scope, aliases, self.budget)
        for scope in self.modules[holder.module]["scopes"].values():
            for node in scope.nodes:
                self.budget.check()
                if isinstance(node, (ast.Global, ast.Nonlocal)) and any(
                        (id(scope.lookup(name)[0]), name) in aliases for name in node.names):
                    raise _Unproved("capability binding can escape through global/nonlocal state")
                if (isinstance(node, (ast.Attribute, ast.Subscript)) and isinstance(node.ctx, (ast.Store, ast.Del))
                        and captured(node.value, scope)):
                    raise _Unproved("capability or its carrier is mutated after production")
                if isinstance(node, ast.Call) and any(captured(part, scope) for part in
                        (*node.args, *(item.value for item in node.keywords), node.func)):
                    target = self.target(node.func, scope)
                    proof = self.policy["capabilities"].get(target) or self.policy["ports"].get((scope.definition, target))
                    if proof is None or not proof["valid"]:
                        raise _Unproved("capability escapes to an unproved call")
        self.stable.add(key)

    def match(self, expr, expected, scope, before, depth=0):
        self.admit(depth)
        fact = production.source_fact(self.policy.get("certificates", ()), scope.definition, expr, self.active_target)
        if fact is not None:
            if fact != expected:
                raise _Unproved("actual lifecycle source has a different capability")
            return
        if isinstance(expr, ast.Name):
            holder, aliases = scope.lookup(expr.id)
            if len(aliases) != 1 or aliases[0] is None:
                raise _Unproved("parameter, rebound or unknown value: " + expr.id)
            value = aliases[0]
            self.stable_binding(expr.id, holder)
            if isinstance(value, ast.AST) and getattr(value, "lineno", before) >= before:
                raise _Unproved("value is not established before this use")
            return self.match(value, expected, holder, before, depth + 1)
        if expected["kind"] == "callback":
            return self.callback(expr, expected["result"], scope, before, depth + 1)
        if expected["kind"] == "partial":
            return self.partial(expr, expected, scope, before, depth + 1)
        if isinstance(expr, ast.Constant) and (expr.value is None or type(expr.value) in (str, int, float, bool)):
            actual = {"kind": "literal"}
        elif isinstance(expr, ast.Dict):
            if expected["kind"] != "record" or len(expr.keys) != len(expected["fields"]):
                raise _Unproved("record differs from its exact finite shape")
            seen = set()
            for key, value in zip(expr.keys, expr.values):
                if not isinstance(key, ast.Constant) or type(key.value) is not str or key.value in seen:
                    raise _Unproved("dynamic or repeated record field")
                seen.add(key.value)
                if key.value not in expected["fields"]:
                    raise _Unproved("unexpected record field")
                self.match(value, expected["fields"][key.value], scope, before, depth + 1)
            return
        else:
            actual = self.origin(expr, scope, before, depth + 1)
        if actual != expected:
            raise _Unproved("actual origin does not provide the required capability shape")

    def origin(self, expr, scope, before, depth):
        self.admit(depth)
        fact = production.source_fact(self.policy.get("certificates", ()), scope.definition, expr, self.active_target)
        if fact is not None:
            return fact
        if isinstance(expr, ast.Name):
            holder, aliases = scope.lookup(expr.id)
            if len(aliases) != 1 or aliases[0] is None:
                raise _Unproved("unproved parameter or multiply assigned capability")
            value = aliases[0]
            self.stable_binding(expr.id, holder)
            if isinstance(value, ast.AST) and getattr(value, "lineno", before) >= before:
                raise _Unproved("capability is not established before use")
            return self.origin(value, holder, before, depth + 1)
        if isinstance(expr, ast.Call):
            target = self.target(expr.func, scope)
            proof = self.policy["capabilities"].get(target)
            if proof is None:
                proof = self.policy["ports"].get((scope.definition, target))
            if proof is None or not proof["valid"]:
                raise _Unproved("call has no reviewed producer or exact port proof")
            self.call(expr, scope, target, proof, depth + 1)
            return proof["result"]
        if isinstance(expr, (ast.Attribute, ast.Subscript)):
            value = expr.value
            key = expr.attr if isinstance(expr, ast.Attribute) else (
                expr.slice.value if isinstance(expr.slice, ast.Constant) and type(expr.slice.value) is str else None)
            parent = self.origin(value, scope, before, depth + 1)
            if parent["kind"] != "record" or key not in parent["fields"]:
                raise _Unproved("projection is not a proved finite field")
            return parent["fields"][key]
        raise _Unproved("expression has no established capability origin")

    def partial(self, expr, expected, scope, before, depth):
        """Actual functools.partial; no arbitrary callable wrappers or kwargs."""
        self.admit(depth)
        if (not isinstance(expr, ast.Call) or self.target(expr.func, scope) != "functools:partial"
                or not expr.args or any(isinstance(arg, ast.Starred) for arg in expr.args)
                or any(kw.arg is None for kw in expr.keywords)):
            raise _Unproved("callback is not an actual fixed functools.partial")
        target = self.target(expr.args[0], scope)
        if target != expected["target"]:
            raise _Unproved("partial has a different original target")
        proof = self.policy["capabilities"].get(target)
        if proof is None or not proof["valid"] or proof["result"] != expected["result"]:
            raise _Unproved("partial target has no complete reviewed result contract")
        meta, node = _function(target, self.modules)
        positional, keyword, defaults = _signature(node)
        if len(expr.args) - 1 > len(positional):
            raise _Unproved("partial captures unexpected positional arguments")
        captures = dict(zip(positional, expr.args[1:]))
        for kw in expr.keywords:
            if kw.arg in captures or kw.arg not in (*positional, *keyword):
                raise _Unproved("partial has duplicate or unknown captures")
            captures[kw.arg] = kw.value
        if set(captures) != set(expected["captures"]):
            raise _Unproved("partial capture set differs from its finite contract")
        if {**expected["arguments"], **expected["captures"]} != proof["arguments"]:
            raise _Unproved("partial does not cover the complete original signature")
        for name, value in captures.items():
            self.match(value, expected["captures"][name], scope, before, depth + 1)

    def callback(self, expr, result, scope, before, depth):
        self.admit(depth)
        if isinstance(expr, (ast.Call, ast.Attribute, ast.Subscript)):
            actual = self.origin(expr, scope, before, depth + 1)
            if actual != {"kind": "callback", "result": result}:
                raise _Unproved("producer did not return the required bound callback")
            return
        if isinstance(expr, Ref):
            meta, node = _function(expr.text, self.modules)
            closure = meta["scopes"][expr.symbol]
            if node.lineno >= before:
                raise _Unproved("callback is defined after use")
        elif isinstance(expr, ast.Lambda):
            meta = self.modules[scope.module]
            qualified = ".".join(filter(None, (scope.qualified, f"<lambda@{expr.lineno}:{expr.col_offset}>")))
            closure = meta["scopes"][qualified]
            node = expr
        else:
            raise _Unproved("callback is not a closed local function")
        args = node.args
        if args.posonlyargs or args.args or args.kwonlyargs or args.vararg or args.kwarg:
            raise _Unproved("only zero-argument bound callbacks are supported")
        if isinstance(node, ast.Lambda):
            body = node.body
        else:
            statements = [item for item in node.body if not (isinstance(item, ast.Expr)
                          and isinstance(item.value, ast.Constant) and type(item.value.value) is str)]
            if len(statements) != 1 or not isinstance(statements[0], ast.Return):
                raise _Unproved("callback must have one proved return and no side effects")
            body = statements[0].value
        self.match(body, result, closure, before, depth + 1)

    def call(self, call, scope, target, proof, depth=0):
        previous = self.active_target
        self.active_target = target
        try:
            return self._call(call, scope, target, proof, depth)
        finally:
            self.active_target = previous

    def _call(self, call, scope, target, proof, depth=0):
        self.admit(depth)
        meta, definition = _function(target, self.modules)
        positional, keyword, defaults = _signature(definition)
        if len(call.args) > len(positional) or any(isinstance(arg, ast.Starred) for arg in call.args):
            raise _Unproved("positional unpacking or unexpected arguments")
        actual = dict(zip(positional, call.args))
        for item in call.keywords:
            if (item.arg is None or item.arg in actual or item.arg not in (*positional, *keyword)
                    or item.arg in [arg.arg for arg in definition.args.posonlyargs]):
                raise _Unproved("unproved kwargs, duplicate or unexpected keyword")
            actual[item.arg] = item.value
        default_scope = meta["scopes"][target.partition(":")[2]].parent
        for name, expected in proof["arguments"].items():
            if name in actual:
                self.match(actual[name], expected, scope, call.lineno, depth + 1)
            elif name in defaults:
                self.match(defaults[name], expected, default_scope, definition.lineno, depth + 1)
            else:
                raise _Unproved("missing required parameter: " + name)


def _check_ports(modules, exports, policy, findings, budget, *, validate=True):
    if validate:
        _validate_port_proofs(modules, exports, policy, findings, budget)
    for meta, node, scope in policy["calls"]:
        engine = _ArgumentProof(modules, exports, policy, budget)
        try:
            target = engine.target(node.func, scope)
        except _Unproved as exc:
            # _expression can retain a known alias while another rebinding has
            # unknown provenance. That must not inherit the known port's proof.
            references = _expression(node.func, scope, modules, meta["package"], budget)
            if any((scope.definition, target.text) in policy["ports"] for target, _ in
                   _definition_targets(references, modules, exports, budget)):
                findings.add("unproved_port_argument", meta["path"], node.lineno, "ambiguous callee",
                             str(exc), caller=scope.definition)
            continue
        port = policy["ports"].get((scope.definition, target))
        proof = port or policy["capabilities"].get(target)
        if proof is None or not proof["valid"]:
            continue
        try:
            engine.call(node, scope, target, proof)
        except _Unproved as exc:
            findings.add("unproved_port_argument", meta["path"], node.lineno, target,
                         "phase=" + proof.get("phase", "producer") + "; " + str(exc), caller=scope.definition)
            continue
        if port is None:
            continue
        # Only the particular callee expression is admitted. Passing/returning
        # the same function elsewhere does not inherit this call's permission.
        policy["approved_calls"].add((scope.definition, id(node.func), target))
        policy["approved_imports"].add((scope.definition, target))
        policy["approved_imports"].add((scope.module + ":<module>", target))


def _original_refs(references, modules, exports, budget):
    result = set()
    for ref in references:
        result.update(target for target, _ in _trace(ref, modules, exports, budget) if target is not None)
        budget.admit("rows", len(result))
    return result


def _closed_reference(expr, scope, modules, exports, budget, depth=0, checked=None):
    """Prove every branch of a reference, rather than discard unknown aliases."""
    budget.check()
    checked = set() if checked is None else checked
    if depth >= _MAX_TRACE:
        raise _Unproved("dynamic reference exceeds its closed depth")
    if isinstance(expr, Ref):
        return
    if isinstance(expr, ast.Name):
        holder, values = scope.lookup(expr.id)
        if not values and expr.id in {"getattr", "__import__"}:
            return
        if len(values) != 1 or values[0] is None:
            raise _Unproved("dynamic reference has an unknown or rebound origin")
        key = (id(holder), expr.id)
        if key not in checked:
            checked.add(key)
            aliases = _alias_family(expr.id, holder, modules, budget)
            def captures(value, current):
                return _captures_alias(value, current, aliases, budget)
            for current in modules[holder.module]["scopes"].values():
                for node in current.nodes:
                    budget.check()
                    if isinstance(node, (ast.Global, ast.Nonlocal)) and any(
                            (id(current.lookup(name)[0]), name) in aliases for name in node.names):
                        raise _Unproved("dynamic reference namespace can change")
                    if (isinstance(node, (ast.Attribute, ast.Subscript)) and isinstance(node.ctx, (ast.Store, ast.Del))
                            and captures(node.value, current)):
                        raise _Unproved("dynamic reference or alias is mutated")
                    if isinstance(node, ast.Call) and any(captures(arg, current) for arg in
                            (*node.args, *(item.value for item in node.keywords))):
                        called = _expression(node.func, current, modules, modules[holder.module]["package"], budget)
                        called = _original_refs(called, modules, exports, budget)
                        if called != {Ref("builtins", "getattr")}:
                            raise _Unproved("dynamic reference escapes to an unproved call")
        return _closed_reference(values[0], holder, modules, exports, budget, depth + 1, checked)
    if isinstance(expr, ast.Attribute):
        return _closed_reference(expr.value, scope, modules, exports, budget, depth + 1, checked)
    if isinstance(expr, ast.Call):
        _closed_reference(expr.func, scope, modules, exports, budget, depth + 1, checked)
        called = _expression(expr.func, scope, modules, modules[scope.module]["package"], budget)
        called = _original_refs(called, modules, exports, budget)
        if len(called) == 1 and next(iter(called)).text in _DYNAMIC and _literal_import(expr, modules[scope.module]["package"]):
            return
    raise _Unproved("dynamic receiver is not a closed original reference")


def _check_dynamic(modules, exports, policy, uses, findings, budget):
    for meta, node, scope, called in policy["alias_calls"]:
        if production.metadata_route(policy.get("certificates", ()), scope.definition, node):
            continue
        called = _original_refs(called, modules, exports, budget)
        if any(ref.text in _DYNAMIC for ref in called):
            policy["dynamic_calls"].append((meta, node, scope, "import"))
        if Ref("builtins", "getattr") in called:
            policy["dynamic_calls"].append((meta, node, scope, "attribute"))
        if (any(ref.text.replace(":", ".") in _SOURCE_LOADER_PATHS for ref in called)
                and not production.loader_site(policy.get("certificates", ()), scope.definition, node)):
            findings.add("unresolved_dynamic", meta["path"], node.lineno, "reexported runtime source execution",
                         "a mechanically verified closed route, not arbitrary source execution", caller=scope.definition)
    for meta, node, scope, kind in policy["dynamic_calls"]:
        if production.metadata_route(policy.get("certificates", ()), scope.definition, node):
            continue
        try:
            if kind == "computed-call":
                engine = _ArgumentProof(modules, exports, policy, budget)
                result = engine.origin(node.func, scope, node.lineno, 0)
                if result["kind"] != "callback" or node.args or node.keywords:
                    raise _Unproved("computed call is not an exact zero-argument bound callback")
                continue
            _closed_reference(node.func, scope, modules, exports, budget)
            if kind == "import":
                called = _expression(node.func, scope, modules, meta["package"], budget)
                called = _original_refs(called, modules, exports, budget)
                if called == {Ref("builtins", "__import__")}:
                    if len(node.args) != 1 or node.keywords:
                        raise _Unproved("__import__ requires one literal module; fromlist/globals are not a closed route")
                elif (len(node.args) > 2 or any(kw.arg not in {"name", "package"} for kw in node.keywords)
                      or len({kw.arg for kw in node.keywords}) != len(node.keywords)):
                    raise _Unproved("importer has unproved arguments")
                name = _literal_import(node, meta["package"])
                if name is None:
                    raise _Unproved("importer requires a literal module identity")
                uses.append((meta["path"], node.lineno, Ref(name), scope.definition, id(node)))
                continue
            if len(node.args) not in (2, 3) or node.keywords:
                raise _Unproved("reflection requires an exact receiver and finite member names")
            _closed_reference(node.args[0], scope, modules, exports, budget)
            members = _member_names(node.args[1], scope, budget)
            if not members:
                raise _Unproved("reflection member names are not an immutable finite enum")
            if len(node.args) == 3 and not isinstance(node.args[2], ast.Constant):
                _closed_reference(node.args[2], scope, modules, exports, budget)
            receivers = _expression(node.args[0], scope, modules, meta["package"], budget)
            if not receivers:
                raise _Unproved("reflection receiver has no actual original definition")
            for receiver in receivers:
                for original, _ in _trace(receiver, modules, exports, budget):
                    if original is None:
                        raise _Unproved("reflection receiver does not resolve")
                    if original.module in modules:
                        definition = modules[original.module]["definitions"].get(original.symbol, {})
                        if definition.get("kind") == "class" and not definition.get("reflection_safe"):
                            raise _Unproved("reflection through class bases, metaclass or decorator is not proved")
                for member in members:
                    for actual, _ in _trace(receiver.attribute(member, modules), modules, exports, budget):
                        if actual is None:
                            raise _Unproved("finite reflection includes an unresolved original member")
                    uses.append((meta["path"], node.lineno, receiver.attribute(member, modules), scope.definition, id(node)))
            budget.admit("rows", len(uses))
        except _Unproved as exc:
            findings.add("unresolved_dynamic", meta["path"], node.lineno, str(exc),
                         "mechanically proved finite original targets and unchanged bindings", caller=scope.definition)


def _check_sql_closure(policy, findings, budget):
    """An opt-in workbench entry cannot be a hidden engine execution backend."""
    reverse = defaultdict(set)
    for caller, target in policy["dependency_uses"]:
        reverse[target].add(caller)
    reachable = set(policy["sql_entries"])
    pending = list(reachable)
    while pending:
        budget.check()
        for caller in reverse[pending.pop()]:
            if caller not in reachable:
                reachable.add(caller)
                pending.append(caller)
                budget.admit("rows", len(reachable))
    for (caller, target), (path, line) in policy["dependency_uses"].items():
        if target in reachable and path.startswith(("demiflow/execution/", "demiflow/planning/", "demiflow/data/")):
            findings.add("external_execution_dependency", path, line, target,
                         "engine definitions cannot delegate execution to optional workbench DataFusion",
                         (caller, target), caller=caller)


def _release_module(meta):
    meta.pop("scopes", None)
    meta.pop("tree", None)
    meta.pop("callers", None)
    for definition in meta["definitions"].values():
        definition.pop("node", None)


def _scan(repository, fixed, policy, findings, budget):
    modules, counts = diag.modules_at(repository, fixed, budget, include_vendor=True)
    exports = {}
    definition_count = source_nodes = retained_nodes = peak_nodes = 0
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
        # First pass retains original identity/export metadata, plus only ASTs
        # explicitly needed by reviewed producer/port/optional proofs.
        for module, meta in modules.items():
            if meta["path"] not in policy["owners"]:
                findings.add("unclassified_file", meta["path"], 1, "no protected owner",
                             "exact source ownership in the protected policy")
            kind, raw = reader.object(meta["oid"], budget.limits.blob_bytes)
            if kind != "blob" or len(raw) != meta["bytes"]:
                raise diag.DiagnosticError("git_protocol", "Source object does not match fixed tree")
            tree = diag.source_ast(meta, raw)
            nodes = sum(1 for _ in _nodes(tree))
            source_nodes += nodes
            _syntax_budget(source_nodes, _MAX_SOURCE_NODES, "source_nodes", budget)
            _syntax_budget(retained_nodes + nodes, _MAX_PROOF_NODES, "proof_nodes", budget)
            peak_nodes = max(peak_nodes, retained_nodes + nodes)
            meta["source_sha256"] = hashlib.sha256(raw).hexdigest()
            meta["syntax_nodes"] = nodes
            _index_module(meta, tree, modules, budget, exports, findings, load_literal)
            production.observe(policy.get("certificates", ()), meta,
                lambda reference, path: _ownership(reference, path, policy),
                lambda kind, detail: findings.add("invalid_production_certificate", meta["path"], 1, kind, detail))
            production.metadata_field_consumers(policy.get("certificates", ()), meta,
                lambda kind, detail: findings.add("invalid_production_consumer", meta["path"], 1, kind, detail))
            production.observe_optional(policy.get("optional_closure"), meta,
                lambda reference, path: _ownership(reference, path, policy),
                lambda kind, detail: findings.add("invalid_optional_closure", meta["path"], 1, kind, detail))
            definition_count += len(meta["definitions"])
            budget.admit("rows", definition_count)
            if module in policy["proof_modules"]:
                retained_nodes += nodes
            else:
                _release_module(meta)
        del tree, raw
        production.finish(policy.get("certificates", ()),
            lambda kind, detail: findings.add("invalid_production_certificate", POLICY_PATH, 1, kind, detail))
        production.finish_optional(policy.get("optional_closure"),
            lambda kind, detail: findings.add("invalid_optional_closure", POLICY_PATH, 1, kind, detail))
        production.metadata_exports(policy.get("certificates", ()),
            lambda reference: {target.text for target, _ in _trace(Ref(*reference.split(":", 1)), modules, exports, budget) if target is not None},
            lambda kind, detail: findings.add("invalid_production_certificate", POLICY_PATH, 1, kind, detail))
        _validate_policy_definitions(modules, exports, policy, findings, budget)
        _validate_port_proofs(modules, exports, policy, findings, budget)
        _validate_optional_proofs(modules, exports, policy, findings, budget)
        for module, meta in modules.items():
            rows = {kind: [] for kind in ("static", "literal_dynamic", "symbols", "unresolved_dynamic")}
            uses, behavior = [], []
            kind, raw = reader.object(meta["oid"], budget.limits.blob_bytes)
            if kind != "blob" or len(raw) != meta["bytes"]:
                raise diag.DiagnosticError("git_protocol", "Source object does not match fixed tree")
            tree = meta.get("tree")
            if tree is None:
                _syntax_budget(retained_nodes + meta["syntax_nodes"], _MAX_PROOF_NODES, "proof_nodes", budget)
                peak_nodes = max(peak_nodes, retained_nodes + meta["syntax_nodes"])
                tree = diag.source_ast(meta, raw)
            diag.scan_source(meta, raw, modules, rows, budget, tree=tree, include_vendor=True)
            proved_lazy = _collect_module(meta, tree, modules, budget, rows, exports, uses, behavior, policy, findings, load_literal)
            _check_ports(modules, exports, policy, findings, budget, validate=False)
            _check_dynamic(modules, exports, policy, uses, findings, budget)
            for category in ("static", "literal_dynamic", "symbols", "unresolved_dynamic"):
                for row in rows[category]:
                    if row["line"] in meta["type_only_lines"] and category == "static":
                        continue
                    if category == "unresolved_dynamic":
                        if (row['path'], row['line']) in proved_lazy:
                            continue
                        findings.add("unresolved_dynamic", row["path"], row["line"], row["reason"],
                                     "literal runtime import with a resolvable identity")
                    else:
                        if category == "symbols":
                            if production.metadata_symbol(policy.get("certificates", ()), module, row["line"], row["raw"]):
                                continue  # Exact original inert carrier; no executable edge is granted.
                            if (module == "demiflow.forge.platform" and policy.get("valid_catalog")
                                    and row["line"] in meta.get("public_catalog_lines", ())
                                    and row["raw"] in meta["public_catalog"]):
                                continue  # Published metadata does not execute the listed modules.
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
                                        caller=_caller(modules[row["src"]], row["line"]),
                                        imported=category == "static" and row["line"] in modules[row["src"]]["import_lines"])
            for path, line, ref, caller, use_id in uses:
                _check_edge(path, line, ref, modules, exports, policy, findings, budget, caller=caller, use_id=use_id)
            _check_behavior(behavior, modules, exports, policy, findings, budget)
            # No AST-backed list or approval id outlives its module. SQL closure
            # retains one location for each distinct caller->original target.
            policy["calls"].clear()
            policy["dynamic_calls"].clear()
            policy["alias_calls"].clear()
            policy["approved_calls"].clear()
            policy["approved_imports"].clear()
            if module not in policy["proof_modules"]:
                _release_module(meta)
            del tree, raw, uses, behavior, rows
    _check_sql_closure(policy, findings, budget)
    return {**counts, "modules": len(modules), "source_ast_nodes": source_nodes,
            "peak_resident_ast_nodes": peak_nodes, "retained_proof_ast_nodes": retained_nodes,
            "definitions": definition_count, "distinct_dependency_edges": len(policy["dependency_uses"])}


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
    except (diag.DiagnosticError, OSError, ValueError, RecursionError, MemoryError) as exc:
        result["error"] = diag.error_record(exc)
    result["violation_count"] = len(findings.items)
    counts = defaultdict(int)
    for item in findings.items.values():
        counts[item["rule"]] += 1
    result["violation_counts_by_rule"] = dict(sorted(counts.items()))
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
    diag.apply_backups()
    result = check_static(args.repository, args.base, args.candidate, args.policy_repository, args.policy_commit)
    diag.write_json(args.output, result, diag.Limits().report_bytes, diag.Budget())
    return 0 if result["status"] == "passed" else 1


if __name__ == "__main__":
    sys.exit(main())
