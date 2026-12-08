"""Interpret the restricted wiring language into a diagnostic report, not a plan."""

from __future__ import annotations

import ast
import copy
from dataclasses import dataclass
from pathlib import Path
import hashlib
import json

from ..data.callable_contract import bind_parameters, validate_field_binding
from ..data.flow_contract import (
    compatible,
    scalar,
    transfer_fields,
    require_fields,
    union_type,
    field,
    literal_type,
)
from .io import no_symlinks
from .operator_check import OperatorChecker
from .platform import bounded_json, content_digest, native_handlers
from .platform_environment import read_bounded
from .project import ASSET_DIRS
from .schema import ForgeError
from .source import (
    Definition,
    InspectionError,
    SourceTree,
    Symbol,
    defaults,
    parameters,
)



_WIRING_HINTS = {
    "Set": "Use a list or tuple: a set has no stable order, so the plan would differ between runs. ",
    "JoinedStr": "Build the string with + and str(), or pass it in the parameter file. ",
    "Lambda": "Pass a named function defined in the project. ",
    "NamedExpr": "Assign the value in its own statement. ",
    "Starred": "Pass the items explicitly. ",
}


def _type_text(value):
    return str(value.get('kind')) + (' (nullable)' if value.get('nullable') else '')


def _wiring_call_detail(target, pure):
    name = target.name.removeprefix('builtins.') if isinstance(target, Symbol) else None
    if pure:
        return (f"Wiring calls must resolve to native APIs or checked flow helpers: {name} runs while the plan is "
                "built and cannot take values the pipeline computes at run time; use native value expressions, or "
                "move the computation into an operator")
    return ("Wiring calls must resolve to native APIs or checked flow helpers" + (f": {name}" if name else "")
            + ". A Flow and the helpers it calls run while its plan is built, so they may call only demiflow APIs, "
            "functions defined in the project and pure helpers on static values (builtins such as len, sorted and "
            "range, json, yaml.safe_load, pathlib.Path, copy.deepcopy, hashlib.sha256). Call other libraries inside "
            "a function passed to a Dataset method such as map or filter, which runs on the data, or pass the value "
            "in the parameter file")

class _LoopContinue(Exception):
    pass


class _LoopBreak(Exception):
    pass


@dataclass
class DatasetPort:
    node: str
    fields: dict
    stream: bool = False
    # The row schema was not proven: an operator upstream has undeclared types.
    unknown: bool = False


@dataclass
class API:
    record: dict
    receiver: DatasetPort | DeclaredValue | None = None


@dataclass
class Action:
    node: str


@dataclass
class RuntimeValue:
    expression: dict
    type: dict


@dataclass
class DeclaredValue:
    value: dict
    type: dict


@dataclass
class Construction:
    definition: Definition
    args: tuple
    kwargs: dict
    state: dict
    identity: str


class FlowChecker:
    def __init__(self, root, catalog, tables, targets, *, limits=None, resource_resolver=None, exclude=()):
        self.tree = SourceTree(root, limits, exclude=exclude)
        self.operators = OperatorChecker(self.tree)
        self.catalog, self.tables, self.targets = catalog, tables, targets
        self.symbols, self.methods = {}, {}
        for record in catalog["objects"]:
            self.symbols[record["id"].replace(":", ".")] = record
            self.symbols[record["origin"]["module"] + "." + record["defined_name"]] = (
                record
            )
            if (record.get("member_owner") or "").endswith(".Dataset"):
                self.methods[record["id"].rsplit(".", 1)[-1]] = record
        self.nodes, self.edges, self.actions, self.consumed = [], [], [], set()
        self.node_index, self.parent_index = {}, {}
        self.capability_cache = {}
        self.stack, self.writes = [], set()
        self.parameter_scopes = []
        self.constructions = 0
        self.resource_resolver = resource_resolver
        self.resource_bindings = {}
        self.resource_count = 0
        self.value_edges = []
        # Operators whose types or behaviour cannot be decided statically. Wiring continues
        # past them; the nodes whose operator or row schema stays unproven are listed apart.
        self.unknowns, self.unproven, self.deferrals = [], [], 0

    def fail(self, rule, detail, node, module, *, incomplete=False, cause=None):
        self.tree.fail(rule, detail, node, module, incomplete=incomplete,cause=cause)

    def _defer(self, exc):
        """Keep an undecidable operator as a recorded unknown instead of ending the traversal.

        Only an operator-level incomplete diagnostic qualifies. The topology is still wired and
        checked in full; what depends on the undecided operator is marked, never reported as proven.
        """
        diagnostic = exc.diagnostic
        if diagnostic['status'] != 'incomplete' or not diagnostic['rule'].startswith('OP-'):
            raise exc
        self.deferrals += 1
        if diagnostic not in self.unknowns and len(self.unknowns) < 64:
            self.unknowns.append(diagnostic)

    def inspect(self, entry, arguments):
        try:
            if (
                self.catalog.get("format") != "demiflow_forge_platform_catalog_v3"
                or not self.catalog["inspection_complete"]
            ):
                self.fail(
                    "FL-02",
                    "Complete v3 native catalogue is required; historical catalogues are read-only",
                    None,
                    "",
                    incomplete=True,
                )
            path, separator, function = entry.partition(":")
            if (
                not separator
                or not path.endswith(".py")
                or not function.isidentifier()
                or function.startswith('_')
                or any(not p.isidentifier() for p in path[:-3].split('/'))
            ):
                self.fail("FL-01", "Entry must be a project-relative Python file and public function", None, "")
            module = path[:-3].replace("/", ".")
            definition = self.tree.resolve(self.tree.load(module).get(function))
            if not isinstance(definition, Definition) or not isinstance(
                definition.node, ast.FunctionDef
            ):
                self.fail(
                    "FL-01",
                    "Entry must be a top-level synchronous flow function",
                    None,
                    module,
                )
            try:
                self._helper(definition, [], arguments)
            except InspectionError as exc:
                self._explain_entry_binding(exc.diagnostic, definition)
                raise
            if not self.actions:
                self.fail(
                    "FL-04",
                    "Complete flow must declare a native terminal action",
                    definition.node,
                    module,
                )
            dangling = [
                n["id"]
                for n in self.nodes
                if n["result"] == "dataset"
                and n["id"] not in self.consumed
                and n["id"] not in self.actions
            ]
            if dangling:
                self.fail(
                    "FL-04",
                    f"Unconsumed Dataset branch(es): {dangling}",
                    definition.node,
                    module,
                )
            self.tree.unchanged()
            diagnostics = []
        except InspectionError as exc:
            diagnostics = [exc.diagnostic]
        except (
            ValueError,
            TypeError,
            KeyError,
            SyntaxError,
            OSError,
            RecursionError,
        ) as exc:
            diagnostics = [
                {
                    "rule": "FL-01",
                    "status": "incomplete",
                    "category": "unknown",
                    "detail": str(exc),
                    "path": "",
                    "line": None,
                    "column": None,
                }
            ]
        # A traversal that ended early proves nothing about the remaining wiring. One that
        # completed may still carry operator unknowns: those never become a checked proof.
        traversed = not diagnostics
        diagnostics = diagnostics + [item for item in self.unknowns if item not in diagnostics]
        status = diagnostics[0]["status"] if diagnostics else "checked"
        binding = {
            "entry": entry,
            "arguments": arguments,
            "sources": dict(sorted(self.tree.files.items())),
            "catalog": content_digest(self.catalog),
            "tables": self.tables,
            "targets": self.targets,
            "resources": self.resource_bindings,
        }
        report = {
            "format": "demiflow_forge_flow_inspection_v3",
            "status": status,
            "entry": entry,
            "binding": binding,
            "diagnostics": diagnostics,
            "nodes": self.nodes,
            "edges": self.edges,
            "value_edges": self.value_edges,
            "action_edges": [{"from": a, "to": b} for a, b in zip(self.actions, self.actions[1:])],
            "operators": self.operators.records,
            "actions": self.actions,
            "coverage": {
                "wiring": "checked" if traversed else status,
                "operator_shape": status,
                "operator_policy": status,
                "data_schema": status,
                "operator_behavior": "not_run",
                "execution": "not_run",
                "resource_runtime": "not_run",
                "permissions_runtime": "not_run",
            },
            "execution_context": "native local default; not executed",
        }
        if self.unproven:
            # These nodes are part of the wired topology and passed every check that does not
            # depend on the undecided operator; their operator or row schema is not proven.
            report["unproven"] = self.unproven[:256]
        report["digest"] = content_digest(report)
        bounded_json(report, 8 * 1024**2)
        return report

    def _resolve(self, value):
        value = self.tree.resolve(value)
        if isinstance(value, Symbol) and value.name in self.catalog.get('modules', ()):
            return value  # A public module is a namespace, never a native call.
        if isinstance(value, Symbol) and value.name in self.symbols:
            return API(self.symbols[value.name])
        return value

    def _parameter_origin(self, node):
        """A sidecar proof of direct configuration references; never compare values."""
        if isinstance(node, ast.Name) and self.parameter_scopes:
            return self.parameter_scopes[-1].get(node.id)
        if isinstance(node, ast.Subscript) and isinstance(node.slice, ast.Constant):
            origin = self._parameter_origin(node.value)
            key = node.slice.value
            return self._origin_index(origin,key)
        if isinstance(node, ast.Dict) and all(isinstance(k,ast.Constant) and type(k.value) is str for k in node.keys):
            return {k.value:self._parameter_origin(v) for k,v in zip(node.keys,node.values)}
        if isinstance(node, (ast.List, ast.Tuple)):
            return [self._parameter_origin(v) for v in node.elts]
        return None

    @staticmethod
    def _is_origin(value):
        return (type(value) is dict and set(value)=={'argument','path'}
                and type(value['argument']) is str and type(value['path']) is list)

    def _origin_index(self,origin,key):
        if self._is_origin(origin) and type(key) in {str,int} and len(origin['path'])<16:
            return {**origin,'path':origin['path']+[key]}
        if type(origin) is dict and type(key) is str:return origin.get(key)
        if type(origin) is list and type(key) is int and -len(origin)<=key<len(origin):return origin[key]
        return None

    def _origin_ports(self,origins):
        result={}
        def visit(path,value,depth=0):
            if depth>16 or len(result)>=256:return
            if self._is_origin(value):result[path]=value
            elif type(value) is dict:
                for key,item in value.items():visit(path+'/'+str(key).replace('~','~0').replace('/','~1'),item,depth+1)
            elif type(value) in {tuple,list}:
                for index,item in enumerate(value):visit(path+'/'+str(index),item,depth+1)
        for key,value in origins.items():visit(key,value)
        return result

    def _helper(self, definition, args, kwargs, origins=None):
        node, module = definition.node, definition.module
        if not isinstance(node, ast.FunctionDef):
            self.fail(
                "FL-02",
                "Flow helpers must be synchronous local definitions",
                node,
                module,
            )
        identity = f"{module}:{node.name}"
        if identity in self.stack or len(self.stack) >= self.tree.limits["depth"]:
            self.fail(
                "FL-10", "Recursive/deep flow helper", node, module, incomplete=True
            )
        self.tree.calls += 1
        if self.tree.calls > self.tree.limits["calls"]:
            self.fail(
                "FL-10", "Flow call budget exceeded", node, module, incomplete=True
            )
        ps = parameters(node)
        if any(
            p["kind"] in {"VAR_POSITIONAL", "VAR_KEYWORD", "POSITIONAL_ONLY"}
            for p in ps
        ):
            self.fail("FL-01", "Flow parameters must be keyword-bindable: declare named parameters such as "
                      "`def run(*, input_table, output_table, limit=10)`; *args, **kwargs and positional-only "
                      "parameters cannot be bound from a parameter file", node, module)
        try:
            env = bind_parameters(
                ps, args, kwargs, defaults=defaults(node, self.tree, module)
            )
        except TypeError as exc:
            self.fail("FL-03", str(exc), node, module)
        if origins is None:
            origins = ([], {key: {'argument': key, 'path': []} for key in kwargs})
        origin_env = bind_parameters(ps, *origins)
        self.parameter_scopes.append(origin_env)
        self.stack.append(identity)
        try:
            _, value = self._body(node.body, env, module)
            return value
        finally:
            self.stack.pop()
            self.parameter_scopes.pop()

    def _body(self, body, env, module):
        for node in body:
            self.tree.guard()
            if isinstance(node, ast.Return):
                return True, self._expr(node.value, env, module) if node.value else None
            if isinstance(node, ast.Expr):
                self._expr(node.value, env, module)
            elif isinstance(node, (ast.Import, ast.ImportFrom)):
                # This uses the same passive resolver as module imports; the
                # later helper joins the sealed source closure without import.
                namespace = dict(self.tree.load(module))
                namespace.update(env)
                self.tree._imports(module, node, namespace, False)
                env.update(namespace)
            elif isinstance(node, (ast.Assign, ast.AnnAssign)):
                value = self._expr(node.value, env, module)
                targets = (
                    node.targets if isinstance(node, ast.Assign) else [node.target]
                )
                for target in targets:
                    if isinstance(target, (ast.Tuple, ast.List)) and target.elts and all(isinstance(e, ast.Name) for e in target.elts):
                        if not isinstance(value, (tuple, list)) or len(value) != len(target.elts):
                            self.fail("FL-07", "Unpack target count mismatch", node, module)
                        val_origin = self._parameter_origin(node.value)
                        mod_ns = self.tree.load(module)
                        for idx, elem in enumerate(target.elts):
                            if elem.id in mod_ns:
                                self.fail("FL-02", "Flow variable shadows an imported/defined symbol", node, module)
                            env[elem.id] = value[idx]
                            self.parameter_scopes[-1][elem.id] = self._origin_index(val_origin, idx)
                        continue
                    if not isinstance(target, ast.Name):
                        self.fail("FL-07", "Flow mutation is not wiring", node, module)
                    if target.id in self.tree.load(module):
                        self.fail(
                            "FL-02",
                            "Flow variable shadows an imported/defined symbol",
                            node,
                            module,
                        )
                    env[target.id] = value
                    self.parameter_scopes[-1][target.id] = self._parameter_origin(node.value)
            elif isinstance(node, ast.If):
                test = self._expr(node.test, env, module)
                if (isinstance(test, RuntimeValue) and test.type in (scalar('bool'), scalar('unknown'))
                        and self._terminal_validation(node, env, module)):
                    # Python executes the check. It may terminate, never choose
                    # another graph or introduce a second action authority.
                    continue
                if isinstance(test, (RuntimeValue, DatasetPort, Action)):
                    self.fail(
                        "FL-07",
                        "Topology condition must be determined by bound configuration",
                        node,
                        module,
                    )
                if type(test) is not bool:
                    if type(test) in (dict, list, tuple, str, int, float, type(None)):
                        test = bool(test)
                    else:
                        self.fail(
                            "FL-07",
                            "Topology condition must be determined by bound configuration",
                            node,
                            module,
                        )
                returned, value = self._body(
                    node.body if test else node.orelse, env, module
                )
                if returned:
                    return True, value
            elif isinstance(node, ast.For):
                values = self._expr(node.iter, env, module)
                if (
                    not isinstance(values, (list, tuple))
                    or len(values) > self.tree.limits["expansion"]
                    or not isinstance(node.target, ast.Name)
                ):
                    self.fail(
                        "FL-10",
                        "Flow loop requires a bounded configured sequence",
                        node,
                        module,
                        incomplete=True,
                    )
                iterable_origin = self._parameter_origin(node.iter)
                broke = False
                for index, value in enumerate(values):
                    env[node.target.id] = value
                    origin = iterable_origin
                    self.parameter_scopes[-1][node.target.id] = self._origin_index(origin,index)
                    self.stack.append(f"loop:{node.lineno}:{index}")
                    try:
                        returned, result = self._body(node.body, env, module)
                    except _LoopContinue:
                        returned, result = False, None
                    except _LoopBreak:
                        broke = True
                        break
                    finally:
                        self.stack.pop()
                    if returned:
                        return True, result
                if not broke:
                    returned, result = self._body(node.orelse, env, module)
                    if returned:
                        return True, result
            elif isinstance(node, ast.Continue):
                raise _LoopContinue()
            elif isinstance(node, ast.Break):
                raise _LoopBreak()
            elif isinstance(node, ast.Pass):
                pass
            elif isinstance(node, ast.Raise):
                exc_label = "Exception"
                detail = ""
                if isinstance(node.exc, ast.Call):
                    if isinstance(node.exc.func, ast.Name):
                        exc_label = node.exc.func.id
                    elif isinstance(node.exc.func, ast.Attribute):
                        exc_label = node.exc.func.attr
                    if node.exc.args:
                        arg0 = node.exc.args[0]
                        if isinstance(arg0, ast.Constant) and isinstance(arg0.value, str) and arg0.value.strip():
                            detail = f": {arg0.value.strip()[:240]}"
                        elif isinstance(arg0, ast.Name) and isinstance(env.get(arg0.id), str) and env[arg0.id].strip():
                            detail = f": {env[arg0.id].strip()[:240]}"
                elif isinstance(node.exc, ast.Name):
                    exc_label = node.exc.id
                self.fail(
                    "FL-06",
                    f"Flow wiring raised {exc_label}{detail} for the bound configuration; "
                    "ordinary Python validation rejected it before execution",
                    node,
                    module,
                )
            else:
                self.fail(
                    "FL-07",
                    f"Unsupported wiring statement: {type(node).__name__}",
                    node,
                    module,
                    incomplete=True,
                )
        return False, None

    def _terminal_validation(self, node, env, module):
        """Recognize a pure runtime check whose only branch effect is raising."""
        def empty(body):
            return not body or all(isinstance(item, ast.Pass) for item in body)

        if len(node.body) == 1 and isinstance(node.body[0], ast.Raise) and empty(node.orelse):
            statement = node.body[0]
        elif empty(node.body) and len(node.orelse) == 1 and isinstance(node.orelse[0], ast.Raise):
            statement = node.orelse[0]
        else:
            return False
        error = statement.exc
        if (statement.cause is not None
                and not (isinstance(statement.cause, ast.Constant) and statement.cause.value is None)):
            return False
        if not isinstance(error, ast.Call) or error.keywords or len(error.args) > 1:
            return False
        # Resolve only a name; never inspect a call/attribute chain that could
        # introduce an action as part of exception construction.
        if not isinstance(error.func, ast.Name):
            return False
        target = self._expr(error.func, env, module)
        if not isinstance(target, Symbol) or target.name not in {
                'builtins.ValueError', 'builtins.TypeError', 'builtins.RuntimeError', 'builtins.Exception'}:
            return False
        if error.args:
            argument = error.args[0]
            if not isinstance(argument, (ast.Constant, ast.Name)):
                return False
            message = self._expr(argument, env, module)
            if type(message) is not str or len(message.encode('utf-8')) > 2048:
                return False
        return True

    def _resolves_from_declared_target(self, uri):
        """Whether a declared output, once resolved, is this other physical table."""
        from ..lance.storage import normalize_lance_uri
        for declared in self.targets:
            if type(declared) is not str or declared == uri:
                continue
            try:
                if normalize_lance_uri(declared) == uri:
                    return True
            except ValueError:
                continue
        return False

    def _graph_write_contract(self, declaration, values, node, module):
        """Apply the output module's passive target contract to this write's mode and scope."""
        from ..lance.model import LanceWriteSpec
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        from demiflow.execution.outputs.sinks import describe_target
        try:
            spec = LanceWriteSpec(**{name: value for name, value in declaration.items() if name != 'schema'})
            describe_target(spec, mode=values['mode'])
        except DataflowError as exc:
            self.fail('FL-09', str(exc).partition(': ')[2] or str(exc), node, module)
        except (ValueError, TypeError) as exc:
            self.fail('FL-09', str(exc), node, module)

    def _single_write_receipt(self, node, env, module):
        """Recognize one actual RunResult ACK selection, not general iteration."""
        if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
                and node.func.id == 'next' and len(node.args) == 1 and not node.keywords):
            return None
        iterator = node.args[0]
        if not (isinstance(iterator, ast.Call) and isinstance(iterator.func, ast.Name)
                and iterator.func.id == 'iter' and len(iterator.args) == 1 and not iterator.keywords):
            return None
        members = iterator.args[0]
        if not (isinstance(members, ast.Call) and not members.args and not members.keywords
                and isinstance(members.func, ast.Attribute) and members.func.attr == 'values'
                and isinstance(members.func.value, ast.Attribute)
                and members.func.value.attr == 'write_receipts'):
            return None
        if any(name in env or name in self.tree.load(module) for name in ('next', 'iter')):
            self.fail('FL-07', 'Receipt selection requires the original Python builtins', node, module)
        result = self._expr(members.func.value.value, env, module)
        if not isinstance(result, Action) or self.node_index[result.node]['kind'] != 'run':
            self.fail('FL-07', 'Receipt selection requires a native run result', node, module)
        pending, visited, writes = [result.node], set(), []
        while pending:
            identity = pending.pop()
            if identity in visited:
                continue
            visited.add(identity)
            source = self.node_index[identity]
            if source['kind'] == 'write':
                writes.append(identity)
            if source['kind'] != 'materialize':
                pending.extend(self.parent_index[identity])
        if (len(writes) != 1 or self.node_index[writes[0]]['normalized_parameters']
                ['target']['value']['commit_scope'] != 'whole'):
            self.fail('FL-07', 'Receipt value selection requires one original whole WriteOp', node, module)
        return RuntimeValue({'runtime_value': {'node': result.node, 'write_ref': writes[0]}}, scalar('write_receipt'))

    def _expr(self, node, env, module):
        self.tree.guard()

        def visit(n):
            return self._expr(n, env, module)

        if isinstance(node, ast.Constant):
            return self.tree.literal(node, module)
        receipt = self._single_write_receipt(node, env, module)
        if receipt is not None:
            return receipt
        if isinstance(node, ast.Name):
            if node.id in env:
                return self._resolve(env[node.id])
            namespace = self.tree.load(module)
            if node.id in namespace:
                return self._resolve(namespace[node.id])
            if node.id in {
                "ValueError", "TypeError", "RuntimeError", "Exception",
                "type", "isinstance", "len", "str", "int", "float", "bool",
                "min", "max", "list", "tuple", "dict", "set", "sorted",
                "any", "all", "sum", "range", "enumerate", "zip",
            }:
                return Symbol("builtins." + node.id)
            self.fail("FL-01", f"Unbound name: {node.id}", node, module)
        if isinstance(node, ast.Attribute):
            parent = visit(node.value)
            if isinstance(parent, Action) and self.node_index[parent.node]['kind'] == 'write_table':
                writer = self.node_index[parent.node]
                if node.attr == 'uri':
                    return writer['parameters']['uri']
                if node.attr in {'committed_version', 'written_rows', 'input_rows', 'status'}:
                    return RuntimeValue({'runtime_value': {'node': parent.node, 'field': node.attr}},
                                        scalar('str' if node.attr == 'status' else 'int'))
            if isinstance(parent, Symbol):
                return self._resolve(Symbol(parent.name + "." + node.attr))
            if isinstance(parent, DeclaredValue):
                owner = {"fit": "FitRef", "model_selection": "ModelSelection"}.get(parent.type["kind"])
                if (owner, node.attr) == ("FitRef", "select"):
                    member = self.symbols.get("demiflow.data.training." + owner + "." + node.attr)
                    if member:
                        return API(member, parent)
            if isinstance(parent, DatasetPort) and node.attr in self.methods:
                return API(self.methods[node.attr], parent)
            if type(parent) is dict and node.attr in {'get', 'keys', 'values', 'items'}:
                return ('__bound_pure_method__', getattr(parent, node.attr))
            if type(parent) is str and node.attr in {'strip', 'lstrip', 'rstrip', 'startswith', 'endswith', 'lower', 'upper', 'replace', 'split', 'join', 'encode'}:
                return ('__bound_pure_method__', getattr(parent, node.attr))
            if type(parent) is bytes and node.attr == 'decode':
                return ('__bound_pure_method__', parent.decode)
            if isinstance(parent, Path):
                if node.attr in {'name', 'stem', 'suffix'}:
                    return getattr(parent, node.attr)
                if node.attr == 'parent':
                    candidate = parent.parent
                    if candidate == self.tree.root or self.tree.root in candidate.parents:
                        return candidate
                    self.fail("FL-07", "Static wiring path may not escape project root", node, module, incomplete=True)
                if node.attr in {'as_posix', 'is_relative_to'}:
                    return ('__bound_pure_method__', getattr(parent, node.attr))
                if node.attr == 'resolve':
                    return ('__bound_pure_method__', lambda: self._resolve_project_path(parent, node, module))
                if node.attr == 'is_file':
                    return ('__bound_pure_method__', lambda: self._project_static_is_file(parent, node, module))
                if node.attr == 'read_bytes':
                    return ('__bound_pure_method__', lambda: self._read_project_static_file(parent, node, module))
                if node.attr == 'read_text':
                    return ('__bound_pure_method__', lambda encoding='utf-8': self._read_project_static_file(parent, node, module).decode(encoding))
            if hasattr(parent, 'hexdigest') and type(parent).__name__ == 'HASH' and node.attr == 'hexdigest':
                return ('__bound_pure_method__', parent.hexdigest)
            self.fail(
                "FL-02",
                "Attribute does not resolve to a public platform API",
                node,
                module,
                incomplete=True,
            )
        if isinstance(node, ast.Subscript):
            parent, key = visit(node.value), visit(node.slice)
            if isinstance(parent, RuntimeValue) and type(key) is str:
                reference = parent.expression.get('runtime_value', {})
                if parent.type == scalar('write_receipt') and key == 'data':
                    return RuntimeValue(parent.expression, scalar('write_receipt_data'))
                if parent.type == scalar('write_receipt_data') and key in {'uri', 'committed_version', 'written_rows', 'input_rows'}:
                    writer = self.node_index[reference['write_ref']]
                    if key == 'uri':
                        return writer['parameters']['target']['value']['uri']
                    return RuntimeValue({'runtime_value': {**reference, 'field': key}}, scalar('int'))
            if isinstance(parent, RuntimeValue) and parent.type == scalar('unknown') and type(key) in (str, int):
                return RuntimeValue(parent.expression, scalar('unknown'))
            if isinstance(parent, RuntimeValue) and isinstance(node.slice, ast.Constant):
                ref = parent.expression.get('runtime_value')
                if ref is not None and set(ref) == {'node'} and type(key) is int and key == 0:
                    producer = self.node_index[ref['node']]
                    parents = self.parent_index[ref['node']]
                    if (producer['kind'] == 'take_all' and producer['normalized_parameters']['max_rows'] == 1
                            and self.node_index[parents[0]]['analysis'].get('exact_rows') == 1):
                        return RuntimeValue({'runtime_value': {**ref, 'index': 0}}, parent.type['item'])
                if ref is not None and set(ref) == {'node', 'index'} and type(key) is str:
                    value = parent.type['fields'].get(key)
                    if value is not None and value['required']:
                        return RuntimeValue({'runtime_value': {**ref, 'field': key}}, value['type'])
            if type(parent) not in (dict, list, tuple) or type(key) not in (str, int):
                self.fail(
                    "FL-07",
                    "Only bound configuration values may be indexed",
                    node,
                    module,
                )
            return parent[key]
        if isinstance(node, ast.BinOp) and isinstance(node.op, (ast.Add, ast.Sub, ast.Mult, ast.Div, ast.FloorDiv, ast.Mod, ast.Pow)):
            left, right = visit(node.left), visit(node.right)
            if isinstance(left, RuntimeValue) or isinstance(right, RuntimeValue):
                if not isinstance(node.op, (ast.Add, ast.Sub)):
                    self.fail('FL-07', 'Unsupported native value arithmetic', node, module)
                types = [self._value_type(value) for value in (left, right)]
                if any(value['kind'] not in {'int', 'float'} or value.get('nullable') for value in types) or types[0]['kind'] != types[1]['kind']:
                    self.fail('FL-06', 'Native value arithmetic requires matching non-null numeric types (got '
                              + ' and '.join(_type_text(t) for t in types) + '): use the same numeric kind on both '
                              'sides, for example an int value with an int literal, and handle nulls first', node, module)
                return RuntimeValue({'value_expression': 'add' if isinstance(node.op, ast.Add) else 'sub',
                                     'arguments': self._json_value([left, right])}, types[0])
            if isinstance(node.op, ast.Div) and isinstance(left, Path) and isinstance(right, (str, Path)):
                return left / right
            if (isinstance(left, Symbol) and left.opaque) or (isinstance(right, Symbol) and right.opaque):
                self.fail('FL-07', 'Opaque module constant used in wiring expression', node, module, incomplete=True)
            if isinstance(node.op, (ast.Add, ast.Sub)):
                if type(left) is not type(right) or type(left) not in (int, float, str) or type(left) is str and isinstance(node.op, ast.Sub):
                    self.fail('FL-07', 'Unsupported configured arithmetic', node, module)
                result = left + right if isinstance(node.op, ast.Add) else left - right
            else:
                if type(left) not in (int, float) or type(right) not in (int, float):
                    self.fail('FL-07', 'Unsupported configured arithmetic', node, module)
                if isinstance(node.op, (ast.Div, ast.FloorDiv, ast.Mod)) and right == 0:
                    self.fail('FL-07', 'Division by zero in configured arithmetic', node, module)
                if isinstance(node.op, ast.Pow):
                    if abs(left) > 10**6 or abs(right) > 64:
                        self.fail('FL-07', 'Exponentiation exceeds static bounds', node, module)
                    result = left ** right
                else:
                    result = (left * right if isinstance(node.op, ast.Mult) else
                              left / right if isinstance(node.op, ast.Div) else
                              left // right if isinstance(node.op, ast.FloorDiv) else
                              left % right)
            bounded_json(result, 1024 * 1024)
            return result
        if isinstance(node, ast.BoolOp) and isinstance(node.op, (ast.And, ast.Or)):
            is_and = isinstance(node.op, ast.And)
            last = None
            for operand in node.values:
                val = visit(operand)
                if isinstance(val, (RuntimeValue, DatasetPort, Action)):
                    self.fail('FL-07', 'Runtime value used in topology', node, module)
                last = val
                if is_and and not val:
                    return val
                if not is_and and val:
                    return val
            return last
        if isinstance(node, (ast.List, ast.Tuple)):
            if len(node.elts) > 1024:
                self.fail(
                    "FL-10", "Sequence exceeds budget", node, module, incomplete=True
                )
            items = [visit(n) for n in node.elts]
            return items if isinstance(node, ast.List) else tuple(items)
        if isinstance(node, ast.Dict):
            merged = {}
            explicit_keys = set()
            for k_node, v_node in zip(node.keys, node.values):
                if k_node is None:
                    mapping = visit(v_node)
                    if type(mapping) is not dict or any(type(mk) is not str for mk in mapping):
                        self.fail(
                            "FL-03",
                            "Dynamic mapping expansion requires a static string-keyed dict",
                            node,
                            module,
                            incomplete=True,
                        )
                    merged.update(mapping)
                else:
                    k = visit(k_node)
                    if type(k) is not str or k in explicit_keys:
                        self.fail("FL-03", "Mapping keys must be unique strings", node, module)
                    explicit_keys.add(k)
                    merged[k] = visit(v_node)
                if len(merged) > 1024:
                    self.fail("FL-10", "Mapping exceeds budget", node, module, incomplete=True)
            return merged
        if isinstance(node, ast.UnaryOp) and isinstance(
            node.op, (ast.Not, ast.USub, ast.UAdd)
        ):
            value = visit(node.operand)
            if isinstance(value, RuntimeValue) and isinstance(node.op, ast.Not) and value.type == scalar('bool'):
                return RuntimeValue({'value_expression': 'not', 'arguments': [value.expression]}, scalar('bool'))
            if isinstance(node.op, ast.Not) and type(value) in (bool, int, float, str, list, tuple, dict, set, type(None)):
                return not value
            if type(value) not in (bool, int, float):
                self.fail("FL-07", "Runtime value used in topology", node, module)
            return (
                not value
                if isinstance(node.op, ast.Not)
                else -value if isinstance(node.op, ast.USub) else value
            )
        if isinstance(node, ast.Compare):
            values = [visit(node.left), *[visit(n) for n in node.comparators]]
            if (len(node.ops) == 1 and isinstance(node.ops[0], (ast.Is, ast.IsNot))
                    and any(v is None for v in values)
                    and all(type(v) in (dict, list, tuple, type(None)) for v in values)):
                # Presence of a bounded optional configuration is static. Native
                # query/port values (including nested ones) are not declarations.
                bounded_json(values, 1024 * 1024)
                same = values[0] is values[1]
                return same if isinstance(node.ops[0], ast.Is) else not same
            if any(isinstance(v, RuntimeValue) for v in values):
                operators = {ast.Eq: 'eq', ast.NotEq: 'ne', ast.Lt: 'lt', ast.LtE: 'le', ast.Gt: 'gt', ast.GtE: 'ge'}
                if len(node.ops) != 1 or type(node.ops[0]) not in operators:
                    self.fail('FL-07', 'Native value comparisons require one supported comparison', node, module)
                types = [v.type if isinstance(v, RuntimeValue) else literal_type(v) for v in values]
                if scalar('unknown') in types:
                    return RuntimeValue({'value_expression': operators[type(node.ops[0])],
                                         'arguments': self._json_value(values)}, scalar('unknown'))
                if any(t['kind'] not in {'bool', 'int', 'float', 'str'} or t.get('nullable') for t in types) or types[0]['kind'] != types[1]['kind']:
                    self.fail('FL-06', 'Native comparison requires matching non-null scalar types (got '
                              + ' and '.join(_type_text(t) for t in types) + '): compare values of the same kind, '
                              'for example an int value with an int literal, and handle nulls first', node, module)
                return RuntimeValue({'value_expression': operators[type(node.ops[0])], 'arguments': self._json_value(values)}, scalar('bool'))
            if any(isinstance(v, (RuntimeValue, DatasetPort, Action)) for v in values):
                self.fail("FL-07", "Runtime value used in topology", node, module)
            type_map = {'builtins.int': int, 'builtins.str': str, 'builtins.float': float,
                        'builtins.bool': bool, 'builtins.list': list, 'builtins.dict': dict,
                        'builtins.tuple': tuple, 'builtins.set': set}
            values = [type_map.get(v.name, v) if isinstance(v, Symbol) else v for v in values]
            result = True
            for a, op, b in zip(values, node.ops, values[1:]):
                if isinstance(op, (ast.In, ast.NotIn)):
                    if not isinstance(b, (tuple, list, set, dict, str)):
                        self.fail("FL-07", "Unsupported configured membership test", node, module)
                    present = a in b
                    result &= present if isinstance(op, ast.In) else not present
                    continue
                if isinstance(op, (ast.Is, ast.IsNot)):
                    same = a is b
                    result &= same if isinstance(op, ast.Is) else not same
                    continue
                if type(a) not in (str, int, float, bool, type(None), type) or type(b) not in (str, int, float, bool, type(None), type):
                    self.fail("FL-07", "Runtime value used in topology", node, module)
                if isinstance(op, ast.Eq):
                    result &= a == b
                elif isinstance(op, ast.NotEq):
                    result &= a != b
                elif isinstance(op, ast.Lt):
                    result &= a < b
                elif isinstance(op, ast.LtE):
                    result &= a <= b
                elif isinstance(op, ast.Gt):
                    result &= a > b
                elif isinstance(op, ast.GtE):
                    result &= a >= b
                else:
                    self.fail(
                        "FL-07",
                        "Unsupported configured comparison",
                        node,
                        module,
                        incomplete=True,
                    )
            return result
        if isinstance(node, ast.Call):
            target = visit(node.func)
            if any(k.arg is None for k in node.keywords) or any(
                isinstance(a, ast.Starred) for a in node.args
            ):
                self.fail(
                    "FL-03",
                    "Dynamic argument expansion is unsupported",
                    node,
                    module,
                    incomplete=True,
                )
            if len({k.arg for k in node.keywords}) != len(node.keywords):
                self.fail("FL-03", "Repeated keyword argument", node, module)
            args = [visit(a) for a in node.args]
            kwargs = {k.arg: visit(k.value) for k in node.keywords}
            if (isinstance(target, tuple) and len(target) == 2 and target[0] == '__bound_pure_method__'
                    and not any(isinstance(a, (RuntimeValue, DatasetPort, Action)) for a in (*args, *kwargs.values()))):
                try:
                    val = target[1](*args, **kwargs)
                    return list(val) if isinstance(val, (type({}.keys()), type({}.values()), type({}.items()))) else val
                except (TypeError, ValueError, KeyError) as exc:
                    self.fail("FL-07", str(exc), node, module)
            if isinstance(target, Symbol):
                def _bounded_range(*rargs):
                    r = range(*rargs)
                    if len(r) > 4096:
                        raise ValueError("Static range exceeds 4096 elements")
                    return list(r)
                def _yaml_safe_load(raw):
                    import yaml
                    return yaml.safe_load(raw)

                def _yaml_safe_dump(obj, **kw):
                    import yaml
                    return yaml.safe_dump(obj, **kw)

                def _hashlib_sha256(raw=b''):
                    if not isinstance(raw, (bytes, bytearray)):
                        raise TypeError('sha256 requires bytes')
                    return hashlib.sha256(raw)

                pure_builtins = {
                    'builtins.type': type,
                    'builtins.isinstance': isinstance,
                    'builtins.len': len,
                    'builtins.str': str,
                    'builtins.int': int,
                    'builtins.float': float,
                    'builtins.bool': bool,
                    'builtins.min': min,
                    'builtins.max': max,
                    'builtins.list': list,
                    'builtins.tuple': tuple,
                    'builtins.dict': dict,
                    'builtins.set': set,
                    'builtins.sorted': sorted,
                    'builtins.any': any,
                    'builtins.all': all,
                    'builtins.sum': sum,
                    'builtins.range': _bounded_range,
                    'builtins.enumerate': lambda it, start=0: list(enumerate(it, start)),
                    'builtins.zip': lambda *its: list(zip(*its)),
                    'pathlib.Path': Path,
                    'pathlib.PurePosixPath': Path,
                    'json.loads': json.loads,
                    'json.dumps': json.dumps,
                    'copy.deepcopy': copy.deepcopy,
                    'hashlib.sha256': _hashlib_sha256,
                    'yaml.safe_load': _yaml_safe_load,
                    'yaml.safe_dump': _yaml_safe_dump,
                }
                fn = pure_builtins.get(target.name)
                if fn is not None and not any(isinstance(a, (RuntimeValue, DatasetPort, Action)) for a in (*args, *kwargs.values())):
                    try:
                        # Map Symbol('builtins.int') etc. when passed as type argument to isinstance/type comparisons.
                        type_map = {'builtins.int': int, 'builtins.str': str, 'builtins.float': float,
                                    'builtins.bool': bool, 'builtins.list': list, 'builtins.dict': dict,
                                    'builtins.tuple': tuple, 'builtins.set': set}
                        norm_args = [type_map.get(a.name, a) if isinstance(a, Symbol) else a for a in args]
                        return fn(*norm_args, **kwargs)
                    except (TypeError, ValueError) as exc:
                        self.fail("FL-07", str(exc), node, module)
            if isinstance(target, API):
                return self._native(target, args, kwargs, node, module)
            if isinstance(target, Definition):
                if isinstance(target.node, ast.ClassDef):
                    try:
                        # Constructors only receive bounded literal configuration.
                        bounded_json([args, kwargs], 1024 * 1024)
                    except (ForgeError, TypeError, ValueError):
                        self.fail("OP-06", "Actor construction requires literal configuration", node, module)
                    try:
                        description = self.operators.describe(target)
                        state = self.operators.check(description, constructor_args=args, constructor_kwargs=kwargs)
                    except InspectionError as exc:
                        self._defer(exc)
                        state = {}
                    if state is None:
                        self.fail("OP-07", "Constructed actor state is not statically recoverable; use the native callable-class constructor arguments", node, module, incomplete=True)
                    self.constructions += 1
                    if self.constructions > self.tree.limits["calls"]:
                        self.fail("FL-10", "Actor construction budget exceeded", node, module, incomplete=True)
                    identity = content_digest([module, node.lineno, node.col_offset, self.stack, self.constructions])[:16]
                    return Construction(target, tuple(args), kwargs, state, identity)
                return self._helper(target, args, kwargs, origins=(
                    [self._parameter_origin(a) for a in node.args],
                    {k.arg: self._parameter_origin(k.value) for k in node.keywords},
                ))
            self.fail(
                "FL-02",
                _wiring_call_detail(target, isinstance(target, Symbol) and target.name in pure_builtins),
                node,
                module,
                incomplete=True,
            )
        if isinstance(node, (ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp)):
            return self._static_comprehension(node, env, module)
        if isinstance(node, ast.IfExp):
            cond = visit(node.test)
            if isinstance(cond, (RuntimeValue, DatasetPort, Action)):
                self.fail("FL-07", "Runtime value used in topology", node.test, module)
            return visit(node.body) if bool(cond) else visit(node.orelse)
        kind = type(node).__name__
        self.fail(
            "FL-07",
            f"Unsupported wiring expression: {kind}. " + _WIRING_HINTS.get(kind, "Compute it inside an operator. ")
            + "Flow wiring accepts constants, names, attributes, subscripts, + - * / // % **, comparisons, "
            "and/or/not, list/tuple/dict literals, comprehensions, if-expressions and calls of native APIs or "
            "project helpers",
            node,
            module,
            incomplete=True,
        )

    def _static_comprehension(self, node, env, module):
        def _bind_target(target, value, scope):
            if isinstance(target, ast.Name):
                scope[target.id] = value
                return
            if isinstance(target, (ast.Tuple, ast.List)):
                if not isinstance(value, (tuple, list)) or len(value) != len(target.elts):
                    self.fail("FL-07", "Comprehension target unpack mismatch", target, module)
                for elt, item in zip(target.elts, value):
                    _bind_target(elt, item, scope)
                return
            self.fail("FL-07", "Unsupported comprehension target", target, module, incomplete=True)

        results = {} if isinstance(node, ast.DictComp) else []
        steps = 0

        def _walk(gen_index, scope):
            nonlocal steps
            if gen_index == len(node.generators):
                if isinstance(node, ast.DictComp):
                    k = self._expr(node.key, scope, module)
                    v = self._expr(node.value, scope, module)
                    if isinstance(k, (RuntimeValue, DatasetPort, Action)) or isinstance(v, (RuntimeValue, DatasetPort, Action)):
                        self.fail("FL-07", "Runtime value used in static comprehension", node, module)
                    results[k] = v
                else:
                    val = self._expr(node.elt, scope, module)
                    if isinstance(val, (RuntimeValue, DatasetPort, Action)):
                        self.fail("FL-07", "Runtime value used in static comprehension", node, module)
                    results.append(val)
                return
            gen = node.generators[gen_index]
            if gen.is_async:
                self.fail("FL-07", "Async comprehension unsupported in wiring", gen, module, incomplete=True)
            iterable = self._expr(gen.iter, scope, module)
            if isinstance(iterable, (RuntimeValue, DatasetPort, Action)) or not isinstance(iterable, (list, tuple, set, dict, str)):
                self.fail("FL-07", "Comprehension requires a static configured iterable", gen.iter, module)
            for item in iterable:
                steps += 1
                if steps > 4096:
                    self.fail("FL-10", "Static comprehension exceeded 4096 iterations", node, module, incomplete=True)
                inner = dict(scope)
                _bind_target(gen.target, item, inner)
                keep = True
                for cond in gen.ifs:
                    flag = self._expr(cond, inner, module)
                    if isinstance(flag, (RuntimeValue, DatasetPort, Action)):
                        self.fail("FL-07", "Runtime value used in comprehension filter", cond, module)
                    if not bool(flag):
                        keep = False
                        break
                if keep:
                    _walk(gen_index + 1, inner)

        _walk(0, dict(env))
        if isinstance(node, ast.DictComp):
            return results
        if isinstance(node, ast.SetComp):
            return set(results)
        return results

    _STATIC_PROTECTED_ROOTS = frozenset({'data', 'datasets', 'runs', 'results', 'outputs', 'logs', *ASSET_DIRS})

    def _resolve_project_path(self, path, node, module):
        candidate = path if path.is_absolute() else (self.tree.root / path)
        try:
            resolved = no_symlinks(candidate.absolute())
            resolved = resolved.resolve()
        except (ForgeError, OSError):
            self.fail("FL-07", "Static wiring path must stay within project without symlinks", node, module, incomplete=True)
        root = self.tree.root.resolve()
        if resolved != root and root not in resolved.parents:
            self.fail("FL-07", "Static wiring path may not escape project root", node, module, incomplete=True)
        return resolved

    def _project_static_relative(self, path, node, module):
        resolved = self._resolve_project_path(path, node, module)
        root = self.tree.root.resolve()
        if resolved == root:
            self.fail("FL-07", "Static wiring file must be a file inside the project", node, module, incomplete=True)
        rel = resolved.relative_to(root)
        if any(p.startswith('.') for p in rel.parts) or rel.parts[0] in self._STATIC_PROTECTED_ROOTS:
            self.fail("FL-07", "Static wiring may only access project-owned static config/prompt files", node, module, incomplete=True)
        rel_str = rel.as_posix()
        self.tree.require_visible(rel_str)
        return resolved, rel_str

    def _project_static_is_file(self, path, node, module):
        resolved, _ = self._project_static_relative(path, node, module)
        return resolved.is_file()

    def _read_project_static_file(self, path, node, module):
        resolved, rel_str = self._project_static_relative(path, node, module)
        if not resolved.is_file():
            self.fail("FL-07", f"Static project file not found: {rel_str}", node, module)
        if rel_str not in self.tree.files and len(self.tree.files) >= self.tree.limits["files"]:
            self.fail("FL-10", "Source file budget exceeded", node, module, incomplete=True)
        try:
            raw = read_bounded(resolved, self.tree.limits["file_bytes"])
        except (OSError, ValueError, ForgeError) as exc:
            self.fail("FL-07", str(exc), node, module, incomplete=True)
        if rel_str not in self.tree.files:
            self.tree.bytes += len(raw)
            if self.tree.bytes > self.tree.limits["total_bytes"]:
                self.fail("FL-10", "Source byte budget exceeded", node, module, incomplete=True)
            self.tree.files[rel_str] = hashlib.sha256(raw).hexdigest()
        return raw

    @staticmethod
    def _option_value(value):
        return repr(value) if isinstance(value, str) else '(not a fixed string)'

    def _native(self, api, args, kwargs, node, module):
        record = api.record
        sem = record["native_semantics"]
        kind = sem.get("kind")
        if "role" not in sem:
            self.fail(
                "FL-02",
                f"{record['id']} cannot be used inside a Flow: it has no native flow semantics (for example it "
                "executes immediately or returns Python values). Use it in tests or notebooks; inside the Flow use "
                "APIs whose `demiflow forge context --root . --api <name>` entry shows native semantics",
                node,
                module,
                incomplete=True,
            )
        try:
            handlers = native_handlers(record)
        except (ForgeError, AttributeError, KeyError, ValueError) as exc:
            self.fail(
                "FL-02",
                "Native connection semantics are not supported: " + str(exc),
                node,
                module,
                incomplete=True,
            )
        try:
            from ..data.callable_contract import bind_native_parameters

            values = bind_native_parameters(
                record["signature"]["parameters"],
                ([api.receiver] if api.receiver else []) + args,
                kwargs,
            )
            parameter_origins = bind_parameters(
                record['signature']['parameters'],
                ([None] if api.receiver else []) + [self._parameter_origin(a) for a in node.args],
                {k.arg: self._parameter_origin(k.value) for k in node.keywords},
            )
        except (ValueError, TypeError, SyntaxError) as exc:
            self.fail("FL-03", str(exc), node, module)
        if kind in {"training_recipe", "predictor_spec"}:
            return self._training_declaration(kind, values, node, module)
        if kind == "select_model":
            from ..data.training import training_steps
            fitted = values["self"]
            if not isinstance(fitted, DeclaredValue) or fitted.type != scalar("fit"):
                self.fail("FL-04", "select requires the declared fit result", node, module)
            selected = training_steps(values['steps'])
            if not set(selected) <= set(fitted.value['recipe']['save_steps']):
                self.fail('FL-04', 'selected steps must be declared in recipe.save_steps', node, module)
            return DeclaredValue({**fitted.value, "steps": list(selected)}, scalar("model_selection"))
        from demiflow.execution.compiler_support.capabilities import check_action
        capability = check_action(kind, values)
        if not capability['supported']:
            self.fail('FL-07', capability['reason'], node, module,cause='unsupported')
        callable_ports = {tuple(p.get('path', (p['name'],))): p for p in sem['callable_ports']}
        direct_callables = {path[0] for path in callable_ports if len(path) == 1}
        primary = next((p['name'] for p in callable_ports.values() if p['role'] == 'transform'), None)
        managed_selection = values.get('fn') if kind in ('map', 'map_batches') else None
        if not (isinstance(managed_selection, DeclaredValue) and managed_selection.type == scalar('model_selection')):
            managed_selection = None
        if managed_selection is not None:
            primary = None  # A model value is never an ordinary callable/actor.
        for name, value in values.items():
            if name != 'catch' and self._has_undeclared_callback(value, (name,), callable_ports):
                self.fail('OP-02', self._callback_detail(record['id'], name, value, {'.'.join(path): port for path, port in callable_ports.items()}), node, module)
        inputs = []
        if kind == 'embeddings' and not (isinstance(values.get('model'), DeclaredValue)
                and values['model'].type == scalar('embedding_model')):
            self.fail('FL-06', 'Embedding model must come from the native EmbeddingModel value', node, module)
        # Value provenance is established by this interpreter, never by accepting
        # a user-written JSON marker or a caller-supplied action identity.
        runtime_values = self._runtime_values(values)
        consumers = {'read_table': {'version'}, 'from_items': {'items'},
                     'map': {'fn_kwargs'}, 'filter': {'fn_kwargs'}, 'flat_map': {'fn_kwargs'}, 'batch_map': {'fn_kwargs'}, 'map_batches': {'fn_kwargs'}}
        if runtime_values and self._runtime_values({k: v for k, v in values.items() if k not in consumers.get(kind, set())}):
            self.fail('FL-07', 'This native parameter has no runtime value consumer contract', node, module)
        if set(sem["effects"]) - {"read_table", "write_table", "materialize", "network", "ledger", "checkpoint", "objects"}:
            self.fail(
                "FL-07",
                "Native effects require an additional managed contract",
                node,
                module,
                incomplete=True,
            )
        if (
            values.get("checkpoint") is not None
            or values.get("checkpoint_operator") is not None
        ):
            self.fail(
                "FL-07",
                "Checkpoint effects require a managed recovery contract",
                node,
                module,
                incomplete=True,
            )
        if values.get("hard_timeout") is not None:
            timeout = values["hard_timeout"]
            if type(timeout) not in (int, float) or not 0 < timeout < float("inf"):
                self.fail(
                    "OP-07", "hard_timeout must be finite and positive", node, module
                )
            if values.get("execution") == "thread":
                self.fail(
                    "FL-08",
                    "Thread execution cannot enforce hard_timeout",
                    node,
                    module,
                )
        # Option values a run rejects are checked before the callable's contract, whose checks stop at the first
        # gap (an untyped row parameter is one): such a mistake must not wait for the execution plan check.
        if "execution" in values and values["execution"] not in (None, "inline", "thread"):
            self.fail(
                "FL-08",
                f"Unsupported execution mode {self._option_value(values['execution'])}: execution is 'inline' "
                "(the default) or 'thread'; for one callable-class instance per worker, set callable_scope='worker'",
                node,
                module,
            )
        if "callable_scope" in values and values["callable_scope"] not in (None, "stage", "worker"):
            self.fail(
                "OP-07",
                f"Invalid callable scope {self._option_value(values['callable_scope'])}: callable_scope is 'stage' "
                "(the default; the node shares one callable) or 'worker' (a callable class, one instance per worker)",
                node,
                module,
            )
        for port in sem["datasets"]:
            value = values.get(port, ())
            parts = value if isinstance(value, tuple) else (value,)
            for ds in parts:
                if not isinstance(ds, DatasetPort):
                    self.fail("FL-04", f"{port} requires a Dataset", node, module)
                inputs.append(ds)
        model_dependencies = set()
        if kind == "fit":
            recipe = values["recipe"]
            if not isinstance(recipe, DeclaredValue) or recipe.type != scalar("training_recipe"):
                self.fail("FL-06", "fit requires a declared TrainingRecipe", node, module)
            monitors = values["monitors"] if values["monitors"] is not None else {}
            if not isinstance(monitors, dict) or monitors.keys() != recipe.value["monitor_schemas"].keys():
                self.fail("FL-04", "monitor datasets must match declared recipe ports", node, module)
            for name, ds in sorted(monitors.items()):
                if not isinstance(ds, DatasetPort):
                    self.fail("FL-04", "monitor requires a Dataset: " + name, node, module)
                inputs.append(ds)
            parent = values["resume_from"]
            if isinstance(parent, DeclaredValue):
                if parent.type != scalar("model_selection") or len(parent.value["steps"]) != 1:
                    self.fail("FL-04", "resume_from requires a single model selection", node, module)
                model_dependencies.add(parent.value["fit_node"])
        elif managed_selection is not None:
            model_dependencies.add(managed_selection.value['fit_node'])
        elif kind == "predict":
            selection = values["self"]
            if not isinstance(selection, DeclaredValue) or selection.type != scalar("model_selection"):
                self.fail("FL-04", "predict requires a model selection", node, module)
            model_dependencies.add(selection.value["fit_node"])
        runtime_values.update(model_dependencies)
        stream = sem["execution"] == "stream" or any(ds.stream for ds in inputs)
        resource_declaration = None
        native_options = values.get('backend_options')
        if managed_selection is not None and native_options is None:
            native_options = managed_selection.value['recipe']['predictor']['native_options']
        if native_options is not None:
            if sem['role'] != 'transform':
                self.fail('FL-08', 'Managed native resources currently require an operator', node, module, incomplete=True)
            try:
                from ..data.native_options import resource_only_options
                resource_declaration = resource_only_options(native_options,
                    family='batch_transform' if managed_selection is not None or kind in {'map_batches', 'batch_map', 'predict'} else 'row_transform')
            except (ValueError, TypeError) as exc:
                self.fail('FL-08', str(exc), node, module, incomplete=True)
        schema = {}
        # Without a proven input schema, field-dependent checks cannot be decided either way.
        unknown_input = any(ds.unknown for ds in inputs)
        opaque = unknown_input
        deferrals = self.deferrals
        effects = list(sem["effects"])
        operator = None
        description = None
        callbacks, callable_facts = {}, []
        resources = {}
        if kind == 'from_items':
            items = values['items']
            if not isinstance(items, RuntimeValue) and (type(items) is not list or not 1 <= len(items) <= 128):
                self.fail('FL-06', 'Managed from_items requires 1..128 bounded rows', node, module)
            if isinstance(items, RuntimeValue) and any(self.node_index[origin]['kind'] != 'take_all' for origin in runtime_values):
                self.fail('FL-06', 'Runtime row lists require a completed take_all action', node, module)
            resources['value_types'] = {'items': self._value_type(items)}
        if kind == "read_table":
            uri, version = values.get("uri"), values.get("version")
            receipt_origin = None
            if isinstance(version, RuntimeValue):
                reference = version.expression.get('runtime_value', {})
                receipt_origin = self.node_index.get(reference.get('node'))
                if set(reference) == {'node', 'write_ref', 'field'}:
                    producer = receipt_origin
                    receipt_origin = self.node_index.get(reference['write_ref'])
                    if (producer is None or producer['kind'] != 'run' or receipt_origin is None
                            or receipt_origin['kind'] != 'write' or reference['field'] != 'committed_version'
                            or receipt_origin['parameters']['target']['value']['uri'] != uri
                            or runtime_values != {producer['id']}
                            or self._runtime_values({k: v for k, v in values.items() if k != 'version'})):
                        self.fail('FL-05', 'Derived table version requires its matching original run write receipt', node, module)
                elif (set(version.expression) != {'runtime_value'} or reference.get('field') != 'committed_version'
                        or receipt_origin is None or receipt_origin['kind'] != 'write_table'
                        or receipt_origin['parameters']['uri'] != uri or runtime_values != {receipt_origin['id']}
                        or self._runtime_values({k: v for k, v in values.items() if k != 'version'})):
                    self.fail('FL-05', 'Derived table version must come from the matching native write receipt', node, module)
            elif runtime_values:
                self.fail('FL-05', 'Only the committed version may be a runtime read argument', node, module)
            table = next(
                (
                    t
                    for t in self.tables.values()
                    if t["uri"] == uri and t["version"] == version
                ),
                None,
            )
            if receipt_origin is not None:
                table = {'fields': receipt_origin['fields']}
            if receipt_origin is None and (type(version) is not int or not table):
                self.fail(
                    "FL-05",
                    "Input table must come from a Flow parameter declared in configs/*.json as "
                    "{\"uri\": \"data/in.lance\", \"version\": 1} that resolves to a readable Lance table "
                    "at a fixed version (do not hard-code the path or version in Flow code)",
                    node,
                    module,
                )
            if values.get("projection") or values.get("storage_options"):
                self.fail(
                    "FL-06",
                    "Projection expressions/storage options are not covered",
                    node,
                    module,
                    incomplete=True,
                )
            from ..lance.model import LanceScanSpec

            try:
                LanceScanSpec(
                    **{
                        k: values[k]
                        for k in (
                            "uri",
                            "version",
                            "columns",
                            "filter",
                            "limit",
                            "batch_size",
                            "batch_readahead",
                            "fragment_readahead",
                        )
                            if k in values and not (k == 'version' and receipt_origin is not None)
                    }
                )
            except (ValueError, TypeError) as exc:
                self.fail("FL-03", str(exc), node, module)
            schema = copy.deepcopy(table["fields"])
            resources["fields"] = schema
            if values.get("columns"):
                try:
                    require_fields(schema, values["columns"])
                except ValueError as exc:
                    self.fail("FL-06", str(exc), node, module)
                schema = {k: schema[k] for k in values["columns"]}
            if any("unsupported" in json.dumps(f["type"]) for f in schema.values()):
                self.fail(
                    "FL-06",
                    "Selected fields contain unsupported port types; explicitly project supported fields",
                    node,
                    module,
                    incomplete=True,
                )
        else:
            schema = inputs[0].fields if inputs else {}
            returns = None
            if primary:
                definition = values[primary]
                construction = definition if isinstance(definition, Construction) else None
                if construction is not None:
                    definition = construction.definition
                    if values.get("fn_constructor_args") or values.get("fn_constructor_kwargs"):
                        self.fail("OP-02", "Actor instance already has constructor arguments", node, module)
                try:
                    description = self.operators.describe(definition)
                except InspectionError as exc:
                    self._defer(exc)
                    opaque = True
                operator = {
                    "module": definition.module,
                    "name": definition.node.name,
                    "line": definition.node.lineno,
                    "end_line": definition.node.end_lineno,
                    "column": definition.node.col_offset,
                }
                if description is not None:
                    if kind == 'reduce' and (description['class'] or description['async']):
                        self.fail('OP-02', 'Reducer must be a synchronous function', node, module)
                    if not description["class"] and (
                        values.get("fn_constructor_args")
                        or values.get("fn_constructor_kwargs")
                    ):
                        self.fail(
                            "OP-02",
                            "Constructor arguments require a callable class",
                            node,
                            module,
                        )
                    lifecycle = description["class"] and any(
                        isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))
                        and n.name in {"astart", "astop", "aclose"}
                        for n in description["class"].body
                    )
                    streaming_options = any(
                        values.get(k) is not None
                        for k in (
                            "concurrency",
                            "queue_depth",
                            "execution",
                            "catch",
                            "label",
                            "callable_scope",
                        )
                    )
                    if lifecycle and not (streaming_options or kind == 'map'):
                        self.fail(
                            "OP-07",
                            "Lifecycle hooks require the native streaming actor protocol",
                            node,
                            module,
                        )
                    if description["async"] and kind not in ('map', 'flat_map', 'map_batches') and sem["execution"] != "stream":
                        self.fail(
                            "OP-02",
                            "Synchronous node cannot accept an async callable",
                            node,
                            module,
                        )
                    binding = values.get("inputs")
                    fixed = values.get("fn_kwargs") or {}
                    if binding is not None:
                        if values.get("fn_args"):
                            self.fail(
                                "OP-02",
                                "Field-bound positional static arguments are unsupported",
                                node,
                                module,
                            )
                        from ..data.plan import normalize_bound_inputs

                        try:
                            binding = normalize_bound_inputs(binding)
                            validate_field_binding(
                                description["parameters"],
                                binding,
                                fixed,
                                label=definition.node.name,
                            )
                        except (ValueError, TypeError) as exc:
                            self.fail("OP-02", str(exc), node, module)
                        actual = {}
                        for param, name in binding.items():
                            if unknown_input:
                                continue
                            if name not in schema or not schema[name]["required"]:
                                self.fail(
                                    "FL-06",
                                    f"Input field {name!r} must exist for {param}",
                                    node,
                                    module,
                                )
                            actual[param] = schema[name]["type"]
                        actual.update({k: self._value_type(v) for k, v in fixed.items()})
                    else:
                        row = {**scalar("record"), "fields": schema}
                        if kind == 'batch_map' or kind == 'map_batches' and values.get('batch_format') == 'rows':
                            row = {**scalar('list'), 'item': row}
                        elif kind == 'map_batches':
                            self.fail('FL-06', 'Typed source inspection requires row batches; array/table callback types are unknown',
                                      node, module, incomplete=True)
                        try:
                            actual = bind_parameters(
                                description["parameters"],
                                ([union_type(literal_type(values['initial']), description['returns'])] if kind == 'reduce' else []) + [
                                    row,
                                    *[
                                        literal_type(v)
                                        for v in (values.get("fn_args") or [])
                                    ],
                                ],
                                {k: self._value_type(v) for k, v in fixed.items()},
                                defaults={
                                    k: literal_type(v)
                                    for k, v in description["defaults"].items()
                                },
                            )
                        except TypeError as exc:
                            self.fail("OP-02", str(exc), node, module)
                        if unknown_input:
                            actual = {name: value for name, value in actual.items() if value is not row}
                    for p in description["parameters"]:
                        if p["name"] in actual and not compatible(
                            actual[p["name"]], p["type"]
                        ):
                            self.fail(
                                "FL-06",
                                f"Input type conflicts with {definition.node.name}.{p['name']}",
                                node,
                                module,
                            )
                    try:
                        self.operators.check(
                            description,
                            constructor_args=construction.args if construction else values.get("fn_constructor_args") or (),
                            constructor_kwargs=construction.kwargs if construction else values.get("fn_constructor_kwargs"),
                            native_resources=resource_declaration,
                            concurrency=values.get('concurrency') or 1,
                        )
                    except InspectionError as exc:
                        self._defer(exc)  # Declared ports stay known; only the body is undecided.
                    returns = description["returns"]
                    if construction:
                        operator["construction"] = self._json_value(construction)
                    if any(
                        values.get(k) is not None
                        for k in (
                            "concurrency",
                            "queue_depth",
                            "execution",
                            "catch",
                            "label",
                            "callable_scope",
                        )
                    ):
                        stream = True
                        for key in ("concurrency", "queue_depth"):
                            if values.get(key) is not None and (
                                type(values[key]) is not int or values[key] < 1
                            ):
                                self.fail(
                                    "OP-07",
                                    f"{key} must be a positive integer",
                                    node,
                                    module,
                                )
                        if values.get("execution") not in (None, "inline", "thread"):
                            self.fail("FL-08", "Unsupported execution mode", node, module)
                        if values.get("label") is not None and (
                            type(values["label"]) is not str or not values["label"].strip()
                        ):
                            self.fail(
                                "OP-07", "label must be a nonempty string", node, module
                            )
                        if values.get("callable_scope") not in (None, "stage", "worker"):
                            self.fail("OP-07", "Invalid callable scope", node, module)
                        if (
                            values.get("callable_scope") == "worker"
                            and not description["class"]
                        ):
                            self.fail(
                                "OP-07",
                                "Worker scope requires a callable class",
                                node,
                                module,
                            )
                        catch = values.get("catch") or ()
                        if not isinstance(catch, tuple) or any(
                            not isinstance(v, Symbol)
                            or v.name
                            not in {
                                "builtins.ValueError",
                                "builtins.TypeError",
                                "builtins.RuntimeError",
                                "builtins.Exception",
                            }
                            for v in catch
                        ):
                            self.fail(
                                "OP-08",
                                "catch requires explicit supported Exception types",
                                node,
                                module,
                            )
                        if catch:
                            effects.append("drop_and_count_declared_errors")
                    if description["async"] and values.get("execution") == "thread":
                        self.fail(
                            "FL-08",
                            "Thread execution cannot invoke an async callable",
                            node,
                            module,
                        )
            if kind == "limit" and (
                type(values["limit"]) is not int or values["limit"] < 0
            ):
                self.fail("FL-03", "limit must be a nonnegative integer", node, module)
            if kind == "write_table":
                uri = values["uri"]
                if uri not in self.targets:
                    self.fail(
                        "FL-09",
                        "Output must be a declared workspace-owned target",
                        node,
                        module,
                    )
                if "mode" not in kwargs:
                    self.fail("FL-09", "Write mode must be explicit", node, module)
                overlap = any(t['uri'] == uri for t in self.tables.values())
                if uri in self.writes or overlap and not (values['mode'] == 'overwrite' and type(values.get('expected_version')) is int):
                    self.fail(
                        "FL-09",
                        "Multiple writes or read/write overlap require a single declared fixed-baseline overwrite",
                        node,
                        module,
                    )
                if not values.get("return_receipt"):
                    self.fail(
                        "FL-09",
                        "Managed outputs must request a native receipt",
                        node,
                        module,
                    )
                if isinstance(self.targets, dict) and self.targets[uri] != {'mode': values['mode'], 'expected_version': values.get('expected_version')}:
                    self.fail('FL-09', 'Native write differs from its declared output mode/baseline', node, module)
                if values['mode'] not in {'create', 'overwrite'}:
                    self.fail('FL-09', 'Shared append/merge requires a separate managed sink contract', node, module)
                declared_schema = values.get('schema')
                if values.get("storage_options") or declared_schema is not None and not (
                        isinstance(declared_schema, DeclaredValue) and declared_schema.type == scalar('schema')):
                    self.fail(
                        "FL-09",
                        "Nonliteral sink schema/storage options are not covered",
                        node,
                        module,
                        incomplete=True,
                    )
                from ..lance.model import LanceWriteSpec
                from ..lance.schema import build_schema
                from ..data.flow_contract import arrow_fields

                try:
                    write_values = dict(values)
                    if declared_schema is not None:
                        write_values['schema'] = build_schema(declared_schema.value['schema_declaration'])
                        expected_fields = arrow_fields(write_values['schema'])
                        if set(schema) != set(expected_fields) or not compatible(
                                {**scalar('record'), 'fields': schema}, {**scalar('record'), 'fields': expected_fields}):
                            raise ValueError('Explicit write schema conflicts with the input fields or nullability')
                    spec = LanceWriteSpec(
                        **{
                            k: write_values[k]
                            for k in (
                                "uri",
                                "expected_version",
                                "mode",
                                "schema",
                                "on",
                                "update_columns",
                                "when_not_matched",
                            )
                            if k in values and values[k] is not None
                        }
                    )
                except (ValueError, TypeError) as exc:
                    self.fail("FL-09", str(exc), node, module)
                if spec.uri != uri:
                    self.fail(
                        "FL-09",
                        "Output resolves away from its declared location; bind the physical target explicitly",
                        node,
                        module,
                    )
                if (
                    values["mode"] != "create"
                    and values.get("expected_version") is None
                ):
                    self.fail(
                        "FL-09",
                        "Existing-output writes require a fixed expected_version",
                        node,
                        module,
                    )
                self.writes.add(uri)
            if kind == 'write':
                if 'target' not in values and 'uri' in values:
                    # Lower professional Lance arguments through their existing
                    # passive owner before applying the same output authority.
                    try:
                        ordinary = {key: value for key, value in values.items()
                            if key not in sem['datasets'] and key not in direct_callables}
                        lowered = handlers['normalize'](self._json_value(ordinary))
                        values = {**{key: value for key, value in values.items()
                            if key in sem['datasets'] or key in direct_callables}, **lowered}
                        values['target'] = DeclaredValue(lowered['target'], scalar('lance_write_spec'))
                    except (ValueError, TypeError) as exc:
                        self.fail('FL-09', str(exc), node, module)
                target = values.get('target')
                if not isinstance(target, DeclaredValue) or target.type != scalar('lance_write_spec'):
                    self.fail('FL-09', 'Graph write requires a passive native target', node, module)
                declaration = target.value['value']
                uri = declaration['uri']
                expected = declaration['expected_version']
                if uri not in self.targets:
                    if self._resolves_from_declared_target(uri):
                        self.fail('FL-09', 'Output resolves away from its declared location (a _demiflow/lance_locations.json '
                                  'mapping or a non-canonical path); declare and write the physical target explicitly',
                                  node, module)
                    self.fail('FL-09', 'Output must be a declared workspace-owned target', node, module)
                if isinstance(self.targets, dict) and self.targets[uri] != {
                        'mode': values['mode'], 'expected_version': expected}:
                    self.fail('FL-09', 'Graph write differs from its declared mode/baseline', node, module)
                if declaration['storage_options']:
                    self.fail('FL-09', 'Managed output requires a local target', node, module)
                self._graph_write_contract(declaration, values, node, module)
                overlap = any(t['uri'] == uri for t in self.tables.values())
                if uri in self.writes or overlap and not (values['mode'] == 'overwrite' and type(expected) is int):
                    self.fail('FL-09', 'Graph write requires one declared target occurrence and baseline', node, module)
                if values['mode'] != 'create' and expected is None:
                    self.fail('FL-09', 'Existing-output writes require a fixed expected_version', node, module)
                self.writes.add(uri)
            if kind == "materialize":
                stream = False
        try:
            for path, port in callable_ports.items():
                if port['role'] != 'predicate':
                    continue
                name = '.'.join(path)
                definition = self._callable_value(values, path, node, module)
                if definition is None and port['optional']:
                    continue
                if not isinstance(definition, Definition):
                    self.fail('OP-02', 'Predicate must resolve to a project function: ' + name, node, module)
                callbacks[name] = {'module': definition.module, 'name': definition.node.name, 'line': definition.node.lineno}
                # A nested native predicate can consume a raw result or fixed
                # batch, not necessarily the public Dataset's input row. Its
                # owner retains that value contract; the host proves the exact
                # source function, synchronous bool return and call arity.
                argument = ({**scalar('record'), 'fields': inputs[0].fields}
                            if len(path) == 1 else scalar('unknown'))
                if path == ('cache', 'when') and managed_selection is None:
                    argument = {**scalar('record'), 'fields': inputs[0].fields}
                elif path == ('cache', 'cache_when') and description is not None:
                    argument = description['returns']
                try:
                    predicate = (self.operators.describe(definition) if len(path) == 1
                                 else self._nested_predicate(definition, argument))
                except InspectionError as exc:
                    self._defer(exc)
                    opaque = True
                    continue
                if predicate['class'] or predicate['async'] or not compatible(predicate['returns'], scalar('bool')):
                    self.fail('OP-02', 'Predicate must be a synchronous function returning bool', node, module)
                actual = bind_parameters(predicate['parameters'], [argument], {},
                                         defaults={k: literal_type(v) for k, v in predicate['defaults'].items()})
                if not unknown_input and argument['kind'] != 'unknown' and any(
                        not compatible(actual[p['name']], p['type']) for p in predicate['parameters'] if p['name'] in actual):
                    self.fail('FL-06', 'Predicate input conflicts with declared row', node, module)
                try:
                    self.operators.check(predicate)
                except InspectionError as exc:
                    self._defer(exc)
                fact = {'name': port['name'], 'role': port['role'], 'returns': predicate['returns'], 'async': False}
                if 'path' in port:
                    fact['path'] = list(path)
                callable_facts.append(fact)
            ordinary = {key: value for key, value in values.items()
                        if key not in sem["datasets"] and key not in direct_callables}
            if managed_selection is not None:
                from ..data.training import validate_model_call_options
                validate_model_call_options(self._json_value(ordinary), scalar=kind == 'map', described_catch=True)
            normalized = handlers["normalize"](self._json_value(ordinary))
            if managed_selection is not None:
                normalized['model_selection'] = self._json_value(managed_selection)
            references = handlers["resource_references"](normalized)
            if references:
                if type(references) is not list:
                    self.fail("FL-07", "Native resource declaration must be a finite list", node, module)
                self.resource_count += len(references)
                if self.resource_count > 256:
                    self.fail("FL-10", "Resource reference budget exceeded", node, module, incomplete=True)
                files = []
                for reference in references:
                    if reference.get('kind') == 'table':
                        if set(reference) != {'kind', 'parameter', 'value'}:
                            self.fail('FL-07', 'Invalid native table reference', node, module)
                        table = next((t for t in self.tables.values() if {k: t[k] for k in ('uri', 'version')} == reference['value']), None)
                        if table is None:
                            self.fail('FL-05', 'Resource table must match a bound fixed table version', node, module)
                        resources[reference['parameter']] = copy.deepcopy(table)
                    else:
                        files.append(reference)
                if files:
                    if self.resource_resolver is None:
                        self.fail("FL-07", "Declared resources require workspace binding", node, module, incomplete=True)
                    resources.update(self.resource_resolver(self.tree, files, self.resource_bindings))
            undecided = False
            if opaque:
                # The native analysis needs facts this node does not have. Whether it would accept
                # them is unknown; a declaration that does not depend on them still gets its result.
                try:
                    if managed_selection is not None:
                        from ..data.training import analyze_managed_transform
                        analysis = analyze_managed_transform(normalized, scalar=kind == 'map', inputs=[ds.fields for ds in inputs])
                    else:
                        analysis = handlers["analyze"](
                            normalized, inputs=[ds.fields for ds in inputs],
                            callables=([{'name': primary, 'role': 'transform', "returns": description["returns"], "async": description["async"]}] if description else []) + callable_facts,
                            resources=resources,
                        )
                    bounded_json(analysis, 1024 * 1024)
                except (InspectionError, ForgeError, ValueError, TypeError, KeyError):
                    if kind == 'fit' or managed_selection is not None or sem['role'] in {'source', 'value'}:
                        # Their analysis carries topology that later wiring depends on.
                        self.fail('FL-06', 'This declaration needs a proven input schema; declare the types of the '
                                  'operators before it', node, module, incomplete=True)
                    undecided = True
                    analysis = {"fields": {}, "driver": "stream" if stream else "pull", "value_type": scalar("unknown")}
            elif managed_selection is not None:
                from ..data.training import analyze_managed_transform
                analysis = analyze_managed_transform(normalized, scalar=kind == 'map', inputs=[ds.fields for ds in inputs])
            else:
                analysis = handlers["analyze"](
                    normalized, inputs=[ds.fields for ds in inputs],
                    callables=([{'name': primary, 'role': 'transform', "returns": description["returns"], "async": description["async"]}] if description else []) + callable_facts,
                    resources=resources,
                )
            bounded_json(analysis, 1024 * 1024)
            if analysis.get('input_driver') == 'pull' and any(ds.stream for ds in inputs):
                self.fail('FL-08', 'Native input requires materialized synchronous input', node, module)
            if analysis.get('input_driver') == 'stream' and not any(ds.stream for ds in inputs):
                self.fail('FL-08', 'Native streaming action requires a streaming input', node, module)
            required = set(sem['effects']) & {'network', 'ledger', 'objects'}
            if not undecided and required - {r['kind'] for r in analysis.get('resources', [])}:
                self.fail('FL-07', 'Native effects require explicit resource facts', node, module)
            schema = analysis["fields"]
            analysis = {key: value for key, value in analysis.items() if key != "fields"}
            # count/aggregate declare their own row; every other result of an opaque node is unproven.
            opaque = opaque and (undecided or kind not in {'count', 'aggregate'})
        except InspectionError:
            raise
        except (ValueError, TypeError, KeyError) as exc:
            self.fail("FL-06", str(exc), node, module)
        # Third-party computation uses the existing platform snapshot/extras
        # authority. Even an unused torch import executes module initialization,
        # so its dependency belongs to the original sealed environment closure.
        if any(isinstance(value, Symbol) and value.name.split('.')[0] == 'torch'
               for namespace in self.tree.modules.values() for value in namespace.values()):
            analysis['required_distributions'] = sorted(set(analysis.get('required_distributions', ())) | {'torch'})
        stream = stream or analysis['driver']=='stream'
        from demiflow.planning.traits import check_composition, check_call

        capability_fact = {
            "kind": analysis.get('kind', kind),
            "driver": analysis["driver"],
            "bound": values.get("inputs") is not None,
            "native_options": native_options is not None,
            "stream_options": kind == "map" and sem["execution"] != "stream" and analysis["driver"] == "stream",
        }
        if resource_declaration is not None:
            capability_fact['resource_declaration'] = resource_declaration
        driver = 'stream' if analysis['driver'] == 'stream' or any(ds.stream for ds in inputs) else 'pull'
        capability = check_composition([], driver=driver)
        if sem["role"] not in {"source"} and kind not in {"join", "union", "reduce"}:
            if inputs:
                capability = self._segment_capability(inputs[0].node, driver)
            if capability['supported'] and sem['role'] == 'transform':
                capability = check_call(capability_fact, driver=driver)
        if not capability["supported"]:
            self.fail("FL-08", capability["reason"], node, module,cause='unsupported')
        if (
            len(self.nodes) >= self.tree.limits["nodes"]
            or len(self.edges) + len(self.value_edges) + len(inputs) + len(runtime_values) + len(self.actions) > self.tree.limits["edges"]
        ):
            self.fail("FL-10", "Graph budget exceeded", node, module, incomplete=True)
        identifier = hashlib.sha256(
            json.dumps(
                [module, node.lineno, node.col_offset, self.stack, len(self.nodes)],
                ensure_ascii=False,
            ).encode()
        ).hexdigest()[:16]
        result = 'value' if sem['role'] in {'query', 'value'} else "action" if sem["role"] == "action" else "dataset"
        self.nodes.append(
            {
                "id": identifier,
                "api": record["id"],
                "kind": kind,
                "role": sem["role"],
                "contract": {key: sem[key] for key in ("contract_id", "version", "owner")},
                "normalized_parameters": normalized,
                "analysis": analysis,
                "capability_fact": capability_fact,
                "capability": capability,
                "source": module.replace(".", "/") + ".py",
                "line": node.lineno,
                "column": node.col_offset,
                "end_line": node.end_lineno,
                **({"call_line": node.func.end_lineno,
                    "call_column": node.func.end_col_offset - len(node.func.attr)}
                   if isinstance(node.func, ast.Attribute) and node.lineno != node.func.end_lineno else {}),
                "parameter_origins": self._origin_ports(parameter_origins),
                "parameters": self._json_value(values),
                "fields": schema,
                "operator": operator,
                "callbacks": callbacks,
                "source_resources": [{**reference, 'sha256': self.resource_bindings[reference['path']]['sha256']}
                                     for reference in references if reference.get('kind')=='config'
                                     and reference.get('path') in self.resource_bindings],
                "effects": effects,
                "execution": "stream" if stream else "lazy",
                "result": result,
                "runtime": "not_run",
                "schema_evidence": (
                    "unknown" if opaque else "declared/derived" if operator else "metadata/derived"
                ),
            }
        )
        self.node_index[identifier] = self.nodes[-1]
        if opaque or self.deferrals != deferrals:
            self.unproven.append({"id": identifier, "kind": kind, "source": module.replace(".", "/") + ".py",
                                  "line": node.lineno, "column": node.col_offset,
                                  "unknown": "operator" if self.deferrals != deferrals else "schema"})
        self.parent_index[identifier] = [ds.node for ds in inputs]
        for origin in sorted(runtime_values):
            self.value_edges.append({'from': origin, 'to': identifier})
        if sem['role'] == 'transform' and kind not in {'join', 'union', 'reduce'}:
            self.capability_cache[(identifier, driver)] = capability
        for index, ds in enumerate(inputs):
            self.edges.append({"from": ds.node, "to": identifier, "port": index})
            self.consumed.add(ds.node)
        if kind in {'take', 'take_all', 'iter_rows', 'iter_batches', 'materialize', 'run'}:
            self.actions.append(identifier)
        if result == 'value':
            if kind == "fit":
                return DeclaredValue({"fit_node": identifier, "recipe": values["recipe"].value}, scalar("fit"))
            if sem['role'] == 'value':
                return DeclaredValue(analysis['value'], analysis['value_type'])
            return RuntimeValue({'runtime_value': {'node': identifier}},
                                scalar('unknown') if opaque else analysis['value_type'])
        return (
            Action(identifier)
            if result == "action"
            else DatasetPort(identifier, schema, stream, opaque)
        )

    def _training_declaration(self, kind, values, node, module):
        """Bind source-level callable identities. No project code is imported or run."""
        from ..data.training import predictor_values, recipe_values, training_json
        key = "trainer" if kind == "training_recipe" else "factory"
        definition = values[key]
        if not isinstance(definition, Definition):
            self.fail("OP-02", "training callables must resolve to project source", node, module)
        if kind == "predictor_spec":
            if not isinstance(definition.node, ast.ClassDef):
                self.fail("OP-02", "predictor factory requires an actor class", node, module)
            methods = {m.name: m for m in definition.node.body if isinstance(m, ast.FunctionDef)}
            if "__init__" not in methods or "__call__" not in methods:
                self.fail("OP-02", "predictor needs a model constructor and batch call", node, module)
            bind_parameters(parameters(methods["__init__"], drop_self=True), [], dict(model=None, inputs={}, parameters={}))
            bind_parameters(parameters(methods["__call__"], drop_self=True), [None], {})
            normalized = predictor_values(values)
        else:
            if isinstance(definition.node, ast.ClassDef):
                methods = {m.name: m for m in definition.node.body if isinstance(m, ast.FunctionDef)}
                if "__call__" not in methods:
                    self.fail("OP-02", "training actors require a synchronous call", node, module)
                if "__init__" in methods:
                    bind_parameters(parameters(methods["__init__"], drop_self=True), [], {})
                bind_parameters(parameters(methods["__call__"], drop_self=True), [None, None], {})
            elif isinstance(definition.node, ast.FunctionDef):
                bind_parameters(parameters(definition.node), [None, None], {})
            else:
                self.fail("OP-02", "trainer must be a synchronous function or actor class", node, module)
            predictor = values["predictor"]
            if not isinstance(predictor, DeclaredValue) or predictor.type != scalar("predictor_spec"):
                self.fail("FL-06", "recipe requires an original PredictorSpec", node, module)
            normalized = recipe_values(values)
        value = {**self._json_value(values), **training_json(normalized)}
        bounded_json(value, 1024 * 1024)
        return DeclaredValue(value, scalar(kind))

    def _segment_capability(self, identity, driver):
        """At most one evaluation per node and driver, including shared paths."""
        from demiflow.planning.traits import check_call, check_composition
        pending = []
        while (identity, driver) not in self.capability_cache:
            previous = self.node_index[identity]
            if previous['role'] in {'source', 'bridge'} or previous['kind'] in {'join', 'union', 'reduce'} or len(self.parent_index[identity]) != 1:
                self.capability_cache[(identity, driver)] = check_composition([], driver=driver)
                break
            pending.append(identity)
            identity = self.parent_index[identity][0]
        result = self.capability_cache[(identity, driver)]
        for identity in reversed(pending):
            if result['supported']:
                result = check_call(self.node_index[identity]['capability_fact'], driver=driver)
            self.capability_cache[(identity, driver)] = result
        return result

    @staticmethod
    def _explain_entry_binding(found, definition):
        """The entry's own arguments come from its parameter file: say how to make the two match."""
        detail = str(found.get('detail', ''))
        if found.get('rule') != 'FL-03' or found.get('line') != getattr(definition.node, 'lineno', None):
            return
        if 'required argument' in detail:
            found['detail'] = (detail + ": the entry's parameter file does not provide it. Add it to the parameter "
                               "file or give the parameter a literal default; an entry without a registered "
                               "parameter file is checked with `demiflow forge check --entry FILE:FUNCTION --params "
                               "FILE` and registered with `demiflow forge register --entry FILE:FUNCTION --params FILE`")
        elif 'unexpected keyword argument' in detail:
            found['detail'] = (detail + ": the entry's parameter file passes an argument run() does not declare. "
                               "Remove it from the parameter file, or declare the parameter in run()")

    def _callback_detail(self, api, name, value, ports):
        def opaque(item):
            if isinstance(item, Symbol):
                return [item.name] if item.opaque else []
            children = item.values() if isinstance(item, dict) else item if isinstance(item, (list, tuple)) else ()
            return [found for child in children for found in opaque(child)]

        built = opaque(value)
        if built:
            return (f"Callback is not a declared native callable port: {name} receives {', '.join(built)}, a value "
                    "built by module code that the check cannot read as data; pass literal configuration or a "
                    "native declaration instead (a table schema is declared with data.schema({'fields': [...]}))")
        accepted = ', '.join(sorted(ports)) or 'no parameter'
        return (f"Callback is not a declared native callable port: {name}; in {api} only {accepted} accept a "
                f"function or callable class. Pass plain data to {name}, or call the function inside the transform")

    def _has_callback(self, value):
        if isinstance(value, (Definition, Construction, API, Symbol)):
            return True
        if isinstance(value, (list, tuple)):
            return any(self._has_callback(v) for v in value)
        if isinstance(value, dict):
            return any(self._has_callback(v) for v in value.values())
        return False

    def _has_undeclared_callback(self, value, path, ports):
        """Accept only an exact native-declared leaf, never its whole mapping."""
        if path in ports:
            return False
        if type(value) is dict:
            return any(self._has_undeclared_callback(child, path + (key,), ports)
                       for key, child in value.items())
        if type(value) in (list, tuple):
            return any(self._has_undeclared_callback(child, path + (index,), ports)
                       for index, child in enumerate(value))
        return self._has_callback(value)

    def _callable_value(self, values, path, node, module):
        """Extract a validated native path without importing a project value."""
        value = values
        for key in path:
            if value is None:
                return None
            if type(value) is not dict:
                self.fail('OP-02', 'Native callable path requires a mapping: ' + '.'.join(path), node, module)
            value = value.get(key)
        return value

    def _nested_predicate(self, definition, argument):
        """Check source against its native predicate contract, without invoking it.

        Missing annotations use the declared argument and required bool result
        as checking context. The original operator checker still has to prove
        the actual body; unknown expressions remain unproven. No source AST,
        function identity or runtime signature is rewritten.
        """
        node, module = definition.node, definition.module
        if not isinstance(node, ast.FunctionDef):
            self.fail('OP-02', 'Predicate must be a synchronous project function', node, module)
        params = parameters(node)
        default_values = defaults(node, self.tree, module)
        actual = bind_parameters(params, [argument], {},
                                 defaults={name: literal_type(value) for name, value in default_values.items()})
        for parameter in params:
            if parameter['kind'] in {'VAR_POSITIONAL', 'VAR_KEYWORD', 'POSITIONAL_ONLY'}:
                self.fail('OP-02', 'Variadic/positional-only predicate parameters are unsupported', node, module)
            annotation = parameter.pop('annotation')
            parameter['type'] = (self.operators.annotation(annotation, module) if annotation is not None
                                 else actual[parameter['name']])
        return {'definition': definition, 'node': node, 'parameters': params, 'defaults': default_values,
                'returns': self.operators.annotation(node.returns, module) if node.returns is not None else scalar('bool'),
                'async': False, 'generator': any(isinstance(child, (ast.Yield, ast.YieldFrom)) for child in ast.walk(node)),
                'class': None}

    def _value_type(self, value):
        if isinstance(value, RuntimeValue):
            return value.type
        if type(value) is dict:
            return {**scalar('record'), 'fields': {key: field(self._value_type(child)) for key, child in value.items()}}
        if type(value) in (list, tuple):
            return {**scalar('list' if type(value) is list else 'tuple'),
                    'item': union_type(*(self._value_type(v) for v in value)) if value else scalar('never')}
        return literal_type(value)

    def _runtime_values(self, value):
        def origins(expression):
            if type(expression) is dict:
                if set(expression) == {'runtime_value'}:
                    return {expression['runtime_value']['node']}
                return set().union(*(origins(v) for v in expression.values()))
            if type(expression) is list:
                return set().union(*(origins(v) for v in expression))
            return set()
        if isinstance(value, RuntimeValue):
            return origins(value.expression)
        if isinstance(value, (dict, list, tuple)):
            return set().union(*(self._runtime_values(v) for v in (value.values() if isinstance(value, dict) else value)))
        return set()

    def _json_value(self, value):
        if isinstance(value, DeclaredValue):
            return value.value
        if isinstance(value, RuntimeValue):
            return value.expression
        if isinstance(value, Action):
            return {'action_node': value.node}
        if isinstance(value, Construction):
            return {"actor": value.definition.module + ":" + value.definition.node.name,
                    "construction_id": value.identity, "args": list(value.args),
                    "kwargs": value.kwargs, "state": value.state}
        if isinstance(value, DatasetPort):
            return {"dataset_node": value.node}
        if isinstance(value, Definition):
            return {"callable": value.module + ":" + value.node.name}
        if isinstance(value, Symbol):
            return {"symbol": value.name}
        if isinstance(value, dict):
            return {k: self._json_value(v) for k, v in value.items()}
        if isinstance(value, (list, tuple)):
            return [self._json_value(v) for v in value]
        return value
