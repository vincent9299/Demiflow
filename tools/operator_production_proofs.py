"""Closed source certificates for the original production lifecycle.

These are unsigned policy claims, not installation approval. A certificate
names every original implementation, complete module bytes, exact owner/phase,
and AST child path. No annotation or arbitrary parameter is a trust root.
Unknown versions, missing members and partial certificates grant nothing.
The ordinary scanner still visits every source file and every dependency.
"""
from __future__ import annotations

import ast
import hashlib
import re

SCHEMA = "demiflow.production-source-certificates.v1"
_DIGEST = re.compile(r"[0-9a-f]{64}\Z")
_MAX_MEMBERS = 64
_MAX_FACTS = 128
HOST = "demiflow.execution.hosts.dataflow_worker_host:HostedDataflowWorker"
RUNTIME = "demiflow.execution.worker.runtime:"
WORKER = "demiflow.execution.worker.dataflow_execution:"
KERNEL = "demiflow.execution.kernels.operator:OperatorKernel"
PLAN = "demiflow.execution.seal.plan:"
PICKLE = "demiflow.execution.seal.program_pickle:"
DRIVER = "demiflow.execution.action_driver.dataflow:"
BINDER = "demiflow.execution.operator_bindings.work:bind_driver_services"

# Each primitive is specific to the original protocol, rather than an
# arbitrary user-written authenticator with a convenient name or annotation.
WORK_MEMBERS = {
    HOST: ("08", "assemble"),
    RUNTIME + "_decode_v3_assignment": ("09", "assemble"),
    RUNTIME + "_decode_v3_ref": ("09", "assemble"),
    RUNTIME + "_build_v3_executor": ("09", "assemble"),
    RUNTIME + "make_runtime_services": ("09", "bind"),
    RUNTIME + "WorkerJournalClient": ("09", "bind"),
    RUNTIME + "WorkerRuntime": ("09", "assemble"),
    "demiflow.execution.journal.dataflow_authority:DriverJournalService": ("15", "bind"),
    WORKER + "DataflowWorkerExecutor": ("09", "invoke"),
    WORKER + "_KernelServices": ("09", "bind"),
    KERNEL: ("09", "invoke"),
    "demiflow.execution.kernels.dataflow:make_kernel": ("10", "assemble"),
    "demiflow.execution.contracts.dataflow:RuntimeServices": ("16", "bind"),
    "demiflow.execution.operator_bindings.work:bind_work": ("10", "bind"),
}
LOADER_MEMBERS = {
    PLAN + "verify_dataflow_program": ("06", "restore"),
    "demiflow.execution.storage.reading:read_sealed_chunks": ("14", "restore"),
    PICKLE + "load_payload": ("06", "restore"),
    PICKLE + "load_private_payload": ("06", "restore"),
    "demiflow.resources.capacity:<module>": ("08", "restore"),
    "demiflow.resources.allocation_scratch:<module>": ("08", "restore"),
}
DRIVER_MEMBERS = {
    DRIVER + "execute_action": ("03", "assemble"),
    DRIVER + "DataflowExecution": ("03", "bind"),
    "demiflow.execution.action_driver.services:make_driver_services": ("03", "assemble"),
    "demiflow.execution.journal.dataflow_authority:DriverJournalService": ("15", "bind"),
    "demiflow.execution.journal.driver_operator_ports:<module>": ("15", "bind"),
    BINDER: ("10", "bind"),
    "demiflow.execution.operator_bindings.driver_model_records:<module>": ("10", "bind"),
    "demiflow.execution.operator_bindings.dataflow_model_media:<module>": ("10", "bind"),
    "demiflow.execution.operator_bindings.request_budgets:<module>": ("10", "bind"),
    "demiflow.execution.outputs.object_sink:bind_object_outputs": ("12", "bind"),
    "demiflow.execution.outputs.object_sink:object_reference_name": ("12", "bind"),
    "demiflow.execution.storage.temporary_bytes:owned_temporary_bytes": ("14", "bind"),
    "demiflow.execution.storage.objects:RunArtifactStore": ("14", "bind"),
    "demiflow.execution.contracts.driver_operators:DriverOperatorPorts": ("16", "bind"),
}
# Expressions are checked structurally at the original binder argument. Wide
# owners occur only inside these exact prebound closures, never as the value
# delivered to10. Both producer implementations and all direct10 consumers are
# complete-module pinned above; a new capture or consumer invalidates the claim.
DRIVER_FACTS = {
    "nodes": ("graph.nodes", "sealed_driver_nodes"),
    "action_id": ("self._action.action_id", "literal"),
    "limits": ("MappingProxyType({'max_requests': self._action.context.limits['max_requests']})", "driver_request_limits"),
    "bind_request_budgets": ("partial(authority.bind_request_budget_declarations, scope_id=self._scheduler.scope_id, plan_revision=physical.plan_revision)", "prebound_request_budget"),
    "request_workspace": ("authority.request_declaration_workspace", "prebound_request_workspace"),
    "bounds": ("self._bounds", "sealed_bounds"),
    "ports": ("operator_ports(authority)", "original_driver_ports"),
    "bind_operator_bindings": ("partial(bind_operator_bindings, authority)", "prebound_operator_binding"),
    "action_kind": ("self._action.declaration.get('kind')", "literal"),
    "replaying": ("self._action.replaying", "literal"),
    "managed": ("self._checked is not None", "literal"),
    "object_reference_name": ("partial(object_reference_name, self._action)", "prebound_object_reference"),
    "read_artifact": ("self._store.read", "prebound_artifact_read"),
    "temporary_bytes": ("partial(owned_temporary_bytes, self._action.context)", "prebound_temporary_bytes"),
    "persist_received": ("self._action.context.persist_admitted_effect", "prebound_persist_received"),
    "bind_object_outputs": ("partial(bind_object_outputs, self._action, self._sinks)", "prebound_object_outputs"),
    "reserve_storage": ("partial(reserve_received_storage, self._action)", "prebound_reserve_storage"),
    "effect_watermark": ("partial(self._action.context.journal.budget_consumed, image_request_budget(self._action.action_id))", "prebound_effect_watermark"),
    "driver_operation_workspace": ("authority.driver_operation_workspace", "prebound_driver_operation_workspace"),
}


def digest(node):
    return hashlib.sha256(ast.dump(node, include_attributes=False).encode()).hexdigest()


def walk_paths(node, path=()):
    """AST field/index paths, not line numbers or text substring witnesses."""
    yield path, node
    for key, value in ast.iter_fields(node):
        if isinstance(value, ast.AST):
            yield from walk_paths(value, (*path, key))
        elif isinstance(value, list):
            for index, child in enumerate(value):
                if isinstance(child, ast.AST):
                    yield from walk_paths(child, (*path, key, index))


def locate(node, path):
    if not isinstance(path, list) or not 1 <= len(path) <= 64:
        raise ValueError("finite AST child path required")
    for step in path:
        if type(step) is str and isinstance(node, ast.AST) and step in node._fields:
            node = getattr(node, step)
        elif type(step) is int and isinstance(node, list) and 0 <= step < len(node):
            node = node[step]
        else:
            raise ValueError("AST child path differs")
    if not isinstance(node, ast.AST):
        raise ValueError("path is not an AST node")
    return node


def _fields(value, keys):
    if type(value) is not dict or set(value) != set(keys):
        raise ValueError("incomplete production certificate")


def parse(value):
    if value is None:
        return []
    _fields(value, ("schema", "certificates"))
    if value["schema"] != SCHEMA or type(value["certificates"]) is not list or len(value["certificates"]) > 3:
        raise ValueError("unknown or unbounded production certificate version")
    result, seen = [], set()
    for claim in value["certificates"]:
        _fields(claim, ("kind", "members", "facts", "consumers"))
        kind = claim["kind"]
        if kind not in {"worker_work_v1", "driver_bind_v1", "sealed_loader_v1"} or kind in seen:
            raise ValueError("unknown or repeated original lifecycle")
        seen.add(kind)
        members = {"worker_work_v1": WORK_MEMBERS, "sealed_loader_v1": LOADER_MEMBERS,
                   "driver_bind_v1": DRIVER_MEMBERS}[kind]
        if type(claim["members"]) is not dict or set(claim["members"]) != set(members) or len(members) > _MAX_MEMBERS:
            raise ValueError("complete original chain is required")
        for reference, pin in claim["members"].items():
            _fields(pin, ("module_sha256", "ast_sha256", "owner", "phase"))
            if (any(type(pin[k]) is not str or not _DIGEST.fullmatch(pin[k])
                    for k in ("module_sha256", "ast_sha256"))
                    or (pin["owner"], pin["phase"]) != members[reference]):
                raise ValueError("original owner/phase or exact source identity differs")
        for key in ("facts", "consumers"):
            if type(claim[key]) is not list or len(claim[key]) > _MAX_FACTS:
                raise ValueError("finite exact source facts/consumers required")
        for fact in claim["facts"]:
            _fields(fact, ("caller", "path", "ast_sha256", "capability", "phase"))
            if (type(fact["path"]) is not list or not 1 <= len(fact["path"]) <= 64
                    or type(fact["ast_sha256"]) is not str or not _DIGEST.fullmatch(fact["ast_sha256"])):
                raise ValueError("fact requires an original AST child path and digest")
        for consumer in claim["consumers"]:
            _fields(consumer, ("caller", "target", "module_sha256", "ast_sha256"))
            if any(type(consumer[k]) is not str or not _DIGEST.fullmatch(consumer[k])
                   for k in ("module_sha256", "ast_sha256")):
                raise ValueError("consumer requires fixed source identity")
        result.append({**claim, "observed": set(), "failed": False, "facts_by_site": {}, "seen_consumers": set(), "observed_facts": 0})
    return result


def _node(meta, reference):
    name = reference.partition(":")[2]
    if name == "<module>":
        return meta["tree"]
    node = meta["definitions"].get(name, {}).get("node")
    if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
        raise ValueError("original definition is absent or ambiguous: " + reference)
    return node


def _contains(node, source):
    expected = ast.parse(source).body[0]
    return any(ast.dump(part, include_attributes=False) == ast.dump(expected, include_attributes=False)
               for part in ast.walk(node))


def _method(node, name):
    found = [part for part in node.body if isinstance(part, ast.FunctionDef) and part.name == name]
    if len(found) != 1:
        raise ValueError("one original method required: " + name)
    return found[0]


def _work_semantics(reference, node):
    """Mandatory bindings supplement (never replace) reviewed body identities."""
    required = []
    if reference == RUNTIME + "make_runtime_services":
        required = ["journal.check_grant()", "shared_store = transport.store",
                    "store_id = assignment.sealed.code_pin_ref.store_id"]
    elif reference == RUNTIME + "WorkerJournalClient":
        node = _method(node, "bind_work")
        required = ["binding = (work.work_id, assignment_epoch)", "self._active_work = binding", "return view"]
    elif reference == WORKER + "DataflowWorkerExecutor":
        node = _method(node, "start_work")
        required = ["epoch = assignment_epoch", "expected = ('assign_work', (work, epoch, restore_ref), None)",
                    "self._work_binding = (work, epoch)", "parent = self._instance_services",
                    "journal = parent.journal.bind_work(work, assignment_epoch=epoch)",
                    "store = self._instance_store.with_journal(journal)",
                    "self._services = parent.with_work(work, assignment_epoch=epoch, journal=journal, store=store)",
                    "self.start()"]
        # Enforce the same local work/epoch symbols at the actual bound calls;
        # neither a with_work DTO nor an old epoch is a substitute.
        ordered = [part.lineno for source in required for part in ast.walk(node)
                   if ast.dump(part) == ast.dump(ast.parse(source).body[0])]
        if len(ordered) != len(required) or ordered != sorted(ordered):
            raise ValueError("authenticated work/epoch assignments are not in original order")
    elif reference == KERNEL:
        node = _method(node, "__init__")
        required = ["self._services = services", "self._spec = spec"]
    if any(not _contains(node, source) for source in required):
        raise ValueError("original authenticated source binding differs")


def _loader_semantics(reference, node):
    if reference == PLAN + "verify_dataflow_program":
        guards = [part for part in ast.walk(node) if isinstance(part, ast.If)
                  and ast.unparse(part.test) == "identity(code_identity) != identity(expected_pin)"]
        if len(guards) != 1 or not any(isinstance(x, ast.Raise) for x in guards[0].body):
            raise ValueError("sealed loader lost its original code-pin comparison")
        if not _contains(node, 'payload_ref = artifact_reference_from_fields(manifest["payload_ref"])'):
            raise ValueError("sealed loader lost its complete authenticated reference")
        calls = [part for part in ast.walk(node) if isinstance(part, ast.Call)]
        if not any(ast.unparse(part) == "load_payload(read_sealed_chunks(store, payload_ref, media_type=PAYLOAD_MEDIA), store=store, payload_ref=payload_ref, bounds=bounds)" for part in calls):
            raise ValueError("sealed loader lost original stream/ref/bounds relation")
    if reference == PICKLE + "load_payload":
        calls = [part for part in ast.walk(node) if isinstance(part, ast.Call)]
        rendered = {ast.unparse(part) for part in calls}
        if ("cloudpickle.load(stream)" not in rendered
                or not any(s.startswith("allocation_temporary_file(") for s in rendered)
                or not _contains(node, "maximum = payload_ref.size_bytes")
                or not _contains(node, "window = min(bounds.max_resident_bytes, maximum)")):
            raise ValueError("sealed loader requires complete original reference and bounded allocation scratch")
    if reference == PICKLE + "load_private_payload":
        if not all(_contains(node, text) for text in
                   ("buffer = bytearray(ref.size_bytes)", "store.read_into(ref, buffer)")):
            raise ValueError("private loader lost its complete original sealed buffer")
        guards = [part for part in ast.walk(node) if isinstance(part, ast.If)
                  and ast.unparse(part.test) == "hashlib.sha256(buffer).hexdigest() != ref.digest"]
        if len(guards) != 1 or not any(isinstance(x, ast.Raise) for x in guards[0].body):
            raise ValueError("private loader lost its authenticated digest guard")


def _driver_semantics(reference, node):
    if reference == DRIVER + "DataflowExecution":
        prepare = _method(node, "prepare")
        if not _contains(prepare, "authority = self._services.journal_service"):
            raise ValueError("driver callbacks lost their original authority source")
        imported = [(n.module, n.level, a.name, a.asname) for n in ast.walk(prepare)
                    if isinstance(n, ast.ImportFrom) for a in n.names if a.name == "partial"]
        if imported != [("functools", 0, "partial", None)]:
            raise ValueError("driver callback is not original functools.partial")
        calls = [n for n in ast.walk(prepare) if isinstance(n, ast.Call)
                 and isinstance(n.func, ast.Name) and n.func.id == "bind_driver_services"]
        if len(calls) != 1 or len(calls[0].args) != 1:
            raise ValueError("one original driver binder call is required")
        values = {"nodes": calls[0].args[0]}
        for kw in calls[0].keywords:
            if kw.arg is None or kw.arg in values:
                raise ValueError("driver binder has unknown kwargs or repeated captures")
            values[kw.arg] = kw.value
        if set(values) != set(DRIVER_FACTS) or any(
                digest(values[name]) != digest(ast.parse(source, mode="eval").body)
                for name, (source, _) in DRIVER_FACTS.items()):
            raise ValueError("driver callback target, capture, or original argument changed")
    if DRIVER_MEMBERS[reference][0] == "10":
        if any(isinstance(n, ast.Attribute) and n.attr in {"__self__", "__closure__", "__globals__"}
               or isinstance(n, ast.Call) and isinstance(n.func, ast.Name) and n.func.id in {"vars", "globals", "locals"}
               for n in ast.walk(node)):
            raise ValueError("operator attempts to recover the captured wide owner")


def observe(certificates, meta, owner, fail):
    """Streaming: retain hashes and finite facts, never another module AST."""
    for cert in certificates:
        try:
            for reference, pin in cert["members"].items():
                if reference.partition(":")[0] != meta["module"]:
                    continue
                node = _node(meta, reference)
                actual_owner = owner(reference, meta["path"])
                if (not actual_owner or actual_owner["module_id"] != pin["owner"]
                        or meta["source_sha256"] != pin["module_sha256"] or digest(node) != pin["ast_sha256"]):
                    raise ValueError("original chain owner or source implementation changed: " + reference)
                if cert["kind"] == "worker_work_v1":
                    _work_semantics(reference, node)
                elif cert["kind"] == "sealed_loader_v1":
                    _loader_semantics(reference, node)
                else:
                    _driver_semantics(reference, node)
                cert["observed"].add(reference)
            for consumer in cert["consumers"]:
                reference = consumer["caller"]
                if reference.partition(":")[0] != meta["module"]:
                    continue
                node = _node(meta, reference)
                if digest(node) != consumer["ast_sha256"] or meta["source_sha256"] != consumer["module_sha256"]:
                    raise ValueError("actual consumer changed: " + reference)
                cert["seen_consumers"].add((reference, consumer["target"]))
            for fact in cert["facts"]:
                caller = fact["caller"]
                if caller.partition(":")[0] != meta["module"]:
                    continue
                node = _node(meta, caller)
                expression = locate(node, fact["path"])
                if digest(expression) != fact["ast_sha256"]:
                    raise ValueError("actual source expression changed")
                if cert["kind"] == "sealed_loader_v1":
                    raise ValueError("sealed loader does not export arbitrary capability facts")
                permitted = {
                    (WORKER + "DataflowWorkerExecutor.start", "services", "admitted_work_services", "assemble"),
                    (KERNEL + "._create_instance.bind", "self._services", "admitted_work_services", "bind"),
                }
                if cert["kind"] == "driver_bind_v1":
                    permitted = {(DRIVER + "DataflowExecution.prepare", ast.unparse(ast.parse(expr, mode="eval").body), cap, "bind")
                                 for expr, cap in DRIVER_FACTS.values()}
                if (caller, ast.unparse(expression), fact["capability"], fact["phase"]) not in permitted:
                    raise ValueError("not an original work-service consumer")
                actual_owner = owner(caller, meta["path"])
                required_owner = "03" if cert["kind"] == "driver_bind_v1" else "09"
                if not actual_owner or actual_owner.get("phase") != fact["phase"] or actual_owner["module_id"] != required_owner:
                    raise ValueError("actual protected consumer phase/owner changed")
                cert["facts_by_site"][(caller, expression.lineno, expression.col_offset, digest(expression))] = fact["capability"]
                cert["observed_facts"] += 1
        except (ValueError, TypeError, KeyError, AttributeError, IndexError) as exc:
            cert["failed"] = True
            fail(cert["kind"], str(exc))


def finish(certificates, fail):
    for cert in certificates:
        if (cert["observed"] != set(cert["members"]) or len(cert["seen_consumers"]) != len(cert["consumers"])
                or cert["observed_facts"] != len(cert["facts"])):
            cert["failed"] = True
            fail(cert["kind"], "incomplete original source or consumer chain")
        cert["valid"] = not cert["failed"]


def source_fact(certificates, caller, expression):
    if not isinstance(expression, ast.AST) or not hasattr(expression, "lineno"):
        return None
    key = (caller, expression.lineno, expression.col_offset, digest(expression))
    for cert in certificates:
        if cert.get("valid") and key in cert["facts_by_site"]:
            name = cert["facts_by_site"][key]
            return {"kind": "literal"} if name == "literal" else {"kind": "capability", "name": name}
    return None


def loader_site(certificates, caller, call):
    for cert in certificates:
        if cert["kind"] != "sealed_loader_v1" or not cert.get("valid"):
            continue
        expected = {PICKLE + "load_payload": "cloudpickle.load(stream)",
                    PICKLE + "load_private_payload": "cloudpickle.loads(buffer)"}
        if caller in expected and ast.unparse(call) == expected[caller]:
            return True
    return False


def check_consumer(certificates, caller, target, fail):
    """A new direct consumer cannot inherit a pinned chain's permission."""
    for cert in certificates:
        roots = {"worker_work_v1": {HOST, KERNEL, RUNTIME + "make_runtime_services", WORKER + "DataflowWorkerExecutor"},
                 "driver_bind_v1": {BINDER},
                 "sealed_loader_v1": {PICKLE + "load_payload", PICKLE + "load_private_payload"}}[cert["kind"]]
        if target in roots and (caller, target) not in cert["seen_consumers"]:
            cert["failed"] = True
            cert["valid"] = False
            fail(cert["kind"], "new or unpinned original consumer: " + caller + " -> " + target)


def parse_optional(value):
    """The base wheel may contain a finite dormant RayCore source closure."""
    if value is None:
        return None
    _fields(value, ("feature", "members", "activations"))
    if value["feature"] != "ray-core" or type(value["members"]) is not dict or not 0 < len(value["members"]) <= 128:
        raise ValueError("only a bounded explicit RayCore source closure is supported")
    if type(value["activations"]) is not list or len(value["activations"]) > 256:
        raise ValueError("optional source closure requires finite activation sites")
    for pin in value["members"].values():
        _fields(pin, ("module_sha256", "ast_sha256"))
        if any(type(x) is not str or not _DIGEST.fullmatch(x) for x in pin.values()):
            raise ValueError("optional source member requires fixed source identities")
    for activation in value["activations"]:
        _fields(activation, ("caller", "target", "module_sha256", "ast_sha256", "guard_path"))
        if any(type(activation[k]) is not str or not _DIGEST.fullmatch(activation[k])
               for k in ("module_sha256", "ast_sha256")):
            raise ValueError("activation requires fixed source identities")
    return {**value, "observed": set(), "sites": {}, "failed": False, "valid": False}


def in_closure(closure, reference):
    if not closure:
        return False
    module, _, name = reference.partition(":")
    return any(reference == member or reference.startswith(member + ".")
               or member == module + ":<module>" for member in closure["members"])


def observe_optional(closure, meta, owner, fail):
    if closure is None:
        return
    try:
        for reference, pin in closure["members"].items():
            if reference.partition(":")[0] != meta["module"]:
                continue
            node = _node(meta, reference)
            actual = owner(reference, meta["path"])
            if (not actual or actual["module_id"] != "08" or actual["role"] in {"operator", "domain", "contract"}
                    or meta["source_sha256"] != pin["module_sha256"] or digest(node) != pin["ast_sha256"]):
                raise ValueError("RayCore closure member changed source or 08 owner")
            closure["observed"].add(reference)
        for activation in closure["activations"]:
            reference = activation["caller"]
            if reference.partition(":")[0] != meta["module"]:
                continue
            node = _node(meta, reference)
            actual = owner(reference, meta["path"])
            if (not actual or actual["module_id"] != "08" or meta["source_sha256"] != activation["module_sha256"]
                    or digest(node) != activation["ast_sha256"]):
                raise ValueError("only the original 08 selector may activate RayCore")
            guard = locate(node, activation["guard_path"])
            positive = isinstance(guard, ast.If) and ast.unparse(guard.test) in {
                    "policy.provider == 'ray_core'", "host.provider == 'ray_core'", "provider == 'ray_core'", "self._ray_host"}
            negative_exit = (isinstance(guard, ast.If) and ast.unparse(guard.test) == "not self._ray_host"
                    and len(activation["guard_path"]) == 2 and activation["guard_path"][0] == "body"
                    and len(guard.body) == 1 and isinstance(guard.body[0], (ast.Raise, ast.Return)) and not guard.orelse)
            if not positive and not negative_exit:
                raise ValueError("activation is not an original positive RayCore deployment branch")
            if not guard.body:
                raise ValueError("activation branch is empty")
            interval = ((guard.end_lineno + 1, node.end_lineno) if negative_exit else
                        (guard.body[0].lineno, guard.body[-1].end_lineno))
            closure["sites"].setdefault((reference, activation["target"]), []).append(interval)
    except (ValueError, TypeError, KeyError, AttributeError, IndexError) as exc:
        closure["failed"] = True
        fail("ray-core", str(exc))


def finish_optional(closure, fail):
    if closure is None:
        return
    if closure["observed"] != set(closure["members"]) or sum(map(len, closure["sites"].values())) != len(closure["activations"]):
        closure["failed"] = True
        fail("ray-core", "incomplete source closure or activation selector")
    closure["valid"] = not closure["failed"]


def dormant(closure, caller, target, line):
    return bool(closure and closure.get("valid") and (in_closure(closure, caller) or
                any(start <= line <= end for start, end in closure["sites"].get((caller, target), ()))))


def optional_incoming(closure, caller, target, line):
    if not closure or not closure.get("valid") or not in_closure(closure, target):
        return True
    return dormant(closure, caller, target, line)
