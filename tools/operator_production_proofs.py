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
    "demiflow.execution.hosts.managed_http_child:<module>": ("08", "bind"),
    "demiflow.execution.contracts.worker_process:<module>": ("16", "bind"),
    "demiflow.execution.operator_bindings.dataflow_managed_http:<module>": ("10", "bind"),
}
OPERATOR_MEMBERS = {
    KERNEL: ("09", "invoke"),
    "demiflow.execution.kernels.operator:_resolve_instance": ("09", "assemble"),
    "demiflow.execution.kernels.operator:OperatorInstancePool": ("09", "bind"),
    "demiflow.execution.kernels.async_instance:AsyncInstance": ("09", "invoke"),
    "demiflow.execution.kernels.shared:<module>": ("09", "bind"),
    "demiflow.execution.kernels.concurrent_calls:<module>": ("09", "invoke"),
    "demiflow.execution.worker.dataflow_graph_runner:WorkerGraphRunner": ("09", "invoke"),
    WORKER + "DataflowWorkerExecutor": ("09", "invoke"),
    PLAN + "load_sealed_dataflow": ("06", "restore"),
    "demiflow.execution.contracts.dataflow:KernelSpec": ("16", "declare"),
    "demiflow.execution.contracts.dataflow_codec:<module>": ("16", "restore"),
    "demiflow.execution.storage.record_schema:RecordSchemas": ("14", "invoke"),
    "demiflow.execution.journal.dataflow_operator_observations:CallbackObservations": ("09", "invoke"),
    "demiflow.execution.operator_bindings.work:<module>": ("10", "bind"),
    "demiflow.execution.operator_bindings.dataflow_model_factory:<module>": ("10", "assemble"),
    "demiflow.execution.kernels.dataflow:<module>": ("10", "invoke"),
    "demiflow.execution.compiler_support.dataflow_native:describe_operator": ("10", "declare"),
    "demiflow.execution.operator_bindings.passive_facts:<module>": ("10", "declare"),
    "demiflow.execution.seal.plan_facts:<module>": ("06", "declare"),
    "demiflow.execution.seal.program_identity:<module>": ("06", "declare"),
    "demiflow.planning.dataflow_compile:<module>": ("04", "declare"),
    "demiflow.planning.dataflow_training:<module>": ("04", "declare"),
}
OPERATOR_TARGETS = {
    "instantiate_operator_adapter": "demiflow.execution.operator_bindings.dataflow_model_factory:instantiate_operator_adapter",
    **{name: "demiflow.execution.operator_bindings.work:" + name for name in
       ("resolve_operator_adapter", "bind_work", "bind_tasks")},
    **{name: "demiflow.execution.kernels.dataflow:" + name for name in ("make_kernel", "invoke_unary", "invoke_batch")},
    "describe_operator": "demiflow.execution.compiler_support.dataflow_native:describe_operator",
}
OPERATOR_ARGUMENTS = {
    "instantiate_operator_adapter": ("declaration", "spec"), "resolve_operator_adapter": ("spec",),
    "bind_work": ("instance", "spec"), "bind_tasks": ("target",), "make_kernel": ("spec",),
    "invoke_unary": ("spec", "record"), "invoke_batch": ("spec", "records"), "describe_operator": ("operation",),
}
OPERATOR_CAPS = {
    "declaration": "sealed_factory_declaration", "spec": "sealed_kernel", "instance": "original_instance",
    "target": "original_instance", "adapter": "original_operator_adapter", "services": "admitted_work_services",
    "state_binding": "original_state_callback", "create_task": "prebound_create_task",
    "record": "admitted_record", "records": "admitted_records", "schemas": "record_schema_port",
    "observe": "bounded_observation_callback", "state_bytes": "bounded_state_callback",
    "finite_services": "admitted_finite_source_services", "instance_pool": "original_instance_pool",
    "operation": "passive_operation", "bounds": "sealed_bounds", "describe_value": "passive_identity_callback",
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


# COMMANDS51: exact original unified call forms. They apply only inside the
# complete authenticated lifecycle certificate below, never to similarly named
# parameters, annotations, classes, or new callers. Deferred row/batch lambdas
# have separate exact lexical identities and retain their original call owner.
OPERATOR_SITES = {'demiflow.execution.kernels.operator:_resolve_instance': 'instantiate_operator_adapter(declaration, spec, '
                                                          "shared=bool(spec.configuration.get('shared_actor')))",
 'demiflow.execution.kernels.operator:OperatorKernel.__init__': 'resolve_operator_adapter(spec)',
 'demiflow.execution.kernels.operator:OperatorKernel._create_instance': 'bind_tasks(instance.target, '
                                                                        'create_task=task_owner.create_service_task)',
 'demiflow.execution.kernels.operator:OperatorKernel._create_instance.bind': 'bind_work(target, self._spec, '
                                                                             'occurrence=self._occurrence, '
                                                                             'services=self._services, '
                                                                             'state_binding=lambda: '
                                                                             'self._operator_state_binding(slot), '
                                                                             'adapter=self._adapter, '
                                                                             'rebind=rebind)',
 'demiflow.execution.kernels.operator:OperatorKernel.push': 'invoke_unary(self._spec, record, '
                                                            'instance=self._slot_instance(0) if kind in '
                                                            '_INSTANCE_KINDS else self._instance, '
                                                            'services=self._services, schemas=self._schemas, '
                                                            'observe=self.observations.callback(), '
                                                            'state_bytes=self._task_state_bytes if '
                                                            'self._measured_task else None)',
 'demiflow.execution.kernels.operator:OperatorKernel.push.<lambda@1206:57>': 'invoke_unary(self._spec, record, '
                                                                             'instance=self._slot_instance(slot), '
                                                                             'services=self._services, '
                                                                             'schemas=self._schemas, '
                                                                             'observe=self.observations.callback(), '
                                                                             'state_bytes=self._task_state_bytes '
                                                                             'if self._measured_task else None)',
 'demiflow.execution.kernels.operator:OperatorKernel._invoke_batch': 'invoke_batch(self._spec, batch, '
                                                                     'instance=None if self._fixed_write_batch '
                                                                     'and (not '
                                                                     "self._spec.configuration.get('write_selection')) "
                                                                     'else self._slot_instance(0), '
                                                                     'services=self._services, '
                                                                     'schemas=self._schemas, ordinal=ordinal, '
                                                                     'observe=self.observations.callback(len(batch)))',
 'demiflow.execution.kernels.operator:OperatorKernel._invoke_batch.<lambda@1334:53>': 'invoke_batch(self._spec, '
                                                                                      'batch, '
                                                                                      'instance=self._slot_instance(slot), '
                                                                                      'services=self._services, '
                                                                                      'schemas=self._schemas, '
                                                                                      'observe=self.observations.callback(len(batch)))',
 'demiflow.execution.worker.dataflow_execution:DataflowWorkerExecutor.start': 'make_kernel(spec, '
                                                                              'services=services, '
                                                                              'partition_id=partition, '
                                                                              'finite_services=finite, '
                                                                              'instance_pool=self._instance_pool)',
 'demiflow.execution.seal.plan_facts:operation_capability': 'describe_operator(operation, '
                                                            "projection='capability')",
 'demiflow.execution.seal.plan_facts:operation_facts': 'describe_operator(operation, '
                                                       "projection='operation_identity', describe_value=describe)",
 'demiflow.execution.seal.program_identity:describe': "describe_operator(value, projection='value_identity', "
                                                      'describe_value=describe)',
 'demiflow.planning.dataflow_compile:compile_kernel_spec': 'describe_operator(operation, bounds=bounds)'}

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
    if value["schema"] != SCHEMA or type(value["certificates"]) is not list or len(value["certificates"]) > 4:
        raise ValueError("unknown or unbounded production certificate version")
    result, seen = [], set()
    for claim in value["certificates"]:
        _fields(claim, ("kind", "members", "facts", "consumers"))
        kind = claim["kind"]
        if kind not in {"worker_work_v1", "driver_bind_v1", "sealed_loader_v1", "operator_lifecycle_v1"} or kind in seen:
            raise ValueError("unknown or repeated original lifecycle")
        seen.add(kind)
        members = {"worker_work_v1": WORK_MEMBERS, "sealed_loader_v1": LOADER_MEMBERS,
                   "driver_bind_v1": DRIVER_MEMBERS, "operator_lifecycle_v1": OPERATOR_MEMBERS}[kind]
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
    if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Lambda)):
        raise ValueError("original definition is absent or ambiguous: " + reference)
    return node


def _contains(node, source):
    expected = ast.parse(source).body[0]
    shape = ast.dump(expected, include_attributes=False)
    return any(ast.dump(part, include_attributes=False) == shape
               for part in ast.walk(node) if type(part) is type(expected))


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
                    "processes = bind_work_processes(assignment=self.assignment, work=work, assignment_epoch=epoch, constants=parent.constants, journal=journal, check_stop=parent.check_stop)",
                    "self._services = parent.with_work(work, assignment_epoch=epoch, journal=journal, store=store, processes=processes)",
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
    elif reference == "demiflow.execution.hosts.managed_http_child:<module>":
        required = ["check_stop()", "journal.check_grant()", "occurrences = frozenset(stage.occurrences)",
                    "binding = self.device_binding()", "self._started, self._process = True, process",
                    "await close_owned_service(process, shutdown_timeout_s=shutdown_timeout_s)"]
        guards = {ast.unparse(n.test) for n in ast.walk(node) if isinstance(n, ast.If)}
        if not {"self._started", "process is not self._process", "occurrence_id not in occurrences"} <= guards:
            raise ValueError("process port lost original occurrence/single-spawn/exact-exit guards")
        if not any("assignment_epoch" in guard and "work.stage_id" in guard for guard in guards):
            raise ValueError("process port lost original admitted work/epoch")
    elif reference == "demiflow.execution.operator_bindings.dataflow_managed_http:<module>":
        required = ["control = services.processes.operator(node_id)", "service._worker_process_control = control",
                    "await self._process_control.close(self._process, shutdown_timeout_s=self.declaration.shutdown_timeout_s)"]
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


def operator_arguments(caller, node):
    """Return only arguments of one complete original unified call form."""
    source = OPERATOR_SITES.get(caller)
    if source is None:
        raise ValueError("unknown operator lifecycle caller")
    expected = ast.parse(source, mode="eval").body
    function = expected.func.id
    expected_digest = digest(expected)
    matches = [(path, part) for path, part in walk_paths(node)
               if isinstance(part, ast.Call) and digest(part) == expected_digest]
    if len(matches) != 1:
        raise ValueError("original complete call/capture/argument relation differs")
    path, call = matches[0]
    values = [(name, part, (*path, "args", i))
              for i, (name, part) in enumerate(zip(OPERATOR_ARGUMENTS[function], call.args))]
    values += [(kw.arg, kw.value, (*path, "keywords", i, "value")) for i, kw in enumerate(call.keywords)]
    phase = ("declare" if function == "describe_operator" else "invoke" if function.startswith("invoke_")
             else "bind" if function.startswith("bind_") else "assemble")
    return OPERATOR_TARGETS[function], phase, values


def _operator_semantics(reference, node):
    required = []
    if reference == KERNEL:
        required = ["self._spec = spec", "self._services = services", "self._adapter = resolve_operator_adapter(spec)",
                    "instance = bind(_resolve_instance(self._spec, self._services, declaration=declaration))",
                    "borrowed = None if key is None else self._instance_pool.borrow(key)",
                    "borrowed.rebind_work(self._services, lambda target: bind(target, rebind=True), deadline=deadline)",
                    "self._install_instance(slot, instance)", "self._require_started()"]
    elif reference == WORKER + "DataflowWorkerExecutor":
        required = ["self._kernel_specs = {occ: node.kernel for occ, node in node_specs.items()}",
                    "self._instance_services = self._services = self._services.with_source_snapshots(snapshots)",
                    "self._prepare_factories(assignment, graph, physical)",
                    "self._finite_services = _KernelServices(self._services, self._check_finite_stop)",
                    "services, finite = self._services, self._finite_services"]
        tests = {ast.unparse(n.test) for n in ast.walk(node) if isinstance(n, ast.If)}
        if not {"physical.plan_id != assignment.plan_id", "physical.plan_revision != assignment.plan_revision",
                "set(programs) != set(pin['programs']).intersection(owned)"} <= tests:
            raise ValueError("kernel provenance lost sealed plan/revision/program membership")
    elif reference == "demiflow.execution.kernels.operator:_resolve_instance":
        required = ["program = services.programs.get(key)", "declaration = program.value if declaration is None else declaration"]
    elif reference == "demiflow.execution.kernels.operator:OperatorInstancePool":
        required = ["self._idle.remove(key)", "return self._owned[key]", "instance.close(deadline=deadline)",
                    "del self._owned[key]"]
        if not _contains(node, "if key not in self._idle:\n if key in self._owned:\n  raise _err('FENCED', 'Resident operator slot still owns an earlier work')\n return None"):
            raise ValueError("borrowed instance lost its original drained ownership gate")
    elif reference.endswith(":describe_operator"):
        guards = {ast.unparse(n.test) for n in ast.walk(node) if isinstance(n, ast.If)}
        if not {"describe_value is not describe", "bounds is None", "projection != 'execution'"} <= guards:
            raise ValueError("passive declaration lost closed projection/identity callback/bounds gates")
    if any(not _contains(node, source) for source in required):
        raise ValueError("original sealed/instance/invocation producer chain differs: " + reference)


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
                elif cert["kind"] == "operator_lifecycle_v1":
                    _operator_semantics(reference, node)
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
                target = None
                if cert["kind"] == "operator_lifecycle_v1":
                    target, phase, arguments = operator_arguments(caller, node)
                    permitted = {(caller, ast.unparse(value), OPERATOR_CAPS.get(name, "literal"), phase)
                                 for name, value, path in arguments if list(path) == fact["path"]}
                if (caller, ast.unparse(expression), fact["capability"], fact["phase"]) not in permitted:
                    raise ValueError("not an original work-service consumer")
                actual_owner = owner(caller, meta["path"])
                required_owner = ("03" if cert["kind"] == "driver_bind_v1" else
                                  "04" if caller.startswith("demiflow.planning.") else
                                  "06" if caller.startswith("demiflow.execution.seal.") else "09")
                if not actual_owner or actual_owner.get("phase") != fact["phase"] or actual_owner["module_id"] != required_owner:
                    raise ValueError("actual protected consumer phase/owner changed")
                cert["facts_by_site"][(caller, expression.lineno, expression.col_offset, digest(expression))] = (fact["capability"], target)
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
    for cert in certificates:
        if cert["kind"] == "operator_lifecycle_v1":
            required = {"worker_work_v1", "sealed_loader_v1"}
            if required - {c["kind"] for c in certificates if c.get("valid")}:
                cert["valid"] = False
                fail(cert["kind"], "operator facts require the original authenticated work and sealed loader chains")


def source_fact(certificates, caller, expression, target=None):
    if not isinstance(expression, ast.AST) or not hasattr(expression, "lineno"):
        return None
    key = (caller, expression.lineno, expression.col_offset, digest(expression))
    for cert in certificates:
        if cert.get("valid") and key in cert["facts_by_site"]:
            name, exact_target = cert["facts_by_site"][key]
            if exact_target is not None and target != exact_target:
                continue
            if name == "original_state_callback":
                return {"kind": "callback", "result": {"kind": "capability", "name": "original_operator_state_binding"}}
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
                 "operator_lifecycle_v1": {"demiflow.execution.kernels.operator:_resolve_instance",
                    "demiflow.execution.kernels.operator:OperatorInstancePool",
                    "demiflow.execution.kernels.async_instance:AsyncInstance"},
                 "sealed_loader_v1": {PICKLE + "load_payload", PICKLE + "load_private_payload"}}[cert["kind"]]
        if target in roots and (caller, target) not in cert["seen_consumers"]:
            cert["failed"] = True
            cert["valid"] = False
            fail(cert["kind"], "new or unpinned original consumer: " + caller + " -> " + target)


def parse_optional(value):
    """The base wheel may contain a finite dormant RayCore source closure."""
    if value is None:
        return None
    if type(value) is list:
        if not 1 <= len(value) <= 2:
            raise ValueError("finite independent optional closures required")
        result = [parse_optional(item) for item in value]
        if any(type(item) is not dict for item in result) or len({item["feature"] for item in result}) != len(result):
            raise ValueError("optional closures cannot repeat or borrow a feature")
        return result
    _fields(value, ("feature", "members", "activations"))
    if value["feature"] not in {"ray-core", "ray-jobs"} or type(value["members"]) is not dict or not 0 < len(value["members"]) <= 128:
        raise ValueError("only independent bounded RayCore/Jobs source closures are supported")
    if value["feature"] == "ray-jobs" and set(value["members"]) != {"demiflow.execution.hosts.ray:RayPipelineBackend"}:
        raise ValueError("Jobs is only the original08 Pipeline submission transport")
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
    if isinstance(closure, list):
        return any(in_closure(item, reference) for item in closure)
    if not closure:
        return False
    module, _, name = reference.partition(":")
    return any(reference == member or reference.startswith(member + ".")
               or member == module + ":<module>" for member in closure["members"])


def observe_optional(closure, meta, owner, fail):
    if isinstance(closure, list):
        for item in closure:
            observe_optional(item, meta, owner, fail)
        return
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
            driver_selector = (closure["feature"] == "ray-core"
                and reference == "demiflow.execution.pipeline.driver:execute_driver"
                and activation["target"] == "demiflow.execution.hosts.ray_connection:connect_ray_core")
            if (not actual or actual["module_id"] != ("01" if driver_selector else "08") or meta["source_sha256"] != activation["module_sha256"]
                    or digest(node) != activation["ast_sha256"]):
                raise ValueError("only the original 08 selector may activate RayCore")
            guard = locate(node, activation["guard_path"])
            guards = ({"target.backend == 'ray'"} if closure["feature"] == "ray-jobs" else
                      {"policy.provider == 'ray_core'", "host.provider == 'ray_core'", "provider == 'ray_core'", "self._ray_host"})
            if driver_selector:
                guards = {"request.backend == 'ray'"}
            positive = isinstance(guard, ast.If) and ast.unparse(guard.test) in guards
            negative_exit = (closure["feature"] == "ray-core" and isinstance(guard, ast.If) and ast.unparse(guard.test) == "not self._ray_host"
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
    if isinstance(closure, list):
        for item in closure:
            finish_optional(item, fail)
        return
    if closure is None:
        return
    if closure["observed"] != set(closure["members"]) or sum(map(len, closure["sites"].values())) != len(closure["activations"]):
        closure["failed"] = True
        fail("ray-core", "incomplete source closure or activation selector")
    closure["valid"] = not closure["failed"]


def optional_entry(closure, feature, caller, target):
    if isinstance(closure, list):
        return any(optional_entry(item, feature, caller, target) for item in closure)
    return bool(closure and closure.get("valid") and closure["feature"] == feature
                and (in_closure(closure, caller) or (caller, target) in closure["sites"]))


def dormant(closure, caller, target, line, feature=None):
    if isinstance(closure, list):
        return any(dormant(item, caller, target, line, feature) for item in closure)
    if feature is not None and closure and closure["feature"] != feature:
        return False
    return bool(closure and closure.get("valid") and (in_closure(closure, caller) or
                any(start <= line <= end for start, end in closure["sites"].get((caller, target), ()))))


def optional_incoming(closure, caller, target, line):
    if isinstance(closure, list):
        return all(optional_incoming(item, caller, target, line) for item in closure)
    if not closure or not closure.get("valid") or not in_closure(closure, target):
        return True
    return dormant(closure, caller, target, line)
