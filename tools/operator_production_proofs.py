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
    **{PLAN + name: ("06", "restore") for name in (
        "_verified_program_manifest", "_read_bytes", "_read_json",
        "_verify_sealed_membership", "_verify_node_program_manifest",
        "_matches_original_program", "load_sealed_dataflow", "load_worker_programs")},
    "demiflow.execution.storage.reading:read_sealed_chunks": ("14", "restore"),
    "demiflow.execution.storage.objects:RunArtifactStore.read_into": ("14", "restore"),
    "demiflow.execution.storage.objects:RunArtifactStore._read": ("14", "restore"),
    "demiflow.execution.storage.io_pause:store_operation": ("14", "restore"),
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
    if value["schema"] != SCHEMA or type(value["certificates"]) is not list or len(value["certificates"]) > 6:
        raise ValueError("unknown or unbounded production certificate version")
    result, seen = [], set()
    for claim in value["certificates"]:
        _fields(claim, ("kind", "members", "facts", "consumers"))
        kind = claim["kind"]
        if kind not in {"worker_work_v1", "driver_bind_v1", "sealed_loader_v1", "operator_lifecycle_v1", *METADATA_KINDS} or kind in seen:
            raise ValueError("unknown or repeated original lifecycle")
        seen.add(kind)
        members = {"worker_work_v1": WORK_MEMBERS, "sealed_loader_v1": LOADER_MEMBERS,
                   "driver_bind_v1": DRIVER_MEMBERS, "operator_lifecycle_v1": OPERATOR_MEMBERS, **METADATA_KINDS}[kind]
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
        result.append({**claim, "observed": set(), "failed": False, "facts_by_site": {}, "seen_consumers": set(), "observed_facts": 0, "fact_callers": frozenset(fact["caller"] for fact in claim["facts"]), "metadata_symbols": set(), "metadata_routes": {}, "metadata_passive": {}})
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
    # These are checker-owned semantic shapes, independent of the candidate's
    # policy pins. Every guard's complete control flow is fixed: finding a
    # comparison in a dead branch, or adding an earlier unverified return, is
    # insufficient. The table covers the actual helper/consumer chain below.
    expected = _LOADER_SHAPES.get(reference)
    if expected is not None and digest(node) != expected:
        raise ValueError("original sealed verification control flow changed: " + reference)
    if reference == PLAN + "_verified_program_manifest":
        guards = [part for part in ast.walk(node) if isinstance(part, ast.If)
                  and ast.unparse(part.test) == "identity(code_identity) != identity(expected_pin)"]
        if len(guards) != 1 or not any(isinstance(x, ast.Raise) for x in guards[0].body):
            raise ValueError("sealed loader lost its original code-pin comparison")
    if reference == PLAN + "verify_dataflow_program":
        body = [part for part in node.body if not isinstance(part, ast.Expr)]
        if ast.unparse(body[0]) != "manifest = _verified_program_manifest(ref, expected_pin=expected_pin, store=store, bounds=bounds)":
            raise ValueError("sealed loader must authenticate the original manifest before loading")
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
    if reference == "demiflow.execution.storage.objects:RunArtifactStore._read":
        guards = [part for part in ast.walk(node) if isinstance(part, ast.If)
                  and ast.unparse(part.test) == "total != ref.size_bytes or digest.hexdigest() != ref.digest"]
        if len(guards) != 1 or not any(isinstance(x, ast.Raise) for x in guards[0].body):
            raise ValueError("private loader's original store lost its extent/digest guard")


# Audited cdb6565b semantics, not source hashes supplied by a candidate. A
# deliberate loader change needs this protected model and its negative tests
# reviewed together. Comments/locations are irrelevant; executable AST is not.
_LOADER_SHAPES = {
    # Helper reads bounded, authenticated JSON, verifies pin and payload extent.
    PLAN + "_verified_program_manifest": "5b228109c9aaa451e91a6f9d6c4244c73156bed197b629988655dbef73f7dba2",
    PLAN + "_read_bytes": "cd28d5fa6e9586d681a3ef66e3ed0bd347b6da255c856a32b4285244d08fa3cb",
    PLAN + "_read_json": "212350939c9de3f0ddb5fbace2fa974a021b56297cc5abe2bb2a9e0a1ac78e09",
    # Complete graph/program membership before worker loading, then the same
    # per-occurrence pin, shared actor members and post-load code identity.
    PLAN + "_verify_sealed_membership": "b0b26c4df3520d2156ce011069353c4fa8c5fdf95ece070cec5df6876f1c3921",
    PLAN + "_verify_node_program_manifest": "dfacca4232215dc8314da8514012bc50fd48422a0a58d5cbd6974e014b76b21f",
    PLAN + "load_sealed_dataflow": "741ab444c524ec5d06186e951e0cabc29518425f8ae581226b9ef25c62bcac1a",
    PLAN + "load_worker_programs": "4a6f0f3aaefc1ccc7fd5a06b1adeac087d6e6b164e86925f85fae6a1ba8d35f7",
    PLAN + "verify_dataflow_program": "e04f0bef8ba16174e8672523bc64d3cd601fa4edd04ca1ce39b1d6629ee58d42",
    PLAN + "_matches_original_program": "4f51107f009f4226f70d3fd5951b58e9f3abf3c5640429b45e0e717d1156f67b",
    # Exhaust the authenticated iterator into original charged scratch before
    # its first pickle opcode; private load exhausts the store in the one buffer.
    PICKLE + "load_payload": "500a08df6165b557cd871eaebbd3e2ac05f524523cda1d1fcdc3bb70460dba20",
    PICKLE + "load_private_payload": "93ad58d6b727f3225ce3cd34f101a63a460787658ecff395745fbddb54dd63cc",
    "demiflow.execution.storage.reading:read_sealed_chunks": "0965b81f8e108c196746a2bd060b7b3707d62d5c71fcec82b40706f69e8cb51a",
    "demiflow.execution.storage.objects:RunArtifactStore.read_into": "70c232212b48f9e1247cada547cc062994144b1f8574431d6b6b8292fa358780",
    "demiflow.execution.storage.objects:RunArtifactStore._read": "1fea8029ce5d2adf202f6d9b5f36429d1e066d3240a2dde1fa40e2127b082cfb",
    "demiflow.execution.storage.io_pause:store_operation": "6a7557700a5308e2294f81c853955883e9b319990d4b92494b811a1c6a283690",
}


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
                if cert["kind"] in METADATA_KINDS:
                    _metadata_semantics(cert["kind"], reference, node, cert)
                elif cert["kind"] == "worker_work_v1":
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
                if cert["kind"] in {"sealed_loader_v1", *METADATA_KINDS}:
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
        if cert["kind"] in {"operator_lifecycle_v1", "symbolic_registry_v1"}:
            required = {"worker_work_v1", "sealed_loader_v1"}
            if cert["kind"] == "symbolic_registry_v1":
                required.add("operator_lifecycle_v1")
            if required - {c["kind"] for c in certificates if c.get("valid")}:
                cert["valid"] = False
                fail(cert["kind"], "operator facts require the original authenticated work and sealed loader chains")


def source_fact(certificates, caller, expression, target=None):
    if not isinstance(expression, ast.AST) or not hasattr(expression, "lineno"):
        return None
    if not any(cert.get("valid") and caller in cert.get("fact_callers", ()) for cert in certificates):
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
        roots = _CONSUMER_ROOTS[cert["kind"]]
        if (target in roots or cert["kind"] == "public_identity_v1" and any(target.startswith(root + ".") for root in roots)) and (caller, target) not in cert["seen_consumers"]:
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
            pipeline_selector = (closure["feature"] == "ray-core"
                and reference == "demiflow.execution.hosts.pipeline_deployment:driver_worker_scope"
                and activation["target"] == "demiflow.execution.hosts.ray_connection:connect_ray_core")
            if (not actual or actual["module_id"] != "08" or meta["source_sha256"] != activation["module_sha256"]
                    or digest(node) != activation["ast_sha256"]):
                raise ValueError("only the original 08 selector may activate RayCore")
            guard = locate(node, activation["guard_path"])
            guards = ({"target.backend == 'ray'"} if closure["feature"] == "ray-jobs" else
                      {"policy.provider == 'ray_core'", "host.provider == 'ray_core'", "provider == 'ray_core'", "self._ray_host"})
            if pipeline_selector:
                # Driver submission no longer selects its Worker carrier. The
                # original host scope first resolves the admitted reference;
                # only that binding can activate the optional connection.
                expected = ast.parse("""def driver_worker_scope(request):
    binding = admitted_pipeline_worker(request)
    with ExitStack() as stack:
        if binding.provider == 'ray_core':
            from .ray_connection import connect_ray_core
            stack.enter_context(connect_ray_core(namespace=binding.namespace))
        yield binding
""").body[0]
                body = node.body
                if body and isinstance(body[0], ast.Expr) and isinstance(body[0].value, ast.Constant) and type(body[0].value.value) is str:
                    body = body[1:]
                if (ast.dump(node.args) != ast.dump(expected.args)
                        or [ast.unparse(item) for item in node.decorator_list] != ["contextmanager"]
                        or [ast.dump(item) for item in body] != [ast.dump(item) for item in expected.body]):
                    raise ValueError("Pipeline Worker connection lost its original admitted binding scope")
                guards = {"binding.provider == 'ray_core'"}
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

# Two original passive carriers. Neither creates an executable capability.
ERROR_MODULE = 'demiflow.execution.contracts.control_errors'
PUBLIC_ERROR_NAMES = {
    'RuntimeContractError': 'demiflow.data.runtime_contract',
    'ServiceStopped': 'demiflow.services.request_limits',
    'ModelServiceError': 'demiflow.services.contracts',
    'ModelServiceConfigurationError': 'demiflow.services.contracts',
}
KINDS_MODULE = 'demiflow.execution.contracts.dataflow_kinds'
REGISTRY_MODULE = 'demiflow.planning.dataflow_registry'
COMPILE_MODULE = 'demiflow.planning.dataflow_compile'
NATIVE_MODULE = 'demiflow.execution.compiler_support.dataflow_native'
REGISTRY_SYMBOLS = frozenset({
    COMPILE_MODULE + ':' + name for name in ('compile_kernel_spec', 'compile_aggregate', 'compile_write')
} | {
    'demiflow.planning.dataflow_models:build_model_factory',
    'demiflow.execution.kernels.dataflow:invoke_unary',
    'demiflow.execution.kernels.dataflow:invoke_batch',
    'demiflow.execution.kernels.ordering:build_sort_runs',
    'demiflow.execution.exchange.dataflow_channels:repartition_records',
    'demiflow.execution.operator_bindings.dataflow_models:bind_model_services',
    'demiflow.execution.kernels.aggregate:finish_aggregate',
    'demiflow.execution.outputs.write_operator:submit_write',
})
DECLARED_LOWERINGS = frozenset({
    'demiflow.planning.dataflow_models:compile_routed_prompt',
    'demiflow.planning.dataflow_models:lower_prompt_declaration',
})
REGISTRY_LOWERINGS = frozenset(x for x in REGISTRY_SYMBOLS if x.startswith('demiflow.planning.'))
IDENTITY_MEMBERS = {
    ERROR_MODULE + ':<module>': ('16', 'declare'),
    'demiflow.execution.contracts.scalar_values:<module>': ('16', 'declare'),
    'demiflow.data.runtime_contract:<module>': ('02', 'declare'),
    'demiflow.services.request_limits:<module>': ('10', 'declare'),
    'demiflow.services.contracts:<module>': ('10', 'declare'),
    'demiflow.execution.contracts.dataflow_failures:<module>': ('16', 'restore'),
}
REGISTRY_MEMBERS = {
    KINDS_MODULE + ':<module>': ('16', 'declare'),
    REGISTRY_MODULE + ':<module>': ('04', 'declare'),
    COMPILE_MODULE + ':compile_kernel_spec': ('04', 'declare'),
    COMPILE_MODULE + ':_lowering': ('04', 'declare'),
    NATIVE_MODULE + ':<module>': ('10', 'declare'),
    NATIVE_MODULE + ':declaration_lowering': ('10', 'declare'),
    'demiflow.execution.contracts.dataflow:OperatorDefinition': ('16', 'declare'),
    'demiflow.execution.contracts.dataflow_codec:<module>': ('16', 'declare'),
    **{target: ('04' if target.startswith('demiflow.planning.') else
                '11' if '.exchange.' in target else '12' if '.outputs.' in target else '10', 'declare')
       for target in REGISTRY_SYMBOLS | DECLARED_LOWERINGS if target != COMPILE_MODULE + ':compile_kernel_spec'},
}
METADATA_KINDS = {'public_identity_v1': IDENTITY_MEMBERS, 'symbolic_registry_v1': REGISTRY_MEMBERS}


def _metadata_roots(kind):
    if kind == 'public_identity_v1':
        return {ERROR_MODULE + ':' + name for name in PUBLIC_ERROR_NAMES}
    return {KINDS_MODULE + ':' + name for name in ('KindRecord', '_RECORDS', '_KINDS', 'kind_records', 'operator_rows')} | {
        REGISTRY_MODULE + ':' + name for name in ('operator_registry', '_OPERATOR_REGISTRY', '_OPERATORS')
    } | {COMPILE_MODULE + ':_lowering', NATIVE_MODULE + ':declaration_lowering'}


def _metadata_semantics(kind, reference, node, cert):
    if kind == 'public_identity_v1' and reference == 'demiflow.execution.contracts.scalar_values:<module>':
        # This is the actual neutral value walker. The old02 symbol is only a
        # re-export; it must not be invented as a runtime nested definition.
        walker = next((child for child in node.body if isinstance(child, ast.FunctionDef)
                       and child.name == 'check_size'), None)
        if walker is None or digest(walker) != _ORIGINAL_SIZE_WALKER_DIGEST:
            raise ValueError('neutral value walker lost its original bounded validation')
    if kind == 'public_identity_v1' and reference == ERROR_MODULE + ':<module>':
        classes = {child.name: child for child in node.body if isinstance(child, ast.ClassDef)}
        bases = {'RuntimeContractError': ['TypeError'], 'ServiceStopped': ['RuntimeError'],
                 'ModelServiceError': ['RuntimeError'], 'ModelServiceConfigurationError': ['ModelServiceError', 'ValueError']}
        if set(classes) != set(PUBLIC_ERROR_NAMES):
            raise ValueError('original neutral exception vocabulary changed')
        for name, public in PUBLIC_ERROR_NAMES.items():
            child = classes[name]
            body = [item for item in child.body if not (isinstance(item, ast.Expr) and isinstance(item.value, ast.Constant)
                                                       and type(item.value.value) is str)]
            if (child.decorator_list or child.keywords or [ast.unparse(base) for base in child.bases] != bases[name]
                    or len(body) != 1 or not isinstance(body[0], ast.Assign)
                    or len(body[0].targets) != 1 or not isinstance(body[0].targets[0], ast.Name)
                    or body[0].targets[0].id != '__module__' or not isinstance(body[0].value, ast.Constant)
                    or body[0].value.value != public):
                raise ValueError('public pickle identity is not the original inert class literal')
            cert['metadata_symbols'].add((ERROR_MODULE, body[0].value.lineno, public))
    if kind != 'symbolic_registry_v1':
        return
    if reference == KINDS_MODULE + ':<module>':
        if digest(node) != _ORIGINAL_KINDS_DIGEST:
            raise ValueError('original passive registry module acquired unknown semantics')
        symbols = {part.value for part in ast.walk(node) if isinstance(part, ast.Constant)
                   and type(part.value) is str and part.value.startswith('demiflow.') and ':' in part.value}
        if symbols != REGISTRY_SYMBOLS:
            raise ValueError('original registry symbol target set changed')
        records = next((part.value for part in node.body if isinstance(part, ast.Assign)
                        and any(isinstance(target, ast.Name) and target.id == '_RECORDS' for target in part.targets)), None)
        if records is None or digest(records) != _ORIGINAL_RECORDS_DIGEST:
            raise ValueError('original immutable registry rows or order changed')
        klass = next((part for part in node.body if isinstance(part, ast.ClassDef) and part.name == 'KindRecord'), None)
        if klass is None or [ast.unparse(d) for d in klass.decorator_list] != ['dataclass(frozen=True)']:
            raise ValueError('registry records must remain frozen')
        for source in ('return MappingProxyType(table)', 'return _KINDS',
                       'return tuple((record.name, *record.operator) for record in _RECORDS if record.operator is not None)'):
            if not _contains(node, source):
                raise ValueError('registry lost its original frozen projections')
        for part in ast.walk(node):
            if isinstance(part, ast.Constant) and type(part.value) is str and part.value in REGISTRY_SYMBOLS:
                cert['metadata_symbols'].add((KINDS_MODULE, part.lineno, part.value))
    elif reference == REGISTRY_MODULE + ':<module>':
        if digest(node) != _ORIGINAL_REGISTRY_DIGEST:
            raise ValueError('original immutable registry construction changed')
        for source in ('_OPERATORS: tuple[tuple[str, str, str, tuple[str, ...]], ...] = operator_rows()',
                       'for kind, compiler, kernel, inputs in _OPERATORS:\n if kind in table:\n  raise ValueError("duplicate operator kind: " + kind)\n table[kind] = OperatorDefinition(kind=kind, compiler_symbol=compiler, kernel_symbol=kernel, inputs=inputs)',
                       'return MappingProxyType(table)', 'return _OPERATOR_REGISTRY'):
            if not _contains(node, source):
                raise ValueError('registry no longer freezes the original ordered symbol rows')
    elif reference == COMPILE_MODULE + ':_lowering':
        if digest(node) != _ORIGINAL_LOWERING_DIGEST:
            raise ValueError('original finite lowering resolver changed')
        for part in ast.walk(node):
            if isinstance(part, ast.Call) and ast.unparse(part) in (
                    'importlib.import_module(module_name)', 'getattr(importlib.import_module(module_name), name, None)'):
                cert['metadata_routes'][(reference, part.lineno, digest(part))] = REGISTRY_LOWERINGS | DECLARED_LOWERINGS
    elif reference == COMPILE_MODULE + ':compile_kernel_spec':
        if digest(node) != _ORIGINAL_COMPILE_SELECTION_DIGEST:
            raise ValueError('original finite lowering selection control flow changed')
        expected = {
            '_lowering(declared)(operation, facts[\'declaration\'], program_ref=program_ref, bounds=bounds)': DECLARED_LOWERINGS,
            '_lowering(definition.compiler_symbol)(operation, program_ref=program_ref, bounds=bounds)': REGISTRY_LOWERINGS,
        }
        calls = [part for part in ast.walk(node) if isinstance(part, ast.Call) and isinstance(part.func, ast.Name)
                 and part.func.id == '_lowering']
        if sorted(ast.unparse(part) for part in calls) != ['_lowering(declared)', '_lowering(definition.compiler_symbol)']:
            raise ValueError('unknown caller argument to the registry resolver')
        for source in ('registry = operator_registry()', 'definition = registry.get(kind)',
                       'declared = declaration_lowering(facts["model"])',
                       'if definition is None:\n raise _error("UNSUPPORTED_CAPABILITY", "operator kind is not registered: " + kind)',
                       'if definition.compiler_symbol != _GENERIC_LOWERING:\n selected = _lowering(definition.compiler_symbol)(operation, program_ref=program_ref, bounds=bounds)\n return _with_operator_facts(selected, operation=operation, facts=facts)'):
            if not _contains(node, source):
                raise ValueError('lowering lost original registry/declaration selection')
        seen = set()
        for part in ast.walk(node):
            if isinstance(part, ast.Call) and ast.unparse(part) in expected:
                cert['metadata_routes'][(reference, part.lineno, digest(part))] = expected[ast.unparse(part)]
                seen.add(ast.unparse(part))
            if isinstance(part, ast.Call) and ast.unparse(part) == "declaration_lowering(facts['model'])":
                cert['metadata_passive'][(reference, part.lineno, digest(part))] = NATIVE_MODULE + ':declaration_lowering'
        if seen != set(expected):
            raise ValueError('original complete lowering invocation differs')
    elif reference == NATIVE_MODULE + ':<module>':
        if not _contains(node, "DECLARATION_LOWERINGS: Mapping[str, str] = MappingProxyType({ROUTED_PROMPT: 'demiflow.planning.dataflow_models:compile_routed_prompt', PROMPT: 'demiflow.planning.dataflow_models:lower_prompt_declaration'})") or not _contains(node, 'return DECLARATION_LOWERINGS.get(variant)'):
            raise ValueError('model declaration lowerings are not the original closed targets')
    elif reference == NATIVE_MODULE + ':declaration_lowering':
        if digest(node) != _ORIGINAL_DECLARATION_LOWERING_DIGEST:
            raise ValueError('model declaration acquired an unknown lowering resolver')


def metadata_exports(certificates, resolve, fail):
    for cert in certificates:
        if cert['kind'] != 'public_identity_v1' or not cert.get('valid'):
            continue
        for name, module in PUBLIC_ERROR_NAMES.items():
            if resolve(module + ':' + name) != {ERROR_MODULE + ':' + name}:
                cert['valid'] = False
                fail(cert['kind'], 'public pickle identity does not resolve to the same original16 class')


def metadata_symbol(certificates, module, line, raw):
    return any(cert.get('valid') and (module, line, raw) in cert.get('metadata_symbols', ()) for cert in certificates)


def metadata_route(certificates, caller, node, *, passive=False):
    if caller not in {COMPILE_MODULE + ":compile_kernel_spec", COMPILE_MODULE + ":_lowering"}:
        return None
    key = (caller, node.lineno, digest(node))
    for cert in certificates:
        if cert.get('valid') and key in cert.get('metadata_passive' if passive else 'metadata_routes', {}):
            return cert['metadata_passive' if passive else 'metadata_routes'][key]
    return None

# Original finite table/resolver semantics, distinct from policy-supplied source pins.
# Current closed declarations preserve the original symbol set. New adapter,
# native-input-view, and scratch event fields are passive values; they grant
# neither another resolver nor a callable origin to any field consumer.
_ORIGINAL_RECORDS_DIGEST = '90c11544f8906130ee41d4e4574fb59d23fb792a3fa175e5c5f9ede5280378b8'
_ORIGINAL_LOWERING_DIGEST = '7c341e60faabdb2a6b6e8d4636bccc7d6a8068912b5ff8e6b7cb81b4868f9207'
_ORIGINAL_REGISTRY_DIGEST = '147661eac85e5dc67db74f0169d832c002201d95b171931a3f01d5dac4cd9524'
_ORIGINAL_COMPILE_SELECTION_DIGEST = '09355853f5b0a501b99b9fab6ad8bdea18ad3089bda2f3c0af70288c04659dc1'
_ORIGINAL_DECLARATION_LOWERING_DIGEST = '6a200a1890c4be0ae51a84fe97012bd96e55c30077ab9a9578abaf409597d632'
_ORIGINAL_SIZE_WALKER_DIGEST = 'a739fbb16d2d42695544fee21c884b43dd7b79082bf85ad3d45a9b8482478e45'


def metadata_field_consumers(certificates, meta, fail):
    """Every actual runtime field consumer is accounted for, including unused kernel metadata."""
    cert = next((item for item in certificates if item['kind'] == 'symbolic_registry_v1'), None)
    if cert is None:
        return
    allowed = {
        (COMPILE_MODULE + ':compile_kernel_spec', 'definition.compiler_symbol'),
        ('demiflow.execution.contracts.dataflow:OperatorDefinition.__post_init__', 'self.compiler_symbol'),
        ('demiflow.execution.contracts.dataflow:OperatorDefinition.__post_init__', 'self.kernel_symbol'),
    }
    for scope in meta['scopes'].values():
        for node in scope.nodes:
            if isinstance(node, ast.Attribute) and node.attr in {'compiler_symbol', 'kernel_symbol'}:
                if (scope.definition, ast.unparse(node)) not in allowed or not isinstance(node.ctx, ast.Load):
                    cert['failed'] = True
                    fail(cert['kind'], 'new or mutable symbol-field consumer: ' + scope.definition)

_ORIGINAL_KINDS_DIGEST = '854316c18b2953b85e8887e761c88104d1abc7b025368536f61306817f39e565'


# Reuse the finite root sets for every dependency. Building every lifecycle's
# root dictionary inside every certificate/edge iteration retained no state but
# multiplied allocation work across the complete repository scan.
_CONSUMER_ROOTS = {
    "worker_work_v1": frozenset({HOST, KERNEL, RUNTIME + "make_runtime_services", WORKER + "DataflowWorkerExecutor"}),
    "driver_bind_v1": frozenset({BINDER}),
    "operator_lifecycle_v1": frozenset({"demiflow.execution.kernels.operator:_resolve_instance",
        "demiflow.execution.kernels.operator:OperatorInstancePool", "demiflow.execution.kernels.async_instance:AsyncInstance"}),
    "sealed_loader_v1": frozenset({PICKLE + "load_payload", PICKLE + "load_private_payload",
                                    PLAN + "verify_dataflow_program"}),
    **{kind: frozenset(_metadata_roots(kind)) for kind in METADATA_KINDS},
}
