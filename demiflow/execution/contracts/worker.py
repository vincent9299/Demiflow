"""K3 WorkerAssignment + WorkerProtocol messages (§8).

WorkerLaunchSpec/WorkerRequest/ResourcePlan/ReleaseSpec/MutationContext remain
owned by resource protocol v1 (module A); messages here reference their field
names and semantics without redefining them. The worker state machine names
are inherited verbatim; no parallel state machine is introduced.
"""

from __future__ import annotations

import uuid
from demiflow.execution.contracts.recovery_contract import document, identifier
from demiflow.execution.contracts.envelope import (
    WORKER_PROTOCOL_VERSION, negotiate_version, validate_envelope,
)

from demiflow.execution.contracts.errors import ProtocolError

ASSIGNMENT_SCHEMA = "demiflow.worker_assignment.v1"

WORKER_STATES = ("REGISTERED", "VERIFIED", "RESTORING", "READY", "ACTIVATED", "DRAINING", "RETIRED")
_TRANSITIONS = {
    "REGISTERED": {"VERIFIED", "RETIRED"},
    "VERIFIED": {"RESTORING", "READY", "RETIRED"},
    "RESTORING": {"READY", "RETIRED"},
    "READY": {"ACTIVATED", "RETIRED"},
    "ACTIVATED": {"DRAINING", "RETIRED"},
    "DRAINING": {"RETIRED"},
    "RETIRED": set(),
}

MESSAGE_KINDS = frozenset({
    "Register", "VerifyArtifactAndCapabilities", "Restore", "Ready", "Activate",
    "Assign", "CheckpointRequest", "Quiesce", "Drain", "Cancel", "Heartbeat",
})
COORD_COMMANDS = frozenset({
    "VerifyArtifactAndCapabilities", "Restore", "Activate", "Assign",
    "CheckpointRequest", "Quiesce", "Drain", "Cancel",
})

_ASSIGNMENT_KEYS = frozenset({
    "schema_version", "assignment_id", "operation_id", "scope_id",
    "allocation_id", "boot_id", "worker_id", "controller_epoch", "grant_ref",
    "plan_revision", "expected_plan_revision", "artifact_manifest_ref",
    "stages", "partitions", "channels", "restore_point", "route_epoch",
    "topology_revision", "ready_deadline_ms",
})


def next_worker_state(current, target):
    if current not in _TRANSITIONS or target not in WORKER_STATES:
        raise ProtocolError("INVALID_SPEC", "unknown worker state")
    if target not in _TRANSITIONS[current]:
        raise ProtocolError("INVALID_SPEC",
                            "worker transition %s -> %s is not allowed" % (current, target))
    return target


def _manifest_ref(value):
    if type(value) is not dict or set(value) != {"manifest_id", "sha256"}:
        raise ProtocolError("INVALID_SPEC", "artifact_manifest_ref needs manifest_id/sha256")
    identifier(value["manifest_id"])
    identifier(value["sha256"])


def _state_refs(value):
    if type(value) is not list:
        raise ProtocolError("INVALID_SPEC", "state_refs must be a list")
    for ref in value:
        if type(ref) is not dict or set(ref) != {"state_id", "path", "bytes", "sha256"}:
            raise ProtocolError("INVALID_SPEC", "state ref key set is unsupported")
        identifier(ref["state_id"])
        identifier(ref["sha256"])
        if type(ref["bytes"]) is not int or ref["bytes"] < 0 or type(ref["path"]) is not str:
            raise ProtocolError("INVALID_SPEC", "state ref bytes/path are invalid")


def validate_assignment(value):
    bound = type(value) is dict and value.get('schema_version') == 'demiflow.worker_assignment.v2'
    expected = _ASSIGNMENT_KEYS | {'physical_binding'} if bound else _ASSIGNMENT_KEYS
    if type(value) is not dict or set(value) != expected:
        raise ProtocolError("INVALID_SPEC", "assignment key set is unsupported")
    if value["schema_version"] not in (ASSIGNMENT_SCHEMA, "demiflow.worker_assignment.v2"):
        raise ProtocolError("PROTOCOL_VERSION_UNSUPPORTED",
                            "unsupported assignment schema: " + str(value["schema_version"]))
    for name in ("assignment_id", "operation_id", "scope_id", "allocation_id",
                 "boot_id", "worker_id", "grant_ref"):
        identifier(value[name])
    for name in ("controller_epoch", "plan_revision", "expected_plan_revision",
                 "route_epoch", "topology_revision"):
        if type(value[name]) is not int or value[name] < 0:
            raise ProtocolError("INVALID_SPEC", name + " must be a nonnegative int")
    if value["plan_revision"] < value["expected_plan_revision"]:
        raise ProtocolError("ASSIGNMENT_PLAN_CONFLICT", "assignment plan revision regresses")
    _manifest_ref(value["artifact_manifest_ref"])
    for name in ("stages", "partitions"):
        if type(value[name]) is not list or any(type(item) is not str for item in value[name]):
            raise ProtocolError("INVALID_SPEC", name + " must be a list of ids")
        for item in value[name]:
            identifier(item)
    channels = value["channels"]
    if type(channels) is not dict or set(channels) != {"inputs", "outputs"}:
        raise ProtocolError("INVALID_SPEC", "assignment channels key set is unsupported")
    if type(channels["inputs"]) is not list or type(channels["outputs"]) is not list:
        raise ProtocolError("INVALID_SPEC", "assignment channels must be lists")
    for item in channels["inputs"]:
        if type(item) is not dict or not {"channel_id"} <= set(item) or set(item) - {"channel_id", "restore_cut"}:
            raise ProtocolError("INVALID_SPEC", "input channel declaration is unsupported")
        identifier(item["channel_id"])
        if "restore_cut" in item and (type(item["restore_cut"]) is not int or item["restore_cut"] < 0):
            raise ProtocolError("INVALID_SPEC", "restore_cut must be a nonnegative int")
    for item in channels["outputs"]:
        identifier(item)
    restore = value["restore_point"]
    if restore is not None:
        if type(restore) is not dict or set(restore) != {"checkpoint_id"}:
            raise ProtocolError("INVALID_SPEC", "restore_point needs checkpoint_id only")
        identifier(restore["checkpoint_id"])
    if type(value["ready_deadline_ms"]) is not int or value["ready_deadline_ms"] <= 0:
        raise ProtocolError("INVALID_SPEC", "ready_deadline_ms must be positive")
    if bound:
        from .physical_composition import freeze_physical_binding
        binding = freeze_physical_binding(value['physical_binding'])
        if binding is None or any(binding[key] != value[key] for key in
                ('scope_id','allocation_id','boot_id','controller_epoch','plan_revision')):
            raise ProtocolError('FENCED','Worker assignment changed its actual physical binding')
    document(value)
    return value


def apply_assignment(current_plan_revision, assignment):
    """CAS: assignments built on a stale plan revision never apply."""
    validate_assignment(assignment)
    if current_plan_revision != assignment["expected_plan_revision"]:
        raise ProtocolError("ASSIGNMENT_PLAN_CONFLICT",
                            "expected plan revision %d, current %d" % (
                                assignment["expected_plan_revision"], current_plan_revision))
    return assignment["plan_revision"]


_PAYLOAD_KEYS = {
    "Register": {"boot_id", "allocation_id", "scope_id", "capabilities", "artifact_digest_observed"},
    "VerifyArtifactAndCapabilities": {"artifact_manifest_ref", "required_capabilities"},
    "Restore": {"assignment_ref", "restore_point", "state_refs"},
    "Ready": {"boot_id", "assignment_id"},
    "Activate": {"grant_ref", "controller_epoch", "operation_id"},
    "Assign": {"assignment"},
    "CheckpointRequest": {"checkpoint_id", "epoch", "cut", "topology_revision", "deadline_ms"},
    "Quiesce": {"deadline_ms", "reason"},
    "Drain": {"deadline_ms", "reason"},
    "Cancel": {"operation_id", "reason", "deadline_ms"},
    "Heartbeat": {"boot_id", "observed_at_ms"},
}


def validate_payload(kind, payload):
    if type(payload) is dict and 'binding_schema' in payload:
        if (kind not in ('VerifyArtifactAndCapabilities','Restore','Activate')
                or payload['binding_schema'] != 'demiflow.worker_physical_payload.v1'
                or 'physical_binding' not in payload):
            raise ProtocolError('INVALID_SPEC','Unsupported physical payload version')
        from .physical_composition import freeze_physical_binding
        binding = freeze_physical_binding(payload['physical_binding'])
        if binding is None:
            raise ProtocolError('FENCED','Missing binding never authorizes worker activation')
        original = {k:v for k,v in payload.items() if k not in ('binding_schema','physical_binding')}
        validate_payload(kind, original)
        if kind == 'Restore' and original['assignment_ref'] != binding['action_id']:
            raise ProtocolError('FENCED','Restore changed the original bound action')
        if kind == 'Activate' and original['controller_epoch'] != binding['controller_epoch']:
            raise ProtocolError('FENCED','Activation changed the original bound epoch')
        document(payload)
        return payload
    if kind not in _PAYLOAD_KEYS:
        raise ProtocolError("INVALID_SPEC", "unknown message kind: " + str(kind))
    indexed_restore = (kind == 'Restore' and type(payload) is dict
                       and payload.get('schema') == 'demiflow.worker_restore.v2')
    expected_keys = {'schema', 'assignment_ref', 'restore_point', 'restore_index'} if indexed_restore else _PAYLOAD_KEYS[kind]
    if type(payload) is not dict or set(payload) != expected_keys:
        raise ProtocolError("INVALID_SPEC", kind + " payload key set is unsupported")
    if kind == "Register":
        for name in ("boot_id", "allocation_id", "scope_id"):
            identifier(payload[name])
        caps = payload["capabilities"]
        if type(caps) is not list or any(type(item) is not str for item in caps):
            raise ProtocolError("INVALID_SPEC", "capabilities must be strings")
        identifier(payload["artifact_digest_observed"])
    elif kind == "VerifyArtifactAndCapabilities":
        _manifest_ref(payload["artifact_manifest_ref"])
        caps = payload["required_capabilities"]
        if type(caps) is not list or any(type(item) is not str for item in caps):
            raise ProtocolError("INVALID_SPEC", "required_capabilities must be strings")
    elif kind == "Restore":
        identifier(payload["assignment_ref"])
        restore = payload["restore_point"]
        if restore is not None and (type(restore) is not dict or set(restore) != {"checkpoint_id"}):
            raise ProtocolError("INVALID_SPEC", "restore_point needs checkpoint_id only")
        if restore is not None:
            identifier(restore["checkpoint_id"])
        if indexed_restore:
            from .restore_index import validate_restore_index_binding_shape
            document(payload)
            validate_restore_index_binding_shape(payload['restore_index'])
            if restore != {'checkpoint_id': payload['restore_index']['commit_id']}:
                raise ProtocolError('FENCED', 'Restore checkpoint differs from its original authenticated index')
        else:
            _state_refs(payload["state_refs"])
    elif kind == "Ready":
        identifier(payload["boot_id"])
        identifier(payload["assignment_id"])
    elif kind == "Activate":
        identifier(payload["grant_ref"])
        identifier(payload["operation_id"])
        if type(payload["controller_epoch"]) is not int or payload["controller_epoch"] < 0:
            raise ProtocolError("INVALID_SPEC", "controller_epoch must be nonnegative")
    elif kind == "Assign":
        validate_assignment(payload["assignment"])
    elif kind == "CheckpointRequest":
        identifier(payload["checkpoint_id"])
        for name in ("epoch", "topology_revision", "deadline_ms"):
            if type(payload[name]) is not int or payload[name] < 0:
                raise ProtocolError("INVALID_SPEC", name + " must be a nonnegative int")
        cut = payload["cut"]
        if type(cut) is not dict or not {"producer_sequence_bound"} <= set(cut) \
                or set(cut) - {"producer_sequence_bound", "source_progress_ref"}:
            raise ProtocolError("INVALID_SPEC", "checkpoint cut is unsupported")
        if type(cut["producer_sequence_bound"]) is not int or cut["producer_sequence_bound"] < 0:
            raise ProtocolError("INVALID_SPEC", "producer_sequence_bound must be nonnegative")
    elif kind in ("Quiesce", "Drain"):
        if type(payload["deadline_ms"]) is not int or payload["deadline_ms"] <= 0:
            raise ProtocolError("INVALID_SPEC", "deadline_ms must be positive")
        if type(payload["reason"]) is not str:
            raise ProtocolError("INVALID_SPEC", "reason must be a string")
    elif kind == "Cancel":
        identifier(payload["operation_id"])
        if type(payload["reason"]) is not str:
            raise ProtocolError("INVALID_SPEC", "reason must be a string")
        if type(payload["deadline_ms"]) is not int or not 0 < payload["deadline_ms"] < 2**63:
            raise ProtocolError("INVALID_SPEC", "deadline_ms must be a positive int63")
    elif kind == "Heartbeat":
        identifier(payload["boot_id"])
        if type(payload["observed_at_ms"]) is not int:
            raise ProtocolError("INVALID_SPEC", "observed_at_ms must be an int")
    document(payload)
    return payload


def validate_message(envelope):
    if type(envelope) is not dict:
        raise ProtocolError("INVALID_SPEC", "envelope must be an object")
    validate_envelope(
        envelope, kinds=MESSAGE_KINDS,
        require_allocation=envelope.get("kind") in COORD_COMMANDS,
        require_boot=True,
    )
    negotiate_version(WORKER_PROTOCOL_VERSION, envelope['protocol_version'])
    validate_payload(envelope["kind"], envelope["payload"])
    return envelope


def worker_restore_payload(assignment):
    """Encode the same physical restore binding without conflicting legacy refs."""
    from .dataflow import thaw_json
    if assignment.restore_index is not None:
        result = dict(schema='demiflow.worker_restore.v2', assignment_ref=assignment.action_id,
            restore_point={'checkpoint_id': assignment.restore_index['commit_id']},
            restore_index=thaw_json(assignment.restore_index))
    else:
        result = dict(assignment_ref=assignment.action_id,
            restore_point=None if not assignment.restore_refs else {'checkpoint_id': assignment.restore_refs[0].digest},
            state_refs=[])
    return bind_worker_payload('Restore', result, assignment=assignment)


def make_worker_control_assignment(assignment: "WorkerAssignment", *, grant: dict,
                                   manifest_ref: dict, ready_deadline_ms: int) -> dict:
    lease = assignment.lease
    stages = [stage.stage_id for stage in assignment.stages]
    # K3 identifiers exclude ':'; keep the physical v3 IDs in the sealed
    # assignment and use a deterministic transport-only projection here.
    from demiflow.execution.contracts.recovery_contract import identity
    partitions = [identity(["dataflow-k3-partition-v3", value]) for value in lease.partition_ids]
    inputs = [{"channel_id": exchange.channel_id} for exchange in assignment.inputs]
    outputs = [exchange.channel_id for exchange in assignment.outputs]
    restore_point = None
    if assignment.restore_index is not None:
        restore_point = {"checkpoint_id": assignment.restore_index['commit_id']}
    elif assignment.restore_refs:
        restore_point = {"checkpoint_id": assignment.restore_refs[0].digest}
    control = {
        "schema_version": "demiflow.worker_assignment.v1",
        "assignment_id": assignment.action_id,
        "operation_id": uuid.uuid4().hex,
        "scope_id": grant["scope_id"],
        "allocation_id": lease.allocation_id,
        "boot_id": lease.boot_id,
        "worker_id": lease.host_id,
        "controller_epoch": assignment.attempt,
        "grant_ref": grant["grant_id"],
        "plan_revision": assignment.plan_revision,
        "expected_plan_revision": assignment.plan_revision,
        "artifact_manifest_ref": dict(manifest_ref),
        "stages": stages,
        "partitions": partitions,
        "channels": {"inputs": inputs, "outputs": outputs},
        "restore_point": restore_point,
        "route_epoch": 0,
        "topology_revision": 0,
        "ready_deadline_ms": int(ready_deadline_ms),
    }
    if assignment.physical_binding is not None:
        from .dataflow import thaw_json
        from .physical_composition import validate_assignment_physical_binding
        binding = validate_assignment_physical_binding(assignment.physical_binding,
            assignment=assignment,bounds=assignment.bounds)
        if grant.get('composition_id') != binding['composition_id']:
            raise ProtocolError('FENCED','Grant changed its selected physical composition')
        control.update(schema_version='demiflow.worker_assignment.v2',physical_binding=thaw_json(binding))
    return validate_assignment(control)


def bind_worker_payload(kind, payload, *, assignment):
    """08 carries the same admitted binding before verify/restore/activation.

    Old assignments keep their original bytes. Calling this does not prove a
    FRESH observation or authorize business loading; 08 must establish those
    facts before dispatch. No missing value is promoted to a binding.
    """
    from .bounded_values import copied
    from .physical_composition import validate_assignment_physical_binding
    result = copied(payload,bounds=assignment.bounds)
    if assignment.physical_binding is not None:
        if kind not in ('VerifyArtifactAndCapabilities','Restore','Activate'):
            raise ProtocolError('INVALID_SPEC','Physical binding belongs to original startup operations')
        binding = validate_assignment_physical_binding(assignment.physical_binding,
            assignment=assignment,bounds=assignment.bounds)
        result.update(binding_schema='demiflow.worker_physical_payload.v1',
                      physical_binding=copied(binding,bounds=assignment.bounds))
    validate_payload(kind,result)
    return result
