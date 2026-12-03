"""Interpret journal-proven historical cuts and their original recovery guarantees."""
from __future__ import annotations

import hashlib
import json
from demiflow.execution.contracts.dataflow import CapabilityReport, CutContribution, CutRequest, HistoricalBinding, RecoveryImage, SourceCursor
from demiflow.execution.contracts.dataflow_errors import DataflowError
_err = DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from demiflow.execution.contracts.dataflow_codec import history_carrier_reference as _carrier_ref
from demiflow.execution.storage.reading import read_history_carrier as _read_carrier, read_json_artifact as _store_read_json
from demiflow.execution.seal.plan import SEAL_SCHEMA as DATAFLOW_SEALED_SCHEMA, TRAINING_SEAL_SCHEMA
SEALED_PLAN_FACTS_SCHEMA = "demiflow.sealed_plan_facts.v1"
CHECKPOINT_MANIFEST_SCHEMA = "demiflow.checkpoint_manifest.v1"



def checkpoint_material_roots(carrier: dict, *, bounds):
    """Project a journal-selected carrier's typed roots without granting an ACK.

    15 chooses the live prepared state; 14 authenticates its original bytes.
    This pure projection never follows files/peers or treats business Json as
    references. Unsupported old ID-only material prevents a complete GC trace.
    """
    from demiflow.execution.contracts.dataflow import _ident, _sha256
    from demiflow.execution.contracts.dataflow_codec import (
        _check_bounds, _measure_document, _walk_budget, decode_wire_document, recovery_image_roots)
    from demiflow.execution.contracts.checkpoint import (
        artifact_from_json, contribution_from_json, cut_from_json, cursor_from_json)
    _check_bounds(bounds)
    if type(carrier) is not dict:
        raise DataflowError('CORRUPT_ARTIFACT', 'Checkpoint material carrier is not an object')
    _walk_budget(carrier, bounds.max_depth)
    _measure_document(carrier, bounds)
    schema = carrier.get('schema')
    if schema in ('demiflow.dataflow_cut.v5', 'demiflow.dataflow_cut.v6'):
        fields = {'schema', 'run_id', 'action_id', 'attempt', 'fence', 'plan_id', 'image', 'residency'}
        if schema == 'demiflow.dataflow_cut.v5':
            fields.add('native_queue')
        if set(carrier) != fields:
            raise DataflowError('CORRUPT_ARTIFACT', 'Checkpoint material carrier has unexpected fields')
        if carrier.get('native_queue') is not None:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Retired queue has no complete typed material projection')
        for name in ('run_id', 'action_id', 'fence'):
            _ident(carrier[name], 'checkpoint ' + name)
        _sha256(carrier['plan_id'], 'checkpoint plan')
        if type(carrier['attempt']) is not int or carrier['attempt'] < 1:
            raise DataflowError('CORRUPT_ARTIFACT', 'Checkpoint material attempt is invalid')
        image = decode_wire_document(carrier['image'], type_name='RecoveryImage', bounds=bounds)
        material, evidence = recovery_image_roots(image, bounds=bounds)
        if not set(_carrier_residency_roots(carrier['residency'])) <= set(material):
            raise DataflowError('CORRUPT_ARTIFACT', 'Checkpoint residency omits its declared material role')
        return material, evidence
    if schema != 'demiflow.dataflow_cut.v3':
        # Native manifest channels/effects/receipts and code manifests carry
        # IDs, not complete byte references. Do not guess paths or drop them.
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Checkpoint carrier has no complete typed material projection')
    required = {'schema', 'cut', 'contributions', 'dataflow.sources.v3'}
    if not required <= set(carrier) or set(carrier) - required - {'residency', 'model_bindings', 'native_queue'}:
        raise DataflowError('CORRUPT_ARTIFACT', 'Legacy checkpoint material carrier has unexpected fields')
    if carrier.get('native_queue') is not None:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Retired queue has no complete typed material projection')
    cut = cut_from_json(carrier['cut'])
    if cut.work_specs is not None:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Legacy carrier lacks explicit logical work material roles')
    if type(carrier['contributions']) is not list or type(carrier['dataflow.sources.v3']) is not list:
        raise DataflowError('CORRUPT_ARTIFACT', 'Legacy checkpoint roots are not original lists')
    bindings = carrier.get('model_bindings')
    if bindings is not None:
        if type(bindings) is not dict:
            raise DataflowError('CORRUPT_ARTIFACT', 'Checkpoint model bindings are not value identities')
        for occurrence, digest in bindings.items():
            _ident(occurrence, 'model occurrence')
            _sha256(digest, 'model value digest')
    material = set(_carrier_residency_roots(carrier.get('residency')))
    cursors = [cursor_from_json(value) for value in carrier['dataflow.sources.v3']]
    for document in carrier['contributions']:
        value = contribution_from_json(document)
        if value.work_id is not None:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Legacy contribution lacks explicit logical work material roles')
        material.update(value.operator_states.values())
        material.update((*value.buffers, *value.effects, *value.sinks.values()))
        material.update(artifact_from_json(dict(ref)) for ref in value.channels.values())
        cursors.extend(value.sources)
    for cursor in cursors:
        material.update(cursor.pending_refs)
        if cursor.lease_ref is not None:
            material.add(cursor.lease_ref)
    return tuple(sorted(material, key=lambda ref: (ref.store_id, ref.key, ref.digest, ref.size_bytes, ref.media_type))), ()


def _carrier_residency_roots(value):
    """Read only the original residency format's explicit material slots."""
    from demiflow.execution.contracts.dataflow import _ident
    from .residency import FINITE_SCHEMA, FINITE_WAVE_SCHEMA, DURABLE_SCHEMA, PARTITION_SCHEMA, residency_material_roots
    if value is None:
        return ()
    if type(value) is not dict:
        raise DataflowError('CORRUPT_ARTIFACT', 'Checkpoint residency is not an object')
    schema = value.get('schema')
    fields = {'schema', 'active_stages', 'completed_stages', 'phase_complete', 'finite_seals'}
    if schema == FINITE_SCHEMA:
        if 'satisfied_source_splits' in value:
            fields.add('satisfied_source_splits')
    elif schema == FINITE_WAVE_SCHEMA:
        fields.update(('satisfied_source_splits', 'pending_partitions'))
        pending = value.get('pending_partitions')
        if (type(pending) is not list or any(type(part) is not str for part in pending)
                or pending != sorted(set(pending))):
            raise DataflowError('CORRUPT_ARTIFACT', 'Checkpoint pending partitions are not original identities')
        for part in pending:
            _ident(part, 'pending partition')
    elif schema in (DURABLE_SCHEMA, PARTITION_SCHEMA):
        fields.update(('epoch', 'visited_stages', 'satisfied_source_splits', 'deliveries', 'edge_eoi', 'satisfied_inputs'))
        if schema == PARTITION_SCHEMA:
            fields.update(('active_partitions', 'visited_partitions', 'completed_partitions'))
    else:
        raise DataflowError('INCOMPATIBLE_HISTORY', 'Checkpoint residency has no typed material projection')
    if set(value) != fields or type(value['finite_seals']) is not dict:
        raise DataflowError('CORRUPT_ARTIFACT', 'Checkpoint residency has unexpected material fields')
    if schema not in (FINITE_SCHEMA, FINITE_WAVE_SCHEMA):
        if type(value['deliveries']) is not dict:
            raise DataflowError('CORRUPT_ARTIFACT', 'Checkpoint deliveries are not original facts')
        for entry in value['deliveries'].values():
            if type(entry) is not dict or set(entry) != {'payload', 'consumed', 'producer_cut', 'consumer_cut'}:
                raise DataflowError('CORRUPT_ARTIFACT', 'Checkpoint delivery has unexpected fields')
            payload = entry['payload']
            if type(payload) is not dict:
                raise DataflowError('CORRUPT_ARTIFACT', 'Checkpoint delivery has no material payload')
            if 'block' not in payload and set(payload) != {
                    'delivery_id', 'producer_partition', 'target_partition', 'edge_id',
                    'record_id', 'sequence', 'route_epoch', 'route_sequence', 'ref'}:
                raise DataflowError('CORRUPT_ARTIFACT', 'Checkpoint legacy delivery has unexpected material fields')
    return tuple(residency_material_roots(value))


def latest_checkpoint_image(journal, directory, action_id, *, max_bytes):
    """Translate the latest acked native checkpoint manifest into a RecoveryImage.

    Only the journal-proven committed cut is an authority; files alone never are.
    Returns None when the action has no committed native checkpoint (the caller
    then reports an honest incompatible history rather than fabricating state).
    """
    from contextlib import closing
    if type(max_bytes) is not int or max_bytes <= 0:
        raise DataflowError('INVALID_CONTRACT', 'Checkpoint history requires a positive byte budget')
    fact = None
    with closing(journal.iter_execution_commits(action_id)) as commits:
        for current in commits:
            if current['status'] == 'acked':
                fact = current
    if fact is None:
        return None
    if type(fact['prepared']) is not dict:
        raise DataflowError('CORRUPT_ARTIFACT', 'Latest ACK has no original prepared state')
    states = fact["prepared"].get("state")
    if type(states) is not dict:
        raise DataflowError('CORRUPT_ARTIFACT', 'ACKed state references are not an object')
    for state_id, ref in states.items():
        if type(ref) is not dict or set(ref) not in ({'path', 'sha256', 'bytes'},
                                                    {'state_id', 'path', 'sha256', 'bytes'}):
            raise DataflowError('CORRUPT_ARTIFACT', 'ACKed state has no complete original carrier reference')
        if 'state_id' in ref:
            from demiflow.execution.contracts.recovery_contract import identifier
            identifier(ref['state_id'])
            if ref['state_id'] != state_id or ref['path'] != 'state/' + ref['sha256'] + '.json':
                raise DataflowError('CORRUPT_ARTIFACT', 'Original checkpoint state reference escapes its owner')
            ref = {key: ref[key] for key in ('path', 'sha256', 'bytes')}
        # A journal-selected carrier is authoritative. Missing or corrupt bytes
        # cannot be reinterpreted as an action without a recognized checkpoint.
        manifest = _read_carrier(directory, ref, max_bytes=max_bytes)
        if manifest.get('schema') in ('demiflow.dataflow_cut.v5', 'demiflow.dataflow_cut.v6'):
            return _sealed_image(manifest, fact, journal.recovery_identity(), action_id, max_bytes)
        if manifest.get("schema_version") == CHECKPOINT_MANIFEST_SCHEMA:
            if manifest.get('action_id') != action_id or manifest.get('run_id') != journal.recovery_identity()['run_id']:
                raise DataflowError('CORRUPT_ARTIFACT', 'Historical checkpoint belongs to another run or action')
            return _translate_manifest(manifest, fact)
    return None


def _sealed_image(carrier, fact, run_identity, action_id, max_bytes):
    """Decode only the ACKed image; material reclamation is not a history read."""
    from dataclasses import replace
    from demiflow.execution.contracts.dataflow_codec import decode_wire_document
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.seal.sealed_plans import sealed_read_bounds
    from .coordinator import _CUT_STATE_KEY, _whole_cut_id
    expected = {'schema', 'run_id', 'action_id', 'attempt', 'fence', 'plan_id', 'image', 'residency'}
    if carrier['schema'] == 'demiflow.dataflow_cut.v5':
        expected.add('native_queue')
        if carrier.get('native_queue') is not None:
            raise DataflowError('INCOMPATIBLE_HISTORY',
                'Retired queue state cannot resume; original confirmed results remain readable, start a new run')
    if (set(carrier) != expected or carrier['run_id'] != run_identity['run_id']
            or carrier['action_id'] != action_id or fact['action_id'] != action_id
            or type(carrier['attempt']) is not int or carrier['attempt'] < 1
            or type(carrier['fence']) is not str or not carrier['fence']
            or fact['status'] != 'acked' or set(fact['prepared']['state']) != {_CUT_STATE_KEY}
            or fact['intent']['states'] != [_CUT_STATE_KEY]
            or set(fact['prepared']['sinks']) != set(fact['intent']['sinks'])
            or set(fact['receipts']) != set(fact['intent']['sinks'])
            or fact['commit_id'] != identity([carrier['run_id'], action_id, fact['sequence']])):
        raise DataflowError('CORRUPT_ARTIFACT', 'Historical image differs from its original ACK carrier')
    bounds = replace(sealed_read_bounds(), max_control_bytes=max_bytes)
    try:
        image = decode_wire_document(carrier['image'], type_name='RecoveryImage', bounds=bounds)
    except DataflowError as exc:
        if exc.code == 'BUDGET_EXCEEDED':
            raise
        raise DataflowError('CORRUPT_ARTIFACT', 'ACKed carrier contains an invalid recovery image') from exc
    cut = image.cut
    if (image.commit_id != fact['commit_id'] or cut.sequence != fact['sequence']
            or cut.work_specs is None
            or cut.cut_id != _whole_cut_id(carrier['run_id'], action_id, carrier['attempt'],
                carrier['fence'], cut.plan_revision, cut.route_epoch, cut.sequence)
            or set(image.confirmed_sinks) != set(fact['prepared']['sinks'])):
        raise DataflowError('CORRUPT_ARTIFACT', 'Historical recovery image identity differs from its ACK')
    return image


def _translate_manifest(manifest, fact):
    """Pure translation of one native checkpoint manifest into a RecoveryImage.

    Preserves the original checkpoint/commit identity and effect/sink references.
    The single-source scalar progress is carried as ONE source cursor; it is never
    expanded into a guessed multi-source vector. Unknown top-level fields are
    rejected so a future format cannot be silently mis-read.
    """
    allowed = {"schema_version", "checkpoint_id", "run_id", "action_id", "epoch",
               "topology_revision", "route_epoch", "plan_revision", "artifact_manifest_ref",
               "participants", "source_progress", "channel_cuts", "operator_states",
               "inflight", "sink_receipts", "seal"}
    if type(manifest) is not dict or set(manifest) != allowed or manifest['schema_version'] != CHECKPOINT_MANIFEST_SCHEMA:
        raise _err("INCOMPATIBLE_HISTORY", "checkpoint manifest has unknown fields")
    if type(manifest.get('seal')) is not dict or manifest['seal'].get("sealed") is not True:
        raise _err("INCOMPATIBLE_HISTORY", "checkpoint manifest is not sealed")
    seal = manifest['seal']
    if (set(seal) - {'sealed', 'digest'} or 'digest' in seal and
            (type(seal['digest']) is not str or len(seal['digest']) != 64
             or set(seal['digest']) - set('0123456789abcdef'))):
        raise _err('INCOMPATIBLE_HISTORY', 'checkpoint seal description is unsupported')
    if (type(fact['sequence']) is not int or fact['sequence'] < 1
            or any(type(manifest[key]) is not int or manifest[key] < 0
                   for key in ('epoch', 'topology_revision', 'plan_revision', 'route_epoch'))):
        raise _err('INCOMPATIBLE_HISTORY', 'checkpoint revisions or native sequence are invalid')
    for key in ('channel_cuts', 'operator_states', 'inflight', 'sink_receipts'):
        if type(manifest[key]) is not list:
            raise _err('INCOMPATIBLE_HISTORY', 'checkpoint ' + key + ' must retain its original list')
    participants = manifest["participants"]
    if type(participants) is not dict or set(participants) - {'sources', 'channels', 'operators', 'sinks'}:
        raise _err('INCOMPATIBLE_HISTORY', 'checkpoint participants are not an object')
    sources = participants.get("sources", [])
    progress = manifest["source_progress"]
    if type(sources) is not list or type(progress) is not list:
        raise _err("INCOMPATIBLE_HISTORY", "checkpoint source progress does not match participants")
    if (manifest['inflight'] or manifest['sink_receipts'] or manifest['channel_cuts']
            or participants.get('channels') or participants.get('sinks')):
        raise _err('INCOMPATIBLE_HISTORY',
                   'native effect, sink or channel history lacks a complete content reference; original results remain readable')
    progress_by_key = {}
    for item in progress:
        if type(item) is not dict or set(item) != {'source_id', 'partition_id', 'position'}:
            raise _err("INCOMPATIBLE_HISTORY", "checkpoint source progress entry is unsupported")
        key = (item['source_id'], item['partition_id'])
        if any(type(part) is not str for part in key) or key in progress_by_key:
            raise _err('INCOMPATIBLE_HISTORY', 'checkpoint source progress has duplicate or invalid identity')
        progress_by_key[key] = item
    if len(sources) != len(progress_by_key):
        raise _err("INCOMPATIBLE_HISTORY", "checkpoint source progress does not cover every source")
    cursors = []
    source_keys = set()
    for source in sources:
        if type(source) is not dict or set(source) != {'source_id', 'partition_id'}:
            raise _err('INCOMPATIBLE_HISTORY', 'checkpoint source participant is unsupported')
        key = (source['source_id'], source['partition_id'])
        if any(type(part) is not str for part in key) or key in source_keys:
            raise _err('INCOMPATIBLE_HISTORY', 'checkpoint source participants have duplicate or invalid identity')
        source_keys.add(key)
        item = progress_by_key.get(key)
        if item is None:
            raise _err("INCOMPATIBLE_HISTORY", "checkpoint source has no matching progress entry")
        position = item['position']
        ordinal = position.get('next_ordinal') if type(position) is dict else None
        if type(position) is not dict or set(position) != {'next_ordinal'} or type(ordinal) is not int or ordinal < 0:
            raise _err("INCOMPATIBLE_HISTORY",
                       "checkpoint source position is not a translatable scalar ordinal")
        split_id = hashlib.sha256(json.dumps(
            ["dataflow-split-v1", source["source_id"], source["partition_id"]],
            sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        cursors.append(SourceCursor(split_id=split_id, offset={"next_ordinal": ordinal},
                                    next_sequence=ordinal, end_of_input=False,
                                    lease_ref=None, pending_refs=()))
    cut_id = hashlib.sha256(json.dumps(
        ["dataflow-cut-v3", manifest["action_id"], manifest["plan_revision"],
         manifest["route_epoch"], manifest["checkpoint_id"]],
        sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    operator_states = {}
    for entry in manifest["operator_states"]:
        if (type(entry) is not dict or not {'occurrence_id', 'state_ref'} <= set(entry)
                or set(entry) - {'occurrence_id', 'state_ref', 'logical_node_id', 'partition_id', 'state_schema_version'}
                or type(entry['occurrence_id']) is not str):
            raise _err('INCOMPATIBLE_HISTORY', 'checkpoint operator state entry is unsupported')
        ref = entry.get("state_ref")
        if (type(ref) is not dict or set(ref) not in ({'path', 'sha256', 'bytes'},
                {'state_id', 'path', 'sha256', 'bytes'}) or entry['occurrence_id'] in operator_states):
            raise _err('INCOMPATIBLE_HISTORY', 'checkpoint operator state has no unique content reference')
        try:
            operator_states[entry['occurrence_id']] = _carrier_ref(ref)
        except DataflowError as error:
            raise _err('INCOMPATIBLE_HISTORY', 'checkpoint state content reference is invalid') from error
    # These native fields carry journal IDs/offsets, not content references.
    # Neither a 64-digit ID nor a sealed flag proves bytes, EOF or known effects.
    if 'operators' in participants:
        operators = participants['operators']
        if (type(operators) is not list or any(type(item) is not dict
                or type(item.get('occurrence_id')) is not str for item in operators)
                or len(operators) != len({item['occurrence_id'] for item in operators})
                or {item['occurrence_id'] for item in operators} != set(operator_states)):
            raise _err('INCOMPATIBLE_HISTORY', 'checkpoint state does not cover unique operator participants')
    participant_ids = tuple(sorted({s['source_id'] for s in sources} | set(operator_states)))
    cut = CutRequest(cut_id=cut_id, sequence=fact['sequence'],
                     plan_revision=manifest['plan_revision'], route_epoch=manifest['route_epoch'],
                     participants=participant_ids, final=False)
    contribution = CutContribution(
        cut_id=cut_id, participant_id=manifest["action_id"], boot_id=manifest["checkpoint_id"],
        sources=tuple(cursors), operator_states=operator_states, channels={},
        buffers=(), effects=(), sinks={}, final=cut.final)
    return RecoveryImage(commit_id=fact["commit_id"], cut=cut,
                         contributions=(contribution,), confirmed_sinks={},
                         source_vector=tuple(cursors))

def translate_native_checkpoint(binding: HistoricalBinding, *, store, bounds) -> RecoveryImage:
    """Return the in-memory recovery image for a listed native v1/v2 checkpoint.

    Only the listed native format is translated; the original identity and
    effect/sink references are preserved and history is never overwritten. Unknown
    formats, an absent committed checkpoint, or unsealed/unavailable buffers are
    rejected. The old scalar source position is never guessed into a multi-source
    vector (the translated image keeps exactly the manifest's source cursors).
    """
    if not isinstance(binding, HistoricalBinding):
        raise _err("INVALID_CONTRACT", "translate_native_checkpoint requires a HistoricalBinding")
    if binding.schema_version != SEALED_PLAN_FACTS_SCHEMA:
        raise _err("INCOMPATIBLE_HISTORY",
                   "no listed native checkpoint adapter for schema: " + binding.schema_version)
    if binding.restore_image is None:
        raise _err("INCOMPATIBLE_HISTORY",
                   "action has no journal-proven committed checkpoint; cannot recover from files alone")
    image = binding.restore_image
    if not isinstance(image, RecoveryImage):
        raise _err("INVALID_CONTRACT", "historical restore image is not a RecoveryImage")
    for contribution in image.contributions:
        for ref in contribution.buffers:
            if not store.inspect(ref):
                raise _err("INCOMPATIBLE_HISTORY", "checkpoint buffer is not sealed/durable")
        for ref in contribution.operator_states.values():
            if not store.inspect(ref):
                raise _err("INCOMPATIBLE_HISTORY", "checkpoint operator state is not sealed/durable")
    if len(image.source_vector) != len({c.split_id for c in image.source_vector}):
        raise _err("INVALID_CONTRACT", "recovery source vector has duplicate splits")
    return image

def validate_resume_compatibility(binding: HistoricalBinding, *, current_runtime: str | None = None,
                                  store) -> CapabilityReport:
    """Check original code/source/state/sink/cursor/recovery guarantees item by item.

    Returns a CapabilityReport listing concrete incompatibility reasons. Missing
    original code or an unfinished ``attempt_only`` run never fabricates a new
    graph; the report is unsupported and the original reference is preserved.
    """
    if not isinstance(binding, HistoricalBinding):
        raise _err("INVALID_CONTRACT", "validate_resume_compatibility requires a HistoricalBinding")
    # current_runtime is retained for callers of the old API; provenance is not admission.
    reasons = []
    recovery = "attempt_only"
    domains = []
    profiles = []
    from demiflow.execution.seal.sealed_plans import sealed_read_bounds
    read_bounds = sealed_read_bounds()
    if not binding.compatible:
        reasons.append(binding.reason or "historical binding is marked incompatible")
        return CapabilityReport(supported=False, reasons=tuple(reasons), recovery="attempt_only",
                                required_domains=(), required_profiles=())
    if binding.schema_version not in (SEALED_PLAN_FACTS_SCHEMA, DATAFLOW_SEALED_SCHEMA, TRAINING_SEAL_SCHEMA):
        reasons.append("unsupported historical schema: " + binding.schema_version)
    # Original code must still be available; never substitute current code.
    try:
        code_ok = store.inspect(binding.original_code_pin_ref)
    except DataflowError as exc:
        code_ok = False
        reasons.append("original code pin unreadable: " + exc.code)
    if not code_ok:
        reasons.append("original code pin is missing or cannot be verified as a content-addressed "
                       "program; cannot resume without the executed program")
    # Read the original plan to recover its declared recovery guarantee and domains.
    plan = None
    try:
        plan = _store_read_json(store, binding.original_plan_ref, max_bytes=read_bounds.max_control_bytes)
    except DataflowError as exc:
        reasons.append("original sealed plan unreadable: " + exc.code)
    if plan is not None:
        if binding.schema_version in {DATAFLOW_SEALED_SCHEMA, TRAINING_SEAL_SCHEMA}:
            from demiflow.execution.contracts.dataflow_codec import (
                decode_wire, compute_physical_digest, decode_physical_history_projection)
            try:
                raw = json.dumps(plan, separators=(',', ':')).encode()
                if plan.get('schema') in ('demiflow.runtime_wire.v3', 'demiflow.runtime_wire.v4'):
                    decode_physical_history_projection(raw, bounds=read_bounds)
                    # The decoder authenticates the original closed payload.
                    # Metadata projection never constructs an executable plan.
                    from demiflow.resources.contracts import ResourceProfile
                    payload = plan['payload']
                    recovery = payload['recovery']
                    domains = sorted({s['required_domain'] for s in payload['splits']})
                    profiles = [ResourceProfile(**stage['profile']) for stage in payload['stages']]
                    reasons.append('historical physical wire has no verified current-runtime adapter; '
                                   'confirmed results remain readable, but computation requires a new run')
                else:
                    physical = decode_wire(raw, type_name='PhysicalDataflow', bounds=read_bounds)
                    if physical.plan_id != compute_physical_digest(physical):
                        reasons.append('original sealed plan identity differs from history binding')
                    recovery = physical.recovery
                    domains = sorted({s.required_domain for s in physical.splits})
                    profiles = list(stage.profile for stage in physical.stages)
            except DataflowError as exc:
                reasons.append("original physical plan invalid: " + exc.code)
            try:
                pin = _store_read_json(store, binding.original_code_pin_ref,
                                      max_bytes=read_bounds.max_control_bytes)
            except DataflowError as exc:
                reasons.append("original platform code pin unreadable: " + exc.code)
        else:
            recovery = _v1_recovery(plan)
            domain = plan.get("read_domain")
            if type(domain) is str:
                domains = [domain]
            # F1's definition_ref is a semantic business-code identity paired
            # with an archived source location, not a v3 platform/code pin.
            # Reading that archive (or translating a K6 description) does not
            # prove that this runtime can execute the original native plan.
            # Preserve the original references and require the original engine
            # until a listed runtime adapter supplies that evidence.
            reasons.append("native sealed-plan history has no verified current-runtime adapter; "
                           "resume requires the original engine environment")
        if recovery not in ("checkpoint", "final_commit", "delivery_only", "attempt_only"):
            reasons.append("unknown historical recovery guarantee: " + repr(recovery))
            recovery = "attempt_only"
    if binding.restore_image is None:
        reasons.append("historical binding has no journal-proven recovery image")
    elif (binding.schema_version in {DATAFLOW_SEALED_SCHEMA, TRAINING_SEAL_SCHEMA}
            and binding.restore_image.cut.work_specs is None):
        reasons.append('historical recovery image has no authenticated logical-work membership; '
                       'confirmed results remain readable, but computation requires a new run')
    elif binding.restore_image.cut.work_specs is not None:
        from demiflow.execution.contracts.dataflow_codec import recovery_image_roots
        try:
            material, _ = recovery_image_roots(binding.restore_image, bounds=read_bounds)
            for ref in material:
                if not store.inspect(ref):
                    reasons.append('necessary recovery material is missing: ' + ref.digest)
                    break
        except DataflowError as exc:
            reasons.append('necessary recovery material is unreadable: ' + exc.code)
    if recovery == "attempt_only":
        reasons.append("attempt_only recovery has no resumable guarantee; unfinished work cannot continue")
    if recovery == "delivery_only":
        reasons.append("delivery_only recovery cannot resume computation; only delivery is guaranteed")
    supported = not reasons
    return CapabilityReport(supported=supported, reasons=tuple(reasons),
                            recovery=recovery if recovery in ("checkpoint", "final_commit", "delivery_only", "attempt_only") else "attempt_only",
                            required_domains=tuple(domains), required_profiles=tuple(profiles))

def _v1_recovery(plan):
    recovery = plan.get("recovery")
    if type(recovery) is not dict:
        return "attempt_only"
    terminals = recovery.get("terminals")
    if type(terminals) is list and terminals:
        return "final_commit"
    if recovery.get("checkpoint_interval_ms"):
        return "checkpoint"
    return "delivery_only"
