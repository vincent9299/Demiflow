"""Original demand ledger evidence; graph authorization remains with 03/13.

The two-field value retains original typed works and v2 local Limit origins.
Persistence encodes those works through16's public wire codec, never as a
second work identity. No live endpoint or new permission enters this value.
"""
from collections.abc import Mapping
from types import MappingProxyType
import json

from ..contracts.dataflow import PartitionWork, thaw_json, _ident
from ..contracts.dataflow_codec import (validate_dataflow_record, compute_whole_work_id,
    compute_chunk_work_id, encode_wire, decode_wire_document, wire_artifact_roots)
from ..contracts.work_satisfaction import freeze_work_satisfaction, work_satisfaction_roots
from ..contracts.local_boundary import decode_checkpoint_stream, checkpoint_stream_id
from ..contracts.record_codec import admit_workspace, metadata_structure_bound
from ..contracts.dataflow_errors import DataflowError
from .streams import exchange_stream_targets, exchange_stream_producers


def _fail(message):
    raise DataflowError('FENCED', 'Demand evidence: ' + message)


def _closed(value, keys):
    if not isinstance(value, Mapping) or set(value) != set(keys):
        _fail('unexpected fields or untyped origin')


def _work(value, *, bounds):
    #16 accepts both its original frozen DTO and the closed typed wire payload
    # on process-local control handoffs. Validate that grammar before using
    # public DTO constructors; a caller's bare coordinates are insufficient.
    if isinstance(value, Mapping): value = thaw_json(value)
    validate_dataflow_record(value, type_name='PartitionWork', bounds=bounds)
    if type(value) is PartitionWork: return value
    from ..contracts.dataflow import ArtifactRef, WorkChunk, SourceCursor
    from ..contracts.transport import transfer_from_document
    value = thaw_json(value)
    def ref(item): return None if item is None else ArtifactRef(**item)
    def material(item):
        return ref(item['payload']) if item['type'] == 'ArtifactRef' else transfer_from_document(item['payload'])
    def cursor(item):
        return SourceCursor(**dict(item, lease_ref=ref(item['lease_ref']),
            pending_refs=tuple(ref(r) for r in item['pending_refs'])))
    chunk = value['chunk']
    if chunk is not None:
        chunk = WorkChunk(**dict(chunk, input_ref=material(chunk['input_ref']),
            start_cursor=cursor(chunk['start_cursor']), end_cursor=cursor(chunk['end_cursor'])))
    return PartitionWork(**dict(value, chunk=chunk,
        input_refs=tuple(material(r) if chunk is not None else ref(r) for r in value['input_refs'])))


def freeze_evidence(value, *, bounds):
    """Validate the closed bounded proof without certifying its graph authority."""
    _closed(value, ('origins', 'demand_edges'))
    origins, edges = value['origins'], value['demand_edges']
    if (type(origins) not in (tuple, list) or not origins or len(origins) > bounds.max_nodes * bounds.max_partitions
            or type(edges) not in (tuple, list) or not edges or len(edges) > bounds.max_edges * bounds.max_partitions ** 2):
        _fail('origin or demand table exceeds original graph limits')
    # The official DTO meter includes original works and every nested reference.
    from ..contracts.control_memory import owned_control_memory
    owned_control_memory(value, maximum=min(bounds.max_state_bytes, bounds.max_resident_bytes))
    result, ids, scope, owners = [], [], None, {}
    for origin in origins:
        _closed(origin, ('run_id', 'allocation_id', 'boot_id', 'work', 'satisfaction'))
        for name in ('run_id', 'allocation_id', 'boot_id'): _ident(origin[name], 'Demand origin '+name)
        work = _work(origin['work'], bounds=bounds)
        fact = freeze_work_satisfaction(origin['satisfaction'], bounds=bounds)
        if fact['schema'] != 'demiflow.work_satisfaction.v2' or fact['kind'] != 'local_limit' or fact['work_id'] != work.work_id:
            _fail('only original local Limit authorizations can be origins')
        current = (origin['run_id'], fact['action_id'], fact['plan_id'], fact['plan_revision'])
        if scope is not None and scope != current: _fail('origins span different original runs or plans')
        scope = current
        _validate_work_id(work, scope[1], scope[3])
        original = (origin['run_id'], origin['allocation_id'], origin['boot_id'], work, fact['assignment_epoch'])
        if owners.setdefault(work.work_id, original) != original:
            _fail('one original work changes its authenticated owner or epoch')
        ids.append(fact['satisfaction_id'])
        result.append(MappingProxyType(dict(origin, work=work, satisfaction=fact)))
    if ids != sorted(set(ids)): _fail('origins must be uniquely sorted by satisfaction_id')
    normalized, order, owners, streams = [], [], {}, set()
    for entry in edges:
        _closed(entry, ('stream', 'consumer_work', 'consumer_assignment_epoch', 'origin_ids'))
        work = _work(entry['consumer_work'], bounds=bounds)
        _validate_work_id(work, scope[1], scope[3])
        stream = decode_checkpoint_stream(entry['stream'], bounds=bounds)
        epoch, used = entry['consumer_assignment_epoch'], entry['origin_ids']
        if (stream['kind'] != 'edge' or stream['target_partition'] != work.partition_id
                or type(epoch) is not int or not 0 < epoch < 2**63
                or type(used) not in (tuple, list) or not used or list(used) != sorted(set(used)) or not set(used) <= set(ids)):
            _fail('demand row changes consumer, epoch, or authenticated origins')
        previous = owners.setdefault(work.work_id, (work, epoch))
        if previous != (work, epoch): _fail('one consumer work changes its original epoch or inputs')
        for origin in result:
            if origin['work'].work_id == work.work_id and (origin['work'] != work or origin['satisfaction']['assignment_epoch'] != epoch):
                _fail('consumer changes its original Limit work or epoch')
        stream_key = tuple(stream[k] for k in ('edge_id', 'producer_partition', 'target_partition', 'route_epoch'))
        if stream_key in streams: _fail('demand repeats an original stream consumer')
        streams.add(stream_key)
        #16's closed flat table uses original coordinates, never hash order.
        key = (*stream_key, work.work_id, epoch)
        order.append(key)
        normalized.append(MappingProxyType(dict(stream=stream, consumer_work=work,
            consumer_assignment_epoch=epoch, origin_ids=tuple(used))))
    if len(order) != len(set(order)): _fail('demand rows must be unique')
    normalized = [row for _, row in sorted(zip(order, normalized), key=lambda pair: pair[0])]
    if set(ids) != {sid for entry in normalized for sid in entry['origin_ids']}:
        _fail('unused origin cannot enlarge the proof')
    return MappingProxyType(dict(origins=tuple(result), demand_edges=tuple(normalized)))


def _validate_work_id(work, action, revision):
    coords = action, revision, work.stage_id, work.partition_id
    expected = (compute_whole_work_id(*coords) if work.chunk is None else
        compute_chunk_work_id(*coords, work.chunk.domain_id, work.chunk.split_ordinal, work.chunk.chunk_ordinal))
    if expected != work.work_id: _fail('work identity differs from original plan coordinates')


def merge_evidence(values, *, bounds):
    """Merge identical flat facts; conflicting retries never replace an origin."""
    origins, edges = {}, {}
    for value in values:
        value = freeze_evidence(value, bounds=bounds)
        for item in value['origins']:
            key = item['satisfaction']['satisfaction_id']
            if origins.setdefault(key, item) != item: _fail('same origin changed its original authorization')
        for item in value['demand_edges']:
            key = checkpoint_stream_id(item['stream']), item['consumer_work'].work_id
            if edges.setdefault(key, item) != item: _fail('same consumer demand changed its original proof')
        if len(origins) > bounds.max_nodes * bounds.max_partitions or len(edges) > bounds.max_edges * bounds.max_partitions ** 2:
            _fail('merged proof exceeds original graph bounds')
    if not origins: return None
    return freeze_evidence(dict(origins=tuple(origins[k] for k in sorted(origins)),
        demand_edges=tuple(edges[k] for k in sorted(edges))), bounds=bounds)


def evidence_document(value, *, bounds):
    """Project live evidence with original16 work wire frames for channel-v8."""
    value = freeze_evidence(value, bounds=bounds)
    def frame(work): return json.loads(encode_wire(work, type_name='PartitionWork', bounds=bounds))
    return dict(origins=[dict(run_id=o['run_id'], allocation_id=o['allocation_id'], boot_id=o['boot_id'],
        work=frame(o['work']), satisfaction=thaw_json(o['satisfaction'])) for o in value['origins']],
        demand_edges=[dict(stream=thaw_json(e['stream']), consumer_work=frame(e['consumer_work']),
            consumer_assignment_epoch=e['consumer_assignment_epoch'], origin_ids=list(e['origin_ids'])) for e in value['demand_edges']])


def read_evidence(value, *, bounds):
    """Decode only original typed work frames from a persisted two-field proof."""
    _closed(value, ('origins', 'demand_edges'))
    if type(value['origins']) not in (list, tuple) or type(value['demand_edges']) not in (list, tuple):
        _fail('persisted demand tables must be bounded sequences')
    for origin in value['origins']: _closed(origin, ('run_id', 'allocation_id', 'boot_id', 'work', 'satisfaction'))
    for edge in value['demand_edges']: _closed(edge, ('stream', 'consumer_work', 'consumer_assignment_epoch', 'origin_ids'))
    admit_workspace(4 * metadata_structure_bound(value), bounds)
    def work(frame): return decode_wire_document(thaw_json(frame), type_name='PartitionWork', bounds=bounds)
    return freeze_evidence(dict(origins=[{**o, 'work':work(o['work'])} for o in value['origins']],
        demand_edges=[{**e, 'consumer_work':work(e['consumer_work'])} for e in value['demand_edges']]), bounds=bounds)


def evidence_roots(value, *, bounds):
    """Use16's typed root projections for every origin, work and frontier."""
    document = evidence_document(value, bounds=bounds)
    refs = {}
    def add(ref):
        key = ref.store_id, ref.key
        if refs.setdefault(key, ref) != ref: _fail('one material changes immutable identity')
    for origin in document['origins']:
        for ref in work_satisfaction_roots(origin['satisfaction'], bounds=bounds): add(ref)
    frames = [o['work'] for o in document['origins']] + [e['consumer_work'] for e in document['demand_edges']]
    for frame in frames:
        for ref in wire_artifact_roots(frame, type_name='PartitionWork', bounds=bounds): add(ref)
    return tuple(refs[k] for k in sorted(refs))


def validate_sealed_evidence(value, *, physical, bounds):
    """Check actual stream routes and original stage membership, without IO."""
    value = freeze_evidence(value, bounds=bounds)
    stages = {s.stage_id:s for s in physical.stages}
    works = {o['work'].work_id:o['work'] for o in value['origins']}
    works.update({e['consumer_work'].work_id:e['consumer_work'] for e in value['demand_edges']})
    action = value['origins'][0]['satisfaction']['action_id']
    from ..contracts.chunk_work import validate_chunk_work
    for work in works.values():
        if work.chunk is not None:
            validate_chunk_work(work, action_id=action, plan_revision=physical.plan_revision,
                stages=physical.stages, splits=physical.splits, policies=physical.chunk_policies, bounds=bounds)
    specs = {s.edge_id:s for s in physical.exchanges}
    for origin in value['origins']:
        fact, work = origin['satisfaction'], origin['work']
        if (fact['plan_id'], fact['plan_revision']) != (physical.plan_id, physical.plan_revision):
            _fail('origin changed its sealed plan')
        stage = stages.get(work.stage_id)
        if stage is None or work.partition_id not in stage.partitions or fact['occurrence_id'] not in stage.occurrences:
            _fail('origin Limit is outside its original work')
    for entry in value['demand_edges']:
        stream, work = entry['stream'], entry['consumer_work']
        spec, stage = specs.get(stream['edge_id']), stages.get(work.stage_id)
        if (spec is None or stream['route_epoch'] != spec.route_epoch or stage is None
                or work.partition_id not in stage.partitions
                or work.chunk is not None and spec.chunk_domain_id != work.chunk.domain_id
                or stream['target_partition'] not in exchange_stream_targets(spec, stream['producer_partition'])):
            _fail('demand changes sealed stream or consumer stage')
    return value


def validate_input_evidence(value, spec, consumer):
    direct = [e for e in value['demand_edges'] if e['stream']['edge_id'] == spec.edge_id
              and e['stream']['target_partition'] == consumer]
    if {e['stream']['producer_partition'] for e in direct} != set(exchange_stream_producers(spec, consumer)):
        _fail('closure omits a real upstream of this consumer input')


def record_input_satisfied(exchange, edge_id, consumer, *, evidence=None):
    """Install an authenticated consumer closure atomically in the original ledger."""
    if consumer not in exchange._input_partitions.get(edge_id, ()):
        _fail('satisfied input differs from its original consumer')
    key = edge_id, consumer
    value = None
    if evidence is not None:
        value = validate_sealed_evidence(evidence, physical=exchange._physical, bounds=exchange._bounds)
        spec = exchange._edges.get(edge_id)
        if spec is None: _fail('unknown original input')
        validate_input_evidence(value, spec, consumer)
        old = exchange._demand_evidence.get(key)
        if old is not None and old != value: _fail('same closed input changed its original evidence')
        # Shared origins and edge rows may not conflict with earlier closures.
        merge_evidence((*exchange._demand_evidence.values(), value), bounds=exchange._bounds)
    if consumer in exchange._satisfied_consumers.get(edge_id, ()) and (value is None or key in exchange._demand_evidence): return
    from ..contracts.recovery_contract import document
    old_parts = exchange._satisfied_consumers.get(edge_id)
    if old_parts is None:
        growth = len(document([edge_id, [consumer]])) + bool(exchange._satisfied_consumers)
    else:
        growth = len(document(sorted(old_parts | {consumer}))) - len(document(sorted(old_parts)))
    if value is not None: growth += 128 + len(document(evidence_document(value, bounds=exchange._bounds)))
    exchange._check_control_growth(growth)
    if value is not None: exchange._demand_evidence[key] = value
    exchange._satisfied_consumers.setdefault(edge_id, set()).add(consumer)


def output_demand_evidence(exchange, spec, producer):
    """Return proof only when every actual target has a proven original closure."""
    if exchange._edges.get(spec.edge_id) != spec: _fail('output is not an original sealed exchange')
    targets = exchange_stream_targets(spec, producer)
    values = []
    for consumer in targets:
        value = exchange._demand_evidence.get((spec.edge_id, consumer))
        if consumer not in exchange._satisfied_consumers.get(spec.edge_id, ()) or value is None: return None
        values.append(value)
    value = merge_evidence(values, bounds=exchange._bounds)
    return None if value is None else public_evidence(value, bounds=exchange._bounds)


def public_evidence(value, *, bounds):
    """Immutable original16 typed payloads for03's authenticated control path."""
    value = evidence_document(value, bounds=bounds)
    for origin in value['origins']: origin['work'] = origin['work']['payload']
    for edge in value['demand_edges']: edge['consumer_work'] = edge['consumer_work']['payload']
    from ..contracts.dataflow import _freeze_json
    return _freeze_json(value, 'DemandEvidence')


def demand_evidence_format_bound(*, satisfaction_limit, copies=1):
    """Bound channel-v8 copies of a complete original v3 satisfaction set.

    Evidence retains a subset of those fields. Each original work gains only
    the16 wire envelope (schema/type/payload). There cannot be more works than
    value nodes in the supplied complete grammar. The same node/string and
    six-copy ceilings as16 completion_bounds cover merge, wire projection,
    validation, mutable parse, freeze and traversal. Copies counts original
    channel documents, never a new demand ledger or resource grant.
    """
    from ..contracts.completion_bounds import CompletionMemberLimit, control_value_format_bound
    from ..contracts.dataflow_codec import RUNTIME_WIRE_SCHEMAS
    if satisfaction_limit is None:
        return None
    if type(satisfaction_limit) is not CompletionMemberLimit or type(copies) is not int or copies < 0:
        raise DataflowError('INVALID_CONTRACT', 'Demand proof needs a complete member limit and channel count')
    if not satisfaction_limit.count or not copies:
        return MappingProxyType(dict(channel_bytes=0, retained_bytes=0, peak_bytes=0))
    # Removing the null placeholder leaves exactly the outer work envelope.
    envelope=max(len(json.dumps(dict(schema=schema,type='PartitionWork',payload=None),
        separators=(',',':')).encode())-4 for schema in RUNTIME_WIRE_SCHEMAS)
    count=satisfaction_limit.count
    # Every complete PartitionWork has seven fields plus its object node.
    # A wire envelope adds only its object/schema/type nodes, not three new
    # nodes for every scalar in that work (or the unrelated frontier).
    works=count*satisfaction_limit.nodes//8
    wire=256+count*satisfaction_limit.encoded_bytes+envelope*works
    nodes=32+count*satisfaction_limit.nodes+3*works
    if nodes>65536 or max(wire,copies*wire)>=2**63:
        return None
    proof=control_value_format_bound(encoded_bytes=wire,nodes=nodes,copies=copies+5)
    if proof is None:return None
    resident,peak=proof.decoded_resident_bytes,proof.peak_bytes
    return MappingProxyType(dict(channel_bytes=copies*wire,retained_bytes=copies*resident,peak_bytes=peak))
