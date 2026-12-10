"""Authenticate final target receipts against independently completed units."""
import time

from ..contracts.dataflow import ArtifactRef
from ..contracts.dataflow_errors import DataflowError
from ..contracts.operator_checkpoint import operator_candidate_id
from ..contracts.recovery_contract import SourcePosition, identity


def write_delivery_ready(ledger, payload, *, finished=False):
    """Admit an existing write input only after its producer confirms it.

    03 has authenticated the original data/EOI event. The same bounded receive
    queue retains a waiting delivery and continues processing checkpoint RPCs;
    no new message or publication transaction is needed. Fixed writers keep
    their original independent physical input boundary.
    """
    from ..contracts.operator_routes import input_stream
    edge = next((edge for edge in ledger.graph.edges if edge.edge_id == payload.get('edge_id')), None)
    if edge is None or ledger.nodes[edge.consumer].kernel.kind != 'WriteOp':
        return True
    spec = ledger.exchanges.get(edge.edge_id)
    if spec is None:
        raise DataflowError('FENCED', 'Write dependency lost its original exchange boundary')
    targets = spec.consumer_partitions if finished else (payload['target_partition'],)
    if not finished:
        from ..contracts.transport import validate_transfer_payload
        block = validate_transfer_payload(payload)
        first, last = payload['first_route_sequence'], payload['last_route_sequence']
        if (type(first) is not int or type(last) is not int or not 0 <= first <= last < 2**63-1
                or last-first+1 != block.row_count):
            raise DataflowError('FENCED', 'Write dependency lost its original delivery positions')
    for target in targets:
        from ..contracts.operator_routes import operator_route_targets
        if target not in operator_route_targets(spec, payload['producer_partition']):
            continue
        stream = input_stream(ledger.physical, edge, spec, run_id=ledger.run['run_id'],
            action_id=ledger.action_id, partition=target, bounds=ledger.bounds,
            producer_partition=payload['producer_partition'])
        if payload.get('route_epoch', spec.route_epoch) != spec.route_epoch:
            raise DataflowError('FENCED', 'Write dependency changed its original route epoch')
        if not ledger.publication_input_ready(stream, finished=finished,
                **({} if finished else dict(start=first, end=last+1))):
            return False
    return True


def final_position(action_id, heads, *, bounds):
    """Identify final publication membership without making a capture sequence."""
    return SourcePosition(identity(['operator-final-publication-v1', action_id,
        sorted(operator_candidate_id(head['candidate'], bounds=bounds) for head in heads)]), 1)


def terminal_heads(heads, *, graph, sink_id):
    """Select original terminal work manifests in sealed graph membership."""
    occurrences = {node.occurrence_id for node in graph.nodes if node.kind == 'terminal'
                   and node.kernel.configuration.get('sink_id', node.kernel.kind) == sink_id}
    return tuple(head for head in heads if head['candidate']['unit']['occurrence_id'] in occurrences)


def validate_final_inputs(heads, *, graph, bounds, partial=False):
    """Require every produced original range to be completed before publishing.

    Independently final versions need not have matching numbers or times.
    Natural completion still requires exact edge conservation: neither a
    missing downstream suffix nor durable pending input is a finished result.
    An independently confirmed demand completion withdraws further input;
    its unused suffix remains distinct from the actual consumed range.
    """
    from ..contracts.operator_checkpoint import operator_unit_id, operator_stream_id, operator_ranges_contain
    edges = {edge.edge_id: edge for edge in graph.edges}
    units = {operator_unit_id(head['candidate']['unit'], bounds=bounds): head['candidate']['unit'] for head in heads}
    occurrences = {unit['occurrence_id'] for unit in units.values()}
    produced, consumed, withdrawn = {}, {}, set()
    for head in heads:
        unit = head['candidate']['unit']
        if head['completion'] is None:
            raise DataflowError('FENCED', 'Independent final publication requires final unit receipts')
        if head['completion']['reason'] == 'demand_satisfied':
            if not head['completion']['evidence_refs']:
                raise DataflowError('FENCED', 'Independent final demand has no retained original authority')
            withdrawn.add((unit['occurrence_id'], unit['partition_id']))
        for direction, table in (('outputs', produced), ('inputs', consumed)):
            for item in head[direction]:
                stream = item['stream']
                edge, producer = edges.get(stream['edge_id']), units.get(stream['producer_unit_id'])
                if partial and direction == 'outputs' and edge is not None and edge.consumer not in occurrences:
                    continue  # An unrelated consumer is not a dependency of this fixed input.
                if (edge is None or producer is None or edge.producer != producer['occurrence_id']
                        or edge.output_port != stream['output_port']
                        or direction == 'outputs' and producer != unit
                        or direction == 'inputs' and (edge.consumer != unit['occurrence_id']
                            or stream['target_partition'] != unit['partition_id'])):
                    raise DataflowError('FENCED', 'Final original range changed its sealed graph ownership')
                key = operator_stream_id(stream)
                if key in table:
                    raise DataflowError('CORRUPT_ARTIFACT', 'Final original stream has repeated owners')
                if (direction == 'inputs' and (unit['occurrence_id'], unit['partition_id']) not in withdrawn
                        and (item['pending'] or item['represented'] != item['completed'])):
                    raise DataflowError('CORRUPT_ARTIFACT', 'Final publication still owns independently pending input')
                # Represented input must still be original produced material,
                # even when demand closure leaves some calls unfinished.
                table[key] = tuple(tuple(pair) for pair in item['coverage' if direction == 'outputs' else 'represented'])
    streams = {operator_stream_id(item['stream']): item['stream']
               for head in heads for item in (*head['inputs'], *head['outputs'])}
    for key in produced.keys() | consumed.keys():
        stream = streams[key]
        closed = (edges[stream['edge_id']].consumer, stream['target_partition']) in withdrawn
        if (not operator_ranges_contain(produced.get(key, ()), consumed.get(key, ()), bounds=bounds)
                or not closed and produced.get(key, ()) != consumed.get(key, ())):
            raise DataflowError('CORRUPT_ARTIFACT', 'Final publication has an unconsumed original output range')


def confirmed_publication(action, *, physical, graph, store, sinks, sink_id, bounds, deadline):
    """Read an already ACKed final result without starting or granting work."""
    from ..journal.operator_checkpoints import OperatorCheckpointJournal
    from ..outputs.object_sink import row_preparation
    from ..outputs.manifests import PUBLICATION_MEDIA, validate_publication
    from ..storage.reading import read_sink_json
    from .commit import CommitCoordinator
    if physical.operator_checkpoint is None:
        return None
    if time.monotonic() >= deadline:
        raise DataflowError('DEADLINE_EXCEEDED', 'Independent final-result verification expired')
    ledger = OperatorCheckpointJournal(action.context.journal, action.context.fence, action.action_id,
        bounds=bounds, deadline=deadline)
    heads = ledger.final_heads(read_only=True, bounds=bounds)
    if heads is None:
        return None
    validate_final_inputs(heads, graph=graph, bounds=bounds)
    fact = action.context.journal.execution_commit(identity([action.context.ref.run_id, action.action_id, 1]))
    if fact is None or fact['status'] != 'acked':
        return None
    if (fact['intent']['position'] != final_position(action.action_id, heads, bounds=bounds).to_dict()
            or fact['intent']['states'] or set(fact['intent']['sinks']) != set(sinks)):
        raise DataflowError('CORRUPT_ARTIFACT', 'Final publication differs from its independently confirmed units')
    CommitCoordinator(action).inspect_completed(fact, sinks)
    prepared = row_preparation(sinks[sink_id], fact['prepared']['sinks'][sink_id])
    reference = ArtifactRef(**prepared['ref'])
    publication = read_sink_json(store, reference, max_bytes=bounds.max_control_bytes, media_type=PUBLICATION_MEDIA)
    validate_publication(publication, action_id=action.action_id, sink_id=sink_id, bounds=bounds)
    if not publication['manifest']['final']:
        raise DataflowError('CORRUPT_ARTIFACT', 'Independent final receipt lost its original completion fact')
    if physical.chunk_policies:
        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Independent chunk results require their original consumption adapter')
    if time.monotonic() >= deadline:
        raise DataflowError('DEADLINE_EXCEEDED', 'Independent final-result verification expired')
    # Whole completed output uses the existing cumulative reader. Only a
    # chunk's still-unconsumed work window supplies 12's three-member facts;
    # a work-to-ref map cannot replace that separate consumption contract.
    satisfied = any(head['candidate']['unit']['occurrence_id'] in graph.terminals
        and head['completion']['reason'] == 'demand_satisfied' for head in heads)
    limit = action.declaration.get('arguments', {}).get('limit')
    satisfied |= (action.declaration.get('kind') == 'take' and type(limit) is int
                  and publication['manifest']['total_rows'] >= limit)
    completion = ('cancelled' if satisfied and action.declaration.get('kind') == 'run'
                  else 'terminal_satisfied' if satisfied else 'source_exhausted')
    return reference, publication, (), completion
