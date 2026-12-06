"""Verify existing finite spool descriptors against independently saved heads."""
from ..contracts.dataflow import ArtifactRef
from ..contracts.dataflow_errors import DataflowError
from ..exchange.finite_boundary import decode_finite_spool, FINITE_SPOOL_DOCUMENT_BYTES


def read_finite_spool(reference, *, store, bounds, workspace=None):
    """Read only a bounded existing spool descriptor through the original O lane."""
    from .operator_validation import _read_value
    if reference.media_type != 'application/json':
        raise DataflowError('CORRUPT_ARTIFACT', 'Finite spool requires its original descriptor format')
    return _read_value(reference, store=store, bounds=bounds, decoder=decode_finite_spool,
                       workspace=workspace, maximum=FINITE_SPOOL_DOCUMENT_BYTES)


def validate_finite_spools(head, *, physical, graph, store, bounds, workspace=None, previous=None):
    """Authenticate saved original frames and their exact per-target progress."""
    from ..contracts.operator_routes import operator_finite_outputs, operator_route_targets
    from ..exchange.finite_boundary import verify_finite_manifest, verify_finite_append
    from ..storage.segments import block_totals
    from .operator_validation import _hold
    unit = head['candidate']['unit']
    if previous is not None and previous['candidate']['unit'] != unit:
        raise DataflowError('FENCED', 'Finite continuation changed its original local unit')
    specs = operator_finite_outputs(physical, graph, unit['occurrence_id'])
    for key, spec in specs.items():
        value = read_finite_spool(ArtifactRef(**head['state_refs'][key]), store=store,
                                 bounds=bounds, workspace=workspace)
        reference = ArtifactRef(**value['ref'])
        with _hold(workspace, value):
            call = None if workspace is None else workspace.frame_call
            rows, size = block_totals(store, reference, bounds, frame_call=call)
            if ((rows is not None and rows != value['count']) or size != value['bytes']
                    or size > spec.storage_bytes or reference.store_id != store.store_id):
                raise DataflowError('CORRUPT_ARTIFACT', 'Finite spool changed its original totals')
            targets = operator_route_targets(spec, unit['partition_id'])
            def counts(head):
                result = dict.fromkeys(targets, 0)
                for item in head['outputs']:
                    if item['stream']['edge_id'] == spec.edge_id:
                        result[item['stream']['target_partition']] = sum(end - start for start, end in item['coverage'])
                return result
            if previous is None:
                proof = verify_finite_manifest(spec=spec, producer_partition=unit['partition_id'],
                    manifest_ref=reference, total_frames=value['count'],
                    selections={target: () for target in targets}, store=store, bounds=bounds, frame_call=call)
                actual = dict(proof.target_rows)
            else:
                old_ref = previous['state_refs'].get(key)
                if old_ref is None:
                    raise DataflowError('INCOMPATIBLE_HISTORY', 'Finite continuation lost its original state adapter')
                old = read_finite_spool(ArtifactRef(**old_ref), store=store, bounds=bounds, workspace=workspace)
                with _hold(workspace, old):
                    actual = verify_finite_append(old, value, previous_counts=counts(previous), spec=spec,
                        producer_partition=unit['partition_id'], store=store, bounds=bounds, frame_call=call)
            if counts(head) != actual:
                raise DataflowError('CORRUPT_ARTIFACT', 'Finite frames differ from independently saved output positions')


def validate_finite_completion(facts, exact, *, spec, ledger, physical, graph, work, store, workspace):
    """Match original full material ranges to final independent input facts."""
    from ..contracts.operator_routes import input_stream, operator_finite_outputs
    from ..contracts.dataflow import thaw_json
    edge = next(edge for edge in graph.edges if edge.edge_id == spec.edge_id)
    bounds = ledger.bounds
    if any(exact['prefix'][name] for name in ('inputs', 'outputs')) or exact.get('unused_inputs'):
        raise DataflowError('FENCED', 'Independent finite completion requires its original full material range')
    for direction in ('inputs', 'outputs'):
        occurrence = edge.consumer if direction == 'inputs' else edge.producer
        for item in exact[direction]:
            original, coverage = item['stream'], item['coverage']
            stream = input_stream(physical, edge, spec, run_id=ledger.run['run_id'], action_id=ledger.action_id,
                partition=original['target_partition'], producer_partition=original['producer_partition'], bounds=bounds)
            producer = ledger.head(stream['producer_unit_id'], workspace=workspace)
            if producer is None or producer['completion'] is None:
                raise DataflowError('CAPACITY_PENDING', 'Finite completion awaits its original final producer head')
            with workspace.holding(producer):
                key = next(key for key, value in operator_finite_outputs(physical, graph, edge.producer).items()
                           if value.channel_id == spec.channel_id)
                saved = read_finite_spool(ArtifactRef(**producer['state_refs'][key]),
                    store=store, bounds=bounds, workspace=workspace)
                if (coverage['kind'] != 'finite' or thaw_json(coverage['manifest_ref']) != saved['ref']
                        or thaw_json(coverage['ranges']) != ([] if not saved['count'] else [[0, saved['count']]])):
                    raise DataflowError('FENCED', 'Finite completion differs from its saved original producer material')
                produced = next((value['coverage'] for value in producer['outputs'] if value['stream'] == stream), ())
                if direction == 'inputs':
                    consumed = next((value for value in facts[occurrence]['inputs'] if value['stream'] == stream), None)
                    if ((() if consumed is None else consumed['completed']) != produced
                            or consumed is not None and consumed['pending']):
                        raise DataflowError('FENCED', 'Finite completion differs from its absorbed original input')

