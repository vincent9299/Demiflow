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


def confirmed_finite_input(reference, *, spec, producer_stage, target, action, ledger, store, workspace):
    """Prove a whole target's exact original seal from each producer's final head.

    This read uses the caller's existing serial O grant. Final heads cannot
    advance, and the writer's original work input already retains the seal;
    no capture request, common version or additional publication is created.
    """
    from ..contracts.operator_routes import route_unit, operator_finite_outputs
    from ..contracts.operator_checkpoint import operator_unit_id
    from ..exchange.dataflow_channels import finite_scope_members
    from ..storage.gc import validate_material_closure
    from .operator_validation import _runtime
    physical, graph, bounds = ledger.physical, ledger.graph, ledger.bounds
    edge = next((edge for edge in graph.edges if edge.edge_id == spec.edge_id), None)
    if (spec.mode != 'finite_sealed' or spec not in physical.exchanges or edge is None
            or not any(stage.stage_id == producer_stage and edge.producer in stage.occurrences
                       for stage in physical.stages)):
        raise DataflowError('FENCED', 'Whole publication changed its original finite producer')
    key = next(key for key, value in operator_finite_outputs(physical, graph, edge.producer).items()
               if value == spec)
    members = finite_scope_members(reference, spec, target=target, store=store,
                                   bounds=bounds, frame_call=workspace.frame_call)
    if {member['partition_id'] for member in members} != set(spec.producer_partitions):
        return False
    with workspace.holding(members):
        for member in members:
            unit = route_unit(physical, edge.producer, member['partition_id'],
                run_id=ledger.run['run_id'], action_id=ledger.action_id, bounds=bounds)
            with workspace.holding(unit):
                head = ledger.head(operator_unit_id(unit, bounds=bounds), workspace=workspace)
            if head is None or head['completion'] is None or head['candidate']['unit'] != unit:
                return False
            del unit
            with workspace.holding(head):
                runtime = _runtime(head, store=store,
                    bounds=bounds, workspace=workspace)
                with workspace.holding(runtime):
                    if spec.edge_id not in runtime['emitted_eoi']:
                        return False
                    saved = read_finite_spool(ArtifactRef(**head['state_refs'][key]), store=store,
                                             bounds=bounds, workspace=workspace)
                    with workspace.holding(saved):
                        if (saved['ref'] != member['manifest_ref'] or saved['count'] - 1 != member['last_sequence']):
                            return False
                del runtime, saved
            del head
        validate_material_closure(action.context, bounds, (reference,))
    return True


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
    """Match original material ranges and authorized tails to final local facts."""
    from ..contracts.operator_routes import input_stream, operator_finite_outputs
    from ..contracts.dataflow import thaw_json
    edge = next(edge for edge in graph.edges if edge.edge_id == spec.edge_id)
    bounds = ledger.bounds
    if any(exact['prefix'][name] for name in ('inputs', 'outputs')):
        raise DataflowError('FENCED', 'Independent finite completion requires its original full material range')
    from ..exchange.finite_unused import decode_unused_inputs
    unused = decode_unused_inputs(exact.get('unused_inputs', ()), inputs=exact['inputs'], bounds=bounds)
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
                tail = next((value for value in unused if value['stream'] == original), None) if direction == 'inputs' else None
                end = saved['count'] if tail is None else tail['coverage']['ranges'][0][0]
                if (coverage['kind'] != 'finite' or thaw_json(coverage['manifest_ref']) != saved['ref']
                        or thaw_json(coverage['ranges']) != ([] if not end else [[0, end]])
                        or tail is not None and tail['coverage']['ranges'][0][1] != saved['count']):
                    raise DataflowError('FENCED', 'Finite completion differs from its saved original producer material')
                produced = next((value['coverage'] for value in producer['outputs'] if value['stream'] == stream), ())
                if direction == 'inputs':
                    fact = facts[occurrence]
                    consumed = next((value for value in fact['inputs'] if value['stream'] == stream), None)
                    if tail is not None:
                        # The original WorkCompletion parser already binds
                        # this unused suffix to its authenticated physical
                        # stop. Require the independently confirmed local stop
                        # as well; unused material never becomes completed input.
                        if (fact['completion']['reason'] != 'demand_satisfied'
                                or spec.edge_id not in fact['runtime']['closed_inputs']):
                            raise DataflowError('FENCED', 'Finite unused input lacks its confirmed local stop')
                        from ..exchange.finite_boundary import confirmed_finite_prefix_rows
                        count = confirmed_finite_prefix_rows(spec=spec,
                            producer_partition=original['producer_partition'],
                            target_partition=original['target_partition'], manifest_ref=ArtifactRef(**saved['ref']),
                            total_frames=saved['count'], position=end, store=store, bounds=bounds,
                            frame_call=workspace.frame_call)
                        represented = () if consumed is None else consumed['represented']
                        represented_end = represented[-1][1] if represented else 0
                        produced_end = produced[-1][1] if produced else 0
                        if (represented != (() if not represented_end else ((0, represented_end),))
                                or not count <= represented_end <= produced_end
                                or consumed is not None and any(stop > count for _, stop in consumed['completed'])):
                            raise DataflowError('FENCED', 'Finite unused suffix changes its saved input progress')
                    elif ((() if consumed is None else consumed['completed']) != produced
                            or consumed is not None and consumed['pending']):
                        raise DataflowError('FENCED', 'Finite completion differs from its absorbed original input')

