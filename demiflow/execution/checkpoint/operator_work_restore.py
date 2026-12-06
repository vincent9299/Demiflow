"""Authenticate independently confirmed heads before original work dispatch."""
from ..contracts.dataflow import ArtifactRef, thaw_json
from ..contracts.dataflow_errors import DataflowError
from ..contracts.operator_restore import (PAGED_SCHEMA, PAGED_MEDIA, ROUTED_SCHEMA, ROUTED_MEDIA,
    decode_operator_restore, work_units, BIRTH_SCHEMA, BIRTH_MEDIA, operator_restore_owner)
from ..contracts.recovery_contract import document


def retire_previous_operator_restore(action, *, ledger, store, deadline, workspace):
    """Retire fenced-out dispatch custody after 03 has isolated old users.

    Read the original typed root before asking 15 to release its authenticated
    owner. Current-attempt and other-action material remains untouched.
    """
    from .operator_validation import _read_value
    ledger.retire_previous_selection(deadline=deadline)
    for owner, reference in ledger.restore_carriers(deadline=deadline):
        value = _read_value(reference, store=store, bounds=ledger.bounds,
            decoder=decode_operator_restore, workspace=workspace)
        if (value['run_id'] != action.context.ref.run_id or value['action_id'] != action.action_id
                or value['attempt'] >= action.context.attempt):
            continue
        with workspace.holding(value):
            ledger.retire_previous_restore(value, reference=reference, owner=owner, deadline=deadline)


def prepare_operator_work_restore(action, *, physical, graph, work, ledger, store, owner, deadline, workspace,
                                  selection, register_carrier, dispatch_birth=None, recover_demand=False):
    """Pin selected original material and transfer it to one dispatch carrier.

    Old execution must already have physically exited. Each unit contributes
    its own current version; there is no shared cut/version. Both pending and
    completed inputs are excluded from original-output replay.
    """
    from ..contracts.dataflow_codec import wire_digest
    from .operator_validation import validate_selected_operator_manifest
    from .operator_replay_index import build_replay_index
    units = work_units(physical, work, run_id=action.context.ref.run_id,
        action_id=action.action_id, bounds=ledger.bounds)
    from ..contracts.operator_routes import (incoming_units, input_stream, confirmed_output_prefix,
        operator_route_targets, operator_route_producers)
    foreign = incoming_units(physical, work, run_id=action.context.ref.run_id,
        action_id=action.action_id, bounds=ledger.bounds)
    all_units = {**units, **foreign}
    selected, heads, replay, routes, demands = {}, {}, [], [], []
    with selection:
        # Original Driver writer, fixed to this selection. The borrowed view
        # opens no FD; ending selection retires settled staging, while the typed
        # dispatch closure keeps every required page alive. Cold preparations
        # use the same purpose even before a physical birth is assigned.
        store = store.for_operator_restore(owner)
        for unit_id, unit in all_units.items():
            member = ledger.selected_head(unit_id, owner=owner)
            if member is None:
                member = dict(unit=thaw_json(unit), version=0, issued_version=0, reference=None)
            if member['unit'] != unit:
                raise DataflowError('FENCED', 'Selected head changed its original work unit')
            selected[unit_id] = member
            with workspace.holding((selected, heads, demands)):
                head = selection.head(unit_id)
                if head is not None:
                    reference = ArtifactRef(**member['reference'])
                    with workspace.holding(head):
                        checked = validate_selected_operator_manifest(reference, selection=selection,
                            unit_spec=physical.operator_checkpoint['units'][unit['occurrence_id']],
                            node=ledger.nodes[unit['occurrence_id']], workspace=workspace)
                    if checked != head:
                        raise DataflowError('CORRUPT_ARTIFACT', 'Selected operator material changed during verification')
                    heads[unit_id] = head
                    del checked
                    if recover_demand and unit_id in units and 'demand' in head['state_refs']:
                        from .operator_validation import _read_value
                        from ..contracts.operator_demand import decode_operator_demand
                        from ..contracts.operator_runtime import decode_operator_runtime
                        with workspace.holding(demands):
                            runtime = _read_value(ArtifactRef(**head['state_refs']['runtime']), store=store,
                                bounds=ledger.bounds, decoder=decode_operator_runtime, workspace=workspace)
                            with workspace.holding(runtime):
                                proof = _read_value(ArtifactRef(**head['state_refs']['demand']), store=store,
                                    bounds=ledger.bounds, decoder=decode_operator_demand, workspace=workspace)
                            demands.append(dict(closed_inputs=runtime['closed_inputs'], proof=proof))
                            del runtime, proof
        by_occurrence = {}
        for key, unit in all_units.items():
            by_occurrence.setdefault(unit['occurrence_id'], []).append((key, unit))
        own_keys = {unit['occurrence_id']: key for key, unit in units.items()}
        own_occurrences = {unit['occurrence_id'] for unit in units.values()}
        exchanges = {spec.edge_id: spec for spec in physical.exchanges}
        with workspace.holding((selected, heads, demands)):
            for edge in graph.edges:
                consumer = own_keys.get(edge.consumer)
                spec = exchanges.get(edge.edge_id)
                if edge.producer in own_occurrences and edge.consumer not in own_occurrences:
                    head = heads.get(own_keys[edge.producer])
                    if head is not None:
                        from .operator_validation import _read_value
                        from ..contracts.operator_runtime import decode_operator_runtime
                        runtime = _read_value(ArtifactRef(**head['state_refs']['runtime']), store=store,
                            bounds=ledger.bounds, decoder=decode_operator_runtime, workspace=workspace)
                        if spec.mode == 'finite_sealed' and spec.edge_id in runtime['emitted_eoi']:
                            from .operator_finite import read_finite_spool
                            from ..contracts.recovery_contract import identity
                            from ..contracts.dataflow import ProducerCompletion
                            saved = read_finite_spool(ArtifactRef(**head['state_refs'][identity(
                                ['finite-spool', spec.channel_id])]), store=store, bounds=ledger.bounds, workspace=workspace)
                            routes.append(dict(channel_id=spec.channel_id, finite=ProducerCompletion(
                                partition_id=work.partition_id, generation=spec.route_epoch, status='succeeded',
                                manifest_ref=ArtifactRef(**saved['ref']), last_sequence=saved['count'] - 1)))
                        for target in (() if spec.mode == 'finite_sealed' else operator_route_targets(spec, work.partition_id)):
                            stream = input_stream(physical, edge, spec, run_id=action.context.ref.run_id,
                                action_id=action.action_id, partition=target,
                                producer_partition=work.partition_id, bounds=ledger.bounds)
                            through, finished = confirmed_output_prefix(head, runtime, stream, bounds=ledger.bounds)
                            routes.append(dict(stream=stream, producer_partition=work.partition_id,
                                through=through, finished=finished))
                        del runtime
                if edge.consumer not in own_occurrences:
                    continue
                if spec is not None and spec.mode == 'finite_sealed':
                    continue  # Borrow the original fixed sealed port; never replay it as incremental input.
                producers = by_occurrence.get(edge.producer)
                if not producers:
                    raise DataflowError('FENCED', 'Independent restore omitted an original input producer')
                consumer_head = heads.get(consumer)
                if (consumer_head is not None and consumer_head['completion'] is not None
                        and consumer_head['completion']['reason'] == 'demand_satisfied'):
                    continue  # Confirmed withdrawal is not fabricated input absorption.
                for producer, producer_unit in producers:
                    if (edge.producer not in own_occurrences
                            and producer_unit['partition_id'] not in operator_route_producers(spec, work.partition_id)):
                        continue  # Another input edge may select additional members of this stage.
                    stream = (dict(producer_unit_id=producer, edge_id=edge.edge_id, output_port=edge.output_port,
                                  target_partition=work.partition_id, route_epoch=0) if edge.producer in own_occurrences
                        else input_stream(physical, edge, spec, run_id=action.context.ref.run_id,
                            action_id=action.action_id, partition=work.partition_id, bounds=ledger.bounds,
                            producer_partition=producer_unit['partition_id']))
                    represented = () if consumer_head is None else next((item['represented']
                        for item in consumer_head['inputs'] if item['stream'] == stream), ())
                    with workspace.holding(replay):
                        index = build_replay_index(selection, stream=stream, represented=represented,
                            store=store, workspace=workspace)
                        if index['roots']:
                            replay.append(index)
            value = decode_operator_restore(dict(schema=BIRTH_SCHEMA if dispatch_birth is not None else ROUTED_SCHEMA if foreign else PAGED_SCHEMA, run_id=action.context.ref.run_id,
                action_id=action.action_id, attempt=action.context.attempt, fence=action.context.fence,
                plan_id=physical.plan_id, plan_revision=physical.plan_revision, work_id=work.work_id,
                work_digest=wire_digest(work, 'PartitionWork', ledger.bounds),
                units={key: selected[key] for key in units}, replay=thaw_json(tuple(replay)),
                **({'upstream': {key: selected[key] for key in foreign}} if foreign or dispatch_birth is not None else {}),
                **({'dispatch_birth': dispatch_birth} if dispatch_birth is not None else {})), bounds=ledger.bounds)
            if operator_restore_owner(value) != owner:
                raise DataflowError('FENCED', 'Dispatch carrier changed its original pin owner')
            with workspace.holding(value):
                raw = document(thaw_json(value), ledger.bounds.max_control_bytes)
                reference = store.put(iter((raw,)), max_bytes=len(raw), media_type=BIRTH_MEDIA if dispatch_birth is not None else ROUTED_MEDIA if foreign else PAGED_MEDIA)
                register_carrier(reference)
                # The original dispatch owner is registered before the caller
                # releases selection pins. A lost retain reply keeps its root
                # in the same original store's owner ledger for exit cleanup.
                from dataclasses import asdict
                from ..contracts.recovery_contract import identity
                ledger.journal.retain_artifact_closure(ledger.fence, reference, owner=owner,
                    operation_id=identity(['operator-restore-carrier-v1', ledger.fence, owner, asdict(reference)]),
                    bounds=ledger.bounds, workspace_bytes=workspace.capacity - workspace.retained)
        prefixes = tuple((ledger.nodes[head['candidate']['unit']['occurrence_id']].kernel.configuration.get(
            'sink_id', ledger.nodes[head['candidate']['unit']['occurrence_id']].kernel.kind),
            ArtifactRef(**head['state_refs']['terminal'])) for key, head in heads.items() if key in units and 'terminal' in head['state_refs'])
    return reference, prefixes, routes, demands
