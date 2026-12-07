"""Install independently selected state on the original granted Worker work."""
from ..contracts.dataflow import ArtifactRef, SourceCursor, thaw_json
from ..contracts.dataflow_errors import DataflowError
from ..contracts.operator_checkpoint import decode_operator_manifest, inline_operator_runtime
from ..contracts.operator_restore import validate_operator_restore
from ..contracts.operator_runtime import decode_operator_runtime, validate_operator_runtime_head
from ..contracts.record_codec import metadata_bytes, raw_workspace


def install(executor, reference, *, work):
    """Read only the exact work-bound carrier, before starting business code."""
    if executor._operator_restore is not None or executor._physical.operator_checkpoint is None:
        raise DataflowError('FENCED', 'Independent restore cannot replace installed original work')
    bounds, workspace, store = executor._services.bounds, executor._frame_workspace, executor._services.store
    heads, runtimes, cursors, states, upstream = {}, {}, {}, {}, {}
    demands = {}
    carrier = None
    from ..contracts.operator_checkpoint_spec import RESTORE_SCHEMAS
    spec = executor._physical.operator_checkpoint
    metadata_limit = restore_peak = None
    if spec.get('schema') in RESTORE_SCHEMAS:
        limits = [unit['limits'] for unit in spec['units'].values() if unit['stage_id'] == work.stage_id]
        metadata_limit = sum(value['restore_metadata_bytes'] for value in limits)
        restore_peak = metadata_limit + max(max(value['restore_workspace_bytes'] for value in limits),
            sum(value['restore_carrier_workspace_bytes'] for value in limits))

    def admit(size):
        if restore_peak is not None and size > restore_peak:
            raise DataflowError('BUDGET_EXCEEDED', 'Cold restore exceeds its sealed original codec window')
        workspace.claim('business', size)

    def read(ref, decoder):
        with workspace.business_scope():
            retained = metadata_bytes((carrier, heads, runtimes, cursors, states, upstream, demands))
            # The store iterator, joined byte string and caller may coexist.
            # Admit these raw copies before the first physical read; the
            # following typed-codec claim separately covers decoded copies.
            admit(retained + 3 * ref.size_bytes + 4096)
            raw = b''.join(store.read(ref, max_bytes=min(bounds.max_state_bytes, bounds.max_control_bytes)))
            admit(retained + 6 * raw_workspace(raw, typed=False))
            return decoder(raw)

    def read_runtime(head):
        if 'runtime' not in head:
            return read(ArtifactRef(**head['state_refs']['runtime']),
                lambda raw: decode_operator_runtime(raw, bounds=bounds))
        with workspace.business_scope():
            retained = metadata_bytes((carrier, heads, runtimes, cursors, states, upstream, demands))
            admit(retained + 6 * metadata_bytes(head['runtime']) + 4096)
            return inline_operator_runtime(head, bounds=bounds)
    carrier = read(reference, lambda raw: validate_operator_restore(raw, assignment=executor.assignment,
        physical=executor._physical, graph=executor._graph, work=work, bounds=bounds))
    from ..contracts.operator_restore import MEDIA_TYPES, SCHEMAS
    if reference.media_type != MEDIA_TYPES[SCHEMAS.index(carrier['schema'])]:
        raise DataflowError('FENCED', 'Selected carrier changed its material format version')
    for unit_id, selected in carrier['units'].items():
        if selected['reference'] is None:
            continue
        head = read(ArtifactRef(**selected['reference']), lambda raw: decode_operator_manifest(raw, bounds=bounds))
        unit = selected['unit']
        if (head['candidate']['unit'] != unit or head['candidate']['version'] != selected['version']
                or head['candidate']['origin']['work_id'] != work.work_id):
            raise DataflowError('FENCED', 'Selected state differs from its original independent head')
        occurrence = unit['occurrence_id']
        if occurrence in heads:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Independent restore needs its multi-split adapter')
        heads[occurrence] = head
        runtime = read_runtime(head)
        validate_operator_runtime_head(runtime, head, bounds=bounds)
        runtimes[occurrence] = runtime
        if 'demand' in head['state_refs']:
            from ..contracts.operator_demand import decode_operator_demand
            demand = read(ArtifactRef(**head['state_refs']['demand']),
                lambda raw: decode_operator_demand(raw, bounds=bounds))
            if demand['candidate'] != head['candidate']:
                raise DataflowError('FENCED', 'Restored demand changed its original selected head')
            demands[occurrence] = demand
        if 'kernel' in head:
            states[occurrence] = ArtifactRef(**selected['reference'])
        elif 'kernel' in head['state_refs']:
            states[occurrence] = ArtifactRef(**head['state_refs']['kernel'])
        from ..contracts.operator_routes import operator_finite_outputs
        for key in operator_finite_outputs(executor._physical, executor._graph, occurrence):
            states[key] = ArtifactRef(**head['state_refs'][key])
        if head['source_cursor'] is not None:
            raw = thaw_json(head['source_cursor'])
            raw['lease_ref'] = None if raw['lease_ref'] is None else ArtifactRef(**raw['lease_ref'])
            raw['pending_refs'] = tuple(ArtifactRef(**ref) for ref in raw['pending_refs'])
            cursor = SourceCursor(**raw)
            cursors[cursor.split_id] = cursor
    from ..contracts.shared_actor_groups import validate_shared_heads
    validate_shared_heads(heads, groups=(group for group in spec.get('groups', ())
        if spec['units'][group[0]]['stage_id'] == work.stage_id))
    from ..contracts.operator_routes import input_stream, confirmed_output_prefix, operator_route_producers
    from ..contracts.dataflow_codec import compute_whole_work_id
    for unit_id, selected in carrier.get('upstream', {}).items():
        unit, head, runtime = selected['unit'], None, None
        if selected['reference'] is not None:
            head = read(ArtifactRef(**selected['reference']), lambda raw: decode_operator_manifest(raw, bounds=bounds))
            stage = spec['units'][unit['occurrence_id']]['stage_id']
            original_work = compute_whole_work_id(executor.assignment.action_id, executor._physical.plan_revision,
                stage, unit['partition_id'])
            if (head['candidate']['unit'] != unit or head['candidate']['version'] != selected['version']
                    or head['candidate']['origin']['work_id'] != original_work):
                raise DataflowError('FENCED', 'Foreign input changed its independently selected original head')
            # Keep the foreign head charged beside its runtime decoder; only
            # fixed route facts survive installation, never its kernel image.
            upstream[unit_id] = head
            runtime = read_runtime(head)
            del upstream[unit_id]
        for edge in executor._graph.edges:
            exchange = next((value for value in executor._input_specs if value.edge_id == edge.edge_id), None)
            if edge.producer != unit['occurrence_id'] or exchange is None:
                continue
            if unit['partition_id'] not in operator_route_producers(exchange, work.partition_id):
                continue  # This head belongs to another original input edge of the same work.
            stream = input_stream(executor._physical, edge, exchange, run_id=executor.assignment.run_id,
                action_id=executor.assignment.action_id, partition=work.partition_id, bounds=bounds,
                producer_partition=unit['partition_id'])
            through, finished = (0, False) if head is None else confirmed_output_prefix(
                head, runtime, stream, bounds=bounds)
            upstream[(edge.edge_id, unit['partition_id'])] = dict(stream=stream, producer_partition=unit['partition_id'],
                through=through, finished=finished)
        del head, runtime
    held = metadata_bytes((carrier, heads, runtimes, cursors, states, upstream, demands)) + 4096
    if metadata_limit is not None and held > metadata_limit:
        raise DataflowError('BUDGET_EXCEEDED', 'Selected metadata exceeds its sealed original restore window')
    if not workspace.hold_queue(held):
        raise DataflowError('RESOURCE_INFEASIBLE', 'Selected operator state exceeds its original Worker workspace')
    executor._operator_restore = dict(carrier=carrier, heads=heads, runtimes=runtimes, upstream=upstream, demands=demands)
    executor._operator_restore_bytes = held
    executor._restored_cursors, executor._restored_states = cursors, states


def release(executor):
    """Drop restore descriptions only after original work users really exit."""
    if executor._operator_restore_bytes:
        executor._frame_workspace.release_queue(executor._operator_restore_bytes)
    executor._operator_restore_bytes = 0
    executor._operator_restore = None


def restore_runtime(owner, runner):
    """Install each unit's own runner facts; replay precedes new production."""
    if owner.restore is None:
        return
    prefix = dict(inputs=[], outputs=[], output_positions=[])
    for occurrence, runtime in owner.restore['runtimes'].items():
        demand = owner.restore.get('demands', {}).get(occurrence)
        if demand is not None and demand['outputs'] is not None:
            for edge in runner._outgoing.get(occurrence, ()):
                if edge.consumer not in owner.units and edge.edge_id in runtime['closed_outputs']:
                    owner.retain_output_demand(edge.edge_id, demand['outputs'])
        if runtime['closed_inputs'] or runtime['closed_outputs']:
            head = owner.restore['heads'][occurrence]
            if ('demand' not in head['state_refs'] and (head['completion'] is None
                    or head['completion']['reason'] != 'demand_satisfied')):
                raise DataflowError('FENCED', 'Restored closed ports lack confirmed original demand')
            runner._closed_inputs.update(runtime['closed_inputs'])
            runner._closed_outputs.update(runtime['closed_outputs'])
            node = owner.executor._node_specs[occurrence]
            if node.kernel.kind == 'LimitOp' and runtime['metrics']['rows_output'] == node.kernel.configuration['limit']:
                # The original report/authorization path binds the new work
                # epoch. Historical saved authority is never resent as a
                # command or rewritten to pretend it came from this attempt.
                if not hasattr(runner, '_local_satisfaction_pending'):
                    runner._local_satisfaction_pending = set()
                runner._local_satisfaction_pending.add(occurrence)
        if runtime['finished']:
            runner._finished.add(occurrence)
            runner._finished_splits.update(split.split_id for split in runner._source_splits
                                           if split.source_id == occurrence)
        runner._metrics[occurrence].update({name: runtime['metrics'][name]
                                           for name in runner._metrics[occurrence]})
        runner._dirty_metrics.add(occurrence)
        runner._finished_inputs.update(tuple(value) for value in runtime['input_eoi'])
        runner._drained_inputs.update(tuple(value) for value in runtime['input_drained'])
        runner._finished_ports.update(runtime['finished_ports'])
        runner._emitted_eoi.update(runtime['emitted_eoi'])
        for edge in runner._outgoing.get(occurrence, ()):
            if edge.consumer in owner.units:
                continue
            spec = runner._exchange[edge.edge_id]
            if edge.edge_id in runtime['closed_outputs'] and edge.edge_id not in runtime['emitted_eoi']:
                runner.e._channels.mark_output_stopped(spec.channel_id, runner.partition)
            from ..contracts.operator_routes import (input_stream, confirmed_output_prefix, operator_route_targets,
                                                     validate_operator_output_counts)
            issued = validate_operator_output_counts(owner.restore['heads'][occurrence]['outputs'], runtime,
                edge=edge, spec=spec, partition=runner.partition, bounds=owner.bounds)
            runner.e._channels.routing.restore_operator_prefix(spec.channel_id, issued)
            for target in operator_route_targets(spec, runner.partition):
                stream = input_stream(owner.executor._physical, edge, spec, run_id=owner.assignment.run_id,
                    action_id=owner.assignment.action_id, partition=target, bounds=owner.bounds,
                    producer_partition=runner.partition)
                through, _ = confirmed_output_prefix(owner.restore['heads'][occurrence], runtime, stream, bounds=owner.bounds)
                if through and spec.mode != 'finite_sealed':
                    runner._transport_tails[(edge.edge_id, target)] = through - 1
                    prefix['outputs'].append(dict(stream=dict(kind='edge', edge_id=edge.edge_id,
                        producer_partition=runner.partition, target_partition=target,
                        route_epoch=spec.route_epoch), through_route=through, rows=through))
        remote_ports = {edge.output_port for edge in runner._outgoing.get(occurrence, ())
                        if edge.consumer not in owner.units}
        prefix['output_positions'].extend(dict(occurrence_id=occurrence, partition_id=runner.partition,
            output_port=port, end_output=through) for port, through in runtime['output_positions'].items()
            if through and port in remote_ports)
    from ..contracts.local_boundary import checkpoint_stream_id
    prefix['outputs'].sort(key=lambda item: checkpoint_stream_id(item['stream']))
    prefix['output_positions'].sort(key=lambda item: (item['occurrence_id'], item['partition_id'], item['output_port']))
    runner.install_checkpoint_prefix(prefix)
    runner._operator_replay = OperatorWorkReplay(owner, runner)


def completion_prefix(runner):
    """Project final confirmed units through the original whole-work codec."""
    owner = getattr(runner.e, '_operator_checkpoint_work', None)
    if owner is None:
        return
    if not owner.finalized():
        raise DataflowError('CAPACITY_PENDING', 'Whole completion awaits original final unit confirmations')
    from ..contracts.operator_routes import operator_work_prefix
    facts = {}
    for occurrence, unit in owner.units.items():
        with unit.slot.lock:
            facts[occurrence] = dict(unit=unit.slot.unit, inputs=unit.capture_inputs(),
                outputs=owner.snapshots[occurrence].previous, runtime=runner.capture_operator_runtime(occurrence),
                completion=owner._completion(occurrence))
    prefix = operator_work_prefix(facts, physical=owner.executor._physical, graph=owner.executor._graph,
        work=owner.work, bounds=owner.bounds)
    runner.install_checkpoint_prefix(prefix)


class OperatorWorkReplay:
    """Read saved outputs in DAG order without invoking their producers."""

    def __init__(self, owner, runner):
        self.owner, self.runner = owner, runner
        self.reader = None
        self.index = None
        self.iterator = self._iterate()
        self.closed = False

    @property
    def retained_bytes(self):
        """Keep the actual original segment reader in the business workspace."""
        return (4096 + (0 if self.reader is None else self.reader.retained_bytes)
                + (0 if self.index is None else self.index.retained_bytes))

    def _frame_call(self, function, *args, retained=0, **kwargs):
        return self.runner._frame_call(function, *args, _frame_retained=retained, **kwargs)

    def _activate(self, occurrence):
        # Downstream's saved original outputs have already been delivered by
        # the reverse DAG traversal. Its pending calls may now produce their
        # remaining results before a replayed input or EOI enters that kernel.
        unit = self.owner.units[occurrence]
        if unit.slot.final:
            return  # Final demand cannot reactivate a withdrawn paid call.
        calls = getattr(unit.kernel, '_calls', None)
        if calls is not None and calls._deferred_restore is not None:
            # step() already owns the original business workspace. Activation
            # uses the kernel's admitted invocation window, not a Record codec
            # callback; keep its pending-membership mutation under this unit.
            with unit.slot.mutation():
                calls.activate_restored()

    def _iterate(self):
        from ..exchange.operator_replay import OperatorReplay
        graph, restore = self.owner.executor._graph, self.owner.restore
        edges = {edge.edge_id: edge for edge in graph.edges}
        # Old output from a downstream producer must be delivered before new
        # computation can emit its next ordinal. This is startup replay order,
        # not a running capture order or a common checkpoint boundary.
        ranks, remaining = {}, {node.occurrence_id for node in graph.nodes}
        while remaining:
            ready = [occ for occ in remaining if all(edge.producer in ranks
                     for edge in graph.edges if edge.consumer == occ)]
            if not ready:
                raise DataflowError('CORRUPT_ARTIFACT', 'Independent replay has no sealed acyclic order')
            for occ in ready:
                ranks[occ] = max((ranks[edge.producer] + 1 for edge in graph.edges
                                  if edge.consumer == occ), default=0)
            remaining.difference_update(ready)
        from ..contracts.operator_restore import SCHEMA
        paged = restore['carrier']['schema'] != SCHEMA
        entries = sorted(restore['carrier']['replay'], key=lambda item: (
            -ranks[edges[item['stream']['edge_id']].producer], item['stream']['edge_id'],
            0 if paged else item['missing'][0][0]))
        for item in self._entries(entries, paged=paged):
            edge = edges[item['stream']['edge_id']]
            head = restore['heads'].get(edge.consumer)
            represented = () if head is None else next((entry['represented'] for entry in head['inputs']
                if entry['stream'] == item['stream']), ())
            if edge.consumer in self.runner._finished:
                if head is None or head['completion'] is None:
                    # Replaying an unfinished Limit can satisfy its demand
                    # before this producer's saved suffix ends. Leave that
                    # suffix unrepresented and use the original stop path.
                    continue
                raise DataflowError('CORRUPT_ARTIFACT',
                    f'Completed consumer {edge.consumer} still requires original replay on {edge.edge_id}; '
                    f'missing={item["missing"]}, completion={None if head is None else head["completion"]}')
            self._activate(edge.consumer)
            self.reader = OperatorReplay(item['descriptor'], stream=item['stream'], represented=represented,
                selected=item['missing'], store=self.runner.services.store, bounds=self.runner.bounds,
                frame_call=self._frame_call)
            try:
                for record, ordinal in self.reader:
                    yield from self.runner._push_steps(edge.consumer, edge.input_port, record,
                                                       input_position=(item['stream'], ordinal))
                    del record
                    yield 1
                    if edge.consumer in self.runner._finished:
                        break  # Do not read the now-unused saved suffix.
            finally:
                self.reader.close()
                self.reader = None
            del item
        for occurrence in sorted(self.owner.units, key=lambda key: -ranks[key]):
            self._activate(occurrence)
        for edge in graph.edges:
            if edge.consumer in self.owner.units and edge.producer in self.runner._finished:
                self._activate(edge.consumer)
                self.runner._edge_eoi(edge.edge_id, self.runner.partition)
        # Original transport resumes after this local replay has really
        # consumed (or restored pending membership for) the selected prefix.
        for (edge_id, _), fact in restore.get('upstream', {}).items():
            if self.runner._exchange[edge_id].mode == 'finite_sealed':
                continue  # The original fixed seal adopts its own ports and EOI.
            self.runner._memory_frontiers.setdefault(edge_id, {})[fact['producer_partition']] = fact['through'] - 1
            if fact['finished']:
                self.runner._edge_eoi(edge_id, fact['producer_partition'])
        # A selected consumer may already be finished before the driver's
        # replayed EOI reaches its new mailbox. Restore its authenticated
        # channel fact after the selected input replay has actually ended.
        # Merely restoring _finished_inputs leaves ChannelSetState empty and
        # can make natural completion race that redundant control message.
        incoming = {spec.edge_id for spec in self.owner.executor._input_specs}
        for runtime in restore['runtimes'].values():
            for edge_id, producer in runtime['input_eoi']:
                if edge_id in incoming:
                    self.runner._edge_eoi(edge_id, producer)

    def _entries(self, entries, *, paged):
        if not paged:
            yield from entries
            return
        from ..exchange.operator_replay_index import OperatorReplayIndex
        limits = self.owner.templates
        window = max((unit['limits'].get('restore_workspace_bytes', 0) for unit in limits.values()), default=0) or None
        for item in entries:
            self.index = OperatorReplayIndex(item, store=self.runner.services.store, bounds=self.runner.bounds,
                                             frame_call=self._frame_call, workspace_bytes=window)
            try:
                yield from self.index
            finally:
                self.index.close()
                self.index = None

    def step(self):
        """Advance the existing business loop while the control pump stays live."""
        if self.closed:
            return None
        try:
            return next(self.iterator)
        except StopIteration:
            self.close()
            return None

    def close(self):
        """Close the original suspended graph and reader before their owner exits."""
        if not self.closed:
            self.iterator.close()
            if self.reader is not None:
                self.reader.close()
                self.reader = None
            if self.index is not None:
                self.index.close()
                self.index = None
            self.closed = True
