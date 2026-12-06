"""Install independently selected state on the original granted Worker work."""
from ..contracts.dataflow import ArtifactRef, SourceCursor, thaw_json
from ..contracts.dataflow_errors import DataflowError
from ..contracts.operator_checkpoint import decode_operator_manifest
from ..contracts.operator_restore import validate_operator_restore
from ..contracts.operator_runtime import decode_operator_runtime, validate_operator_runtime_head
from ..contracts.record_codec import metadata_bytes, raw_workspace


def install(executor, reference, *, work):
    """Read only the exact work-bound carrier, before starting business code."""
    if executor._operator_restore is not None or executor._physical.operator_checkpoint is None:
        raise DataflowError('FENCED', 'Independent restore cannot replace installed original work')
    bounds, workspace, store = executor._services.bounds, executor._frame_workspace, executor._services.store
    heads, runtimes, cursors, states = {}, {}, {}, {}
    carrier = None
    from ..contracts.operator_checkpoint_spec import SCHEMA as PROOF_SCHEMA
    spec = executor._physical.operator_checkpoint
    metadata_limit = restore_peak = None
    if spec.get('schema') == PROOF_SCHEMA:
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
            retained = metadata_bytes((carrier, heads, runtimes, cursors, states))
            # The store iterator, joined byte string and caller may coexist.
            # Admit these raw copies before the first physical read; the
            # following typed-codec claim separately covers decoded copies.
            admit(retained + 3 * ref.size_bytes + 4096)
            raw = b''.join(store.read(ref, max_bytes=min(bounds.max_state_bytes, bounds.max_control_bytes)))
            admit(retained + 6 * raw_workspace(raw, typed=False))
            return decoder(raw)
    carrier = read(reference, lambda raw: validate_operator_restore(raw, assignment=executor.assignment,
        physical=executor._physical, work=work, bounds=bounds))
    from ..contracts.operator_restore import MEDIA_TYPES, SCHEMA
    if reference.media_type != MEDIA_TYPES[0 if carrier['schema'] == SCHEMA else 1]:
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
        runtime = read(ArtifactRef(**head['state_refs']['runtime']),
            lambda raw: decode_operator_runtime(raw, bounds=bounds))
        validate_operator_runtime_head(runtime, head, bounds=bounds)
        runtimes[occurrence] = runtime
        if 'kernel' in head['state_refs']:
            states[occurrence] = ArtifactRef(**head['state_refs']['kernel'])
        if head['source_cursor'] is not None:
            raw = thaw_json(head['source_cursor'])
            raw['lease_ref'] = None if raw['lease_ref'] is None else ArtifactRef(**raw['lease_ref'])
            raw['pending_refs'] = tuple(ArtifactRef(**ref) for ref in raw['pending_refs'])
            cursor = SourceCursor(**raw)
            cursors[cursor.split_id] = cursor
    held = metadata_bytes((carrier, heads, runtimes, cursors, states)) + 4096
    if metadata_limit is not None and held > metadata_limit:
        raise DataflowError('BUDGET_EXCEEDED', 'Selected metadata exceeds its sealed original restore window')
    if not workspace.hold_queue(held):
        raise DataflowError('RESOURCE_INFEASIBLE', 'Selected operator state exceeds its original Worker workspace')
    executor._operator_restore = dict(carrier=carrier, heads=heads, runtimes=runtimes)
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
    for occurrence, runtime in owner.restore['runtimes'].items():
        if runtime['closed_inputs'] or runtime['closed_outputs']:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Independent demand recovery requires its original evidence adapter')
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
    runner._operator_replay = OperatorWorkReplay(owner, runner)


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
        calls = getattr(unit.kernel, '_calls', None)
        if calls is not None and calls._deferred_restore is not None:
            self._frame_call(calls.activate_restored)

    def _iterate(self):
        from ..exchange.operator_replay import OperatorReplay
        graph, restore = self.owner.executor._graph, self.owner.restore
        edges = {edge.edge_id: edge for edge in graph.edges}
        # Old output from a downstream producer must be delivered before new
        # computation can emit its next ordinal. This is startup replay order,
        # not a running capture order or a common checkpoint boundary.
        ranks, remaining = {}, set(self.owner.units)
        while remaining:
            ready = [occ for occ in remaining if all(edge.producer in ranks
                     for edge in graph.edges if edge.consumer == occ)]
            if not ready:
                raise DataflowError('CORRUPT_ARTIFACT', 'Independent replay has no sealed acyclic order')
            for occ in ready:
                ranks[occ] = max((ranks[edge.producer] + 1 for edge in graph.edges
                                  if edge.consumer == occ), default=0)
            remaining.difference_update(ready)
        from ..contracts.operator_restore import PAGED_SCHEMA
        paged = restore['carrier']['schema'] == PAGED_SCHEMA
        entries = sorted(restore['carrier']['replay'], key=lambda item: (
            -ranks[edges[item['stream']['edge_id']].producer], item['stream']['edge_id'],
            0 if paged else item['missing'][0][0]))
        for item in self._entries(entries, paged=paged):
            edge = edges[item['stream']['edge_id']]
            head = restore['heads'].get(edge.consumer)
            represented = () if head is None else next((entry['represented'] for entry in head['inputs']
                if entry['stream'] == item['stream']), ())
            if edge.consumer in self.runner._finished:
                raise DataflowError('CORRUPT_ARTIFACT', 'Completed consumer still requires original replay')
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
            finally:
                self.reader.close()
                self.reader = None
            del item
        for edge in graph.edges:
            if edge.producer in self.runner._finished:
                self._activate(edge.consumer)
                self.runner._edge_eoi(edge.edge_id, self.runner.partition)

    def _entries(self, entries, *, paged):
        if not paged:
            yield from entries
            return
        from ..exchange.operator_replay_index import OperatorReplayIndex
        limits = self.owner.spec['units']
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
