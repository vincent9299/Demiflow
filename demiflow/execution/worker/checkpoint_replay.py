"""Consume original saved input material in the existing Worker business step.

This is a cursor over the current ACK's immutable material, not a delivery
source. It creates no delivery id, ACK, transport owner, service or thread.
"""
from copy import deepcopy

from demiflow.execution.contracts import local_boundary as contract
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import metadata_bytes, retained_record_bytes


def _subtract_one(ranges, index):
    result = []
    found = False
    for start, end in ranges:
        if start <= index < end:
            found = True
            if start < index:
                result.append([start, index])
            if index + 1 < end:
                result.append([index + 1, end])
        else:
            result.append([start, end])
    if not found:
        raise DataflowError('CORRUPT_ARTIFACT', 'Recovered row is outside its original pending coverage')
    return result


class CheckpointInputReplay:
    def __init__(self, boundary, *, specs, graph, partition, bounds):
        self._bounds = bounds
        self._entries, self._tasks = [], []
        self._iterator = None
        self._yielded_record = None
        self._yielded_bytes = 0
        self._position = 0
        self._closed = False
        specs = {spec.edge_id: spec for spec in specs}
        edges = {edge.edge_id: edge for edge in graph.edges}
        for pending, values in ((True, boundary['pending_inputs']), (False, boundary['gaps'])):
            for original in values:
                item = thaw_json(original)
                stream = item['stream']
                if item['coverage']['kind'] == 'finite':
                    # Original FiniteInputDrain authenticates and resumes its
                    # global cursor; never read its material a second way.
                    continue
                if stream['kind'] != 'edge' or item['coverage']['kind'] != 'edge':
                    raise DataflowError('UNSUPPORTED_CAPABILITY', 'Input replay requires its original edge material coordinates')
                if not pending and item['recovery']['kind'] != 'material':
                    raise DataflowError('UNSUPPORTED_CAPABILITY', 'Input replay requires its proved original material')
                spec, edge = specs.get(stream['edge_id']), edges.get(stream['edge_id'])
                from demiflow.execution.exchange.streams import exchange_stream_producers
                if (spec is None or edge is None or stream['target_partition'] != partition
                        or stream['route_epoch'] != spec.route_epoch
                        or stream['producer_partition'] not in exchange_stream_producers(spec, partition)):
                    raise DataflowError('FENCED', 'Recovered material differs from the original input stream')
                if pending and item['port'] != dict(occurrence_id=edge.consumer, input_port=edge.input_port):
                    raise DataflowError('FENCED', 'Recovered pending input differs from its original kernel port')
                materials = item['materials'] if pending else item['recovery']['materials']
                blocks = {block['delivery_id']: block for block in item['coverage']['blocks']}
                entry = dict(value=item, pending=pending, blocks=blocks, spec=spec, edge=edge)
                self._entries.append(entry)
                for material in materials:
                    if material['kind'] != 'block':
                        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Saved edge replay requires its original block material')
                    block = blocks[material['delivery_id']]
                    self._tasks.append((entry, material, block))
        self._tasks.sort(key=lambda task: (contract.checkpoint_stream_id(task[0]['value']['stream']),
            task[2]['first_route_sequence'], task[1]['block_row_start']))
        self._metadata = metadata_bytes([entry['value'] for entry in self._entries])

    @property
    def pending(self):
        return not self._closed and self._position < len(self._tasks)

    @property
    def reader_bytes(self):
        return self._iterator.retained_bytes if self._iterator is not None else 0

    @property
    def retained_bytes(self):
        # The material reader owns any suspended frame buffer. It must report
        # that fact, rather than treating a yielded row as an exited read.
        return self._metadata + self.reader_bytes + self._yielded_bytes

    def remaining(self):
        """Pure immutable ranges for the next local capture, without reading."""
        gaps, pending = [], []
        for entry in self._entries:
            item = deepcopy(entry['value'])
            blocks = [block for block in item['coverage']['blocks'] if block['rows']]
            if not blocks:
                continue
            item['coverage']['blocks'] = blocks
            by_delivery = {block['delivery_id']: block for block in blocks}
            originals = item['materials'] if entry['pending'] else item['recovery']['materials']
            materials = []
            for material in originals:
                block = by_delivery.get(material['delivery_id'])
                if block is None:
                    continue
                first = material['block_row_start']
                end = first + material['frame_end'] - material['frame_start']
                for start, stop in block['rows']:
                    left, right = max(first, start), min(end, stop)
                    if left < right:
                        materials.append({**material, 'block_row_start': left,
                            'frame_start': material['frame_start'] + left - first,
                            'frame_end': material['frame_start'] + right - first})
            if entry['pending']:
                item['materials'] = materials
                pending.append(item)
            else:
                item['recovery']['materials'] = materials
                gaps.append(item)
        return tuple(pending), tuple(gaps)

    def blocks_stream(self, edge_id, producer_partition):
        """Whether confirmed original material precedes a live stream input."""
        return any(entry['value']['stream']['edge_id'] == edge_id
                   and entry['value']['stream']['producer_partition'] == producer_partition
                   and any(block['rows'] for block in entry['blocks'].values())
                   for entry in self._entries)

    def step(self, runner, *, max_records=1, _deadline=None):
        """Resume one original row without acknowledging a suspended handoff."""
        import time
        deadline = time.monotonic() + 0.05 if _deadline is None else _deadline
        active = getattr(runner, '_active_input_handoff', None)
        if active is not None:
            if active.reader is not self:
                raise DataflowError('CAPACITY_PENDING', 'Another original input still owns its handoff')
            return runner._advance_input_handoff(max_records=max_records, deadline=deadline)
        if not self.pending:
            self.close()
            return 0
        selected = next((index for index in range(self._position, len(self._tasks))
            if runner.input_ready(self._tasks[index][0]['edge'].consumer,
                                  self._tasks[index][0]['edge'].input_port)), None)
        if selected is None:
            return 0
        edge = self._tasks[selected][0]['edge']
        runner._start_input_handoff(self, edge.consumer,
            lambda owner: self._step_owned(runner, owner, selected))
        return runner._advance_input_handoff(max_records=max_records, deadline=deadline)

    def _step_owned(self, runner, owner, selected):
        from demiflow.execution.exchange.material_replay import iter_material_records
        if selected != self._position:
            self.suspend_storage()
            task = self._tasks.pop(selected)
            self._tasks.insert(self._position, task)
        entry, material, block = self._tasks[self._position]
        from demiflow.execution.worker.checkpoint_window import growth_scope
        window = runner._checkpoint_window
        edge = entry['edge']
        reservation = owner.reservation = runner._reserve_checkpoint_entry((edge.consumer, edge.input_port))
        if window is not None and reservation is None:
            return 0
        if self._iterator is None:
            self._iterator = iter_material_records(material, stream=entry['value']['stream'],
                spec=entry['spec'], store=runner.services.store, bounds=self._bounds,
                frame_call=lambda function, *args, retained=0, **kwargs:
                    runner._frame_call(function, *args, _frame_retained=retained,
                        _frame_checkpoint_reader=self, **kwargs))
        self._yielded_record, self._yielded_bytes = None, 0
        try:
            record, original_index = next(self._iterator)
        except StopIteration:
            self._iterator.close()
            self._iterator = None
            self._position += 1
            return 1
        if not any(start <= original_index < end for start, end in block['rows']):
            # A storage pause closed the actual reader. Reopening verifies
            # the same immutable material; already consumed rows never
            # enter the kernel again. Each skipped row uses one step.
            del record
            return 1
        self._yielded_record = record
        self._yielded_bytes = retained_record_bytes(record, self._bounds)
        owner.retain(record)
        from demiflow.execution.contracts.record_codec import admit_workspace
        runner._frame_call(admit_workspace, 2 * metadata_bytes(block) + 256, self._bounds)
        remaining = _subtract_one(block['rows'], original_index)
        update = runner._prepare_recovered_input(entry['value']['stream'], block, original_index, entry['spec'])
        # Never change processed state before the original kernel handoff
        # actually returns. An exception ends this attempt; it is not a
        # license to retry a possibly stateful callback in place.
        owner.empty = False
        with growth_scope(reservation):
            yield from runner._push_steps(edge.consumer, edge.input_port, record)
        del record
        block['rows'] = remaining
        runner._record_recovered_input(*update)
        return 1

    def suspend_storage(self):
        """Exit the actual material read while preserving original consumed ranges."""
        if self._iterator is not None:
            self._iterator.close()
            self._iterator = None
        self._yielded_record, self._yielded_bytes = None, 0

    def close(self):
        if self._iterator is not None:
            self._iterator.close()
            self._iterator = None
        self._closed = True
        self._yielded_record, self._yielded_bytes = None, 0
        self._entries.clear()
        self._tasks.clear()
        self._metadata = 0
