"""One driver cut's bounded control routing on the original Worker endpoints."""
import time

from ..contracts.checkpoint_control import (checkpoint_capture_command, decode_checkpoint_captured,
                                          decode_checkpoint_saved, decode_checkpoint_completed)
from ..contracts.dataflow import thaw_json
from ..contracts.dataflow_codec import artifact_reference_fields, compute_participant_id
from ..contracts.dataflow_errors import DataflowError


class CaptureRound:
    """Only volatile orchestration; 13/15 still own registration and publication."""
    def __init__(self, execution, works, owners, *, completed=None, residency=None):
        self.execution = execution
        completed = completed or {}
        self.registrations, self.captured, self.saved, self.released = {}, {}, set(), set()
        self.boundary_digests = {}
        self.completed = {}
        self.completion_frontiers = dict(getattr(execution._restore_image, 'completed_work', {}))
        self.completion_frontiers.update(completed)
        self.sent = set()
        self.work_order = self._downstream_first(works)
        self.cut = execution._checkpoint.begin(final=False, residency=residency,
            participants=tuple(compute_participant_id(w.stage_id, w.partition_id) for w in works.values()),
            work_specs=works, work_assignments=owners, completed_work={}, chunk_frontiers={}, handoff_completions={},
            logical_units=tuple((w.stage_id, w.partition_id) for w in works.values()),
            checkpoint_storage_bytes=execution._physical.checkpoint_storage_bytes)
        for work_id in self.work_order:
            work = works[work_id]
            self.registrations[work_id] = execution._checkpoint.register_capture(self.cut.cut_id,
                logical_unit=(work.stage_id, work.partition_id), works={work_id: work},
                assignments={work_id: owners[work_id]},
                completed={work_id: completed[work_id]} if work_id in completed else {})
            if work_id in completed:
                value = execution._checkpoint.contribute_completion(self.cut.cut_id, completed[work_id])
                execution._contributions[value.participant_id] = value
                # No capture/saver is launched for a work already durably
                # complete. 13 recorded that original proof at registration.
                self.saved.add(work_id)
                self.released.add(work_id)

    def _downstream_first(self, works):
        graph, physical = self.execution._graph, self.execution._physical
        stages = {occ: stage.stage_id for stage in physical.stages for occ in stage.occurrences}
        remaining = {work.stage_id for work in works.values()}
        edges = {(stages[edge.producer], stages[edge.consumer]) for edge in graph.edges
                 if stages[edge.producer] != stages[edge.consumer]}
        result = []
        while remaining:
            sinks = sorted(stage for stage in remaining if not any(a == stage and b in remaining for a, b in edges))
            if not sinks:
                raise DataflowError('INVALID_CONTRACT', 'Capture order requires the sealed stage DAG')
            result.extend(sorted(key for key, work in works.items() if work.stage_id in sinks))
            remaining.difference_update(sinks)
        return tuple(result)

    def advance(self):
        e = self.execution
        for work_id, event in self.completed.items():
            if work_id in self.saved:
                continue
            item = e._pending_completions.get(work_id)
            if item is None:
                continue  # Original work_finished still has to be adopted.
            ref = decode_checkpoint_completed(event, bounds=e._bounds)
            if item['ref'] != ref:
                raise DataflowError('FENCED', 'Unused capture differs from original adopted work completion')
            value = e._checkpoint.contribute_completed_capture(event)
            e._contributions[value.participant_id] = value
            e._endpoints[event.allocation_id].acknowledge_completed_capture(event, completion_ref=ref)
            self.saved.add(work_id)
            self.released.add(work_id)
            self.completion_frontiers[work_id] = ref
            for receiver_id in self.captured:
                self._forward(receiver_id, work_id)
        for work_id in self.work_order:
            if work_id in self.captured or work_id in self.saved:
                continue
            if work_id not in self.sent:
                registration = self.registrations[work_id]
                allocation, _, epoch = self.cut.work_assignments[work_id]
                deadline = max(1, int((e._checkpoint_deadline - time.monotonic()) * 1000))
                e._endpoints[allocation].request_capture(checkpoint_capture_command(registration.request,
                    capture_id=registration.capture_id, role='business', work_id=work_id,
                    assignment_epoch=epoch, deadline_ms=deadline, gap_binding=None, bounds=e._bounds))
                self.sent.add(work_id)
            return  # Advance at capture, independently of the background save.

    def observe(self, event):
        e = self.execution
        registration = self.registrations.get(event.work_id)
        if (registration is None or event.payload['cut_id'] != self.cut.cut_id
                or event.payload['capture_id'] != registration.capture_id):
            raise DataflowError('FENCED', 'Checkpoint event differs from the active original capture')
        if event.kind == 'checkpoint_captured':
            if event.work_id in self.captured:
                facts = decode_checkpoint_captured(event, bounds=e._bounds)
                if (facts['output_frontier'] != self.captured[event.work_id]
                        or facts['boundary_digest'] != self.boundary_digests[event.work_id]):
                    raise DataflowError('FENCED', 'Capture changed after its original fixed frontier')
                return
            facts = e._checkpoint.observe_captured(event)
            self.captured[event.work_id] = facts['output_frontier']
            self.boundary_digests[event.work_id] = facts['boundary_digest']
            # Both arrival orders are handled. No frontier is inferred from a
            # mutable endpoint, and zero-output producers are sent too.
            for producer_id in self.captured.keys() | self.completion_frontiers.keys():
                self._forward(event.work_id, producer_id)
            for receiver_id in self.captured:
                if receiver_id != event.work_id:
                    self._forward(receiver_id, event.work_id)
            self.advance()
        elif event.kind == 'checkpoint_saved':
            value = decode_checkpoint_saved(event, bounds=e._bounds)
            if event.work_id in self.saved:
                if (e._contributions.get(value.participant_id) != value
                        or event.payload['boundary_digest'] != self.boundary_digests[event.work_id]):
                    raise DataflowError('FENCED', 'Saved capture changed after original adoption')
                return
            e._checkpoint.contribute_saved(registration.capture_id, value, event=event)
            e._contributions[value.participant_id] = value
            self.saved.add(event.work_id)
        elif event.kind == 'checkpoint_released':
            if event.work_id not in self.saved:
                raise DataflowError('FENCED', 'Checkpoint handle retired before actual saving')
            e._endpoints[event.allocation_id].acknowledge_checkpoint_release(event)
            self.released.add(event.work_id)
        elif event.kind == 'checkpoint_completed':
            ref = decode_checkpoint_completed(event, bounds=e._bounds)
            if event.work_id in self.captured:
                raise DataflowError('FENCED', 'Natural completion cannot replace a fixed local capture')
            previous = self.completed.get(event.work_id)
            if previous is not None and decode_checkpoint_completed(previous, bounds=e._bounds) != ref:
                raise DataflowError('FENCED', 'Unused capture changed its original completion')
            self.completed[event.work_id] = event
            self.advance()
        else:
            raise DataflowError('INVALID_CONTRACT', 'Unexpected business capture event')

    def _forward(self, receiver_id, producer_id):
        if receiver_id == producer_id:
            return
        e = self.execution
        receiver, producer = self.cut.work_specs[receiver_id], e._works[producer_id]
        from ..exchange.streams import exchange_stream_targets
        # A finite reader already owns its authenticated immutable seal. Its
        # gap extent never waits for a live producer frontier; 13 proves the
        # original completion in the aggregate candidate.
        if not any(edge.mode != 'finite_sealed'
                   and producer.partition_id in edge.producer_partitions
                   and receiver.partition_id in exchange_stream_targets(edge, producer.partition_id)
                   for edge in e._physical.exchanges):
            return
        allocation, _, epoch = self.cut.work_assignments[receiver_id]
        frontier = ({'completion_ref': artifact_reference_fields(self.completion_frontiers[producer_id])}
                    if producer_id in self.completion_frontiers
                    else {'output_frontier': thaw_json(self.captured[producer_id])})
        e._endpoints[allocation].send_checkpoint_frontier(dict(kind='checkpoint_frontier',
            cut_id=self.cut.cut_id, capture_id=self.registrations[receiver_id].capture_id,
            work_id=receiver_id, assignment_epoch=epoch, **frontier))

    @property
    def all_released(self):
        return self.released == self.registrations.keys()
