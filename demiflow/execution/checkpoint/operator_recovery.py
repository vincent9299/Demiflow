"""Protect independently confirmed states and select exact original replay.

Selection is an action-recovery operation after old execution isolation. It is
not a running checkpoint round and never asks Workers to capture together.
"""
from dataclasses import asdict
import time

from ..contracts.dataflow import ArtifactRef
from ..contracts.dataflow_errors import DataflowError
from ..contracts.operator_checkpoint import (
    decode_operator_manifest, operator_ranges_contain, operator_ranges_difference,
    merge_operator_ranges, operator_unit_id,
)
from ..contracts.recovery_contract import document, identity
from ..storage.streams import read_document


class OperatorRecoverySelection:
    """A bounded selection whose original material remains held until close.

    03 first isolates old execution. The selected head is each unit's own latest
    confirmation; no common version is selected. A caller must transfer these
    original holds to its restore/work owners before closing this view if they
    are still needed. Missing or positively retired originals fail explicitly.
    """

    def __init__(self, ledger, *, store, owner, deadline, workspace=None):
        self.ledger, self.store, self.owner = ledger, store, owner
        self.bounds, self.deadline = ledger.bounds, deadline
        self.workspace = workspace
        self._roots = {}
        self._bytes = 0
        self._active = False

    def _check(self):
        if not self._active:
            raise DataflowError('FENCED', 'Recovery selection is not active')
        if time.monotonic() >= self.deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'Recovery selection reached its original deadline')

    @property
    def active(self):
        """Whether the original selection still owns its recovery hold or pins."""
        return self._active

    def __enter__(self):
        if self._active:
            raise DataflowError('FENCED', 'Recovery selection cannot be entered twice')
        if time.monotonic() >= self.deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'Recovery selection has no remaining budget')
        self.ledger.begin_recovery_selection(self.owner)
        self._active = True
        return self

    def _retain(self, reference):
        self._check()
        key = document(asdict(reference)).decode()
        if key in self._roots:
            entry = self._roots[key]
            if not entry[2]:
                self.ledger.journal.retain_artifact_closure(self.ledger.fence, reference,
                    owner=self.owner, operation_id=entry[1], bounds=self.bounds,
                    workspace_bytes=self._remaining_workspace())
                entry[2] = True
            return
        size = 4096 + 4 * len(key.encode())
        if (len(self._roots) >= self.bounds.max_pending_events
                or self._bytes + size > min(self.bounds.max_state_bytes, self.bounds.max_resident_bytes)):
            raise DataflowError('BUDGET_EXCEEDED', 'Recovery selection exceeds its admitted root window')
        operation = identity(['operator-recovery-pin-v1', self.ledger.fence, self.owner, key])
        # Register intent before the fallible request. An ambiguous reply may
        # already own the root and therefore must remain available to cleanup.
        self._roots[key] = [reference, operation, False]
        self._bytes += size
        self.ledger.journal.retain_artifact_closure(self.ledger.fence, reference,
            owner=self.owner, operation_id=operation, bounds=self.bounds,
            workspace_bytes=self._remaining_workspace())
        self._roots[key][2] = True

    def _remaining_workspace(self):
        if self.workspace is None:
            return None
        self.workspace.admit(self._bytes + 4096)
        return self.workspace.capacity - self.workspace.retained - self._bytes

    def head(self, unit_id):
        """Pin before reading the selected state; return None for no confirmed head."""
        self._check()
        selected = self.ledger.selected_head(unit_id, owner=self.owner)
        if selected is None or selected['reference'] is None:
            return None
        reference = ArtifactRef(**selected['reference'])
        self._retain(reference)
        if self.workspace is None:
            value = decode_operator_manifest(read_document(reference, self.store, self.bounds), bounds=self.bounds)
        else:
            from .operator_validation import _read_value
            with self.workspace.holding(self._roots):
                value = _read_value(reference, store=self.store, bounds=self.bounds,
                    decoder=decode_operator_manifest, workspace=self.workspace)
        if (operator_unit_id(value['candidate']['unit'], bounds=self.bounds) != unit_id
                or value['candidate']['version'] != selected['version']):
            raise DataflowError('CORRUPT_ARTIFACT', 'Recovery state differs from its original selected head')
        return value

    def replay(self, stream_id, *, represented):
        """Return pinned descriptors and exact missing ranges in original order.

        Both completed and saved pending inputs belong in ``represented``.
        Positive retirement is checked before yielding any replay descriptor.
        Saved segment hashes are unrelated to output order, so range order is
        explicitly reconstructed within the admitted finite selection budget.
        """
        self._check()
        stream = self.ledger.selected_stream(stream_id, owner=self.owner)
        if stream is None:
            if represented:
                raise DataflowError('CORRUPT_ARTIFACT', 'Confirmed input lost its original producer stream')
            return ()
        if not operator_ranges_contain(stream['coverage'], represented, bounds=self.bounds):
            raise DataflowError('CORRUPT_ARTIFACT', 'Consumer progress exceeds original confirmed output')
        needed = operator_ranges_difference(stream['coverage'], represented, bounds=self.bounds)
        if operator_ranges_difference(needed, stream['retired'], bounds=self.bounds) != needed:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Selected consumer requires positively retired original output')
        selected, supplied, after, size = [], [], '', 0
        while needed:
            self._check()
            item = self.ledger.selected_segment(stream_id, after=after, owner=self.owner)
            if item is None:
                break
            after, segment = item
            missing = operator_ranges_difference(segment['coverage'], represented, bounds=self.bounds)
            if not missing:
                continue
            charge = 4096 + 4 * len(document(segment, self.bounds.max_control_bytes))
            size += charge
            if len(selected) >= self.bounds.max_pending_events or size + self._bytes > self.bounds.max_state_bytes:
                raise DataflowError('BUDGET_EXCEEDED', 'Original replay selection exceeds its metadata window')
            self._retain(ArtifactRef(**segment['material']))
            selected.append(dict(stream=stream['stream'], descriptor=segment, missing=missing))
            supplied.extend(missing)
        if merge_operator_ranges(supplied, bounds=self.bounds) != needed:
            raise DataflowError('CORRUPT_ARTIFACT', 'Original replay index does not cover the required input')
        # Segments are required to contain disjoint increasing producer ranges.
        # Interleaved route selections may share a body; 11 selects each exact
        # range, rather than sorting the business values or changing row IDs.
        ordered = []
        for item in selected:
            for interval in item['missing']:
                ordered.append(dict(item, missing=(interval,)))
        if len(ordered) > self.bounds.max_pending_events:
            raise DataflowError('BUDGET_EXCEEDED', 'Replay interval queue exceeds its metadata window')
        ordered.sort(key=lambda item: item['missing'][0][0])
        return tuple(ordered)

    def replay_intervals(self, stream_id, *, represented):
        """Stream ordered descriptors while the original selection holds them.

        The caller must retain its typed page before dropping this selection.
        Only one segment description is held here. Coverage is checked against
        an advancing cursor, including gaps, before the carrier is published.
        """
        self._check()
        stream = self.ledger.selected_stream(stream_id, owner=self.owner)
        if stream is None:
            if represented:
                raise DataflowError('CORRUPT_ARTIFACT', 'Confirmed input lost its original producer stream')
            return
        if not operator_ranges_contain(stream['coverage'], represented, bounds=self.bounds):
            raise DataflowError('CORRUPT_ARTIFACT', 'Consumer progress exceeds original confirmed output')
        needed = operator_ranges_difference(stream['coverage'], represented, bounds=self.bounds)
        if operator_ranges_difference(needed, stream['retired'], bounds=self.bounds) != needed:
            raise DataflowError('INCOMPATIBLE_HISTORY', 'Selected consumer requires positively retired original output')
        if not needed:
            return
        index, position, after, count = 0, needed[0][0], -1, 0
        while True:
            self._check()
            item = self.ledger.selected_interval(stream_id, after=after, owner=self.owner)
            if item is None:
                break
            interval, descriptor = item
            after = interval[0]
            if not operator_ranges_contain(descriptor['coverage'], (interval,), bounds=self.bounds):
                raise DataflowError('CORRUPT_ARTIFACT', 'Original range index differs from its saved descriptor')
            for start, end in operator_ranges_difference((interval,), represented, bounds=self.bounds):
                if index >= len(needed) or start != position or end > needed[index][1]:
                    raise DataflowError('CORRUPT_ARTIFACT', 'Original replay index lost or repeated required input')
                count += 1
                if count > 16384:
                    raise DataflowError('BUDGET_EXCEEDED', 'Original replay exceeds its finite interval ceiling')
                position = end
                if end == needed[index][1]:
                    index += 1
                    position = None if index == len(needed) else needed[index][0]
                yield dict(descriptor=descriptor, missing=((start, end),))
        if index != len(needed):
            raise DataflowError('CORRUPT_ARTIFACT', 'Original replay index does not cover required input')

    def pin_replay_page(self, reference):
        """Retain a new typed page before releasing its temporary child pins."""
        from ..contracts.operator_replay_index import MEDIA
        if reference.media_type != MEDIA:
            raise DataflowError('FENCED', 'Replay page pin requires its original typed material')
        self._retain(reference)

    def release_replay_page(self, reference):
        """Release temporary custody only after the parent has taken it over."""
        from ..contracts.operator_replay_index import MEDIA
        self._check()
        key = document(asdict(reference)).decode()
        if reference.media_type != MEDIA or key not in self._roots:
            raise DataflowError('FENCED', 'Replay page release lost its original pin')
        _, operation, _ = self._roots[key]
        self.ledger.release_selection_pin(reference, owner=self.owner, operation_id=operation)
        del self._roots[key]
        self._bytes -= 4096 + 4 * len(key.encode())

    def close(self):
        """Release verified pins retryably before dropping the selection hold."""
        if not self._active:
            return
        # Cleanup uses original custody even if the selection deadline expired.
        # A failed/unknown release leaves its entry and the selection hold live.
        for key in tuple(self._roots):
            reference, operation, _ = self._roots[key]
            self.ledger.release_selection_pin(reference, owner=self.owner, operation_id=operation)
            del self._roots[key]
        self.ledger.end_recovery_selection(self.owner)
        self._bytes = 0
        self._active = False

    def __exit__(self, kind, error, traceback):
        try:
            self.close()
        except BaseException as cleanup:
            if error is None:
                raise
            error.add_note('Original recovery selection remains held: ' + repr(cleanup))
        return False
