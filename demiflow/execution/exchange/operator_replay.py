"""Select original missing output ordinals; never rerun an upstream operator."""
from ..contracts.dataflow import ArtifactRef, thaw_json
from ..contracts.dataflow_errors import DataflowError
from ..contracts.operator_checkpoint import (
    decode_operator_segment, operator_ranges_difference, operator_ranges_contain,
    operator_segment_id, operator_segment_media, validate_operator_segment_selection, decode_operator_ranges,
)
from ..storage.operator_records import OperatorRecords
from ..storage.streams import read_document


class OperatorReplay:
    """Replay one retained segment excluding all represented downstream input.

    ``represented`` includes saved pending calls. Each yielded pair is an
    original Record and its saved stream ordinal. 09 routes it through the
    existing logical input; no new delivery identity or business call is made
    here. The caller retains material and accounts ``retained_bytes`` until
    ``close`` or exhaustion.
    """

    def __init__(self, descriptor, *, stream, represented, store, bounds, frame_call=None, selected=None):
        from ..contracts.record_codec import metadata_bytes, admit_workspace
        # Use the common closed manifest grammar for the descriptor's fields.
        from ..contracts.operator_checkpoint import decode_operator_output
        output = decode_operator_output(dict(stream=stream, coverage=descriptor['coverage'], segments=[descriptor]), bounds=bounds)
        self.descriptor = output['segments'][0]
        self.needed = operator_ranges_difference(self.descriptor['coverage'], represented, bounds=bounds)
        if selected is not None:
            selected = decode_operator_ranges(selected, bounds=bounds)
            if not operator_ranges_contain(self.needed, selected, bounds=bounds):
                raise DataflowError('FENCED', 'Replay selection includes represented or foreign output')
            self.needed = selected
        self.stream, self.store, self.bounds, self.frame_call = output['stream'], store, bounds, frame_call
        self._reader = None
        self._metadata = metadata_bytes((output, self.needed))
        self._closed = False
        if frame_call is not None:
            frame_call(admit_workspace, self._metadata, bounds)
        else:
            admit_workspace(self._metadata, bounds)
        self._iterator = self._iterate()

    @property
    def retained_bytes(self):
        """Saved position/selection metadata and the actual physical reader."""
        return self._metadata + (0 if self._reader is None else self._reader.retained_bytes)

    def _call(self, function, *args, retained=0, **kwargs):
        retained += self._metadata
        if self.frame_call is not None:
            return self.frame_call(function, *args, retained=retained, **kwargs)
        return function(*args, retained=retained, **kwargs)

    def _iterate(self):
        if not self.needed:
            return
        from ..contracts.record_codec import metadata_bytes, admit_workspace
        value = decode_operator_segment(read_document(ArtifactRef(**self.descriptor['material']), self.store,
            self.bounds, retained=self._metadata), bounds=self.bounds)
        if (operator_segment_media(value) != self.descriptor['material']['media_type']
                or operator_segment_id(value, bounds=self.bounds) != self.descriptor['segment_id']
                or value['producer_unit_id'] != self.stream['producer_unit_id']
                or value['output_port'] != self.stream['output_port']):
            raise DataflowError('CORRUPT_ARTIFACT', 'Replay segment differs from its original stream')
        validate_operator_segment_selection(value, self.descriptor, bounds=self.bounds)
        self._call(admit_workspace, metadata_bytes(value), self.bounds)
        self._metadata += metadata_bytes(value)
        positions = value['positions']
        if any(end > len(positions) for _, end in self.descriptor['selection']):
            raise DataflowError('CORRUPT_ARTIFACT', 'Replay selection exceeds its original segment')
        self._reader = OperatorRecords(self.store, ArtifactRef(**value['records_ref']),
            bounds=self.bounds, frame_call=self._call, expected_rows=len(positions))
        index = selected = needed = 0
        dense_position = self.descriptor.get('route_start')
        try:
            for record in self._reader:
                if index >= len(positions):
                    raise DataflowError('CORRUPT_ARTIFACT', 'Replay body exceeds its original position map')
                ranges = self.descriptor['selection']
                while selected < len(ranges) and ranges[selected][1] <= index:
                    selected += 1
                in_route = selected < len(ranges) and ranges[selected][0] <= index < ranges[selected][1]
                if not in_route:
                    index += 1
                    del record
                    continue
                position = positions[index] if dense_position is None else dense_position
                if dense_position is not None:
                    dense_position += 1
                while needed < len(self.needed) and self.needed[needed][1] <= position:
                    needed += 1
                if needed < len(self.needed) and self.needed[needed][0] <= position < self.needed[needed][1]:
                    yield record, position
                index += 1
                del record
            if index != len(positions):
                raise DataflowError('CORRUPT_ARTIFACT', 'Replay position map exceeds its original body')
        finally:
            self._reader.close()
            self._reader = None

    def __iter__(self):
        return self

    def __next__(self):
        if self._closed:
            raise StopIteration
        try:
            return next(self._iterator)
        except BaseException:
            self.close()
            raise

    def close(self):
        """Close material readers and release the bounded selection description."""
        if not self._closed:
            self._iterator.close()
            self._reader = None
            self._metadata = 0
            self._closed = True
