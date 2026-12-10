"""Read one typed restore page at a time through the original store."""
from ..contracts.dataflow import ArtifactRef
from ..contracts.dataflow_errors import DataflowError
from ..contracts.operator_replay_index import decode_replay_page, replay_page_summary
from ..contracts.record_codec import admit_workspace, metadata_bytes, raw_workspace
from ..storage.streams import read_document


def _load(reference, store, bounds, *, resident_bytes=None, retained=0, workspace_bytes=None):
    def admit(size):
        if workspace_bytes is not None and size > workspace_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'Replay page exceeds its sealed original codec window')
        admit_workspace(size, bounds, resident_bytes=resident_bytes, retained=retained)
    admit(3 * reference.size_bytes + 4096)
    raw = read_document(reference, store, bounds, resident_bytes=resident_bytes, retained=retained)
    admit(6 * raw_workspace(raw, typed=False))
    return decode_replay_page(raw, bounds=bounds)


class OperatorReplayIndex:
    """Walk a verified work's forest with one leaf and a logarithmic stack."""

    def __init__(self, index, *, store, bounds, frame_call, workspace_bytes=None):
        self.stream, self.store, self.bounds, self.frame_call = index['stream'], store, bounds, frame_call
        self.workspace_bytes = workspace_bytes
        self.stack = list(reversed(index['roots']))
        self.page = None
        self.closed = False
        self.iterator = self._iterate()

    @property
    def retained_bytes(self):
        """Charge the live leaf and pending summaries during original replay."""
        return 4096 + metadata_bytes((self.stream, self.stack, self.page))

    def _iterate(self):
        while self.stack:
            branch = self.stack.pop()
            self.page = self.frame_call(_load, ArtifactRef(**branch['reference']), self.store, self.bounds,
                retained=self.retained_bytes + metadata_bytes(branch), workspace_bytes=self.workspace_bytes)
            summary = {key: branch[key] for key in ('start', 'end', 'count', 'height')}
            if self.page['stream'] != self.stream or replay_page_summary(self.page) != summary:
                raise DataflowError('CORRUPT_ARTIFACT', 'Replay page differs from its protected parent summary')
            del branch, summary
            if self.page['children']:
                self.stack.extend(reversed(self.page['children']))
                if len(self.stack) > min(32, self.bounds.max_depth):
                    raise DataflowError('BUDGET_EXCEEDED', 'Replay traversal exceeds its original depth window')
            else:
                for item in self.page['entries']:
                    yield dict(stream=self.stream, **item)
                del item
            self.page = None

    def __iter__(self):
        return self

    def __next__(self):
        if self.closed:
            raise StopIteration
        try:
            return next(self.iterator)
        except BaseException:
            self.close()
            raise

    def close(self):
        """Release suspended metadata when the original work exits."""
        if not self.closed:
            self.iterator.close()
            self.stack.clear()
            self.page = None
            self.closed = True


class OperatorOutputIndex(OperatorReplayIndex):
    """Walk one saved output root, proving full coverage and nonnested leaves.

    Dispatch indexes may select a subset. An output index instead owns every
    original descriptor in one continuous route interval, so gaps, partial
    leaves and another output index inside it are corrupt material.
    """

    def __init__(self, descriptor, *, stream, store, bounds, frame_call):
        from ..contracts.operator_checkpoint import operator_output_index
        root = operator_output_index(descriptor)
        if root is None:
            raise DataflowError('INVALID_CONTRACT', 'Output traversal requires an indexed descriptor')
        self.start, self.end, self.count = root['start'], root['end'], root['count']
        super().__init__(dict(stream=stream, roots=[root]), store=store, bounds=bounds, frame_call=frame_call)

    @property
    def metadata(self):
        """Expose current immutable owners to the original verifier's hold."""
        return self.stream, self.stack, self.page

    def _iterate(self):
        from ..contracts.operator_checkpoint import operator_output_index
        cursor, count = self.start, 0
        for item in super()._iterate():
            descriptor = item['descriptor']
            start, end = item['missing'][0]
            if (operator_output_index(descriptor) is not None or start != cursor
                    or descriptor['coverage'] != item['missing'] or descriptor.get('route_start') != start):
                raise DataflowError('CORRUPT_ARTIFACT', 'Output index changed its complete original leaf coverage')
            cursor, count = end, count + 1
            yield descriptor
        if cursor != self.end or count != self.count:
            raise DataflowError('CORRUPT_ARTIFACT', 'Output index differs from its complete original summary')
