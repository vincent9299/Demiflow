"""A bare cut cannot create another writer beside the original local saver."""
import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_runtime_v3_b import worker_env, _start, _cut


def test_legacy_cut_ports_cannot_admit_or_persist_an_unregistered_boundary(tmp_path):
    with worker_env(tmp_path) as env:
        item = env.make()
        _start(item.worker)
        runner = item.worker._runner
        request = _cut(item)
        reader = next(iter(item.worker._readers.values()))
        before = reader._next_sequence
        for operation in (
            lambda: item.worker.request_cut(request),
            lambda: item.worker.snapshot(request),
            lambda: runner.receive({'kind': 'cut', 'request': request}),
        ):
            with pytest.raises(DataflowError, match='registered'):
                operation()
        assert reader._next_sequence == before
        assert not runner._queue and not runner._cut_controls and not runner._cut_credit
        assert not item.worker._snapshot_contributions
        assert item.worker._checkpoint_command is None and item.worker._checkpoint_handle is None
        assert item.worker._checkpoint_saver is None
