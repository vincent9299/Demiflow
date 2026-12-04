"""Program loading uses the codec owner's closed assignment version gate."""
import time
import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.seal.plan import load_worker_programs
from test_runtime_v3_c import make


@pytest.mark.parametrize('field,value', [
    ('schema', 'demiflow.dataflow_assignment.unrecognized'),
    ('chunk_policies', {'foreign': None}),
])
def test_malformed_assignment_is_rejected_before_any_sealed_io(field, value):
    assignment = make('WorkerAssignment')
    # Model an invalid carrier at the module boundary. The frozen production
    # constructor rejects this too; loading must not rely on that past check.
    object.__setattr__(assignment, field, value)
    with pytest.raises(DataflowError):
        load_worker_programs(assignment, store=object(), bounds=assignment.bounds, loading_bytes=(assignment.bounds).max_resident_bytes, deadline=time.monotonic() + (assignment.bounds).timeout_ms / 1000)
