"""Capture deployment membership does not grant optional overlap resources."""
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.checkpoint_budget import checkpoint_capture_cohort


def test_noP_and_finite_wave_membership_preserve_exact_sealed_phase():
    physical = NS(checkpoint_storage_bytes=None, bounds=NS(max_partitions=8),
                  stages=(NS(partitions=('p0', 'p1')), NS(partitions=('c0', 'c1'))))
    assert checkpoint_capture_cohort(None, physical, ('p1', 'p0')) == ('p0', 'p1')
    assert checkpoint_capture_cohort(None, physical, ('c0',)) == ('c0',)
    assert checkpoint_capture_cohort(None, physical, ()) == ()
    for invalid in (('p0', 'p0'), ('unknown',), (True,), tuple('p0' for _ in range(9))):
        with pytest.raises(DataflowError, match='unsealed, duplicate or excess'):
            checkpoint_capture_cohort(None, physical, invalid)
