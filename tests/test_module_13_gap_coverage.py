"""Two actual stream fragments cannot seal a business capture with a hole."""
from dataclasses import replace
import pytest

from demiflow.execution.checkpoint.gap_coverage import require_adopted_coverage
from demiflow.execution.contracts.local_boundary import decode_checkpoint_coverage
from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_module_13_contract_requirements import bounds


def coverage(*ranges, block_id='b' * 64):
    return decode_checkpoint_coverage(dict(kind='edge', through_route=0, blocks=[dict(
        delivery_id='a' * 64, block_id=block_id, first_route_sequence=0, last_route_sequence=4,
        row_count=4, rows=[list(pair) for pair in ranges])]), bounds=bounds())


def test_two_disjoint_saved_and_adopted_fragments_cover_original_required():
    required = coverage((0, 4))
    assert require_adopted_coverage(required, (coverage((0, 2)), coverage((2, 4))), bounds=bounds()) == required


@pytest.mark.parametrize('fragments', [((0, 2),), ((0, 1), (2, 4))])
def test_missing_adoption_or_missing_middle_keeps_original_capture_open(fragments):
    with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
        require_adopted_coverage(coverage((0, 4)), tuple(coverage(r) for r in fragments), bounds=bounds())


def test_overlap_changed_block_and_budget_cannot_confirm():
    with pytest.raises(DataflowError, match='repeat'):
        require_adopted_coverage(coverage((0, 4)), (coverage((0, 3)), coverage((2, 4))), bounds=bounds())
    with pytest.raises(DataflowError):
        require_adopted_coverage(coverage((0, 4)), (coverage((0, 4), block_id='c' * 64),), bounds=bounds())
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        require_adopted_coverage(coverage((0, 4)), (coverage((0, 4)),), bounds=replace(bounds(), max_resident_bytes=1))
