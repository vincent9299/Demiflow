"""New literal layouts are byte-aware. Old sealed split cursors remain authoritative."""
from contextlib import ExitStack
from types import SimpleNamespace

import numpy as np
import pyarrow as pa
import pytest

from demiflow.data.sources import MaterializedSource
from demiflow.execution.contracts.dataflow import SourceSplit, thaw_record_value
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.sources.literal_source import literal_reference
from demiflow.execution.sources.materialized_input import balance_input_ranges, build_input_handle
from demiflow.execution.sources.snapshots import (
    _partition_ranges, open_source_reader, plan_source_splits, snapshot_source,
)
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_literal_source import _policy, services_for
from test_runtime_v3_s import make_bounds


@pytest.mark.parametrize('format', ['arrow', 'numpy'])
def test_weighted_ranges_resume_new_and_preexisting_layouts(tmp_path, format):
    if format == 'arrow':
        blocks = [pa.table({'data': [bytes([i]) * width for i in range(first, first + 8)]})
                  for first, width in ((0, 64), (8, 1024))]
    else:
        blocks = [np.full((8, width), np.arange(first, first + 8)[:, None], dtype='uint8')
                  for first, width in ((0, 64), (8, 1024))]
    handle = build_input_handle(blocks, format=format)
    source = MaterializedSource(handle)
    with store_fixture(tmp_path) as (_, store, _):
        bounds = store._bounds
        snapshot = snapshot_source(source, action=SimpleNamespace(action_id='weighted-source'),
                                   store=store, bounds=bounds, policy=_policy(store))
        services = services_for(store, bounds, snapshot, literal_reference(source, bounds))
        splits = plan_source_splits(snapshot, source, target_partitions=2, bounds=bounds,
                                    required_domain='literal-domain')
        assert [(s.locator['start'], s.locator['end']) for s in splits] == [(0, 12), (12, 16)]
        assert splits == plan_source_splits(snapshot, source, target_partitions=2, bounds=bounds,
                                           required_domain='literal-domain')
        old = []
        for index, (start, end) in enumerate(_partition_ranges(16, 2)):
            locator = dict(partition=index, start=start, end=end)
            old.append(SourceSplit(identity([snapshot.source_id, locator]), snapshot.source_id,
                                   locator, dict(index=start), None, 'literal-domain'))
        for layout in (splits, old):
            actual = []
            for split in layout:
                assert split.start_cursor['index'] == split.locator['start']
                with ExitStack() as stack:
                    def register(opening):
                        stack.callback(opening.close)
                    reader = open_source_reader(snapshot, split, cursor=None, services=services,
                                                register_opening=register)
                    actual.append(thaw_record_value(reader.next_record().record.inline)['data'][0])
                    reader.acknowledge_output()
                    cursor = reader.snapshot()
                    reader.close()
                    resumed = open_source_reader(snapshot, split, cursor=cursor, services=services,
                                                 register_opening=register)
                    while (poll := resumed.next_record()).status != 'eoi':
                        actual.append(thaw_record_value(poll.record.inline)['data'][0])
                        resumed.acknowledge_output()
            assert actual == list(range(16))


@pytest.mark.parametrize('widths, override, limit', [
    ((3, 3), None, 2),       # uniform data keeps legacy rounding
    ((1, 100), 4, 2),       # explicit block layout
    ((1, 100), None, 1),    # metadata budget
    ((1, 0), None, 2),      # missing cost
])
def test_input_layout_falls_back_without_a_usable_cost(widths, override, limit):
    blocks = [np.zeros((5, width), dtype='uint8') for width in widths]
    source = MaterializedSource(build_input_handle(blocks, format='numpy', override_num_blocks=override))
    defaults = _partition_ranges(10, 3)
    assert balance_input_ranges(source, defaults, bounds=make_bounds(max_nodes=limit)) == defaults


def test_single_heavy_row_cannot_collapse_partitions_or_create_empty_ranges():
    source = MaterializedSource(build_input_handle(
        [np.zeros((9, 1)), np.zeros((1, 1024))], format='numpy'))
    defaults = _partition_ranges(10, 3)
    assert balance_input_ranges(source, defaults, bounds=make_bounds()) == defaults
