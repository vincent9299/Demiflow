from demiflow.lance import LanceWriteSpec
"""Native node observations carry measured elapsed time for operators and Lance writes."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import math
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.journal.run_journal import _node_document


def _checked_write(tmp_path, observed):
    import importlib.util
    from demiflow.execution.host.control import RunContext, DEFAULT_LIMITS
    from demiflow.execution.host.inspection import native_submission_view, capture_managed_pipeline
    from _native_execution_fixtures import native_context, write_receipt
    path = tmp_path / 'flow.py'
    path.write_text('from demiflow import data\nfrom demiflow.lance import LanceWriteSpec\n'
        'def convert(row):\n    return {"name": row["name"], "double": row["count"] * 2}\n'
        'def run(*, target):\n'
        '    return data.from_items([{ "name": "a", "count": 1}, {"name": "b", "count": 2}]).map(convert).write(LanceWriteSpec(target, mode="create"), mode="create").run()\n')
    spec = importlib.util.spec_from_file_location('elapsed_flow', path)
    flow = importlib.util.module_from_spec(spec); sys.modules['elapsed_flow'] = flow
    spec.loader.exec_module(flow)
    args = {'target': str(tmp_path / 'output.lance')}
    checked = native_context(flow.run, args, source_root=tmp_path, observe=observed.extend)
    with RunContext.start(tmp_path / 'run', limits=DEFAULT_LIMITS), _local_execution(
            worker_mode='thread',batch_rows=DEFAULT_LIMITS['batch_rows'],block_size=DEFAULT_LIMITS['batch_rows']), checked.bind_context():
        result = flow.run(**args)
    return {'nodes': list(checked.nodes.values())}, write_receipt(result)


def test_native_map_write_keeps_business_observations_without_fine_clock(tmp_path):
    observed = []
    report, receipt = _checked_write(tmp_path, observed)
    assert receipt.written_rows == 2
    assert observed
    for update in observed:
        _node_document(update['document'])
        assert 'elapsed_s' not in update['document']
        assert update['document']['timing_scope'] == 'unknown'


def test_historical_elapsed_observations_remain_readable():
    original = {'sequence': 1, 'state': 'succeeded', 'elapsed_s': .3,
                'timing_scope': 'group', 'rows_output': 2}
    import json
    assert json.loads(_node_document(original)) == original
    with pytest.raises(ValueError):
        _node_document({**original, 'elapsed_s': float('nan')})


def test_retired_always_on_busy_clock_has_no_execution_entry():
    from demiflow.execution.journal import dataflow_operator_observations as observations
    assert not hasattr(observations, 'BusyClock')
    assert not hasattr(observations, 'observe_busy')
