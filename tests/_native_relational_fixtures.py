"""Bounded read-only evidence from the original sealed graph and final ACK."""
import json
import os

import pytest
from pathlib import Path
import sqlite3
from types import SimpleNamespace

from demiflow.execution.contracts.dataflow_codec import decode_wire_document
from demiflow.execution.seal.sealed_plans import load_execution_plan
from demiflow.execution.storage.state_artifacts import StateArtifacts


@pytest.fixture(autouse=True)
def observe_native_regions(tmp_path, monkeypatch):
    """Observe natural exhaustion on the same algorithm instance in real workers."""
    from _native_region_probe import install
    from demiflow.execution.kernels.relational_region import RelationalRegionRuntime
    directory = tmp_path / 'region-worker-probe'
    directory.mkdir()
    monkeypatch.setenv('DEMIFLOW_TEST_REGION_EVENTS', str(tmp_path / 'region-events.jsonl'))
    (directory / 'sitecustomize.py').write_text('from _native_region_probe import install\ninstall()\n')
    test_root = Path(__file__).resolve().parent
    monkeypatch.setenv('PYTHONPATH', os.pathsep.join((str(directory), str(test_root.parent),
        str(test_root), os.environ.get('PYTHONPATH', ''))))
    original = RelationalRegionRuntime.records
    monkeypatch.setattr(RelationalRegionRuntime, 'records', original)
    install()


def native_region_evidence(local):
    directory = Path(local.run_ref.directory)
    action_id = local.stats['action_id']
    bundle = load_execution_plan(directory, action_id)
    graph, physical = bundle['graph'], bundle['physical']
    with sqlite3.connect((directory/'run.sqlite').as_uri()+'?mode=ro', uri=True) as db:
        rows = db.execute('SELECT status,prepared FROM runtime_commits WHERE action_id=? ORDER BY sequence LIMIT 257',
                          (action_id,)).fetchall()
    assert 1 <= len(rows) <= 256 and all(row[0] == 'acked' for row in rows)
    carrier = StateArtifacts(SimpleNamespace(directory=directory,
        limits={'max_state_bytes':physical.bounds.max_state_bytes})).read(
            json.loads(rows[-1][1])['state']['dataflow-cut-v3'])
    image = decode_wire_document(carrier['image'], type_name='RecoveryImage', bounds=physical.bounds)
    counters = []
    for stage in physical.stages:
        if not stage.stage_id.startswith('relational-v1-'):
            continue
        from _worker_event_fixtures import events
        observed = [event for event in events(os.environ['DEMIFLOW_TEST_REGION_EVENTS'])
                    if event['event'] == 'region_complete' and event['action_id'] == action_id
                    and event['run_id'] == local.run_ref.run_id and event['plan_id'] == physical.plan_id
                    and event['stage_id'] == stage.stage_id]
        assert len(observed) == 1, observed
        measured = observed[0]
        # Final completion retains actual work proof, not a semantically dead
        # operator snapshot solely to satisfy a diagnostic assertion.
        assert measured['work_id'] in image.completed_work
        assert any(entry.work_id == measured['work_id'] for entry in image.contributions)
        counters.append(measured['counters'])
    return graph, physical, counters


def oracle_join(left, right, *, on='k', right_on=None, how='inner'):
    right_on = right_on or on
    result = []
    for lhs in left:
        matches = [rhs for rhs in right if lhs[on] is not None and rhs[right_on] is not None
                   and type(lhs[on]) is type(rhs[right_on]) and lhs[on] == rhs[right_on]]
        if how == 'semi':
            if matches:
                result.append(dict(lhs))
        elif how == 'anti':
            if not matches:
                result.append(dict(lhs))
        elif matches:
            for rhs in matches:
                row = dict(lhs)
                for name, value in rhs.items():
                    if name == on == right_on and row[name] == value:
                        continue
                    destination = name if name not in row else name+'_right'
                    assert destination not in row
                    row[destination] = value
                result.append(row)
        elif how == 'left':
            result.append(dict(lhs))
    return result
