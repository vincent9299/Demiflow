"""Real HTTP and public SDK coverage of object custody in GraphWrite scopes."""
import json
import os
from pathlib import Path
import subprocess
import sys

import lance
import pytest

from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from demiflow.execution.outputs.lance_sink import LanceSink
from demiflow.objects import ObjectRef
from image_http_fixture import definition, fixture_http
from _write_object_sdk_fixture import execution, limits, observe_before_rows, write


def configure(root, server):
    pack = definition(server['base'], template='{{ instruction }}')
    pack['prompts']['generate']['model']['timeout_s'] = 10
    (root / 'pack.json').write_text(json.dumps(pack))


def verify_rows(root, server):
    target = lance.dataset(str(root / 'out.lance'))
    rows = target.to_table().to_pylist()
    assert len(rows) == 2
    for row in rows:
        assert ObjectRef(**row['image']).read(max_bytes=4096) == row['pixels'] == server['raw']
    return target.version


def forbid_reexecution(*args, **kwargs):
    pytest.fail('Confirmed SDK result attempted worker launch or publication')


@pytest.mark.parametrize('mode', ['thread', 'process'])
@pytest.mark.parametrize('scope', ['whole', 'batch'])
def test_sdk_object_receipts_precede_rows_and_confirmed_replay_is_read_only(
        tmp_path, fixture_http, monkeypatch, mode, scope):
    configure(tmp_path, fixture_http)
    original = LanceSink.commit
    def publish(sink, prepared, context, **kwargs):
        observe_before_rows(sink, context, tmp_path / 'before-rows.jsonl')
        return original(sink, prepared, context, **kwargs)
    monkeypatch.setattr(LanceSink, 'commit', publish)
    with pytest.raises(RuntimeError, match='after confirmed SDK action'):
        with RunContext.start(tmp_path / 'run', limits=limits(), execution=execution(mode)) as run:
            reference = run.ref
            original_result = write(tmp_path, scope)
            # The action is confirmed; a later business failure leaves the run
            # resumable. A successfully closed run correctly forbids a new attempt.
            raise RuntimeError('after confirmed SDK action')
    assert len(fixture_http['requests']) == 2
    version = verify_rows(tmp_path, fixture_http)
    observed = (tmp_path / 'before-rows.jsonl').read_bytes()
    monkeypatch.setattr(DataflowExecution, '_prepare_launch', forbid_reexecution)
    monkeypatch.setattr(LanceSink, 'prepare', forbid_reexecution)
    monkeypatch.setattr(LanceSink, 'commit', forbid_reexecution)
    with RunContext.resume(reference):
        replayed = write(tmp_path, scope)
    assert replayed.write_receipts == original_result.write_receipts
    assert len(fixture_http['requests']) == 2
    assert verify_rows(tmp_path, fixture_http) == version
    assert (tmp_path / 'before-rows.jsonl').read_bytes() == observed
    (tmp_path / 'sdk-evidence.json').write_text(json.dumps({
        'scope': scope, 'mode': mode, 'http_requests': len(fixture_http['requests']),
        'version': version, 'write_receipts': thaw_json(replayed.write_receipts),
        'confirmed_no_worker_or_publication': True}, indent=2))


@pytest.mark.parametrize('scope', ['whole', 'batch'])
def test_sdk_confirmed_result_refuses_missing_object_receipt_without_repair(tmp_path, fixture_http,
                                                                          monkeypatch, scope):
    configure(tmp_path, fixture_http)
    with pytest.raises(RuntimeError, match='after confirmed SDK action'):
        with RunContext.start(tmp_path / 'run', limits=limits(), execution=execution('thread')) as run:
            reference = run.ref
            write(tmp_path, scope)
            raise RuntimeError('after confirmed SDK action')
    version = verify_rows(tmp_path, fixture_http)
    with run.journal._connection() as db:
        keys = [key for key, raw in db.execute('SELECT commit_id,prepared FROM runtime_commits')
                if raw and 'demiflow.object-write.v1' in raw]
    assert keys
    marker, = (tmp_path / 'assets').rglob(keys[0] + '.json')
    marker.unlink()
    before = len(fixture_http['requests'])
    monkeypatch.setattr(DataflowExecution, '_prepare_launch', forbid_reexecution)
    monkeypatch.setattr(LanceSink, 'prepare', forbid_reexecution)
    monkeypatch.setattr(LanceSink, 'commit', forbid_reexecution)
    with pytest.raises((DataflowError, RecoveryContractError)):
        with RunContext.resume(reference):
            write(tmp_path, scope)
    assert not marker.exists()
    assert len(fixture_http['requests']) == before
    assert verify_rows(tmp_path, fixture_http) == version


@pytest.mark.parametrize('scope', ['whole', 'batch'])
@pytest.mark.parametrize('window', ['objects_committed_before_rows', 'after_acked'])
def test_sdk_process_loss_recovers_original_prepared_and_confirmed_objects(
        tmp_path, fixture_http, scope, window):
    configure(tmp_path, fixture_http)
    script = Path(__file__).with_name('write_object_sdk_child.py')
    source = script.parent.parent
    env = {**os.environ, 'PYTHONPATH': str(source) + os.pathsep + str(script.parent),
           'PYTHONDONTWRITEBYTECODE': '1'}
    def invoke(phase):
        result = subprocess.run([sys.executable, '-B', str(script), str(tmp_path), scope, 'process', phase],
                                cwd=source, env=env, text=True, capture_output=True, timeout=180)
        (tmp_path / (phase + '.log')).write_text(result.stdout + result.stderr)
        return result
    first = invoke(window)
    assert first.returncode == 73, first.stdout + first.stderr
    cut = json.loads((tmp_path / 'cut.json').read_text())
    assert cut['fact']['status'] == ('acked' if window == 'after_acked' else 'prepared')
    if scope == 'whole':
        assert len(fixture_http['requests']) == 2
    before = len(fixture_http['requests'])
    recovered = invoke('resume')
    assert recovered.returncode == 0, recovered.stdout + recovered.stderr
    version = verify_rows(tmp_path, fixture_http)
    # Whole's original immutable input is fully produced before this cut.
    # Batch may compute its unconfirmed remainder again under D14.
    if scope == 'whole':
        assert len(fixture_http['requests']) == before
    seen = len(fixture_http['requests'])
    receipts = (tmp_path / 'before-rows.jsonl').read_bytes()
    confirmed = invoke('confirmed')
    assert confirmed.returncode == 0, confirmed.stdout + confirmed.stderr
    assert len(fixture_http['requests']) == seen
    assert verify_rows(tmp_path, fixture_http) == version
    assert (tmp_path / 'before-rows.jsonl').read_bytes() == receipts
    (tmp_path / 'sdk-evidence.json').write_text(json.dumps({
        'scope': scope, 'mode': 'process', 'window': window, 'cut_status': cut['fact']['status'],
        'http_before_recovery': before, 'http_after_recovery': seen,
        'http_after_confirmed_read': len(fixture_http['requests']), 'version': version,
        'before_rows': [json.loads(row) for row in receipts.decode().splitlines()]}, indent=2))
