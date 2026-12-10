"""Public run returns original commit facts through the one action lifetime."""
from demiflow.execution import ExecutionConfig
from dataclasses import replace
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

import demiflow
from demiflow import data
from demiflow.execution.contracts.dataflow import RunResult, TerminalResult, thaw_json
from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire, validate_dataflow_record
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RunRef
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.planning.dataflow_policy import PREFLIGHT_BOUNDS


@pytest.fixture(autouse=True)
def bound_tree():
    assert Path(demiflow.__file__).resolve().is_relative_to(Path(__file__).resolve().parents[1])


def _result(**changes):
    values = dict(schema='demiflow.run_result.v1', run_ref=RunRef('/tmp/demiflow-run', 'run-1'),
        action_id='action-1', completion='source_exhausted', committed_output_rows=None,
        write_receipts={'write-1': {'commit_id': 'commit-1', 'sink_id': 'file',
            'status': 'backend confirmed', 'data': {'rows': 2, 'tags': ['original']}}})
    values.update(changes)
    return RunResult(**values)


def test_result_freezes_original_backend_json_and_roundtrips():
    result = _result()
    raw = encode_wire(result, type_name='RunResult', bounds=PREFLIGHT_BOUNDS)
    assert decode_wire(raw, type_name='RunResult', bounds=PREFLIGHT_BOUNDS) == result
    assert result.committed_output_rows is None
    with pytest.raises(TypeError):
        result.write_receipts['write-1']['data']['rows'] = 3
    with pytest.raises(TypeError):
        result.write_receipts['write-1']['data']['tags'][0] = 'changed'


@pytest.mark.parametrize('change', [
    {'committed_output_rows': True}, {'committed_output_rows': 2**63},
    {'run_ref': RunRef('/tmp/run', 'bad id')}, {'run_ref': SimpleNamespace(directory='/tmp/run', run_id='run-1')},
    {'completion': 'maybe'}, {'write_receipts': {'write-1': {'status': 'committed'}}},
])
def test_invalid_result_constructor(change):
    with pytest.raises(DataflowError):
        _result(**change)


@pytest.mark.parametrize('mutation', ['extra', 'bool', 'identity', 'receipt', 'receipt_extra'])
def test_invalid_wire_is_also_rejected_without_construction(mutation):
    payload = json.loads(encode_wire(_result(), type_name='RunResult', bounds=PREFLIGHT_BOUNDS))['payload']
    if mutation == 'extra':
        payload['queue'] = {}
    elif mutation == 'bool':
        payload['committed_output_rows'] = True
    elif mutation == 'identity':
        payload['run_ref']['run_id'] = 'wrong identity'
    elif mutation == 'receipt':
        payload['write_receipts']['write-1']['data'] = 'not a mapping'
    else:
        payload['write_receipts']['write-1']['guessed_success'] = True
    with pytest.raises(DataflowError):
        validate_dataflow_record(payload, type_name='RunResult', bounds=PREFLIGHT_BOUNDS)
    frame = dict(schema='demiflow.runtime_wire.v5', type='RunResult', payload=payload)
    with pytest.raises(DataflowError):
        decode_wire(json.dumps(frame).encode(), type_name='RunResult', bounds=PREFLIGHT_BOUNDS)


def test_terminal_completion_cross_checks_and_original_v3_read():
    value = TerminalResult(kind='run', rows=None, scalar=None, result_ref=None,
        write_result=None, complete=False, completion='incomplete', write_receipts={})
    with pytest.raises(DataflowError):
        replace(value, complete=True)
    raw = json.loads(encode_wire(value, type_name='TerminalResult', bounds=PREFLIGHT_BOUNDS))
    raw['payload']['complete'] = True
    with pytest.raises(DataflowError):
        validate_dataflow_record(raw['payload'], type_name='TerminalResult', bounds=PREFLIGHT_BOUNDS)
    raw['payload']['complete'] = False
    del raw['payload']['write_receipts']
    with pytest.raises(DataflowError):
        validate_dataflow_record(raw['payload'], type_name='TerminalResult', bounds=PREFLIGHT_BOUNDS)
    with pytest.raises(DataflowError):
        decode_wire(json.dumps(raw).encode(), type_name='TerminalResult', bounds=PREFLIGHT_BOUNDS)
    raw['schema'] = 'demiflow.runtime_wire.v3'
    assert decode_wire(json.dumps(raw).encode(), type_name='TerminalResult', bounds=PREFLIGHT_BOUNDS).write_receipts == {}


def test_run_projection_preserves_unknown_count_and_never_claims_complete():
    from demiflow.execution.outputs.terminals import run_result

    terminal = TerminalResult(kind='run', rows=None, scalar=None, result_ref=None,
        write_result=None, complete=False, completion='incomplete', write_receipts={})
    projected = run_result(terminal, run_ref=RunRef('/tmp/demiflow-run', 'run-1'), action_id='action-1')
    assert projected.completion == 'incomplete' and projected.committed_output_rows is None


@pytest.mark.parametrize('worker_mode', ['thread', 'process'])
def test_real_run_uses_one_action_and_original_callbacks(tmp_path, worker_mode):
    observed = []
    with RunContext.start(tmp_path/'run', execution=ExecutionConfig(worker_mode=worker_mode)) as run:
        result = data.range(5).run(on_drain=observed.append)
        assert result.run_ref == run.ref and result.action_id == 'action-1'
        assert run.position == 1
        assert run.journal.execution_action('action-2') is None
    assert isinstance(result, RunResult)
    assert result.completion == 'source_exhausted' and result.committed_output_rows == 5
    assert result.write_receipts == {}
    assert len(observed) == 1 and observed[0].emitted == 5


def test_run_whole_write_receipt_is_original_acked_scope(tmp_path):
    path = tmp_path/'rows.jsonl'
    with RunContext.start(tmp_path/'run', execution=ExecutionConfig(workers=3, worker_mode='thread')) as run:
        result = data.range(3).write(data.FileWriteTarget('json', str(path)), mode='overwrite').run()
        receipt, = result.write_receipts.values()
        fact = run.journal.execution_commit(receipt['commit_id'])
        assert fact['status'] == 'acked'
        assert thaw_json(receipt) == fact['receipts'][receipt['sink_id']]
    assert result.committed_output_rows == 3
    assert [json.loads(line) for line in path.read_text().splitlines()] == [{'id': i} for i in range(3)]


def test_run_preserves_two_distinct_write_occurrences(tmp_path):
    first, second = tmp_path/'first.jsonl', tmp_path/'second.jsonl'
    with RunContext.start(tmp_path/'run', execution=ExecutionConfig(workers=3, worker_mode='thread')) as run:
        flow = data.range(3).write(data.FileWriteTarget('json', str(first)), mode='create')
        result = flow.write(data.FileWriteTarget('json', str(second)), mode='create').run()
        assert len(result.write_receipts) == 2
        assert len({receipt['commit_id'] for receipt in result.write_receipts.values()}) == 2
        for receipt in result.write_receipts.values():
            fact = run.journal.execution_commit(receipt['commit_id'])
            assert thaw_json(receipt) == fact['receipts'][receipt['sink_id']]
    assert first.read_bytes() == second.read_bytes()
    assert result.committed_output_rows == 3


from dataset_run_fixture import identity_row, fail_row


def test_run_retains_original_positive_checkpoint_window(tmp_path, monkeypatch):
    # This asserts the historical four-slot cut window. New default local
    # save windows are guarded separately by test_operator_checkpoint_default.
    from functools import partial
    from demiflow.execution.action_driver import dataflow
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow',
        partial(dataflow.compile_physical_dataflow, _operator_checkpoints=False))
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.worker.checkpoint_budget import checkpoint_work_windows
    seen = []
    prepare = DataflowExecution.prepare
    def inspect(execution):
        value = prepare(execution)
        physical = execution._physical
        windows = checkpoint_work_windows(execution._graph, physical.stages,
            exchanges=physical.exchanges, sources=physical.sources, splits=physical.splits,
            policy=physical.policy, bounds=physical.bounds)
        seen.append((physical.checkpoint_storage_bytes, windows))
        return value
    monkeypatch.setattr(DataflowExecution, 'prepare', inspect)
    limits = dict(checkpoint_rows=2, max_scratch_bytes=64*1024**2,
        max_state_bytes=1024**2, max_control_bytes=8*1024**2, max_row_bytes=4096, max_batch_bytes=4096)
    with RunContext.start(tmp_path/'run', limits=limits, execution=ExecutionConfig(
            workers=8, partitions=1, worker_mode='thread')):
        result = data.range(8).map(identity_row, concurrency=1, node_concurrency=1).run()
    assert result.committed_output_rows == 8
    assert seen and all(capacity is not None and windows for capacity, windows in seen)
    assert all(window.admission_units == 4 for _, windows in seen for window in windows.values())


def test_run_batch_receipt_keeps_finish_and_previous_native_evidence(tmp_path):
    import pyarrow as pa
    target = str(tmp_path/'rows.lance')
    with RunContext.start(tmp_path/'run', limits={'memory_bytes': 512*1024**2}, execution=ExecutionConfig(
            workers=3, worker_mode='thread', batch_rows=2, memory_bytes=512*1024**2)) as run:
        result = data.range(5).write_lance(target, mode='create', schema=pa.schema([('id', pa.int64())]),
                                          commit_scope='batch').run()
        occurrence, = result.write_receipts
        receipt = result.write_receipts[occurrence]
        fact = run.journal.execution_commit(receipt['commit_id'])
        assert thaw_json(receipt) == fact['receipts'][occurrence]
        with run.journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_commit_scopes').fetchone()[0] == 4
    assert result.committed_output_rows == 5
    assert receipt['data']['no_effect']['reason'] == 'finish'
    assert receipt['data']['native']['data']['input_rows'] == 1
    assert receipt['data']['reference']['version'] == 3
    # A later unconfirmed scope must stay visible to resume admission; result
    # projection may expose only the prior ACK, never this unconfirmed finish.
    from demiflow.execution.journal.dataflow_stage_facts import iter_graph_write_facts, confirmed_write_receipts
    import sqlite3
    with sqlite3.connect(run.journal.path) as db:
        db.execute("UPDATE runtime_commits SET status='prepared' WHERE commit_id=?", (receipt['commit_id'],))
        db.commit()
    entries = list(iter_graph_write_facts(run.journal, 'action-1', {occurrence: 'batch'}, bounds=PREFLIGHT_BOUNDS))
    assert entries[-1]['status'] == 'prepared' and entries[-1]['receipt'] is None
    prefix = confirmed_write_receipts(run.journal, 'action-1', {occurrence: 'batch'}, bounds=PREFLIGHT_BOUNDS)
    assert prefix[occurrence] == entries[-2]['receipt']
    assert prefix[occurrence]['commit_id'] != receipt['commit_id']


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_run_cancellation_preserves_confirmed_prefix(tmp_path, monkeypatch, mode):
    from test_operator_checkpoint_state import hold_source_after
    release_source = hold_source_after(monkeypatch, 2, max_grant_rows=2)
    token = SimpleNamespace(requested=False)
    observed = []
    def progress(stats):
        if any((stage['in'] or 0) >= 2 for stage in stats.stages.values()):
            token.requested = True
            release_source()
    with RunContext.start(tmp_path/'run', limits={'checkpoint_rows': 2}, execution=ExecutionConfig(
            worker_mode=mode, batch_rows=1)) as run:
        result = data.range(200).run(on_progress=progress, on_drain=observed.append, cancellation=token,
                                    log_every=1)
        assert result.completion == 'cancelled'
        assert 0 < result.committed_output_rows < 200
        assert any(fact['status'] == 'acked' for fact in run.journal.execution_commits('action-1'))
    assert len(observed) == 1


def test_run_cleanup_does_not_hide_business_failure(tmp_path):
    drained = []
    def drain(stats):
        drained.append(stats)
        raise RuntimeError('drain failure')
    with pytest.raises(ValueError, match='original business failure'):
        with RunContext.start(tmp_path/'run', execution=ExecutionConfig(worker_mode='thread')):
            data.range(1).map(fail_row).run(on_drain=drain)
    assert len(drained) == 1


def test_run_external_cancel_without_confirmed_result_still_raises(tmp_path, monkeypatch):
    from demiflow.execution.action_driver.dataflow import DataflowExecution

    pump = DataflowExecution.pump
    def cancel(execution, **kwargs):
        assert execution._terminal_result is None
        execution.cancel('unconfirmed external stop')
        return pump(execution, **kwargs)
    monkeypatch.setattr(DataflowExecution, 'pump', cancel)
    with pytest.raises(DataflowError) as failure:
        with RunContext.start(tmp_path/'run', execution=ExecutionConfig(worker_mode='thread')):
            data.range(5).run()
    assert failure.value.code == 'CANCELLED'


def test_run_reuses_confirmed_prefix_on_cold_resume(tmp_path, monkeypatch):
    from demiflow.execution.action_driver import dataflow
    from test_operator_checkpoint_state import hold_source_after

    class Interrupted(Exception):
        pass
    pump = dataflow.DataflowExecution._pump_once
    def interrupt(execution, **kwargs):
        result = pump(execution, **kwargs)
        terminal, = execution._graph.terminals
        with execution._action.context.journal._connection() as db:
            head = db.execute("SELECT head FROM runtime_operator_checkpoints WHERE "
                "json_extract(head,'$.candidate.unit.occurrence_id')=? "
                "AND json_extract(head,'$.inputs[0].completed[0][1]')>0 "
                "AND json_extract(head,'$.completion') IS NULL", (terminal,)).fetchone()
        if head:
            raise Interrupted()
        return result
    release_source = hold_source_after(monkeypatch, 2, max_grant_rows=2)
    limits = {'checkpoint_unconfirmed_rows': 2}
    with pytest.raises(Interrupted):
        with RunContext.start(tmp_path/'run', limits=limits, execution=ExecutionConfig(worker_mode='thread')) as run:
            ref = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
                data.range(8).run()
    release_source()
    with RunContext.resume(ref, execution=ExecutionConfig(worker_mode='thread')) as run:
        before = run.journal.execution_commits('action-1')
        result = data.range(8).run()
        assert run.journal.execution_commits('action-1')[:len(before)] == before
    assert result.run_ref == ref and result.committed_output_rows == 8
    assert result.completion == 'source_exhausted'


def test_cancelled_independent_heads_recover_without_starting_more_source_work(tmp_path, monkeypatch):
    from demiflow.execution.action_driver import operator_execution
    from test_operator_checkpoint_state import hold_source_after
    release = hold_source_after(monkeypatch, 2, max_grant_rows=2)
    token = SimpleNamespace(requested=False)
    def progress(stats):
        if any((stage['in'] or 0) >= 2 for stage in stats.stages.values()):
            token.requested = True
            release()
    publish = operator_execution._publish
    def interrupt(owner, heads, capacity):
        assert any(head['candidate']['unit']['occurrence_id'] in owner._graph.terminals
                   and head['completion']['reason'] == 'demand_satisfied' for head in heads)
        raise RuntimeError('after independently saved cancellation')
    monkeypatch.setattr(operator_execution, '_publish', interrupt)
    execution = ExecutionConfig(workers=1, partitions=1, worker_mode='thread')
    with pytest.raises(RuntimeError, match='independently saved cancellation'):
        with RunContext.start(tmp_path/'run', execution=execution) as run:
            reference = run.ref
            data.range(200).run(on_progress=progress, log_every=1, cancellation=token)
    monkeypatch.setattr(operator_execution, '_publish', publish)
    from demiflow.execution.sources.source_readers import RangeReader
    def forbidden(*args, **kwargs):
        raise AssertionError('Saved cancellation reopened its input')
    monkeypatch.setattr(RangeReader, '_advance', forbidden)
    # Fail after reading the completed action so the second attempt must
    # replay its original ACK. A wholly succeeded run cannot open a new attempt.
    with pytest.raises(RuntimeError, match='after cancelled result'):
        with RunContext.resume(reference, execution=execution):
            result = data.range(200).run(log_every=1)
            raise RuntimeError('after cancelled result')
    assert result.completion == 'cancelled'
    assert 0 < result.committed_output_rows < 200
    with RunContext.resume(reference, execution=execution):
        assert data.range(200).run(log_every=1) == result
