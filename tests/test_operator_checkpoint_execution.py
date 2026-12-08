"""Execute explicit independent plans through actual original SDK services."""
from demiflow import data
from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
import pytest


@pytest.fixture
def operator_store_capability(tmp_path):
    from demiflow.execution.hosts.capacity import local_capacity_domain
    from test_host_domain_proofs import declaration
    with local_capacity_domain(str(tmp_path / 'capacity'), store_capabilities=declaration(tmp_path)):
        yield


def test_many_local_saves_reuse_receipts_within_the_original_metadata_limit(
        tmp_path, monkeypatch, operator_store_capability):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.journal.operator_checkpoints import OperatorCheckpointJournal
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    compact, retired = OperatorCheckpointJournal.compact_retired_metadata, []
    def observed(ledger, **kwargs):
        result = compact(ledger, **kwargs)
        retired.append(result)
        return result
    monkeypatch.setattr(OperatorCheckpointJournal, 'compact_retired_metadata', observed)
    with RunContext.start(tmp_path / 'run', limits={
            'max_scratch_bytes': 128 << 20, 'max_state_bytes': 1 << 20, 'max_control_bytes': 8 << 20,
            'max_row_bytes': 4096, 'max_batch_bytes': 4096, 'max_artifacts': 128, 'timeout_s': 180,
            'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread')) as run:
        assert data.range(90).select_columns(['id']).take_all(max_rows=100, max_bytes=1048576) == [
            {'id': index} for index in range(90)]
        assert sum(item['closures'] for item in retired) > 128
        assert sum(item['staging'] for item in retired) > 128
        with run.journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_artifact_closures').fetchone()[0] < 128
            assert db.execute('SELECT count(*) FROM runtime_commits').fetchone() == (1,)


def test_small_rows_coalesce_in_a_fixed_byte_window_without_per_row_save_transactions(
        tmp_path, monkeypatch, operator_store_capability):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.journal.operator_checkpoints import OperatorCheckpointJournal
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    from demiflow.execution.worker.operator_snapshot import OperatorSnapshot
    capture, holdings = OperatorSnapshot.capture, []
    def observed_capture(owner, candidate):
        handle = capture(owner, candidate)
        maximum = owner.unit.slot.capture_bytes
        released = (max(0, owner.unit.outputs.memory_bytes - handle.output.retained_bytes)
            + max(0, owner.image_bytes - (0 if handle.image is None else len(handle.image))))
        assert handle.retained_bytes <= handle.capture_bytes == maximum - released
        holdings.append((handle.capture_bytes, maximum))
        return handle
    monkeypatch.setattr(OperatorSnapshot, 'capture', observed_capture)
    def forbidden(*args, **kwargs):
        raise AssertionError('Independent execution computed an old global checkpoint trigger')
    monkeypatch.setattr(dataflow.DataflowExecution, '_checkpoint_progress', forbidden)
    saved, extents = OperatorCheckpointJournal.saved, []
    def observe(ledger, manifest, **kwargs):
        result = saved(ledger, manifest, **kwargs)
        extents.extend(sum(end - start for start, end in segment['coverage'])
            for output in manifest['outputs'] for segment in output['segments'])
        return result
    monkeypatch.setattr(OperatorCheckpointJournal, 'saved', observe)
    with RunContext.start(tmp_path / 'run', limits={
            'max_scratch_bytes': 256 << 20, 'max_state_bytes': 1 << 20, 'max_control_bytes': 8 << 20,
            'max_row_bytes': 4096, 'max_batch_bytes': 4096, 'timeout_s': 180,
            'checkpoint_unconfirmed_rows': 64, 'checkpoint_unconfirmed_bytes': 262144},
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread')) as run:
        assert data.range(64).select_columns(['id']).take_all(max_rows=200, max_bytes=1048576) == [
            {'id': index} for index in range(64)]
        assert max(extents) > 1
        assert holdings and all(held <= maximum for held, maximum in holdings)
        assert any(held < maximum for held, maximum in holdings)
        from demiflow.execution.seal.sealed_plans import load_execution_plan
        sealed = load_execution_plan(run.directory, 'action-1', purpose='confirmed_results')
        assert min(unit['limits']['output_rows'] for unit in sealed['physical'].operator_checkpoint['units'].values()) >= 8
        with run.journal._connection() as db:
            assert db.execute('SELECT max(head_version) FROM runtime_operator_checkpoints').fetchone()[0] < 32


@pytest.mark.parametrize('default_resources', [False, True])
def test_confirmed_nondeterministic_results_are_replayed_without_new_calls(
        tmp_path, monkeypatch, operator_store_capability, default_resources):
    import json
    from pathlib import Path
    from demiflow.execution.action_driver import dataflow
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    audit = str(tmp_path / 'paid-calls.jsonl')
    def paid(row):
        import json
        import uuid
        result = dict(id=row['id'], answer=uuid.uuid4().hex)
        with open(audit, 'a') as stream:
            stream.write(json.dumps(result) + '\n')
        return result
    original, confirmed = dataflow.DataflowExecution._pump_once, []
    def interrupt(execution, **kwargs):
        result = original(execution, **kwargs)
        with execution._action.context.journal._connection() as db:
            heads = db.execute("SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL "
                "AND (json_extract(head,'$.state_refs.kernel') IS NOT NULL OR json_extract(head,'$.kernel') IS NOT NULL) "
                "AND json_extract(head,'$.inputs[0].completed[0][1]')>0 "
                "AND json_extract(head,'$.completion') IS NULL").fetchall()
        if heads:
            confirmed.extend(json.loads(head)['inputs'][0]['completed'] for head, in heads)
            raise RuntimeError('interrupt after paid result confirmation')
        return result
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
    if default_resources:
        from demiflow.execution.worker.operator_unit import OperatorUnitBinding
        ready = OperatorUnitBinding.ready_for_input
        def hold_original_prefix(unit, **kwargs):
            # Keep a real partial result available until its asynchronous
            # confirmation. Fault timing must not depend on twelve cheap
            # callbacks finishing before the ordinary coalescing delay.
            if (unit.kernel is not None and unit.kernel._spec.kind == 'MapOp'
                    and unit.kernel._emitted >= 3 and unit.slot.version == 0):
                return False
            return ready(unit, **kwargs)
        monkeypatch.setattr(OperatorUnitBinding, 'ready_for_input', hold_original_prefix)
    with pytest.raises(RuntimeError, match='interrupt after paid result confirmation'):
        with RunContext.start(tmp_path / 'run', limits={} if default_resources else {
                'max_scratch_bytes': 128 << 20, 'max_state_bytes': 1 << 20, 'max_control_bytes': 8 << 20,
                'max_row_bytes': 4096, 'max_batch_bytes': 4096, 'timeout_s': 60,
                'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
                execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread')) as run:
            reference = run.ref
            data.range(12).map(paid, concurrency=1, node_concurrency=1).take_all(max_rows=100, max_bytes=1048576)
    assert len(confirmed) == 1
    before = [json.loads(line) for line in Path(audit).read_text().splitlines()]
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', original)
    with RunContext.resume(reference, execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread')):
        rows = data.range(12).map(paid, concurrency=1, node_concurrency=1).take_all(max_rows=100, max_bytes=1048576)
    after = [json.loads(line) for line in Path(audit).read_text().splitlines()]
    assert sorted(row['id'] for row in rows) == list(range(12))
    for start, end in confirmed[0]:
        for index in range(start, end):
            original_result, = [row for row in before if row['id'] == index]
            assert [row for row in after if row['id'] == index] == [original_result]
            assert [row for row in rows if row['id'] == index] == [original_result]


@pytest.mark.parametrize(('mode', 'default_resources'), [('thread', False), ('thread', True), ('process', True)])
def test_partial_business_batch_restores_exact_members_before_final_tail(
        tmp_path, monkeypatch, operator_store_capability, mode, default_resources, execution=None, unfused=False):
    from demiflow.execution.action_driver import dataflow
    from test_operator_checkpoint_remote import independent_unfused
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow',
        independent_unfused if unfused else compile_operator_checkpoint_dataflow)
    def batch(rows):
        return [{'members': [row['id'] for row in rows]}]
    def pipeline():
        return data.range(11).map_batches(batch, batch_size=3, batch_format='rows')
    original, saved = dataflow.DataflowExecution._pump_once, []
    from test_operator_checkpoint_state import hold_source_after
    release_source = hold_source_after(monkeypatch, 2, max_grant_rows=2)
    def interrupt(execution, **kwargs):
        result = original(execution, **kwargs)
        with execution._action.context.journal._connection() as db:
            pending = db.execute("SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL "
                "AND (json_extract(head,'$.state_refs.kernel') IS NOT NULL OR json_extract(head,'$.kernel') IS NOT NULL) "
                "AND json_extract(head,'$.inputs[0].pending[0][1]')>0 LIMIT 1").fetchone()
        if pending:
            saved.append(pending[0])
            raise RuntimeError('interrupt with saved partial business batch')
        return result
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
    config = execution or ExecutionConfig(workers=1, partitions=1, worker_mode=mode)
    declared = None if default_resources else {
        'max_scratch_bytes': 128 << 20, 'max_state_bytes': 1 << 20, 'max_control_bytes': 8 << 20,
        'max_row_bytes': 4096, 'max_batch_bytes': 16384, 'max_output_rows': 4, 'timeout_s': 60,
        'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192}
    with pytest.raises(RuntimeError, match='interrupt with saved partial business batch'):
        with RunContext.start(tmp_path / 'run', limits=declared, execution=config) as run:
            reference = run.ref
            if default_resources:
                assert run.limits['memory_bytes'] == 256 << 20
                assert run.limits['max_row_bytes'] == 16 << 20
            pipeline().take_all(max_rows=20, max_bytes=1048576)
    assert len(saved) == 1
    release_source()
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', original)
    def forbidden(*args, **kwargs):
        raise AssertionError('Partial batch recovery recompiled its original plan')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    with RunContext.resume(reference, execution=config):
        assert pipeline().take_all(max_rows=20, max_bytes=1048576) == [
            {'members': [0, 1, 2]}, {'members': [3, 4, 5]}, {'members': [6, 7, 8]}, {'members': [9, 10]}]


@pytest.mark.parametrize('worker_mode,count', [('thread', 0), ('thread', 3), ('process', 19)])
def test_original_worker_runs_and_publishes_without_a_global_cut(
        tmp_path, monkeypatch, worker_mode, count, operator_store_capability):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.storage import operator_gc
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    original_collect, collected = operator_gc.collect_retired_operator_material, []
    def collect(*args, **kwargs):
        result = original_collect(*args, **kwargs)
        collected.append(result['removed'])
        return result
    monkeypatch.setattr(operator_gc, 'collect_retired_operator_material', collect)
    def forbidden(*args, **kwargs):
        raise AssertionError('Independent execution requested a global cut')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    with pytest.raises(RuntimeError, match='interrupt after confirmed action'), RunContext.start(tmp_path / 'run', limits={
            'max_scratch_bytes': 128 << 20, 'max_state_bytes': 1 << 20, 'max_control_bytes': 8 << 20,
            'max_row_bytes': 4096, 'max_batch_bytes': 4096, 'timeout_s': 60,
            'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode=worker_mode)) as run:
        rows = data.range(count).select_columns(['id']).take_all(max_rows=100, max_bytes=1048576)
        assert rows == [{'id': index} for index in range(count)]
        facts = run.journal.execution_commits('action-1')
        assert len(facts) == 1 and facts[0]['status'] == 'acked'
        with run.journal._connection() as db:
            heads = db.execute("SELECT status,json_extract(head,'$.completion.reason') FROM runtime_operator_checkpoints").fetchall()
            assert db.execute('SELECT count(*) FROM runtime_operator_segments').fetchone() == (0,)
            assert db.execute('SELECT count(*) FROM runtime_operator_segment_ranges').fetchone() == (0,)
            if count >= 19:
                assert sum(collected) > 0
        assert heads == [('idle', 'input_exhausted')] * 3
        reference = run.ref
        raise RuntimeError('interrupt after confirmed action')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    with RunContext.resume(reference, execution=ExecutionConfig(workers=1, partitions=1, worker_mode=worker_mode)) as run:
        assert data.range(count).select_columns(['id']).take_all(max_rows=100, max_bytes=1048576) == rows
        assert len(run.journal.execution_commits('action-1')) == 1


@pytest.mark.parametrize('point', ['after_intent', 'after_prepared', 'after_sink_commit_before_receipt'])
def test_final_target_reconciliation_does_not_restart_independent_units(tmp_path, monkeypatch, point):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint import commit
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    def fail(name, commit_id):
        if name == point:
            raise RuntimeError('interrupt original target publication')
    with monkeypatch.context() as fault:
        fault.setattr(commit, 'fault_point', fail)
        with pytest.raises(RuntimeError, match='interrupt original target publication'):
            with RunContext.start(tmp_path / 'run', limits={
                    'max_scratch_bytes': 128 << 20, 'max_state_bytes': 1 << 20, 'max_control_bytes': 8 << 20,
                    'max_row_bytes': 4096, 'max_batch_bytes': 4096, 'timeout_s': 60},
                    execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread')) as run:
                reference = run.ref
                data.range(3).select_columns(['id']).take_all(max_rows=10, max_bytes=1048576)
    def forbidden(*args, **kwargs):
        raise AssertionError('Final target recovery started new computation')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    monkeypatch.setattr(dataflow.DataflowExecution, '_launch_phase', forbidden)
    with RunContext.resume(reference, execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread')) as run:
        assert data.range(3).select_columns(['id']).take_all(max_rows=10, max_bytes=1048576) == [
            {'id': index} for index in range(3)]
        facts = run.journal.execution_commits('action-1')
        assert len(facts) == 1 and facts[0]['status'] == 'acked'


@pytest.mark.parametrize('worker_mode,interruption', [('thread', 'source'), ('process', 'terminal')])
def test_interruption_retires_only_exited_candidates_and_keeps_confirmed_heads(tmp_path, monkeypatch, worker_mode, interruption):
    from demiflow.execution.action_driver import dataflow
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    original = dataflow.DataflowExecution._pump_once
    observed = []
    def interrupt(execution, **kwargs):
        result = original(execution, **kwargs)
        with execution._action.context.journal._connection() as db:
            predicate = ("json_extract(head,'$.source_cursor.next_sequence')>0" if interruption == 'source' else
                "json_extract(head,'$.state_refs.terminal') IS NOT NULL "
                "AND json_extract(head,'$.inputs[0].represented[0][1]')>0")
            saved = db.execute("SELECT head_version FROM runtime_operator_checkpoints WHERE "
                "head IS NOT NULL AND json_extract(head,'$.completion') IS NULL AND " + predicate + " LIMIT 1").fetchone()
        if saved is not None:
            observed.append(execution)
            raise RuntimeError('interrupt after independent source confirmation')
        return result
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
    with pytest.raises(RuntimeError, match='interrupt after independent source confirmation'):
        with RunContext.start(tmp_path / 'run', limits={
                'max_scratch_bytes': 128 << 20, 'max_state_bytes': 1 << 20, 'max_control_bytes': 8 << 20,
                'max_row_bytes': 4096, 'max_batch_bytes': 4096, 'timeout_s': 60,
                'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
                execution=ExecutionConfig(workers=1, partitions=1, worker_mode=worker_mode)):
            data.range(30).select_columns(['id']).take_all(max_rows=100, max_bytes=1048576)
    assert len(observed) == 1
    execution = observed[0]
    assert execution._control_physically_closed, "\n".join(getattr(execution._failure, "__notes__", ()))
    with execution._action.context.journal._connection() as db:
        assert db.execute('SELECT count(*) FROM runtime_operator_checkpoints WHERE candidate_id IS NOT NULL').fetchone() == (0,)
        assert db.execute('SELECT count(*) FROM runtime_operator_checkpoints WHERE head IS NOT NULL').fetchone()[0] > 0
        assert db.execute('SELECT count(*) FROM runtime_commits').fetchone() == (0,)
    monkeypatch.setattr(dataflow.DataflowExecution, '_pump_once', original)
    def forbidden(*args, **kwargs):
        raise AssertionError('Independent recovery attempted compilation or global recovery')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    if interruption == 'source':
        from demiflow.execution.journal.run_journal import RunJournal
        from demiflow.execution.contracts.operator_restore import PAGED_MEDIA as MEDIA
        retain, lost = RunJournal.retain_artifact_closure, []
        def lose_carrier_reply(journal, fence, reference, **kwargs):
            result = retain(journal, fence, reference, **kwargs)
            if reference.media_type == MEDIA and not lost:
                lost.append(reference)
                raise ConnectionError('original restore carrier reply lost')
            return result
        with monkeypatch.context() as fault:
            fault.setattr(RunJournal, 'retain_artifact_closure', lose_carrier_reply)
            with pytest.raises(ConnectionError, match='original restore carrier reply lost'):
                with RunContext.resume(execution._action.context.ref,
                        execution=ExecutionConfig(workers=1, partitions=1, worker_mode=worker_mode)):
                    data.range(30).select_columns(['id']).take_all(max_rows=100, max_bytes=1048576)
        assert lost
        # A killed Driver cannot run __exit__ or close. Exercise both the
        # live selection pin and the later transferred dispatch root using
        # independent interpreters, then let the original resume path retire
        # only the fenced-out owners before opening source credits again.
        import subprocess
        import sys
        script = '''
import os, sys
from demiflow import data
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.contracts.recovery_contract import RunRef
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.journal.operator_checkpoints import OperatorCheckpointJournal
from demiflow.execution.contracts.operator_restore import PAGED_MEDIA as MEDIA
retain = RunJournal.retain_artifact_closure
end = OperatorCheckpointJournal.end_recovery_selection
def killed_retain(journal, fence, reference, **kwargs):
    result = retain(journal, fence, reference, **kwargs)
    if reference.media_type == MEDIA and sys.argv[3] == 'selection':
        os._exit(73)
    return result
def killed_end(ledger, owner):
    result = end(ledger, owner)
    if sys.argv[3] == 'carrier':
        os._exit(73)
    return result
RunJournal.retain_artifact_closure = killed_retain
OperatorCheckpointJournal.end_recovery_selection = killed_end
with RunContext.resume(RunRef(sys.argv[1], sys.argv[2]),
        execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread')):
    data.range(30).select_columns(['id']).take_all(max_rows=100, max_bytes=1048576)
'''
        reference = execution._action.context.ref
        for window in ('selection', 'carrier'):
            result = subprocess.run([sys.executable, '-B', '-c', script,
                str(reference.directory), reference.run_id, window], capture_output=True, text=True, timeout=60)
            assert result.returncode == 73, result.stdout + result.stderr
    with RunContext.resume(execution._action.context.ref,
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode=worker_mode)) as run:
        assert data.range(30).select_columns(['id']).take_all(max_rows=100, max_bytes=1048576) == [
            {'id': index} for index in range(30)]
        assert len(run.journal.execution_commits('action-1')) == 1
