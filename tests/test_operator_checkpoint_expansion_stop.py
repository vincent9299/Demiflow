"""Directed demand stops an active expansion without a work-wide checkpoint."""
import json

import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
from test_operator_checkpoint_execution import operator_store_capability


def limits():
    return dict(memory_bytes=1536 << 20, max_scratch_bytes=512 << 20,
        max_state_bytes=1 << 20, max_control_bytes=16 << 20,
        max_row_bytes=4096, max_batch_bytes=4096, timeout_s=45,
        checkpoint_unconfirmed_rows=16, checkpoint_unconfirmed_bytes=65536)


def expansion(audit, closed):
    def expand(row):
        from itertools import count
        from pathlib import Path
        with Path(audit).open('a') as log:
            log.write('called\n')
        try:
            for number in count():
                yield {'id': number}
        finally:
            Path(closed).write_text('closed')
    return expand


@pytest.mark.parametrize('mode', ['thread', 'process'])
@pytest.mark.parametrize('interrupt', [False, True])
def test_limit_stops_active_iterator_and_restores_its_unfinished_input(
        tmp_path, monkeypatch, operator_store_capability, mode, interrupt):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.journal.operator_checkpoints import OperatorCheckpointJournal
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    from demiflow.execution.contracts.operator_checkpoint_spec import DEMAND_SCHEMA
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    def forbidden_cut(*args, **kwargs):
        raise AssertionError('Demand must not start a global checkpoint')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden_cut)
    audit, closed = tmp_path / 'calls', tmp_path / 'closed'
    expand = expansion(str(audit), str(closed))
    execution = ExecutionConfig(workers=1, partitions=1, worker_mode=mode)
    saved, confirm = OperatorCheckpointJournal.saved, OperatorCheckpointJournal.confirm
    stopped = []
    def after_commit(result, manifest):
        if (result and manifest['completion'] is not None
                and any(item['pending'] for item in manifest['inputs'])):
            stopped.append(manifest)
            raise RuntimeError('lost stopped-expansion reply')
        return result
    def lost_reply(ledger, manifest, **kwargs):
        if stopped:
            raise RuntimeError('lost stopped-expansion reply')
        return after_commit(saved(ledger, manifest, **kwargs), manifest)
    def lost_confirmation(ledger, candidate_id, **kwargs):
        if stopped:
            raise RuntimeError('lost stopped-expansion reply')
        result = confirm(ledger, candidate_id, **kwargs)
        if result:
            with ledger.journal._connection() as db:
                raw, = db.execute('SELECT head FROM runtime_operator_checkpoints WHERE head_candidate_id=?',
                                  (candidate_id,)).fetchone()
            return after_commit(result, json.loads(raw))
        return result
    if interrupt:
        monkeypatch.setattr(OperatorCheckpointJournal, 'saved', lost_reply)
        monkeypatch.setattr(OperatorCheckpointJournal, 'confirm', lost_confirmation)
    def pipeline():
        return data.range(1).flat_map(expand, concurrency=1).limit(2).take_all(
            max_rows=3, max_bytes=65536)
    def start():
        with RunContext.start(tmp_path / 'run', limits=limits(), execution=execution) as run:
            owners.append(run)
            return pipeline()
    owners = []
    if interrupt:
        # The authenticated failure reply preserves the original exception;
        # only an absent/malformed acknowledgement becomes UNKNOWN_EFFECT.
        with pytest.raises(RuntimeError, match='lost stopped-expansion reply'):
            start()
        assert stopped
        run = owners[0]
        finalizer = getattr(run, '_drain_finalizer', None)
        if finalizer is not None:
            finalizer.join(timeout=10)
            assert not finalizer.is_alive()
        assert run._lease is None
        monkeypatch.setattr(OperatorCheckpointJournal, 'saved', saved)
        monkeypatch.setattr(OperatorCheckpointJournal, 'confirm', confirm)
        def no_compile(*args, **kwargs):
            raise AssertionError('Cold recovery must use the original sealed program')
        monkeypatch.setattr(dataflow, 'compile_physical_dataflow', no_compile)
        with RunContext.resume(run.ref, execution=execution):
            assert pipeline() == [{'id': 0}, {'id': 1}]
    else:
        assert start() == [{'id': 0}, {'id': 1}]
    assert audit.read_text().splitlines() == ['called']
    assert closed.read_text() == 'closed'
    run = owners[0]
    sealed = load_execution_plan(run.directory, 'action-1', purpose='confirmed_results')
    assert sealed['physical'].operator_checkpoint['schema'] == DEMAND_SCHEMA
    occurrence = next(node.occurrence_id for node in sealed['graph'].nodes if node.kernel.kind == 'FlatMapOp')
    with run.journal._connection() as db:
        heads = [json.loads(row[0]) for row in db.execute(
            'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
    head, = [head for head in heads if head['candidate']['unit']['occurrence_id'] == occurrence]
    assert head['completion']['reason'] == 'demand_satisfied'
    assert head['inputs'][0]['represented'] == head['inputs'][0]['pending'] == [[0, 1]]
    assert head['inputs'][0]['completed'] == []
    # The original input never exhausts. No extra output should be computed
    # while waiting for the existing stop authorization to return.
    assert head['runtime']['metrics']['rows_output'] <= 4
    if not interrupt and mode == 'thread':
        from demiflow.execution.compiler_support.capabilities import operator_checkpoint_unit_limits
        physical = sealed['physical']
        old = operator_checkpoint_unit_limits(sealed['graph'], stages=physical.stages,
            exchanges=physical.exchanges, sources=physical.sources, splits=physical.splits,
            policy=physical.policy, bounds=physical.bounds,
            output_rows=physical.operator_checkpoint['units'][occurrence]['limits']['output_rows'],
            expansion_proof=True, payload_proof=True, demand_proof=False)
        assert old[occurrence]['pending_inputs'] == 0
        assert physical.operator_checkpoint['units'][occurrence]['limits']['pending_inputs'] == 1


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_limit_preserves_expanding_producers_live_shared_branch(
        tmp_path, monkeypatch, operator_store_capability, mode):
    from collections import Counter
    from demiflow.execution.action_driver import dataflow
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    def expand(row):
        for index in range(7):
            yield {'id': index}
    execution = ExecutionConfig(workers=1, partitions=1, worker_mode=mode)
    with RunContext.start(tmp_path / 'run', limits=limits(), execution=execution):
        source = data.range(1).flat_map(expand, concurrency=1)
        rows = source.limit(2).union(source).take_all(max_rows=16, max_bytes=65536)
    assert Counter(row['id'] for row in rows) == Counter([0, 1, *range(7)])


@pytest.mark.parametrize('control_mib', [64, 128])
def test_limit_stops_expansion_after_original_finite_input(
        tmp_path, monkeypatch, operator_store_capability, control_mib):
    from demiflow.execution.action_driver import dataflow
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    expand = expansion(str(tmp_path / 'calls'), str(tmp_path / 'closed'))
    declared = {**limits(), 'memory_bytes': 4 << 30, 'max_scratch_bytes': 2 << 30,
                'max_control_bytes': control_mib << 20, 'max_batch_bytes': 65536}
    with RunContext.start(tmp_path / 'run', limits=declared,
            execution=ExecutionConfig(workers=3, partitions=1, worker_mode='thread')):
        assert data.range(1).repartition(1).flat_map(expand, concurrency=1).limit(2).take_all(
            max_rows=3, max_bytes=65536) == [{'id': 0}, {'id': 1}]
    assert (tmp_path / 'closed').read_text() == 'closed'
