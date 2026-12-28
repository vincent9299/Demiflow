"""Independent heads and original-result replay through actual Ray Core actors."""
import json
from pathlib import Path
import tempfile

import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from test_operator_checkpoint_remote import independent_unfused


@pytest.fixture(scope='module')
def private_ray():
    ray = pytest.importorskip('ray')
    from demiflow.execution.hosts.pipeline_deployment import PipelineWorkerDeployment, pipeline_worker_binding
    from runtime_v3_support import _RayDataBlocker
    assert Path(ray.__file__).is_file() and ray.ObjectRef is ray._raylet.ObjectRef
    assert not ray.is_initialized(), 'This test must own its private Ray cluster'
    with _RayDataBlocker() as blocked:
        try:
            ray.init(address='local', namespace='operator-checkpoint-test',
                     num_cpus=6, num_gpus=0, include_dashboard=False,
                     object_store_memory=128 << 20,
                     _temp_dir=tempfile.mkdtemp(prefix='demiflow-op-ray-', dir='/tmp'))
            binding = PipelineWorkerDeployment('operator-test-ray', 'v1', 'ray_core', 'operator-checkpoint-test')
            with pipeline_worker_binding(binding):
                yield ray
        finally:
            if ray.is_initialized():
                ray.shutdown()
            assert not blocked.attempts, 'Independent recovery must not import Ray Data'


@pytest.fixture
def ray_store(tmp_path, private_ray):
    from demiflow.execution.hosts.capacity import local_capacity_domain
    from test_host_domain_proofs import declaration
    host = 'ray-' + private_ray.get_runtime_context().get_node_id()
    path = declaration(tmp_path, provider='ray_core', hosts=(host,))
    with local_capacity_domain(str(tmp_path / 'capacity'), store_capabilities=path):
        yield


@pytest.mark.parametrize('typed', [False, True])
def test_default_state_recovers_across_original_ray_workers(tmp_path, monkeypatch, ray_store, typed):
    from operator_checkpoint_state_fixture import RunningTotal, TypedHookTotal
    from test_operator_checkpoint_measured_capacity import (
        test_default_state_capacity_recovers_original_state_and_consumed_prefix)
    test_default_state_capacity_recovers_original_state_and_consumed_prefix(
        tmp_path, monkeypatch, None, 'thread', TypedHookTotal if typed else RunningTotal,
        execution=ExecutionConfig(worker_host_ref='operator-test-ray', workers=3, partitions=1),
        unfused=True)


def test_default_native_file_restores_paid_results_across_ray_workers(tmp_path, monkeypatch, ray_store):
    from test_operator_checkpoint_file_sources import test_native_file_cold_resume_reuses_confirmed_paid_rows
    test_native_file_cold_resume_reuses_confirmed_paid_rows(
        tmp_path, monkeypatch, None, 'lance', True,
        execution=ExecutionConfig(worker_host_ref='operator-test-ray', workers=3, partitions=1))


def test_fused_join_restores_original_ports_and_partial_output_on_ray(tmp_path, monkeypatch, ray_store):
    from test_operator_checkpoint_finite_join import test_join_retains_both_original_ports_and_partial_output
    test_join_retains_both_original_ports_and_partial_output(
        tmp_path, monkeypatch, None, 'process', 1, True, 40, fused=True,
        execution=ExecutionConfig(worker_host_ref='operator-test-ray', workers=1, partitions=1))


def test_wider_fixed_scan_recovers_original_paid_results_on_ray(tmp_path, monkeypatch, ray_store):
    from test_operator_checkpoint_file_sources import test_native_file_cold_resume_reuses_confirmed_paid_rows
    test_native_file_cold_resume_reuses_confirmed_paid_rows(
        tmp_path, monkeypatch, None, 'lance', True, fixed_width=True,
        execution=ExecutionConfig(worker_host_ref='operator-test-ray', workers=3, partitions=1))


def test_default_partial_batch_restores_members_on_ray(tmp_path, monkeypatch, ray_store):
    from test_operator_checkpoint_execution import test_partial_business_batch_restores_exact_members_before_final_tail
    test_partial_business_batch_restores_exact_members_before_final_tail(
        tmp_path, monkeypatch, None, 'thread', True,
        execution=ExecutionConfig(worker_host_ref='operator-test-ray', workers=1, partitions=1))


def test_ray_limit_closes_active_expansion_without_a_common_boundary(tmp_path, monkeypatch, ray_store):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
    from test_operator_checkpoint_expansion_stop import expansion, limits
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    def forbidden(*args, **kwargs):
        raise AssertionError('Directed Ray stop requested a common cut')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    audit, closed = tmp_path / 'calls', tmp_path / 'closed'
    expand = expansion(str(audit), str(closed))
    declared = {**limits(), 'max_control_bytes': 24 << 20, 'max_batch_bytes': 8192, 'timeout_s': 90}
    with RunContext.start(tmp_path / 'run', limits=declared,
            execution=ExecutionConfig(worker_host_ref='operator-test-ray', workers=1, partitions=1)) as run:
        assert data.range(1).flat_map(expand, concurrency=1).limit(2).take_all(
            max_rows=3, max_bytes=65536) == [{'id': 0}, {'id': 1}]
    assert audit.read_text().splitlines() == ['called']
    assert closed.read_text() == 'closed'
    with run.journal._connection() as db:
        heads = [json.loads(row[0]) for row in db.execute(
            'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
    stopped, = [head for head in heads if any(item['pending'] for item in head['inputs'])]
    assert stopped['completion']['reason'] == 'demand_satisfied'
    assert stopped['inputs'][0]['pending'] == [[0, 1]]
    assert stopped['inputs'][0]['completed'] == []
    assert stopped['runtime']['metrics']['rows_output'] <= 4


@pytest.mark.parametrize(('boundary', 'finite', 'default_resources'), [
    ('prefix', False, False), ('final', False, False), ('final', True, False), ('prefix', False, True)])
def test_original_ray_workers_restore_independent_results(
        tmp_path, monkeypatch, ray_store, boundary, finite, default_resources):
    import os
    from demiflow.execution.action_driver import dataflow, operator_execution
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_unfused)
    def forbidden(*args, **kwargs):
        raise AssertionError('Independent Ray recovery requested a common cut or recompilation')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    audit = str(tmp_path / 'answers.jsonl')
    def paid(row):
        import os
        import time
        import uuid
        import json
        import demiflow
        time.sleep(0.05)
        value = dict(id=row['id'], answer=uuid.uuid4().hex)
        with open(audit, 'a') as stream:
            stream.write(json.dumps(dict(value=value, pid=os.getpid(), module=demiflow.__file__)) + '\n')
        return value
    def pipeline():
        rows = data.range(24).map(paid, concurrency=1, node_concurrency=1)
        if finite:
            rows = rows.sort('id')
        return rows.take_all(max_rows=24, max_bytes=1 << 20)
    selected = []
    def capture(owner):
        assert owner._policy.provider == 'ray_core'
        if finite:
            assert any(edge.mode == 'finite_sealed' for edge in owner._physical.exchanges)
        occurrence, = [node.occurrence_id for node in owner._graph.nodes if node.kernel.kind == 'MapOp']
        with owner._action.context.journal._connection() as db:
            heads = [json.loads(row[0]) for row in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
        head = next((head for head in heads if head['candidate']['unit']['occurrence_id'] == occurrence), None)
        if (head is not None and any(item['completed'] for item in head['inputs'])
                and (head['completion'] is not None) == (boundary == 'final')):
            selected.append(head)
            raise RuntimeError('interrupt independent Ray checkpoint')
    pump = dataflow.DataflowExecution._pump_once
    def interrupt(owner, **kwargs):
        result = pump(owner, **kwargs)
        capture(owner)
        return result
    def final(owner, heads, capacity):
        capture(owner)
        raise AssertionError('Ray map did not confirm its final head')
    execution = ExecutionConfig(worker_host_ref='operator-test-ray', workers=2 if finite else 3, partitions=1)
    with pytest.raises(RuntimeError, match='independent Ray checkpoint') as interrupted:
        with RunContext.start(tmp_path / 'run', limits={} if default_resources else {
                # The finite producer also retains a full original tail and
                # sealed forest; its minimum proof exceeds the scalar 384 MiB.
                'memory_bytes': 1536 << 20, 'max_scratch_bytes': (1024 if finite else 384) << 20,
                # Ray's existing receiver retains three 2 MiB raw windows
                # beside completion, metadata and decoded checkpoint requests.
                'max_state_bytes': 1 << 20, 'max_control_bytes': 24 << 20,
                # Sort's original run and reference windows share the finite
                # batch workspace; scalar transport's 8 KiB is not that grant.
                'max_row_bytes': 4096, 'max_batch_bytes': (32 << 20) if finite else 8192, 'timeout_s': 120,
                'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
                execution=execution) as run:
            reference = run.ref
            with monkeypatch.context() as fault:
                if boundary == 'prefix':
                    fault.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
                else:
                    fault.setattr(operator_execution, '_publish', final)
                pipeline()
    if default_resources:
        from demiflow.execution.seal.sealed_plans import load_execution_plan
        from demiflow.execution.contracts.operator_checkpoint_spec import INPUT_CAPACITY_SCHEMA
        sealed = load_execution_plan(run.directory, 'action-1', purpose='confirmed_results')['physical']
        assert sealed.bounds.max_resident_bytes == 256 << 20
        assert sealed.bounds.max_row_bytes == 16 << 20
        assert sealed.operator_checkpoint['schema'] == INPUT_CAPACITY_SCHEMA
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(20)
        assert not finalizer.is_alive(), getattr(interrupted.value, '__notes__', ())
    assert run._lease is None and len(selected) == 1
    before = [json.loads(line) for line in Path(audit).read_text().splitlines()]
    assert all(item['pid'] != os.getpid() for item in before)
    assert all(Path(item['module']).resolve().is_relative_to(Path(__file__).resolve().parents[1]) for item in before)
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    with RunContext.resume(reference, execution=execution) as resumed:
        rows = pipeline()
        assert resumed.journal.execution_commits('action-1')[-1]['status'] == 'acked'
    assert sorted(row['id'] for row in rows) == list(range(24))
    after = [json.loads(line)['value'] for line in Path(audit).read_text().splitlines()]
    confirmed = {index for item in selected[0]['inputs'] for start, end in item['completed']
                 for index in range(start, end)}
    assert confirmed
    for index in confirmed:
        original, = [item['value'] for item in before if item['value']['id'] == index]
        assert [row for row in rows if row['id'] == index] == [original]
        assert [row for row in after if row['id'] == index] == [original]


def test_legacy_ray_early_stop_retires_the_same_original_owners(tmp_path, monkeypatch, ray_store):
    from _checkpoint_protocol_fixtures import select_legacy_checkpoint
    select_legacy_checkpoint(monkeypatch)
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    with RunContext.start(tmp_path / 'run', limits={
            'memory_bytes': 1536 << 20, 'max_scratch_bytes': 384 << 20,
            'max_state_bytes': 1 << 20, 'max_control_bytes': 24 << 20,
            'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 120},
            execution=ExecutionConfig(worker_host_ref='operator-test-ray', workers=3, partitions=1)) as run:
        assert data.range(24).take(3) == [
            {'id': i} for i in range(3)]
        assert run.journal.execution_commits('action-1')[-1]['status'] == 'acked'
        sealed = load_execution_plan(run.directory, 'action-1', purpose='confirmed_results')
        assert sealed['physical'].operator_checkpoint is None
    assert run._lease is None


def test_new_driver_restores_ray_results_after_actual_process_exit(tmp_path, private_ray):
    import os
    import subprocess
    import sys
    script = tmp_path / 'driver.py'
    script.write_text('''
import json, os, sys
from pathlib import Path
import ray
from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.contracts.recovery_contract import RunRef
from demiflow.execution.action_driver import dataflow
from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
from demiflow.execution.hosts.capacity import local_capacity_domain
from demiflow.execution.hosts.pipeline_deployment import PipelineWorkerDeployment, pipeline_worker_binding
from test_host_domain_proofs import declaration
from test_operator_checkpoint_remote import independent_unfused
from runtime_v3_support import _RayDataBlocker
root, address, mode = Path(sys.argv[1]), sys.argv[2], sys.argv[3]
audit = str(root / 'answers.jsonl')
def paid(row):
    import time, uuid, json, os
    time.sleep(.1)
    result = dict(id=row['id'], answer=uuid.uuid4().hex)
    with open(audit, 'a') as out:
        out.write(json.dumps(dict(value=result, pid=os.getpid())) + '\\n')
    return result
def pipeline():
    return data.range(24).map(paid, concurrency=1, node_concurrency=1).take_all(max_rows=24, max_bytes=1048576)
def forbidden(*args, **kwargs):
    raise AssertionError('Independent restart requested a common cut or recompiled its original plan')
DataflowCheckpointCoordinator.begin = forbidden
DataflowCheckpointCoordinator.recover = forbidden
dataflow.compile_physical_dataflow = independent_unfused if mode == 'start' else forbidden
pump = dataflow.DataflowExecution._pump_once
def killed(owner, **kwargs):
    result = pump(owner, **kwargs)
    occurrence, = [node.occurrence_id for node in owner._graph.nodes if node.kernel.kind == 'MapOp']
    with owner._action.context.journal._connection() as db:
        heads = [json.loads(row[0]) for row in db.execute('SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
    for head in heads:
        if (head['candidate']['unit']['occurrence_id'] == occurrence and head['completion'] is None
                and any(item['completed'] for item in head['inputs'])):
            (root / 'selected.json').write_text(json.dumps(head))
            os._exit(73)
    return result
if mode == 'start':
    dataflow.DataflowExecution._pump_once = killed
with _RayDataBlocker() as blocked:
    ray.init(address=address, namespace='operator-checkpoint-test')
    binding = PipelineWorkerDeployment('operator-test-ray', 'v1', 'ray_core', 'operator-checkpoint-test')
    host = 'ray-' + ray.get_runtime_context().get_node_id()
    capability = declaration(root, provider='ray_core', hosts=(host,))
    config = ExecutionConfig(worker_host_ref='operator-test-ray', workers=3, partitions=1)
    with pipeline_worker_binding(binding), local_capacity_domain(str(root / 'capacity'), store_capabilities=capability):
        context = (RunContext.start(root / 'run', limits={
            'memory_bytes': 1536 << 20, 'max_scratch_bytes': 384 << 20,
            'max_state_bytes': 1 << 20, 'max_control_bytes': 24 << 20,
            'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 120,
            'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192}, execution=config)
            if mode == 'start' else RunContext.resume(RunRef(**json.loads((root / 'ref.json').read_text())), execution=config))
        with context as run:
            (root / 'ref.json').write_text(json.dumps(dict(directory=str(run.ref.directory), run_id=run.ref.run_id)))
            rows = pipeline()
            assert mode == 'resume'
            assert run.journal.execution_commits('action-1')[-1]['status'] == 'acked'
            (root / 'result.json').write_text(json.dumps(dict(rows=rows, driver_pid=os.getpid())))
        assert run._lease is None
    ray.shutdown()
    assert not blocked.attempts
''')
    address = private_ray.get_runtime_context().gcs_address
    checkout = Path(__file__).resolve().parents[1]
    environment = {**os.environ, 'PYTHONPATH': os.pathsep.join((str(checkout), str(checkout / 'tests')))}
    for mode, expected in (('start', 73), ('resume', 0)):
        result = subprocess.run([sys.executable, '-B', str(script), str(tmp_path), address, mode],
            env=environment, cwd=checkout, capture_output=True, text=True, timeout=180)
        assert result.returncode == expected, result.stdout + result.stderr
    head = json.loads((tmp_path / 'selected.json').read_text())
    confirmed = {index for item in head['inputs'] for start, end in item['completed'] for index in range(start, end)}
    result = json.loads((tmp_path / 'result.json').read_text())
    rows = result['rows']
    audit = [json.loads(line) for line in (tmp_path / 'answers.jsonl').read_text().splitlines()]
    assert confirmed and sorted(row['id'] for row in rows) == list(range(24))
    assert all(item['pid'] not in (os.getpid(), result['driver_pid']) for item in audit)
    for index in confirmed:
        original, = [item['value'] for item in audit if item['value']['id'] == index]
        assert [row for row in rows if row['id'] == index] == [original]


@pytest.mark.parametrize('default_resources', [False, True])
def test_ray_consumer_close_finishes_original_independent_units(tmp_path, monkeypatch, ray_store, default_resources):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from test_operator_checkpoint_terminal_batches import limits, heads
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_unfused)
    def forbidden(*args, **kwargs):
        raise AssertionError('Iterator close must not initiate a coordinated checkpoint')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    with RunContext.start(tmp_path / 'run', limits={} if default_resources else {**limits(), 'memory_bytes':1536 << 20,
            'max_scratch_bytes':512 << 20, 'max_control_bytes':32 << 20, 'timeout_s':90},
            execution=ExecutionConfig(worker_host_ref='operator-test-ray', workers=3, partitions=1)) as run:
        if default_resources:
            from operator_checkpoint_measured_fixture import mapped
            source = data.range(4096).map(mapped, concurrency=1, node_concurrency=1)
        else:
            source = data.range(4096).select_columns(['id'])
        rows = source.iter_rows()
        assert next(rows) == ({'id': 0, 'value': 0} if default_resources else {'id': 0})
        rows.close()
        saved = heads(run)
        assert all(head['completion'] is not None for head in saved)
        source, = [head for head in saved if head['source_cursor']]
        assert not source['source_cursor']['end_of_input']
        assert source['completion']['reason'] == 'demand_satisfied'
        assert run.journal.execution_commits('action-1')[-1]['status'] == 'acked'
    assert run._lease is None


def test_ordinary_ray_run_defaults_to_independent_protocol(tmp_path, monkeypatch, ray_store):
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    def forbidden(*args, **kwargs):
        raise AssertionError('Ordinary Ray run constructed the old cut coordinator')
    monkeypatch.setattr(DataflowCheckpointCoordinator, '__init__', forbidden)
    result = data.range(6).select_columns(['id']).run(directory=tmp_path / 'run',
        execution=ExecutionConfig(worker_host_ref='operator-test-ray', workers=1, partitions=1))
    assert result.committed_output_rows == 6
    sealed = load_execution_plan(result.run_ref.directory, result.action_id, purpose='confirmed_results')
    assert sealed['physical'].operator_checkpoint is not None


def test_resident_ray_workers_return_credit_off_driver(tmp_path, monkeypatch, ray_store):
    from test_worker_exchange_control import observe, passthrough
    direct, traffic = observe(monkeypatch)
    result = data.range(24).map(passthrough, concurrency=2).run(directory=tmp_path / 'run',
        execution=ExecutionConfig(worker_host_ref='operator-test-ray', workers=4, partitions=1,
                                  native_resources={'max_row_bytes': 8192}))
    assert result.committed_output_rows == 24
    assert direct and not traffic
