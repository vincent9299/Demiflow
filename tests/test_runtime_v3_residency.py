"""Real Dataset finite phases: managed exits, native cuts and exact recovery."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import pytest
from demiflow import data
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.action_driver.dataflow import DataflowExecution

LIMITS = {'memory_bytes': 80 * 1024, 'max_batch_bytes': 16 * 1024,
          'max_row_bytes': 8 * 1024, 'max_state_bytes': 128 * 1024,
          'checkpoint_interval_ms': 60000}


from _phase_residency_fixtures import run_limits, phase_contract, phase_states
from _publication_consumer_fixtures import consume_lance
from demiflow.lance.model import LanceWriteSpec

# LIMITS remains the original exported low-total envelope for other tests.
# This scenario also funds today's real controller/reply owners independently.
RUN_LIMITS = run_limits(LIMITS)


@pytest.fixture(autouse=True)
def actual_phase_contract(monkeypatch, request):
    provider = 'ray_core' if 'ray_core' in request.node.name else 'local'
    fused = request.node.name == 'test_phase_recovery_keeps_logical_input_completion_distinct_from_eoi'
    with phase_contract(monkeypatch, provider=provider, fused=fused, incremental_prefix=fused,
                        proof_path=request.getfixturevalue('tmp_path')/'phase-observations.json') as observed:
        yield observed


def dataset():
    return data.from_items([{'n': n} for n in (4, 1, 3, 2)]).sort('n').sort('n')


def carriers(run):
    facts = run.journal.execution_commits('action-1')
    return facts, phase_states(run, facts)


def test_dataset_three_phases_release_only_after_real_exit(tmp_path, monkeypatch):
    launches = []
    physical = []
    original = DataflowExecution._launch_phase
    def check_launch(ex):
        snapshot = ex.services.resources.get(ex._scheduler.scope_id)
        if launches:
            assert snapshot['allocations']
            assert all(a['cleanup'] == 'CONFIRMED' for a in snapshot['allocations'])
            assert ex._scheduler._resident_used == 0
        original(ex)
        assert ex._scheduler._resident_used + ex._physical.residency.control_reserved_bytes <= ex._bounds.max_resident_bytes
        launches.append(ex._phases[ex._phase_index])
        physical.append(ex._physical)
    monkeypatch.setattr(DataflowExecution, '_launch_phase', check_launch)
    with RunContext.start(tmp_path/'run', limits=RUN_LIMITS) as run, _local_execution(workers=1):
        assert dataset().take_all(max_rows=1_000_000, max_bytes=1024**3) == [{'n': n} for n in range(1, 5)]
        facts, states = carriers(run)
        assert len(launches) >= 3
        assert all(f['status'] == 'acked' for f in facts)
        assert all(not s['cut']['final'] for s in states[:-1]) and states[-1]['cut']['final']
        assert all(len(s['cut']['participants']) < len(states[-1]['contributions']) for s in states)
        origin = states[0]['contributions'][0]
        assert origin in states[-1]['contributions']  # original cut_id and boot_id untouched
        assert states[-1]['dataflow.sources.v3'] == states[0]['dataflow.sources.v3']
        from dataclasses import replace
        from types import SimpleNamespace
        from demiflow.execution.checkpoint.residency import validate_recovered_residency
        from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        from demiflow.execution.storage.objects import RunArtifactStore
        last = states[-1]
        image = last['image']
        validate_recovered_residency(physical[-1], image.cut, image.contributions,
            last['residency'], current_commit=facts[-1]['commit_id'], image=image)
        # Current ACKs retain exact whole-work completion roots rather than
        # keeping every historical cut file alive. Verify those actual bytes.
        store = RunArtifactStore(root=run.directory / '.dataflow-store', store_id='local',
                                 journal=None, bounds=physical[-1].bounds, readonly=True)
        verifier = SimpleNamespace(_physical=physical[-1], _store=store,
                                   _action=SimpleNamespace(context=run, action_id='action-1'))
        try:
            DataflowCheckpointCoordinator._verify_whole_material(verifier, image)
            forged = replace(image, contributions=(replace(image.contributions[0], boot_id='forged-boot'),
                                                   *image.contributions[1:]))
            with pytest.raises(DataflowError, match='ACKed work origin'):
                DataflowCheckpointCoordinator._verify_whole_material(verifier, forged)
            with pytest.raises(DataflowError, match='completed-work roots'):
                replace(image, completed_work={})
        finally:
            store.close()


def test_resume_after_committed_phase_skips_completed_workers(tmp_path, monkeypatch):
    class Interrupted(Exception): pass
    original = DataflowExecution._retire_phase
    def stop_before_retire(ex, image):
        raise Interrupted()
    with pytest.raises(Interrupted):
        with RunContext.start(tmp_path/'run', limits=RUN_LIMITS) as run, _local_execution(workers=1):
            ref = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(DataflowExecution, '_retire_phase', stop_before_retire)
                dataset().take_all(max_rows=1_000_000, max_bytes=1024**3)
    launches = []
    launch = DataflowExecution._launch_phase
    def record(ex):
        launches.extend(ex._phases[ex._phase_index])
        return launch(ex)
    with RunContext.resume(ref) as run, _local_execution(workers=1):
        before, old = carriers(run)
        completed = old[-1]['residency']['active_stages']
        with monkeypatch.context() as patch:
            patch.setattr(DataflowExecution, '_launch_phase', record)
            assert dataset().take_all(max_rows=1_000_000, max_bytes=1024**3) == [{'n': n} for n in range(1, 5)]
        assert not set(completed) & set(launches)
        after, states = carriers(run)
        assert after[0] == before[0]
        assert states[-1]['cut']['final']
        assert old[0]['contributions'][0] in states[-1]['contributions']


def test_memory_connected_group_rejected_before_launch(tmp_path, monkeypatch):
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.planning import dataflow_place
    # A fixed memory contract cannot be reinterpreted; ordinary new plans may
    # now choose durable boundaries automatically before sealing.
    def fixed_memory(graph, snapshots, stages, exchanges, *, hosts, bounds, policy, **kwargs):
        return stages, exchanges, dataflow_place.solve_residency(
            stages, exchanges, hosts=hosts, bounds=bounds, source_domains=kwargs.get('source_domains'))
    monkeypatch.setattr(dataflow_place, '_select_budgeted_residency', fixed_memory)
    launched = []
    monkeypatch.setattr(DataflowExecution, '_prepare_launch', lambda *args, **kwargs: launched.append(args))
    with pytest.raises(DataflowError, match='memory-connected group exceeds active worker budget'):
        with RunContext.start(tmp_path/'run', limits=RUN_LIMITS), _local_execution(workers=1):
            ds = data.from_items([{'n': 1}])
            for _ in range(4):
                ds = ds.map(lambda row: row)
            ds.take_all(max_rows=1_000_000, max_bytes=1024**3)
    assert launched == []


def test_ray_core_finite_phases_use_same_native_cut_protocol(tmp_path, monkeypatch):
    import tempfile
    ray = pytest.importorskip('ray')
    import ray.data
    from demiflow.data.dataset import Dataset
    from demiflow.execution.executors.ray import RayDatasetExecutor
    def forbidden(*args, **kwargs):
        raise AssertionError('Ray Data may not execute the plan')
    for name in ('from_items', 'from_arrow', 'read_datasource'):
        monkeypatch.setattr(ray.data, name, forbidden)
    try:
        ray.init(address="local", num_cpus=4, include_dashboard=False, object_store_memory=100*1024**2,
                 _temp_dir=tempfile.mkdtemp(prefix='demiflow-ray-phase-', dir='/tmp'))
        with RunContext.start(tmp_path/'run', limits=run_limits(LIMITS, provider='ray_core')) as run:
            ds = dataset()
            hosted = Dataset(ds._source, ds._plan, RayDatasetExecutor(workers=1, native_resources={'memory_bytes': run_limits(LIMITS, provider='ray_core')['memory_bytes']}))
            assert hosted.take_all(max_rows=1_000_000, max_bytes=1024**3) == [{'n': n} for n in range(1, 5)]
            facts, states = carriers(run)
            assert len(states) >= 3 and states[-1]['cut']['final']
            assert all(f['status'] == 'acked' for f in facts)
            assert states[0]['contributions'][0] in states[-1]['contributions']
    finally:
        ray.shutdown()


def test_resume_inside_first_phase_restores_finite_spool_prefix(tmp_path, monkeypatch):
    class Interrupted(Exception): pass
    pump = DataflowExecution.pump
    def interrupt(ex, **kwargs):
        result = pump(ex, **kwargs)
        if ex._checkpoint.residency and not ex._checkpoint.residency['phase_complete']:
            raise Interrupted()
        return result
    with pytest.raises(Interrupted):
        with RunContext.start(tmp_path/'run', limits={**RUN_LIMITS, 'checkpoint_rows': 2}) as run, _local_execution(workers=1):
            ref = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(DataflowExecution, 'pump', interrupt)
                dataset().take_all(max_rows=1_000_000, max_bytes=1024**3)
    with RunContext.resume(ref) as run, _local_execution(workers=1):
        assert dataset().take_all(max_rows=1_000_000, max_bytes=1024**3) == [{'n': n} for n in range(1, 5)]
        facts, states = carriers(run)
        assert not states[0]['residency']['phase_complete']
        assert states[-1]['cut']['final']
        assert len(states) > 3


from _phase_business_fixtures import limited_rows


def limited_dataset():
    return data.from_iter(limited_rows).limit(2).sort('n').sort('n')


def test_phase_recovery_keeps_logical_input_completion_distinct_from_eoi(tmp_path, monkeypatch):
    # This is 03/09/13 integration on the original explicitly sealed phase
    # topology, not a claim that the public planner selects it by default.
    class Interrupted(Exception): pass
    def stop(ex, image):
        raise Interrupted()
    with pytest.raises(Interrupted):
        with RunContext.start(tmp_path/'run', limits=RUN_LIMITS) as run, _local_execution(workers=1):
            ref = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(DataflowExecution, '_retire_phase', stop)
                limited_dataset().take_all(max_rows=1_000_000, max_bytes=1024**3)
    with RunContext.resume(ref) as run, _local_execution(workers=1):
        assert limited_dataset().take_all(max_rows=1_000_000, max_bytes=1024**3) == [{'n': 0}, {'n': 1}]
        facts, states = carriers(run)
        assert states[0]['residency']['satisfied_source_splits']
        assert states[-1]['cut']['final']
        assert any(not c['end_of_input'] for c in states[-1]['dataflow.sources.v3'])


def test_finite_phase_write_lance_commits_once_and_recovers(tmp_path, monkeypatch):
    import lance
    class Interrupted(Exception): pass
    def stop(ex, image):
        raise Interrupted()
    target = tmp_path/'output.lance'
    with pytest.raises(Interrupted):
        with RunContext.start(tmp_path/'run', limits=RUN_LIMITS) as run, _local_execution(workers=1):
            ref = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(DataflowExecution, '_retire_phase', stop)
                consume_lance(dataset(), LanceWriteSpec(str(target), mode='create'))
    assert not target.exists()  # An upstream phase must not publish an empty table.
    with RunContext.resume(ref) as run, _local_execution(workers=1):
        receipt = consume_lance(dataset(), LanceWriteSpec(str(target), mode='create'))
        assert receipt.status == 'committed' and receipt.written_rows == 4
        assert receipt.committed_version == 1
        facts, states = carriers(run)
        assert states[-1]['cut']['final']
    assert lance.dataset(str(target)).to_table().to_pylist() == [{'n': n} for n in range(1, 5)]


def test_original_total_budget_refuses_before_any_worker_launch(tmp_path, monkeypatch):
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    launched = []
    monkeypatch.setattr(DataflowExecution, '_prepare_launch', lambda *args, **kwargs: launched.append(args))
    with pytest.raises(DataflowError, match='Original control reservation') as failed:
        with RunContext.start(tmp_path / 'original-small-total', limits=LIMITS), _local_execution(workers=1):
            dataset().take_all(max_rows=1_000_000, max_bytes=1024**3)
    assert failed.value.code == 'RESOURCE_INFEASIBLE' and not launched
