"""Saved control scalars are checked before terminal or runner state adoption."""
import copy
from collections import deque
from dataclasses import replace
import threading
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document, identity
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from demiflow.execution.worker.frame_workspace import FrameWorkspace
from test_runtime_v3_artifact_accounting import store_fixture
from test_worker_frontier_materials import frontier


def _runner(store, value):
    raw = document(value)
    ref = store.put(iter((raw,)), max_bytes=len(raw), media_type='application/json')
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner._thread = None
    runner._source_readers = {}
    runner.partition = 'p'
    runner._restore_contribution = object()
    runner._metrics = {'node': {'rows_output': 0}}
    runner.bounds = store._bounds
    runner.services = SimpleNamespace(store=store, bounds=runner.bounds, assignment=None, check_stop=lambda: None)
    runner.e = SimpleNamespace(_event_sequence=0, _input_specs=(),
        _restored_states={identity(['worker-frontier', 'p']): ref}, _kernels={}, _readers={},
        _frame_workspace=FrameWorkspace(runner.bounds.max_resident_bytes, lambda _: None))
    runner._condition, runner._queue = threading.Condition(), deque()
    from functools import partial
    from demiflow.execution.exchange.dataflow_transport import PeerBuffers
    runner._peer = PeerBuffers(bounds=runner.bounds, serve=False)
    runner._peer.bind_native_accounting(
        partial(runner.e._frame_workspace.account_native, bounds=runner.bounds), bounds=runner.bounds)
    runner._checkpoint_window = None
    runner._checkpoint_metadata_bytes = runner._wake_generation = 0
    runner._restore_terminal = lambda: pytest.fail('invalid frontier reached terminal restoration')
    return runner


def test_frontier_read_respects_actual_original_physical_owners_before_io(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (_, store, _):
        runner = _runner(store, frontier())
        workspace = runner.e._frame_workspace
        occupied = workspace.query() - 1
        assert workspace.hold_queue(occupied)
        monkeypatch.setattr(store, 'read', lambda *a, **k: pytest.fail('read before physical admission'))
        with pytest.raises(DataflowError, match='Physical codec'):
            runner._read_restore_frontier()
        assert runner._metrics == {'node': {'rows_output': 0}}
        workspace.release_queue(occupied)


def test_state_document_is_not_silently_narrowed_to_the_row_frame_limit(tmp_path):
    from demiflow.execution.worker.snapshot import read_worker_frontier
    from demiflow.execution.contracts.record_codec import line_limit
    with store_fixture(tmp_path) as (_, store, _):
        value = frontier()
        value['nodes'] = ['x' * 12000]
        runner = _runner(store, value)
        runner.bounds = runner.services.bounds = replace(runner.bounds,
            max_control_bytes=1024, max_row_bytes=1024, max_state_bytes=32768)
        ref = next(iter(runner.e._restored_states.values()))
        assert ref.size_bytes > line_limit(runner.bounds)
        assert read_worker_frontier(ref, services=runner.services, frame_call=runner._frame_call) == value


def test_frontier_json_expansion_is_admitted_before_parse(tmp_path, monkeypatch):
    from demiflow.execution.worker.snapshot import read_worker_frontier
    from demiflow.execution.contracts import record_codec
    with store_fixture(tmp_path) as (_, store, _):
        runner = _runner(store, {'values': [0] * 5000})
        runner.e._frame_workspace.limit = 100000
        ref = next(iter(runner.e._restored_states.values()))
        original_loads = record_codec.json.loads
        def check_loads(raw, *args, **kwargs):
            if raw.startswith(b'{"values":'):
                pytest.fail('frontier parse before admission')
            return original_loads(raw, *args, **kwargs)
        with monkeypatch.context() as patch:
            patch.setattr(record_codec.json, 'loads', check_loads)
            with pytest.raises(DataflowError, match='Physical codec'):
                read_worker_frontier(ref, services=runner.services, frame_call=runner._frame_call)


@pytest.mark.parametrize('fault', ['truncated', 'long', 'digest'])
def test_legacy_frontier_read_rejects_corruption_and_closes_original_reader(tmp_path, fault):
    from demiflow.execution.worker.snapshot import read_worker_frontier
    with store_fixture(tmp_path) as (_, store, _):
        runner = _runner(store, frontier())
        ref = next(iter(runner.e._restored_states.values()))
        raw = b''.join(store.read(ref, max_bytes=runner.bounds.max_state_bytes))
        body = raw[:-1] if fault == 'truncated' else raw + b' ' if fault == 'long' else b' ' + raw[1:]
        closed = []
        def read(*args, **kwargs):
            try:
                yield body
            finally:
                closed.append(True)
        runner.services.store = SimpleNamespace(read=read)
        with pytest.raises(DataflowError, match='Worker frontier'):
            read_worker_frontier(ref, services=runner.services, frame_call=runner._frame_call)
        assert closed == [True] and runner._metrics['node']['rows_output'] == 0


def test_v7_keeps_original_transport_tail_checks():
    from demiflow.execution.worker.transport import validate_restored_transport_frontier
    value = frontier()
    value['schema'] = 'demiflow.worker-frontier.v7'
    value['source_window_usage'] = []
    value['transport_tails'] = {'edge': {'consumer': 2}}
    spec = SimpleNamespace(edge_id='edge', channel_id='channel', producer_partitions=('p',),
        consumer_partitions=('consumer',), mode='memory_incremental')
    validate_restored_transport_frontier(value, outputs=(spec,), partition='p', routing={'channel': 3})
    with pytest.raises(DataflowError, match='sealed routing facts'):
        validate_restored_transport_frontier(value, outputs=(spec,), partition='p', routing={'channel': 2})


def test_executor_reads_registered_v7_frontier_through_original_workspace(tmp_path):
    from demiflow.execution.contracts.dataflow import CutContribution
    from demiflow.execution.contracts.dataflow_codec import compute_participant_id, encode_wire
    from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
    from test_runtime_v3_c import make
    with store_fixture(tmp_path) as (run, store, port):
        from demiflow.execution.worker.mailbox import ControlMailbox
        work, epoch = make('PartitionWork'), 1
        assignment = make('WorkerAssignment', bounds=store._bounds)
        services = SimpleNamespace(bounds=store._bounds, store=store, assignment=assignment,
            work=work, assignment_epoch=epoch, check_stop=lambda: None, journal=SimpleNamespace())
        executor = DataflowWorkerExecutor(services=services,
            mailbox=ControlMailbox(bounds=store._bounds, check_stop=lambda: None))
        # This restore-only component supplies the original physical envelope;
        # a newly constructed, not-yet-loaded executor correctly starts at zero.
        executor._frame_workspace.limit = executor._frame_workspace.business_limit = store._bounds.max_resident_bytes
        executor.assignment = assignment
        executor._work_binding = (work, epoch)
        from demiflow.execution.exchange.dataflow_transport import PeerBuffers
        executor._peer = PeerBuffers(bounds=store._bounds, serve=False)
        try:
            value = frontier()
            value['schema'] = 'demiflow.worker-frontier.v7'
            del value['metrics']['node']['rows_input']
            value['source_window_usage'] = []
            raw = document(value)
            state = store.put(iter((raw,)), max_bytes=len(raw), media_type='application/json')
            contribution = CutContribution(cut_id=identity('original restore cut'),
                participant_id=compute_participant_id(work.stage_id, work.partition_id),
                boot_id='old-boot', allocation_id='old-allocation', work_id=work.work_id,
                assignment_epoch=epoch, sources=(),
                operator_states={identity(['worker-frontier', work.partition_id]): state},
                channels={}, buffers=(), effects=(), sinks={}, final=False,
                schema='demiflow.dataflow_cut_contribution.v4')
            raw = encode_wire(contribution, type_name='CutContribution', bounds=store._bounds)
            ref = store.put(iter((raw,)), max_bytes=len(raw), media_type='application/x-demiflow-cut-contribution-v4')
            from dataclasses import asdict
            from demiflow.execution.contracts.restore_index import encode_restore_index, restore_index_binding, LEGACY_MEDIA as MEDIA
            from demiflow.execution.contracts.dataflow_codec import wire_digest
            index = dict(schema='demiflow.participant_restore_index.v1', run_id=assignment.run_id,
                action_id=assignment.action_id, plan_id=assignment.plan_id, plan_revision=assignment.plan_revision,
                commit_id=identity('original commit'), image_ref=asdict(make('ArtifactRef',
                    media_type='application/x-demiflow-recovery-image-v3')), members=[dict(
                    participant_id=contribution.participant_id, work_id=work.work_id, stage_id=work.stage_id,
                    partition_id=work.partition_id, work_digest=wire_digest(work,'PartitionWork',store._bounds),
                    restore_ref=asdict(ref))])
            raw = encode_restore_index(index,bounds=store._bounds)
            index_ref = store.put(iter((raw,)),max_bytes=len(raw),media_type=MEDIA)
            binding = restore_index_binding(index,index_ref=index_ref,bounds=store._bounds)
            executor.assignment = replace(assignment,restore_index=binding)
            services.journal.check_restore_index = lambda value: None  # Authority supplied explicitly by this component fixture.
            from demiflow.execution.worker.restore_index import install_restore_index
            install_restore_index(executor,binding)
            executor._work_restore_ref = ref
            workspace = executor._frame_workspace
            occupied = workspace.query() - 1
            assert workspace.hold_queue(occupied)
            with pytest.raises(DataflowError, match='Physical codec'):
                executor._restore_work(ref, work=work)
            assert executor._restore_contribution is None
            workspace.release_queue(occupied)
            executor._restore_work(ref, work=work)
            assert executor._restore_contribution == contribution
            assert workspace._business_depth == 0
            # An escaped restore failure may retain traceback roots. A later
            # successful read cannot refund that physical owner's peak;
            # the original executor teardown below still owns its retirement.
            assert workspace._business_failed and workspace._business_peak > 0
        finally:
            executor._work_start_thread = None
            executor.close()


@pytest.mark.parametrize('version', [3, 5, 6, 7])
def test_bad_counters_cannot_mutate_control_or_terminal_state(tmp_path, version):
    with store_fixture(tmp_path) as (_, store, _):
        base = frontier()
        base['schema'] = f'demiflow.worker-frontier.v{version}'
        if version >= 6:
            del base['metrics']['node']['rows_input']
        if version == 7:
            base['source_window_usage'] = []
        for field in ('event_sequence', 'metrics', 'memory_frontiers', 'transport_tails'):
            for bad in (True, -1, 2**63, 1.5, '1'):
                value = copy.deepcopy(base)
                value[field] = ({'node': {'rows_output': bad, **(
                    {'rows_input': 1} if version in (3, 5) else {})}} if field == 'metrics' else
                    {'edge': {'partition': bad}} if field.endswith(('frontiers', 'tails')) else bad)
                runner = _runner(store, value)
                with pytest.raises(DataflowError):
                    runner.start()
                assert runner._metrics == {'node': {'rows_output': 0}}
                assert runner.e._event_sequence == 0 and runner._thread is None
                assert not hasattr(runner, '_finished')


@pytest.mark.parametrize('version', [5, 6, 7])
def test_original_closed_frontier_is_read_without_adopting_it(tmp_path, version):
    with store_fixture(tmp_path) as (_, store, _):
        value = frontier()
        value['schema'] = f'demiflow.worker-frontier.v{version}'
        if version >= 6:
            del value['metrics']['node']['rows_input']
        if version == 7:
            value['source_window_usage'] = []
        runner = _runner(store, value)
        assert runner._read_restore_frontier() == value
        assert runner._metrics['node']['rows_output'] == 0
        value['consumed_deliveries'] = {'a'*64: 'unassigned-channel'}
        runner = _runner(store, value)
        with pytest.raises(DataflowError, match='original input channels'):
            runner.start()
        assert runner.e._event_sequence == 0


def test_actual_failed_business_thread_creation_remains_cleanable(tmp_path, monkeypatch):
    import threading
    from test_runtime_v3_b import worker_env, _start
    with worker_env(tmp_path) as env:
        item = env.make()
        start = threading.Thread.start
        def fail_business(thread):
            if thread.name == 'dataflow-business':
                raise RuntimeError('cannot start business thread')
            return start(thread)
        with monkeypatch.context() as patch:
            patch.setattr(threading.Thread, 'start', fail_business)
            with pytest.raises(AssertionError):
                _start(item.worker)
        assert item.worker._state == 'failed'
        # The original business thread now owns construction itself. If its
        # start fails, no reader, kernel or runner may have been constructed.
        assert item.worker._business_owner is None
        assert getattr(item.worker, '_runner', None) is None
        assert not item.worker._readers and not item.worker._kernels and not item.worker._source_openings
        assert item.worker._work_started_event is None
        item.worker.close()
        assert item.worker._closed
