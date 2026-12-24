"""Checkpoint row policy counts a logical frontier, independently of graph depth."""
from demiflow.execution import ExecutionConfig
from types import SimpleNamespace as NS
from collections import deque
import time
import threading

import pytest

from demiflow import data
from demiflow.execution.exchange.deliveries import DeliveryExchange
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
from demiflow.execution.contracts import state_codec
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.contracts.dataflow import ArtifactRef, RuntimePolicy, TransferBlock
from demiflow.execution.contracts.recovery_contract import identity


def acknowledge_rows(driver, edge, count):
    edge_id = identity(edge)
    from test_module_11_delivery_identity import Endpoint
    from demiflow.execution.contracts.transport import transfer_document
    spec = next(value for value in driver._exchange._physical.exchanges if value.edge_id == edge_id)
    receiver, producer = Endpoint('c'), Endpoint('p')
    receiver.logical_worker_identity = (('consumer', 'boot'), (identity('consumer-work'), 1))
    producer.logical_worker_identity = (('producer', 'boot'), (identity('producer-work'), 1))
    start = driver._exchange.snapshot_acks()[1].get(edge_id, 0)
    for index in range(start, start + count):
        key = identity([edge, index])
        ref = ArtifactRef(key, 1, 'trigger-store', key, 'application/octet-stream')
        block = TransferBlock('demiflow.transfer_block.v1', key, 1, 1, ref, None)
        payload = dict(delivery_id=key, edge_id=edge_id, producer_partition='p', target_partition='c',
                       route_epoch=0, block=transfer_document(block, bounds=driver._bounds),
                       first_route_sequence=index, last_route_sequence=index)
        driver._exchange.route(payload, spec, producer, {'c': receiver}, parking=False, bounds=driver._bounds)
        driver._exchange.acknowledge(key, receiver, work_id=identity('consumer-work'), assignment_epoch=1,
            producer_partition='p', consumed_rows=1, admitted=True, released=True)


def execution(metrics, *, previous=None, source_rows=0, threshold=10):
    """Scheduling component: actual pump/request/cut methods, no worker I/O."""
    driver = object.__new__(DataflowExecution)
    driver._operator_checkpoint = None
    driver._last_released_work = {}
    driver._terminal = driver._storage_pause_round = None
    driver._chunk_domains = {}
    driver._phase_work_assignments = {'work': ('worker', 'boot', 1)}
    driver._pending_completions = {}
    driver._completed_save = None
    driver._confirmed_readonly = False
    driver._whole_pending = {}
    driver._control_residency = None
    driver._retire_confirmed_whole_completions = lambda: None
    driver._works = {'work': NS(source_split_ids=())}
    driver._node_metrics = {key: {'rows_input': 0, 'rows_output': value}
                            for key, value in metrics.items()}
    driver._graph = NS(sources=('source',))
    # Match DataflowExecution.__init__ for this row-only scheduling probe.
    driver._fit = None
    driver._waiting_for_fit = False
    driver._checkpoint_source_rows_only = False
    driver._last_checkpoint_rows = source_rows
    driver._last_checkpoint_outputs = dict(previous or {})
    from test_runtime_v3_c import make
    from test_runtime_v3_x import make_bounds
    original_bounds = make_bounds(max_pending_events=16)
    from test_whole_channel_completion import _channel
    from dataclasses import replace
    specs = tuple(replace(_channel(name, 'p', 'c'), edge_id=identity(name), route_epoch=0)
                  for name in ('broadcast', 'logical-edge'))
    original_physical = make('PhysicalDataflow', bounds=original_bounds, exchanges=specs)
    driver._exchange = DeliveryExchange(bounds=original_bounds, physical=original_physical,
        store=NS(store_id=original_physical.policy.store_id))
    driver._last_edge_acks = {}
    driver._publication_future = driver._publication_thread = None
    driver._publication_resumed = driver._publication_stopping = False
    driver._checkpoint_deadline = None
    driver._source_credit_rotation = 0
    driver._source_done = set()
    driver._source_credit_needs_rotation = False
    driver._cancelled = False
    limits = {'checkpoint_timeout_s': 30,
        'checkpoint_unconfirmed_rows': 4096, 'checkpoint_unconfirmed_bytes': 64*1024**2}
    # As RunContext.start(limits=...) records them: every given limit is declared.
    driver._action = NS(context=NS(limits=limits, explicit_limits=frozenset(limits)))
    driver._checkpoint_at = time.monotonic()
    driver._policy = RuntimePolicy('local', 'durable', 1, 1, True, threshold,
        60000, 1024, 1000, 'trigger-store', 'checkpoint')
    driver._checkpoint = object.__new__(DataflowCheckpointCoordinator)
    driver._checkpoint._physical = NS(policy=driver._policy, operator_checkpoint=None)
    driver._physical = driver._checkpoint._physical
    driver._checkpoint._lock = threading.RLock()
    driver._checkpoint._pending = {}
    driver._bounds = original_bounds
    driver._closed, driver._started = False, True
    driver._state, driver._confirmed_rows = 'running', 0
    driver._check_stop = driver._renew_workers = lambda: None
    driver._services = NS(journal_service=NS(poll_replies=lambda **kwargs: []))
    driver._polled_events = deque()
    # No Worker exists in this policy component. Transport readiness and actual
    # capture are tested by their own suites and the real SDK trigger tests.
    driver._poll_control = lambda deadline: (0, ())
    driver._pending_events = 0
    driver._wait_for_control = lambda pause: None
    driver._local_checkpoint_ready = lambda: False
    driver.sent = []
    driver._endpoints = {'worker': NS(poll=lambda **kwargs: [],
        send_business=driver.sent.append, _assignment=NS(source_splits=()),
        _work_binding=('work', 1), _boot_id='boot', logical_worker_identity=(('worker','boot'),('work',1)))}
    driver._done, driver._idle = set(), set()
    driver._stopping, driver._checkpoint_requested = False, False
    driver._checkpoint_deferred = set()
    driver._durable_residency = driver._cut = None
    driver._advance_cut = lambda: None
    return driver


def test_identity_chain_does_not_divide_row_threshold_by_graph_depth():
    driver = execution({(f'map-{i}', 'p0'): 9 for i in range(40)})
    driver.pump(deadline_ms=1)
    assert not driver._checkpoint_requested and driver.sent == []
    driver._node_metrics[('map-39', 'p0')]['rows_output'] = 10
    driver.pump(deadline_ms=1)
    assert driver._checkpoint_requested and driver.sent == []


@pytest.mark.parametrize('trigger', ['source', 'timer', 'regression'])
def test_graph_source_cut_policy_does_not_count_broadcast_copies(trigger):
    driver = execution({('source', 'p0'): 12,
                        **{('router', f'p{i}'): 12 for i in range(6)},
                        ('terminal', 'p0'): 72}, threshold=60)
    driver._checkpoint_source_rows_only = True
    acknowledge_rows(driver, 'broadcast', 72)
    driver.pump(deadline_ms=1)
    assert driver._checkpoint_progress() == 12
    assert not driver._checkpoint_requested and driver.sent == []
    if trigger == 'source':
        driver._node_metrics[('source', 'p0')]['rows_output'] = 60
    elif trigger == 'timer':
        driver._checkpoint_at -= 61
    else:
        driver._last_checkpoint_rows = 13
    driver.pump(deadline_ms=1)
    assert driver._checkpoint_requested and driver.sent == []


def test_later_stage_is_not_hidden_by_a_large_previously_acked_stage():
    driver = execution({('earlier', 'p0'): 1000000, ('later', 'p0'): 12},
                       previous={'earlier': 1000000, 'later': 2})
    driver.pump(deadline_ms=1)
    assert driver._checkpoint_requested
    # Merely requesting a cut cannot acknowledge the new output frontier.
    assert driver._last_checkpoint_outputs == {'earlier': 1000000, 'later': 2}


def test_all_partitions_of_one_logical_occurrence_count_together():
    driver = execution({('join', 'p0'): 14, ('join', 'p1'): 15}, previous={'join': 20})
    assert driver._checkpoint_frontiers() == (0, {'join': 29})
    driver.pump(deadline_ms=1)
    assert not driver._checkpoint_requested
    driver._node_metrics[('join', 'p1')]['rows_output'] += 1
    driver.pump(deadline_ms=1)
    assert driver._checkpoint_requested
    assert len(driver._checkpoint_frontiers()[1]) == 1


@pytest.mark.parametrize('kind', ['output', 'missing_output', 'source'])
def test_counter_regression_conservatively_requests_a_cut(kind):
    metrics = {('source', 'p0'): 100, ('join', 'p0'): 100}
    if kind == 'missing_output':
        metrics.pop(('join', 'p0'))
    else:
        metrics[('source' if kind == 'source' else 'join', 'p0')] = 1
    driver = execution(metrics, previous={'join': 100}, source_rows=100)
    driver.pump(deadline_ms=1)
    assert driver._checkpoint_requested
    assert driver._last_checkpoint_outputs == {'join': 100}
    assert driver._last_checkpoint_rows == 100


@pytest.mark.parametrize('trigger', ['source_partitions', 'delivery_acks', 'timer'])
def test_original_source_ack_and_timer_triggers_remain(trigger):
    driver = execution({('join', 'p0'): 1})
    if trigger == 'source_partitions':
        driver._node_metrics.update({('source', 'p0'): {'rows_output': 4},
                                     ('source', 'p1'): {'rows_output': 6}})
    elif trigger == 'delivery_acks':
        acknowledge_rows(driver, 'logical-edge', 10)
        assert driver._exchange.snapshot_acks() == (10, {identity('logical-edge'): 10})
        assert driver._exchange.can_cut()
    else:
        driver._checkpoint_at -= 61
    driver.pump(deadline_ms=1)
    assert driver._checkpoint_requested


def test_only_successful_commit_ack_advances_all_frontiers(tmp_path, monkeypatch):
    from demiflow.execution.pipeline.execution_config import ExecutionConfig
    executions, confirmed = [], []
    original_init = DataflowExecution.__init__
    original_commit = DataflowCheckpointCoordinator.commit
    original_finish = DataflowExecution._finish_publication

    def construct(self, *args, **kwargs):
        original_init(self, *args, **kwargs)
        executions.append(self)

    def fail(self, *args, **kwargs):
        raise RuntimeError('no commit ACK')

    def finish(self, image):
        frozen = self._publication_frontiers
        result = original_finish(self, image)
        # Computation may advance during publication; only its frozen frontier
        # is confirmed by this actual ACK, never the newer live counters.
        assert (self._last_checkpoint_rows, self._last_checkpoint_outputs) == frozen[:2]
        confirmed.append(image.commit_id)
        return result

    def consume():
        return data.range(16).select_columns(['id']).take_all(max_rows=32, max_bytes=1024**2)

    monkeypatch.setattr(DataflowExecution, '__init__', construct)
    monkeypatch.setattr(DataflowExecution, '_finish_publication', finish)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'commit', fail)
    config = ExecutionConfig(worker_mode='thread', workers=1)
    with pytest.raises(RuntimeError, match='no commit ACK'):
        with RunContext.start(tmp_path / 'run', execution=config,
                limits={'timeout_s': 30, 'max_row_bytes': 4096, 'checkpoint_rows': 2}) as run:
            reference = run.ref
            consume()
    assert not confirmed
    assert executions[0]._last_checkpoint_rows == 0
    assert executions[0]._last_checkpoint_outputs == {}
    assert not any(fact['status'] == 'acked' for fact in run.journal.execution_commits('action-1'))

    monkeypatch.setattr(DataflowCheckpointCoordinator, 'commit', original_commit)
    # A seal without a first commit is not recovery authority. A new run
    # demonstrates the success side without manufacturing an original ACK.
    with RunContext.start(tmp_path / 'confirmed', execution=config,
            limits={'timeout_s': 30, 'max_row_bytes': 4096, 'checkpoint_rows': 2}):
        assert consume() == [{'id': index} for index in range(16)]
    assert confirmed


def test_finite_join_handoff_then_output_checkpoint_resumes_without_restarting_join(tmp_path, monkeypatch):
    """No injected request: finite output rows trigger the original native cut."""
    class Interrupted(Exception):
        pass

    original_request = DataflowExecution.request_checkpoint
    original_commit = DataflowCheckpointCoordinator.commit
    observed, boundary = [], {}

    def requested(driver):
        from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
        nodes = driver._graph.nodes
        boundary['map_occurrence'] = next(n.occurrence_id for n in nodes if n.kernel.kind == 'MapOp')
        join = next(n.occurrence_id for n in nodes if n.kernel.kind == 'join')
        stage = next(s for s in driver._physical.stages if join in s.occurrences)
        boundary['join_work'] = compute_whole_work_id(driver._action.action_id,
            driver._physical.plan_revision, stage.stage_id, stage.partitions[0])
        sources, outputs = driver._checkpoint_frontiers()
        delta = max((rows - driver._last_checkpoint_outputs.get(occ, 0)
                     for occ, rows in outputs.items()), default=0)
        if sources == driver._last_checkpoint_rows and delta >= driver._policy.checkpoint_rows:
            _, edge_acks = driver._exchange.snapshot_acks()
            finite_acks = sum(edge_acks.get(edge.edge_id, 0) for edge in driver._physical.exchanges
                              if edge.mode == 'finite_sealed')
            observed.append({'outputs': delta, 'finite_acks': finite_acks,
                             'source_eoi': driver._checkpoint.sources_exhausted()})
        return original_request(driver)

    def committed(coordinator, *args, **kwargs):
        image = original_commit(coordinator, *args, **kwargs)
        if not observed:
            return image
        import json
        for contribution in image.contributions:
            for ref in contribution.operator_states.values():
                if ref.media_type != 'application/json':
                    continue
                state = json.loads(b''.join(coordinator._store.read(ref, max_bytes=ref.size_bytes)))
                if not isinstance(state, dict) or not str(state.get('schema', '')).startswith('demiflow.worker-frontier.'):
                    continue
                emitted = state['metrics'].get(boundary['map_occurrence'], {}).get('rows_output', 0)
                if 0 < emitted <= 1000 and not image.cut.final and boundary['join_work'] in image.completed_work:
                    assert not image.cut.final
                    boundary.update(commit_id=image.commit_id, emitted=emitted,
                                    join_ref=image.completed_work[boundary['join_work']])
                    raise Interrupted('naturally triggered finite output ACK')
        return image

    def consume(row):
        # A real slow transform keeps the finite iterator live beyond its
        # ordinary metrics refresh. This does not inject a checkpoint request.
        time.sleep(.002)
        return row

    def pipeline():
        return data.from_items([{'k': 0, 'i': i} for i in range(100)]).join(
            data.from_items([{'k': 0, 'j': j} for j in range(10)]), on='k').map(consume)

    with monkeypatch.context() as patch:
        patch.setattr(DataflowExecution, 'request_checkpoint', requested)
        patch.setattr(DataflowCheckpointCoordinator, 'commit', committed)
        with pytest.raises(Interrupted, match='naturally triggered finite output ACK'):
            # The run's persisted wall budget covers BOTH the first attempt
            # and cold recovery. Allow 60 seconds for each real attempt across
            # this sealed finite plan's six stages; the separate normal 1000-row
            # Join/64-event-window regression keeps its original 60 seconds.
            with RunContext.start(tmp_path/'run', limits={'checkpoint_rows': 64,
                    'checkpoint_interval_ms': 60000, 'timeout_s': 120}, execution=ExecutionConfig(workers=4)) as run:
                run_ref = run.ref
                pipeline().count().take_all(max_rows=1, max_bytes=1024**2)
    # This sealed finite plan can capture the complete map block before the
    # action completes; the test does not assert a partial live Join image.
    assert 0 < boundary['emitted'] <= 1000
    # The two finite-source handoffs may have real ACKs. They are below the
    # unchanged row threshold and cannot be the cause of this output-driven cut.
    assert observed and any(item['finite_acks'] < 64 and item['source_eoi'] for item in observed)
    original_dispatch = DataflowExecution._dispatch_work
    def resume_unfinished(driver, lease, stage, work, **options):
        assert work.work_id != boundary['join_work']
        return original_dispatch(driver, lease, stage, work, **options)
    monkeypatch.setattr(DataflowExecution, '_dispatch_work', resume_unfinished)
    with RunContext.resume(run_ref, execution=ExecutionConfig(workers=4)) as run:
        assert pipeline().count().take_all(max_rows=1, max_bytes=1024**2) == [{'count': 1000}]
        assert any(fact['commit_id'] == boundary['commit_id'] and fact['status'] == 'acked'
                   for fact in run.journal.execution_commits('action-1'))
