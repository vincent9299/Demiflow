"""Quiet work handoffs verify actual original heads without creating a cut."""
from dataclasses import replace
import time

import pytest

from demiflow import data
from demiflow.execution.checkpoint.operator_park import verify_operator_work_park
from demiflow.execution.checkpoint.operator_workspace import OperatorVerificationWorkspace
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.operator_checkpoint import operator_candidate_id, operator_unit_id
from demiflow.execution.contracts.operator_park import validate_operator_park_binding
from demiflow.execution.contracts.operator_restore import work_units
from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
from test_checkpoint_plan_storage import prepared, pure
from test_operator_checkpoint_journal import participants, persist, saved_value
from test_operator_checkpoint_execution import operator_store_capability


def test_quiet_handoff_requires_exact_settled_heads_and_original_work_owner(tmp_path, monkeypatch):
    from demiflow.execution.action_driver import dataflow
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    with prepared(tmp_path, data.range(3).map(pure, concurrency=1, node_concurrency=1)) as (execution, service):
        ledger, members = participants(execution, declare_only=True)
        candidate, work = members['transform']
        origin = candidate['origin']
        bounds = ledger.bounds
        units = work_units(ledger.physical, work, run_id=ledger.run['run_id'],
                           action_id=ledger.action_id, bounds=bounds)
        heads = {key: None for key in units}
        capacity = ledger.physical.operator_checkpoint['driver_workspace_bytes']
        workspace = OperatorVerificationWorkspace(capacity=capacity, bounds=bounds, deadline=time.monotonic()+20)
        def verify():
            with workspace.scope():
                return verify_operator_work_park(execution._action, ledger=ledger, work=work,
                    origin=origin, activity_generation=1, heads=heads, workspace=workspace)
        initial = verify()
        ledger.register(candidate, work=work)
        with pytest.raises(DataflowError, match='settled and retained local heads'):
            verify()
        cid, _, _ = persist(execution, ledger, saved_value(candidate))
        assert ledger.confirm(cid)
        heads[operator_unit_id(candidate['unit'], bounds=bounds)] = operator_candidate_id(candidate, bounds=bounds)
        with pytest.raises(DataflowError, match='settled and retained local heads'):
            verify()  # Saved/confirmed alone has not finished the original handoff.
        ledger.finish(cid)
        receipt = verify()
        assert receipt.receipt_id != initial.receipt_id
        lease = service.journal_service._leases[origin['allocation_id']]
        arguments = dict(physical=ledger.physical, work=work, lease=lease,
            assignment_epoch=origin['assignment_epoch'], run_id=ledger.run['run_id'],
            action_id=ledger.action_id, attempt=origin['attempt'], fence=origin['fence'], bounds=bounds)
        assert validate_operator_park_binding(receipt, **arguments) == receipt
        for change in (dict(lease=replace(lease, boot_id='another-boot')), dict(assignment_epoch=2),
                       dict(fence='another-fence'), dict(action_id='another-action')):
            with pytest.raises(DataflowError, match='original work|original whole work'):
                validate_operator_park_binding(receipt, **(arguments | change))
        with pytest.raises(DataflowError, match='original work'):
            validate_operator_park_binding(replace(receipt, receipt_id='f'*64), **arguments)
        heads[operator_unit_id(candidate['unit'], bounds=bounds)] = None
        with pytest.raises(DataflowError, match='settled and retained local heads'):
            verify()  # Initial state is never a fallback for a confirmed head.
        with ledger.journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_commits').fetchone() == (0,)
            assert not db.execute('SELECT 1 FROM runtime_sources WHERE checkpoint_cut_key IS NOT NULL').fetchone()


def test_custody_requires_saved_original_range_and_never_confirms_consumption(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.operator_park import verify_operator_delivery_custody
    from demiflow.execution.contracts.dataflow import TransferBlock
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.contracts.transport import transfer_document
    from demiflow.execution.exchange.deliveries import DeliveryExchange
    from test_operator_checkpoint_journal import output, cursor
    from test_module_11_delivery_identity import Endpoint
    def compile_durable(*args, **kwargs):
        kwargs['policy'] = replace(kwargs['policy'], fusion=False, durability='durable')
        return compile_operator_checkpoint_dataflow(*args, **kwargs)
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_durable)
    with prepared(tmp_path, data.range(3).select_columns(['id']),
                  control_bytes=16 << 20, scratch_bytes=256 << 20) as (execution, service):
        ledger, members = participants(execution, declare_only=True)
        candidate, work = members['source']
        origin, bounds = candidate['origin'], ledger.bounds
        emitted, _, _, leaf = output(execution, candidate, [0, 1])
        ledger.register(candidate, work=work)
        cid, _, _ = persist(execution, ledger, saved_value(candidate, outputs=[emitted], cursor=cursor(candidate, 2)))
        assert ledger.confirm(cid)
        ledger.finish(cid)
        heads = {operator_unit_id(candidate['unit'], bounds=bounds): cid}
        capacity = ledger.physical.operator_checkpoint['driver_workspace_bytes']
        memory = OperatorVerificationWorkspace(capacity=capacity, bounds=bounds, deadline=time.monotonic()+20)
        with memory.scope():
            receipt = verify_operator_work_park(execution._action, ledger=ledger, work=work,
                origin=origin, activity_generation=0, heads=heads, workspace=memory)
        spec = next(spec for spec in ledger.physical.exchanges if spec.edge_id == emitted['stream']['edge_id'])
        key = identity(['original-parked-output', work.work_id])
        block = TransferBlock('demiflow.transfer_block.v1', key, 2, 32, leaf, None)
        payload = dict(delivery_id=key, producer_partition=work.partition_id,
            target_partition=spec.consumer_partitions[0], edge_id=spec.edge_id, route_epoch=spec.route_epoch,
            first_route_sequence=0, last_route_sequence=1, block=transfer_document(block, bounds=bounds))
        def verify(payload=payload):
            with memory.scope():
                return verify_operator_delivery_custody(ledger=ledger, receipt=receipt, payload=payload, workspace=memory)
        custody = verify()
        with pytest.raises(DataflowError, match='exact retained original range'):
            verify(dict(payload, first_route_sequence=1, last_route_sequence=2))
        producer = Endpoint(work.partition_id)
        producer.logical_worker_identity = ((origin['allocation_id'], origin['boot_id']), (work.work_id, 1))
        producer.execution_view = lambda: SimpleNamespace(activity_generation=0)
        exchange = DeliveryExchange(bounds=bounds, physical=ledger.physical, store=execution._store)
        exchange.bind_admission(ledger.physical, ledger.graph, (work,), checkpoint_work_ids=(work.work_id,))
        exchange.route(payload, spec, producer, {}, parking=True, bounds=bounds)
        before = exchange.snapshot_acks()
        owner = dict(work_id=work.work_id, assignment_epoch=1, producer_partition=work.partition_id)
        with pytest.raises(DataflowError, match='unconsumed delivery'):
            exchange.confirm_operator_custody(key, producer, park_receipt_id=receipt.receipt_id, **owner)
        assert exchange.begin_operator_custody(custody) == (producer, dict(custody.command))
        assert exchange.begin_operator_custody(custody) == (producer, dict(custody.command))
        with pytest.raises(DataflowError, match='unconsumed delivery'):
            exchange.confirm_operator_custody(key, producer, park_receipt_id='f'*64, **owner)
        assert exchange.confirm_operator_custody(key, producer, park_receipt_id=receipt.receipt_id, **owner) == payload
        assert exchange.confirm_operator_custody(key, producer, park_receipt_id=receipt.receipt_id, **owner) is None
        with pytest.raises(DataflowError):
            exchange.confirm_release(key, producer, **owner)
        assert not exchange._parked and not exchange._inflight
        assert exchange.snapshot_acks() == before
        assert ledger.head(next(iter(heads)))['outputs'][0]['coverage'] == ((0, 2),)
        assert b''.join(execution._store.read(leaf, max_bytes=leaf.size_bytes))
        # The original output can subsequently retire after the consumer
        # confirms it. A redundant transport copy still has valid custody;
        # requiring its already-retired replay body would deadlock parking.
        from demiflow.execution.contracts.operator_checkpoint import operator_stream_id
        consumer, consumer_work = members['transform']
        ledger.register(consumer, work=consumer_work)
        input_port = next(edge.input_port for edge in ledger.graph.edges if edge.edge_id == spec.edge_id)
        consumed = dict(stream=emitted['stream'], input_port=input_port,
            represented=[[0, 2]], completed=[[0, 2]], pending=[])
        accepted, _, _ = persist(execution, ledger, saved_value(consumer, inputs=[consumed]))
        assert ledger.confirm(accepted)
        ledger.finish(accepted)
        assert ledger.retire_output(operator_stream_id(emitted['stream']), emitted['segments'][0]['segment_id'])
        assert verify() == custody
        with ledger.journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_commits').fetchone() == (0,)


def test_quiet_work_observation_is_versioned_and_not_a_physical_idle():
    import json
    from demiflow.execution.contracts.dataflow import WorkerEvent
    from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire
    from test_runtime_v3_x import make_bounds
    bounds = make_bounds()
    event = WorkerEvent(schema='demiflow.dataflow_event.v4', kind='idle', operation_id='a'*64,
        run_id='run', attempt=1, fence='fence', allocation_id='worker', boot_id='boot', plan_revision=0,
        scope_id='scope', controller_epoch=1, payload_ref=None, work_id='b'*64, assignment_epoch=1,
        payload=dict(done=False, source_done=False, activity_generation=0, operator_heads={'c'*64: None}))
    raw = encode_wire(event, type_name='WorkerEvent', bounds=bounds)
    assert decode_wire(raw, type_name='WorkerEvent', bounds=bounds) == event
    value = json.loads(raw)
    assert value['schema'] == 'demiflow.runtime_wire.v18'
    value['schema'] = 'demiflow.runtime_wire.v17'
    with pytest.raises(DataflowError, match='unsupported wire schema'):
        decode_wire(json.dumps(value).encode(), type_name='WorkerEvent', bounds=bounds)
    with pytest.raises(DataflowError):
        replace(event, schema='demiflow.dataflow_event.v3', work_id=None, assignment_epoch=None)
    with pytest.raises(DataflowError):
        replace(event, payload=dict(event.payload, activity_generation=True))
    with pytest.raises(DataflowError):
        replace(event, payload=dict(event.payload, operator_heads={}))
    from demiflow.execution.contracts.dataflow import thaw_json
    renewed = replace(event, payload=dict(thaw_json(event.payload), source_can_advance=True))
    raw = encode_wire(renewed, type_name='WorkerEvent', bounds=bounds)
    assert decode_wire(raw, type_name='WorkerEvent', bounds=bounds) == renewed
    value = json.loads(raw)
    assert value['schema'] == 'demiflow.runtime_wire.v19'
    value['schema'] = 'demiflow.runtime_wire.v18'
    with pytest.raises(DataflowError, match='unsupported wire schema'):
        decode_wire(json.dumps(value).encode(), type_name='WorkerEvent', bounds=bounds)
    for invalid in (dict(source_can_advance=1), dict(source_can_advance=True, source_done=True),
                    dict(source_can_advance=True, done=True)):
        with pytest.raises(DataflowError):
            replace(event, payload=dict(thaw_json(event.payload), **invalid))
    incomplete = dict(thaw_json(renewed.payload))
    del incomplete['operator_heads']
    with pytest.raises(DataflowError):
        replace(renewed, payload=incomplete)


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_actual_empty_work_reports_only_clean_independent_heads(
        tmp_path, monkeypatch, operator_store_capability, mode):
    from demiflow.execution.action_driver import dataflow, operator_execution
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.pipeline.execution_config import ExecutionConfig
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    def forbidden(*args, **kwargs):
        raise AssertionError('Quiet local work requested a global capture')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    resumed, observed = set(), []
    resume = dataflow.DataflowExecution._resume_workers
    def enable_park(execution, **kwargs):
        for allocation, endpoint in execution._current_work_endpoints().items():
            if allocation not in resumed:
                work, epoch = endpoint.logical_worker_identity[1]
                endpoint.send_business(dict(kind='park_policy', work_id=work, assignment_epoch=epoch))
                resumed.add(allocation)
        return resume(execution, **kwargs)
    monkeypatch.setattr(dataflow.DataflowExecution, '_resume_workers', enable_park)
    observe = operator_execution.observe_quiet_work
    def verify(execution, **kwargs):
        result = observe(execution, **kwargs)
        observed.append(execution._operator_parks[kwargs['event'].allocation_id])
        return result
    monkeypatch.setattr(operator_execution, 'observe_quiet_work', verify)
    with RunContext.start(tmp_path / 'run', limits={
            'memory_bytes': 768 << 20, 'max_scratch_bytes': 256 << 20,
            'max_state_bytes': 1 << 20, 'max_control_bytes': 16 << 20,
            'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 60,
            'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192},
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode=mode)) as run:
        assert data.range(0).select_columns(['id']).take_all(max_rows=10, max_bytes=1048576) == []
        with run.journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_commits').fetchone() == (1,)
    assert observed and all(receipt['heads'] and all(receipt['heads'].values()) for receipt in observed)
