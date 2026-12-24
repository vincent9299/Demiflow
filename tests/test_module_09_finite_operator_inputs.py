"""A finite seal has all physical members, even on one-to-one logical routes."""
from dataclasses import asdict, replace
import json
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.operator_routes import input_stream, route_unit
from demiflow.execution.contracts.recovery_contract import document, identity
from demiflow.execution.exchange.operator_progress import OperatorInputProgress
from demiflow.execution.worker import finite_input
from demiflow.execution.worker.operator_checkpoints import OperatorCheckpointSlot
from demiflow.execution.worker.terminal_stop import validate_satisfaction_boundary
from demiflow.execution.worker.work_frontier import capture_frontier
from test_module_09_finite_admission_metrics import receiver
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_finite_borrow import fixture, make_seal


def checkpoint_receiver(services, spec):
    runner, port = receiver(services, spec, track=True)
    edge, = runner.e._graph.edges
    edge.output_port = 'main'
    runner.e.assignment = NS(run_id='run', action_id='action')
    physical = runner.e._physical = NS(plan_revision=1,
        stages=(NS(stage_id='up', partitions=spec.producer_partitions),
                NS(stage_id='down', partitions=spec.consumer_partitions)),
        operator_checkpoint={'units': {
            edge.producer: dict(stage_id='up', scope_kind='partition'),
            edge.consumer: dict(stage_id='down', scope_kind='partition')}})
    owner = route_unit(physical, edge.consumer, runner.partition, run_id='run', action_id='action',
                       bounds=runner.bounds)
    inputs = OperatorInputProgress(owner, bounds=runner.bounds, max_streams=2, max_ranges=2,
                                   max_pending=0, admit=lambda size: None)
    slot = OperatorCheckpointSlot(owner, bounds=runner.bounds, origin={}, capture=None, persist=None,
                                  close_capture=None, safe=lambda: True, capture_bytes=4096)
    unit = NS(slot=slot, inputs=inputs, capture_inputs=lambda: inputs.capture(()))
    runner._operator_units = {edge.consumer: unit}
    return runner, port, unit


@pytest.mark.parametrize('routing', ['forward', 'hash', 'rebalance', 'broadcast', 'target'])
def test_operator_borrows_every_member_and_absorbs_only_reachable_rows(tmp_path, routing):
    with store_fixture(tmp_path) as (_, store, _):
        services, spec = fixture(store, routing=routing)
        seal, _, expected = make_seal(services, spec)
        runner, port, unit = checkpoint_receiver(services, spec)
        command = dict(edge_id=spec.edge_id, seal_ref=asdict(seal), delivery_id=identity('delivery'))
        try:
            runner._receive_finite(command)
            members = [item['input'] for item in port._borrowed]
            assert [entry['producer'] for entry in members] == ['p0', 'p1']
            assert runner._finished_inputs == {(spec.edge_id, part) for part in ('p0', 'p1')}
            assert set(runner.e._channels.eoi_partitions(spec.channel_id)) == {'p0', 'p1'}
            if routing == 'forward':
                assert members[1]['total_rows'] == 4 and members[1]['rows'] == members[1]['bytes'] == 0
            edge, = runner.e._graph.edges
            progress = unit.capture_inputs()
            assert len(progress) == sum(bool(entry['rows']) for entry in members)
            for entry in members:
                if entry['rows']:
                    stream = input_stream(runner.e._physical, edge, spec, run_id='run', action_id='action',
                        partition='c0', producer_partition=entry['producer'], bounds=runner.bounds)
                    assert unit.inputs.represented_prefix(stream, 'input') == entry['rows']
            port.finish()
            assert [dict(row.inline) for row in port.records()] == expected
            unit.slot.final = True
            runner._finished.add(edge.consumer)
            runner._receive_finite(command)
            assert unit.capture_inputs() == progress and len(port._borrowed) == 2
            assert runner._metrics['kernel']['rows_input'] == len(expected) and len(runner.events) == 1
            if routing == 'forward':
                runner._finished_inputs.remove((spec.edge_id, 'p1'))
                with pytest.raises(DataflowError, match='lost its absorbed original input'):
                    runner._receive_finite(command)
                runner._finished_inputs.add((spec.edge_id, 'p1'))
                unit.capture_inputs = lambda: ()
                with pytest.raises(DataflowError, match='changed its original input membership'):
                    runner._receive_finite(command)
        finally:
            port.release()


@pytest.mark.parametrize('fault', ['rows', 'bytes', 'foreign_payload', 'wrong_target', 'missing_member'])
def test_invalid_forward_member_rejected_before_port_progress_or_ack(tmp_path, monkeypatch, fault):
    with store_fixture(tmp_path) as (_, store, _):
        services, spec = fixture(store, routing='forward')

        def edit(part, rows):
            if part == 'p1':
                if fault == 'foreign_payload':
                    rows[-1]['document'] = '{}'
                if fault == 'wrong_target':
                    rows[-1]['target'] = 'c0'

        seal, _, _ = make_seal(services, spec, edit=edit)
        if fault == 'missing_member':
            value = json.loads(b''.join(store.read(seal, max_bytes=services.bounds.max_control_bytes)))
            value['producers'].pop()
            raw = document(value)
            seal = store.put(iter([raw]), max_bytes=len(raw), media_type=seal.media_type)
            services.work = replace(services.work, input_refs=(seal,))
        if fault in ('rows', 'bytes'):
            validate = finite_input.validate_finite_members

            def inconsistent(*args, **kwargs):
                first, other = validate(*args, **kwargs)
                return first, {**other, fault: 1}

            monkeypatch.setattr(finite_input, 'validate_finite_members', inconsistent)
        runner, port, unit = checkpoint_receiver(services, spec)
        try:
            with pytest.raises(DataflowError) as rejected:
                runner._receive_finite(dict(edge_id=spec.edge_id, seal_ref=asdict(seal), delivery_id=identity('delivery')))
            if fault in ('rows', 'bytes'):
                assert rejected.value.code == 'FENCED' and 'Unreachable finite producer' in str(rejected.value)
            assert not port._borrowed and not runner._finished_inputs and not runner.events
            assert runner.e._channels.seal_ref(spec.channel_id) is None
            assert not unit.capture_inputs() and not unit.slot.dirty
            assert runner._metrics['kernel']['rows_input'] == 0
        finally:
            port.release()


@pytest.fixture
def borrowed_frontier(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        services, spec = fixture(store, routing='forward')
        seal, refs, _ = make_seal(services, spec)
        runner, port, unit = checkpoint_receiver(services, spec)
        runner._work_binding = services.work, services.assignment_epoch
        runner._source_readers, runner._source_splits, runner._finished_ports = {}, (), set()
        runner._checkpoint_prefix = None
        runner.e._physical.operator_checkpoint['schema'] = 'demiflow.operator_checkpoint_spec.v6'
        runner.e._node_specs['kernel'] = NS(kind='transform')
        runner.e._output_specs = ()
        runner._finite_input = finite_input.FiniteInputDrain(runner)
        kernel = runner.e._kernels['kernel', 'c0']
        kernel._ports = {'input': port, 'other': NS(eoi=True)}
        kernel._finish_cursor = None
        kernel.finish_replayable = kernel.checkpoint_ready = True
        kernel.pending_calls = False

        def call(function, *args, **kwargs):
            kwargs.pop('_frame_check_stop', None)
            return runner._finite_frame_call(function, *args, **kwargs)

        runner._frame_call = call
        try:
            runner._receive_finite(dict(edge_id=spec.edge_id, seal_ref=asdict(seal), delivery_id=identity('delivery')))
            yield runner, kernel, spec, port, unit, refs
        finally:
            port.release()


def test_stop_frontier_is_monotone_across_a_sibling_finish_without_changing_absorption(borrowed_frontier):
    runner, kernel, spec, port, unit, refs = borrowed_frontier
    saved = unit.capture_inputs()
    assert saved[0]['represented'] == ((0, 4),)
    before = capture_frontier(runner)
    original, = before['inputs']
    assert original['coverage']['manifest_ref']['digest'] == refs[0].digest
    assert not original['coverage']['ranges']
    port.finish()
    runner._finished_ports.add(spec.edge_id)
    kernel._finish_cursor = dict(port='other', emitted=3)
    assert capture_frontier(runner) == before
    assert kernel._finish_cursor == dict(port='other', emitted=3)
    with pytest.raises(DataflowError, match='original business finish'):
        runner._finite_input.checkpoint_inputs()
    runner.e._physical.operator_checkpoint['schema'] = 'demiflow.operator_checkpoint_spec.v5'
    with pytest.raises(DataflowError, match='original business finish'):
        capture_frontier(runner)
    runner.e._physical.operator_checkpoint['schema'] = 'demiflow.operator_checkpoint_spec.v6'
    kernel._finish_cursor = None
    assert capture_frontier(runner) == before
    runner._finished.add('kernel')
    after = capture_frontier(runner)
    assert after['inputs'][0]['coverage']['ranges'] == ((0, 4),)
    runner._terminal_stops = {'stop': (dict(satisfaction=dict(schema='demiflow.work_satisfaction.v3',
        boundary_frontier=before)), 0)}
    validate_satisfaction_boundary(runner, after['inputs'])
    assert unit.capture_inputs() == saved and len(runner.events) == 1


@pytest.mark.parametrize('fault', ['eoi', 'descriptor', 'body', 'cursor', 'replay', 'busy'])
def test_stop_frontier_keeps_full_seal_and_replay_checks(borrowed_frontier, fault):
    runner, kernel, spec, port, unit, refs = borrowed_frontier
    saved = unit.capture_inputs()
    port.finish()
    runner._finished_ports.add(spec.edge_id)
    kernel._finish_cursor = dict(port='other', emitted=3)
    if fault == 'eoi':
        runner._finished_inputs.remove((spec.edge_id, 'p1'))
    elif fault == 'descriptor':
        port._borrowed.pop()
    elif fault == 'body':
        path = runner.services.store._object_path(refs[1])
        path.write_bytes(path.read_bytes()[:-1])
    elif fault == 'cursor':
        kernel._finish_cursor['port'] = 'foreign'
    elif fault == 'replay':
        kernel.finish_replayable = False
    elif fault == 'busy':
        kernel.checkpoint_ready = False
    with pytest.raises(DataflowError) as error:
        capture_frontier(runner)
    assert (error.value.code == 'CAPACITY_PENDING') == (fault in ('busy', 'replay'))
    assert unit.capture_inputs() == saved
