"""Original finite-reference adoption updates only enabled control counters."""
from dataclasses import asdict
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.exchange.dataflow_state import ChannelSetState
from demiflow.execution.kernels.operator import _SpoolPort
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_finite_borrow import fixture, make_seal


def receiver(services, spec, *, track, initial=0):
    port = _SpoolPort('input', services, 4,
        memory_bytes=services.bounds.max_resident_bytes // 2, allow_spill=False)
    kernel = NS(accepts_finite_reference=lambda name: name == 'input',
        adopt_finite_reference=lambda name, entry: port.adopt(entry))
    edge = NS(edge_id=spec.edge_id, producer='upstream', consumer='kernel', input_port='input')
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner.services, runner.bounds, runner.partition = services, services.bounds, 'c0'
    runner._exchange = {spec.edge_id: spec}
    runner._track_input_progress = track
    runner._metrics = {'kernel': {'rows_output': 0, **({'rows_input': initial} if track else {})}}
    runner._dirty_metrics, runner._finished_inputs, runner._finished, runner._closed_inputs = set(), set(), set(), set()
    runner._finite_delivery_acks = set()
    channel = ChannelSetState((spec,), bounds=services.bounds)
    runner.e = NS(_finite_services=services, _kernels={('kernel', 'c0'): kernel},
        _graph=NS(edges=(edge,)), _channels=channel, _node_specs={'kernel': object()}, _input_specs=(spec,))
    def call(function, *args, **kwargs):
        kwargs.pop('_frame_retained', None)
        return function(*args, **kwargs)
    runner._finite_frame_call = call
    runner.events = []
    runner._send = lambda kind, value: runner.events.append((kind, value))
    return runner, port


@pytest.mark.parametrize('track', [False, True])
@pytest.mark.parametrize('routing', ['forward', 'rebalance', 'broadcast', 'hash', 'target'])
def test_actual_selected_finite_rows_are_counted_once_on_reference_adoption(tmp_path, track, routing):
    with store_fixture(tmp_path) as (_, store, _):
        services, spec = fixture(store, routing=routing)
        seal, _, expected = make_seal(services, spec)
        runner, port = receiver(services, spec, track=track)
        command = dict(edge_id=spec.edge_id, seal_ref=asdict(seal), delivery_id=identity('finite-delivery'))
        try:
            runner._receive_finite(command)
            runner._receive_finite(command)
            assert len(port._borrowed) == len(spec.producer_partitions)
            assert runner._finished_inputs == {(spec.edge_id, part) for part in spec.producer_partitions}
            assert len(runner.events) == 1 and runner.events[0][0] == 'ack'
            assert runner._metrics['kernel'] == {'rows_output': 0, **({'rows_input': len(expected)} if track else {})}
            # This remains adoption: it does not finish the semantic input or
            # mark a callback/output boundary merely to report rows_input.
            assert not port.eoi and not runner._finished
            port.finish()
            assert [dict(row.inline) for row in port.records()] == expected
        finally:
            port.release()


def test_counter_overflow_precedes_seal_and_original_port_adoption(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        services, spec = fixture(store)
        seal, _, _ = make_seal(services, spec)
        runner, port = receiver(services, spec, track=True, initial=2**63-1)
        try:
            with pytest.raises(DataflowError):
                runner._receive_finite(dict(edge_id=spec.edge_id, seal_ref=asdict(seal), delivery_id='delivery'))
            assert not port._borrowed and not runner.events and not runner._finished_inputs
            assert runner.e._channels.seal_ref(spec.channel_id) is None
            assert runner._metrics['kernel']['rows_input'] == 2**63-1
        finally:
            port.release()


def test_bad_late_member_cannot_publish_partial_input_count_or_ack(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        services, spec = fixture(store)
        def corrupt(part, rows):
            if part == 'p1':
                rows[-1]['document'] = '{'
        seal, _, _ = make_seal(services, spec, edit=corrupt)
        runner, port = receiver(services, spec, track=True)
        try:
            with pytest.raises(DataflowError):
                runner._receive_finite(dict(edge_id=spec.edge_id, seal_ref=asdict(seal), delivery_id='delivery'))
            assert runner._metrics['kernel']['rows_input'] == 0
            assert not port._borrowed and not runner.events and not runner._finished_inputs
            assert runner.e._channels.seal_ref(spec.channel_id) is None
        finally:
            port.release()
