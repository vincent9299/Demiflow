"""A borrowed finite seal needs the actual finished semantic input owner."""
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange.dataflow_state import ChannelSetState
from demiflow.execution.kernels.operator import _SpoolPort
from demiflow.execution.worker.finite_input import FiniteInputDrain, validate_finite_members
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_finite_borrow import fixture, make_seal


def test_completed_boundary_keeps_original_borrowed_input_without_a_second_drain(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        services, spec = fixture(store)
        seal, _, _ = make_seal(services, spec)
        entries = validate_finite_members(services, seal, spec, target='c0')
        port = _SpoolPort('input', services, 4,
                          memory_bytes=services.bounds.max_resident_bytes // 2, allow_spill=False)
        for entry in entries:
            port.adopt(entry)
        port.finish()
        channel = ChannelSetState((spec,), bounds=services.bounds)
        channel.set_seal(spec.channel_id, seal)
        kernel = NS(_ports={'input': port}, _finish_cursor=None,
                    accepts_finite_reference=lambda name: name == 'input')
        edge = NS(edge_id=spec.edge_id, consumer='kernel', input_port='input')
        executor = NS(_graph=NS(edges=(edge,)), _node_specs={'kernel': object()},
                      _input_specs=(spec,), _kernels={('kernel', 'c0'): kernel}, _channels=channel)
        runner = NS(e=executor, services=services, bounds=services.bounds, partition='c0',
                    _exchange={spec.edge_id: spec}, _finished=set(), _finished_ports=set(), _closed_inputs=set())
        def frame_call(function, *args, **kwargs):
            kwargs.pop('_frame_retained', None)
            kwargs.pop('_frame_check_stop', None)
            return function(*args, **kwargs)
        runner._frame_call = frame_call
        drain = FiniteInputDrain(runner)
        with pytest.raises(DataflowError, match='original business finish'):
            drain.checkpoint_inputs()  # Transport EOI/adoption alone is insufficient.
        kernel._finish_cursor = dict(port='input', emitted=1)
        kernel.finish_replayable = kernel.checkpoint_ready = True
        partial = drain.checkpoint_inputs()
        assert drain.checkpoint_positions(spec) == {entry['producer']: 0 for entry in entries}
        for (_, _, coverage, gap), entry in zip(partial, entries):
            assert coverage['ranges'] == [] and gap['coverage']['ranges'] == [[0, entry['total_rows']]]
        kernel.finish_replayable = False
        with pytest.raises(DataflowError, match='original business finish'):
            drain.checkpoint_inputs()
        kernel._finish_cursor = None
        runner._finished.add('kernel')
        runner._finished_ports.add(spec.edge_id)
        facts = drain.checkpoint_inputs()
        assert len(facts) == len(entries) and not drain._states and not drain._entries
        for (_, stream, coverage, gap), entry in zip(facts, entries):
            assert stream['producer_partition'] == entry['producer'] and gap is None
            assert coverage['ranges'] == [[0, entry['total_rows']]]
            assert coverage['manifest_ref']['digest'] == entry['manifest_ref'].digest
        assert drain.checkpoint_positions(spec) == {e['producer']: e['total_rows'] for e in entries}
        runner._closed_inputs.add(spec.edge_id)
        with pytest.raises(DataflowError, match='original business finish'):
            drain.checkpoint_inputs()
        runner._closed_inputs.clear()
        port._borrowed.pop()
        with pytest.raises(DataflowError, match='original borrowed port'):
            drain.checkpoint_inputs()
        port.release()


def test_demand_stopped_finish_completes_the_borrowed_input(tmp_path):
    # Satisfied demand closes every output of a kernel in the middle of its replayable finish. The kernel absorbed
    # the whole input and never runs again: the boundary is complete, although the abandoned cursor remains.
    with store_fixture(tmp_path) as (_, store, _):
        services, spec = fixture(store)
        seal, _, _ = make_seal(services, spec)
        entries = validate_finite_members(services, seal, spec, target='c0')
        port = _SpoolPort('input', services, 4,
                          memory_bytes=services.bounds.max_resident_bytes // 2, allow_spill=False)
        for entry in entries:
            port.adopt(entry)
        port.finish()
        channel = ChannelSetState((spec,), bounds=services.bounds)
        channel.set_seal(spec.channel_id, seal)
        kernel = NS(_ports={'input': port}, _finish_cursor=dict(port='input', emitted=1), finish_replayable=True,
                    checkpoint_ready=True, accepts_finite_reference=lambda name: name == 'input')
        edge = NS(edge_id=spec.edge_id, consumer='kernel', input_port='input')
        executor = NS(_graph=NS(edges=(edge,)), _node_specs={'kernel': object()},
                      _input_specs=(spec,), _kernels={('kernel', 'c0'): kernel}, _channels=channel)
        runner = NS(e=executor, services=services, bounds=services.bounds, partition='c0',
                    _exchange={spec.edge_id: spec}, _finished={'kernel'}, _finished_ports=set(), _closed_inputs=set(),
                    _outgoing={'kernel': (NS(edge_id='first'), NS(edge_id='second'))}, _closed_outputs={'first'})
        def frame_call(function, *args, **kwargs):
            kwargs.pop('_frame_retained', None)
            kwargs.pop('_frame_check_stop', None)
            return function(*args, **kwargs)
        runner._frame_call = frame_call
        drain = FiniteInputDrain(runner)
        with pytest.raises(DataflowError, match='original business finish'):
            drain.checkpoint_inputs()  # One output is still open: the finish is not over.
        runner._closed_outputs.add('second')
        for closed in (False, True):  # The closure of the input itself may or may not have been applied yet.
            if closed:
                runner._closed_inputs.add(spec.edge_id)
            facts = drain.checkpoint_inputs()
            assert len(facts) == len(entries)
            for (_, stream, coverage, gap), entry in zip(facts, entries):
                assert stream['producer_partition'] == entry['producer'] and gap is None
                assert coverage['ranges'] == [[0, entry['total_rows']]]
            assert drain.checkpoint_positions(spec) == {e['producer']: e['total_rows'] for e in entries}
        kernel.finish_replayable = False
        with pytest.raises(DataflowError, match='original business finish'):
            drain.checkpoint_inputs()  # A finish that cannot be replayed keeps its own rule.
        port.release()
