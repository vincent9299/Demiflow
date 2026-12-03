"""Finite read and original finish owners share one completion deadline."""
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.worker import dataflow_graph_runner as graph_runner
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner


def clock(monkeypatch):
    now = [1.0]
    monkeypatch.setattr(graph_runner, 'time', NS(monotonic=lambda: now[0]))
    return now


def test_real_input_read_cannot_grant_another_deadline_to_regions(monkeypatch):
    from test_chunk_input import actual_peer_input
    now = clock(monkeypatch)
    with actual_peer_input(count=3) as (runner, producer, _, _, route):
        from test_module_09_input_quantum import bind_original_handoff
        bind_original_handoff(runner)
        work, epoch = runner._work_binding
        runner.e._transport_inputs[(work.work_id, epoch, route['edge_id'], producer.endpoint.identity)] = (
            route, producer.endpoint, True)
        drain = runner._finite_input
        drain.adopt_chunk(work)
        original = drain.step
        def read(**kwargs):
            result = original(max_records=1, deadline_ms=kwargs['deadline_ms'])
            now[0] += .02  # The original physical read consumed this quantum.
            return result
        monkeypatch.setattr(drain, 'step', read)
        runner._advance_regions = lambda **kw: pytest.fail('new phase after the original deadline')
        assert WorkerGraphRunner._advance_input_completions(runner, max_records=3, deadline_ms=5) == 1
        assert drain.chunk_snapshot() == dict(member=0, position=0)
        assert not runner.records  # Validation did not become business input.


def test_original_region_generator_survives_expired_quantum_without_lost_rows(monkeypatch):
    from demiflow.execution.kernels.operator import OperatorKernel
    from test_runtime_v3_k import InputPort, spec, rec
    from test_module_09_kernel_work_binding import bound_services as services
    now = clock(monkeypatch)
    kernel = OperatorKernel(spec('RepartitionOp', {'occurrence_id': 'c'*64},
        inputs=[InputPort('main', 'finite_complete')]),
        services=services(), partition_id='p0')
    kernel.start()
    for index in range(3):
        assert list(kernel.push('main', rec({'value': index}, sequence=index))) == []
    iterator = kernel.finish('main', wait_for_calls=False)
    region = NS(plan=NS(region_id='region', exit_occurrence=kernel._occurrence,
                       inputs=(), occurrences=(kernel._occurrence,)), root=kernel)
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner._relational_regions = {'region': region}
    runner._finished = set()
    runner._active_finishes = {'region': iterator}
    runner._paused = runner._park_requested = runner._park_mode = False
    runner._cut = None
    runner._incoming = {}
    runner._finished_ports = set()
    runner._enter_node = lambda occurrence: None
    runner._leave_node = lambda previous: None
    runner._finish_node = runner._finished.add
    runner.e = NS()
    runner.services, runner.bounds = kernel._services, kernel._services.bounds
    runner._frame_call = lambda function, *args, **kw: function(*args, **kw)
    from test_module_09_input_quantum import bind_original_handoff
    bind_original_handoff(runner)
    rows = []
    def output(occurrence, record):
        rows.append(record.inline['value'])
        now[0] += .02
        yield 1
    runner._output_steps = output
    try:
        for expected in range(1, 4):
            assert runner._advance_regions(max_records=3, deadline_ms=5) == 1
            assert rows == list(range(expected))
            assert runner._active_finishes['region'] is iterator
            assert not runner._finished
            owner = runner._active_input_handoff
            assert owner.reader is iterator and owner.record is not None
            assert runner._advance_input_handoff(max_records=1, deadline=now[0]+1) == 1
            assert owner.closed and not runner._finished
        assert runner._advance_regions(max_records=3, deadline_ms=5) == 0
        assert not runner._active_finishes and kernel._occurrence in runner._finished
    finally:
        iterator.close()
        kernel.close()


def test_port_and_node_eoi_each_consume_the_same_record_quantum(monkeypatch):
    clock(monkeypatch)
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner._finite_input = NS(step=lambda **kw: 0)
    runner._work_binding = None
    runner._relational_regions = {}
    runner._incoming = {'terminal': (NS(edge_id='edge'),)}
    runner._region_members = set()
    runner.e = NS(_node_specs={'terminal': NS(kind='terminal')})
    runner.partition = 'p0'
    runner._finished, runner._finished_ports = set(), set()
    runner._finished_inputs = {('edge', 'p0')}
    runner._exchange = {}
    runner._finish_node = runner._finished.add
    assert runner._advance_input_completions(max_records=1, deadline_ms=5) == 1
    assert runner._finished_ports == {'edge'} and not runner._finished
    assert runner._advance_input_completions(max_records=1, deadline_ms=5) == 1
    assert runner._finished == {'terminal'}


def test_finite_port_eoi_waits_for_every_original_output_handoff():
    import time
    from demiflow.execution.kernels.operator import OperatorKernel
    from test_runtime_v3_k import InputPort, spec, rec
    from test_module_09_kernel_work_binding import bound_services as services
    from test_module_09_input_quantum import bind_original_handoff
    kernel = OperatorKernel(spec('RepartitionOp', {'occurrence_id': 'c'*64},
        inputs=[InputPort('main', 'finite_complete')]), services=services(), partition_id='p0')
    kernel.start()
    for index in range(2):
        assert list(kernel.push('main', rec({'value': index}, sequence=index))) == []
    occurrence = kernel._occurrence
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    runner.e = NS(_node_specs={occurrence: NS(kind='transform')}, _kernels={(occurrence, 'p0'): kernel})
    runner.services, runner.bounds, runner.partition = kernel._services, kernel._services.bounds, 'p0'
    runner._frame_call = lambda function, *args, **kw: function(*args, **kw)
    runner._work_binding = (NS(work_id='original', chunk=None), 3)
    bind_original_handoff(runner)
    runner._finite_input = NS(step=lambda **kw: 0)
    runner._relational_regions, runner._region_members, runner._exchange = {}, set(), {}
    runner._incoming = {occurrence: (NS(edge_id='edge', input_port='main', producer='upstream'),)}
    runner._active_finishes = {}
    runner._finished, runner._finished_ports, runner._chunk_closed_ports = set(), set(), set()
    runner._finished_inputs = {('edge', 'p0')}
    runner._paused = runner._park_requested = runner._park_mode = False
    runner._cut = None
    runner._finish_node = runner._finished.add
    rows = []
    def output(occ, record):
        assert occ == occurrence
        rows.append(record.inline['value'])
        yield 1
        yield 1
    runner._output_steps = output
    try:
        for expected in range(2):
            assert runner._advance_input_completions(max_records=1, deadline_ms=1000) == 1
            owner = runner._active_input_handoff
            assert owner.reader is runner._active_finishes['edge']
            assert rows == list(range(expected+1))
            for _ in range(2):
                assert not runner._finished_ports and not runner._finished
                assert runner._advance_input_handoff(max_records=1, deadline=time.monotonic()+1) == 1
            assert owner.closed and runner._active_input_handoff is None
        assert runner._advance_input_completions(max_records=1, deadline_ms=1000) == 1
        assert runner._finished_ports == {'edge'} and not runner._finished
        assert not runner._active_finishes
        assert runner._advance_input_completions(max_records=1, deadline_ms=1000) == 1
        assert runner._finished == {occurrence}
    finally:
        kernel.close()
