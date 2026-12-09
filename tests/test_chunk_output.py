"""Actual native holdings and output roots beneath complete sealed vectors."""
from dataclasses import replace
from types import SimpleNamespace
import sys

import numpy as np
import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow import (SourceCursor, WorkChunk, PartitionWork,
    ArtifactRef, TransportEndpoint, clone_record, describe_buffer_block, restore_buffer_block)
from demiflow.execution.contracts.buffer_layout import layout_bytes
from demiflow.execution.contracts.dataflow_codec import compute_chunk_work_id
from demiflow.execution.contracts.record_codec import retained_record_bytes, retained_records_bytes
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange.dataflow_transport import PeerBuffers
from demiflow.execution.worker.chunk_output import ChunkOutput
from demiflow.execution.worker.transport import WorkerTransport
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from demiflow.planning.dataflow_chunks import _compile_chunk_candidate
from test_module_04_runtime_fixtures import prepared
from test_chunk_physical_candidate import source_facts, LIMITS
from test_chunk_source_runtime import Owner
from test_runtime_v3_record_materials import record
from test_runtime_v3_x import make_bounds


@pytest.fixture(autouse=True)
def original_global_cut_protocol(monkeypatch):
    # These cases exercise the historical coordinator/chunk custody contract.
    from _checkpoint_protocol_fixtures import select_legacy_checkpoint
    select_legacy_checkpoint(monkeypatch)


def test_shared_native_block_is_counted_once_but_every_row_and_projection_remains():
    b = make_bounds(max_row_bytes=4096)
    originals = tuple(clone_record(record({'a': np.arange(20), 'id': i}, b), sequence=i) for i in range(3))
    block = describe_buffer_block(originals, bounds=b)
    first = restore_buffer_block(block.layout, block.buffers, owner=block.owner, bounds=b)
    shared = first[0].inline.block.resident_bytes + 3 * len(layout_bytes(first[0].inline.block.layout))
    raw = sum(retained_record_bytes(r, b) for r in first) + sys.getsizeof(first)
    assert retained_records_bytes(first, b) == raw - 2 * shared
    projection = clone_record(first[0], inline=first[0].inline.project((('a', 'projected'),)))
    values = first + (projection,)
    assert retained_records_bytes(values, b) > retained_records_bytes(first, b)
    assert retained_records_bytes(values, b) < sum(retained_record_bytes(r, b) for r in values)
    assert retained_records_bytes(first[:1], b) == retained_record_bytes(first[0], b) + sys.getsizeof(first[:1])
    assert retained_records_bytes((), b) == sys.getsizeof(())
    # Equal payload with a distinct validated block/owner gets no alias discount.
    second_block = describe_buffer_block(tuple(clone_record(record({'a': np.arange(20), 'id': i}, b), sequence=i)
                                               for i in range(3)), bounds=b)
    second = restore_buffer_block(second_block.layout, second_block.buffers,
                                  owner=second_block.owner, bounds=b)
    pair = (first[0], second[0])
    assert retained_records_bytes(pair, b) == sum(retained_record_bytes(r, b) for r in pair) + sys.getsizeof(pair)
    # Unknown ordinary values never borrow the trusted native-block discount.
    repeated = (originals[0], originals[0])
    assert retained_records_bytes(repeated, b) == 2 * retained_record_bytes(originals[0], b) + sys.getsizeof(repeated)


def setup_output(execution, peer):
    p = _compile_chunk_candidate(execution._graph, execution._physical, **source_facts(execution))
    assert p.chunk_policies
    cp, = p.chunk_policies.values()
    g = execution._graph
    node = next(n for n in g.nodes if n.kind not in {'source', 'terminal'})
    stage = next(s for s in p.stages if node.occurrence_id in s.occurrences)
    outgoing = tuple(x for x in p.exchanges if any(part in stage.partitions for part in x.producer_partitions))
    assert len(outgoing) == 1
    start = SourceCursor(cp.source_split_ids[0], {'next': 0}, 0, False, None, ())
    chunk = WorkChunk('demiflow.work_chunk.v1', cp.domain_id, 0, 0,
        ArtifactRef('f'*64, 1, 'run', 'f'*64, 'application/octet-stream'), start,
        replace(start, offset={'next': 2}, next_sequence=2), 2, 2, False)
    work = PartitionWork('demiflow.partition_work.v1', compute_chunk_work_id(g.action_id, p.plan_revision,
        stage.stage_id, stage.partitions[0], cp.domain_id, 0, 0), stage.stage_id, stage.partitions[0], (), (), chunk)
    runner, executor = WorkerGraphRunner.__new__(WorkerGraphRunner), Owner()
    runner.e, runner._peer, runner.bounds = executor, peer, p.bounds
    from demiflow.execution.worker.frame_workspace import FrameWorkspace
    executor._frame_workspace = FrameWorkspace(p.bounds.max_resident_bytes, lambda why: None)
    runner._work_binding = work, 1
    from demiflow.execution.worker.source_chunks import SourceWindowUse
    runner._source_window = SourceWindowUse(bounds=p.bounds, admit=lambda value: None)
    runner._owned_records = {}
    runner._record_aliases = {}
    runner.services = SimpleNamespace(work=work, assignment_epoch=1, check_stop=lambda: None)
    executor._physical, executor._graph, executor._output_specs = p, g, outgoing
    executor._instance_services = SimpleNamespace(bounds=p.bounds)
    executor._node_specs = {node.occurrence_id: node}
    runner._direct_collection = None
    runner._closed_outputs = set()
    runner._metrics = {node.occurrence_id: {'rows_output': 0}}
    runner._dirty_metrics = set()
    runner._outgoing = {node.occurrence_id: tuple(edge for edge in g.edges if edge.producer == node.occurrence_id)}
    runner._exchange = {spec.edge_id: spec for spec in p.exchanges}
    runner._output = WorkerGraphRunner._output.__get__(runner)
    runner._output_steps = WorkerGraphRunner._output_steps.__get__(runner)
    from demiflow.execution.worker.checkpoint_budget import chunk_completion_bound
    executor._completion_format = chunk_completion_bound(g, p, stage=stage)
    executor._transport = WorkerTransport(executor, peer)
    # The actual shared frame path consumes these existing owner bytes. This
    # component also checks its strict original complete-vector ceilings.
    runner._frame_call = lambda fn, *a, **kw: fn(*a, **kw)
    return runner


@pytest.mark.parametrize('count', [0, 2])
def test_memory_output_seals_actual_rows_and_close_keeps_original_body(tmp_path, count):
    with prepared(tmp_path, data.range(8).select_columns(['id']), limits=LIMITS,
                  options={'default_partitions': 1}) as execution:
        endpoint = TransportEndpoint('output', None, 'boot', 'local', 'same', None,
                                     ('local_ref', 'local_channel'), ('records',))
        peer = PeerBuffers(bounds=execution._bounds, serve=False, endpoint=endpoint)
        runner = setup_output(execution, peer)
        output = runner._chunk_output = ChunkOutput(runner)
        occurrence, = runner.e._node_specs
        try:
            rows = tuple(clone_record(record({'id': i}, runner.bounds), sequence=i) for i in range(count))
            for row in rows:
                runner._output(occurrence, row)
            value = output.seal()
            assert value['rows'] == count
            assert value['encoded_bytes'] == sum(row.encoded_bytes for row in rows)
            assert value['root_ref'].row_count == count
            assert value['root_ref'].block_id in runner.e._transport._published
            assert output.seal() is value
            output.close()
            key = value['root_ref'].peer['key']
            assert key in peer._buffers
            assert peer._buffers[key].body == rows
            peer.release(key)
        finally:
            output.close()
            peer.close(cancelled=True)


def test_expanded_chunk_count_is_not_the_per_invocation_max_output_rows():
    from test_chunk_input import actual_peer_input, drain_all
    with actual_peer_input(count=3) as (runner, producer, receiver, block, route):
        # max_output_rows governs one callback; this root has three prior calls.
        b = replace(runner.bounds, max_output_rows=1)
        runner.bounds = runner.services.bounds = b
        key = (runner.services.work.work_id, 3, route['edge_id'], producer.endpoint.identity)
        runner.e._transport_inputs[key] = (route, producer.endpoint, True)
        runner._finite_input.adopt_chunk(runner.services.work)
        drain_all(runner._finite_input)
        assert len(runner.records) == 3
        runner.records.clear()
        receiver.drain_releases()
        producer.release(block.peer['key'])


def test_chunk_completion_requires_real_local_eof_and_never_marks_whole_inputs(tmp_path):
    import threading
    from demiflow.execution.contracts.dataflow import WorkerLease, WorkCompletion
    from demiflow.execution.worker.chunk_output import capture_chunk_completion
    with prepared(tmp_path, data.range(8).select_columns(['id']), limits=LIMITS,
                  options={'default_partitions': 1}) as execution:
        peer = PeerBuffers(bounds=execution._bounds, serve=False, endpoint=TransportEndpoint(
            'output', None, 'boot', 'local', 'same', None, ('local_ref', 'local_channel'), ('records',)))
        runner = setup_output(execution, peer)
        output = runner._chunk_output = ChunkOutput(runner)
        p = runner.e._physical
        work, epoch = runner._work_binding
        stage = next(stage for stage in p.stages if stage.stage_id == work.stage_id)
        runner.e.assignment = SimpleNamespace(run_id='run', action_id=execution._graph.action_id,
            attempt=1, fence='fence', plan_id=p.plan_id, plan_revision=p.plan_revision,
            lease=WorkerLease('output', 'boot', stage.stage_id, stage.partitions, 'local', 'endpoint',
                              execution._sealed.code_pin_ref, 2**62))
        runner.e._cancel_event = threading.Event()
        runner.e._kernels = {}
        runner.e._effect_refs = ()
        runner._finite_input = SimpleNamespace(chunk_eof=False)
        runner._finished = set(runner.e._node_specs)
        runner._queue = runner._cut_controls = runner._cut_credit = runner._active_finishes = ()
        runner._credits = runner._credit_payloads = ()
        runner._cut = runner._read_batch = None
        runner._checkpoint_replay = None
        runner._whole_drained = WorkerGraphRunner._whole_drained.__get__(runner)
        runner._thread = threading.current_thread()
        runner._condition = threading.RLock()
        runner._drained_reason = 'chunk_exhausted'
        runner._terminal_spec = None
        runner._pending_completion_ref = None
        runner._inputs_sealed = False
        runner._finished_inputs = set()
        try:
            with pytest.raises(DataflowError, match='still owns input'):
                capture_chunk_completion(runner, reason='chunk_exhausted')
            assert not peer._buffers and not runner._inputs_sealed
            runner._finite_input.chunk_eof = True
            runner.e._kernels = {'active': SimpleNamespace(checkpoint_ready=True, pending_calls=True)}
            with pytest.raises(DataflowError, match='still owns input'):
                capture_chunk_completion(runner, reason='chunk_exhausted')
            assert not peer._buffers and not runner._inputs_sealed
            runner.e._kernels.clear()
            result = capture_chunk_completion(runner, reason='chunk_exhausted')
            assert type(result) is WorkCompletion and result.chunk is work.chunk
            assert result.completion_reason == 'chunk_exhausted'
            assert result.channels[output.spec.channel_id]['rows'] == 0
            assert result.sources == () and result.operator_states == {}
            assert not runner._finished_inputs
            assert capture_chunk_completion(runner, reason='chunk_exhausted') is result
            peer.release(result.channels[output.spec.channel_id]['root_ref'].peer['key'])
        finally:
            output.close()
            peer.close(cancelled=True)
