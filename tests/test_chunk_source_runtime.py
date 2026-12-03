"""Original source/transport owners remain live until actual chunk release."""
from dataclasses import replace
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow import TransportEndpoint
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.exchange.dataflow_transport import PeerBuffers, read_peer
from demiflow.execution.worker.chunk_output import put_chunk_records, register_chunk_body
from demiflow.execution.worker.source_chunks import advance_source_chunk, source_chunk_options
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from demiflow.execution.worker.transport import WorkerTransport
from test_chunk_source_reader import memory_source
from test_chunk_assignment import assignment
from test_runtime_v3_record_materials import record
from test_runtime_v3_x import make_bounds


class Owner:
    _check_metric = staticmethod(WorkerGraphRunner._check_metric)
    _next_metric = WorkerGraphRunner._next_metric
    _before_source_read = WorkerGraphRunner._before_source_read
    _after_source_accept = WorkerGraphRunner._after_source_accept
    def wake(self):
        pass
    def _chunk_input_admitted(self, delivery):
        self.wake()


def original_runner(reader, peer):
    runner, executor = Owner(), Owner()
    work = SimpleNamespace(work_id='e'*64, partition_id='source', chunk=None)
    runner.e, runner._peer, runner.bounds = executor, peer, reader.services.bounds
    executor._source_run = None
    executor._instance_services = reader.services
    executor._transport = WorkerTransport(executor, peer)
    executor._output_specs = (SimpleNamespace(chunk_domain_id=reader.policy.domain_id,
                                             transport_requirement='any'),)
    runner._work_binding = work, 1
    runner._metrics = {reader.split.source_id: dict(rows_output=0)}
    runner._dirty_metrics = set()
    runner._finished_splits = set()
    runner._finished = set()
    runner.events = []
    runner._flush_metrics = lambda: None
    from demiflow.execution.worker.source_chunks import SourceWindowUse
    from demiflow.execution.contracts.execution_shares import SourceWindowGrant
    runner._source_window = SourceWindowUse(bounds=runner.bounds, admit=lambda size: None)
    runner._source_window.install(SourceWindowGrant('1', 64, 64 * runner.bounds.max_row_bytes))
    def frame_call(fn, *a, **kw):
        retained = kw.pop('_frame_retained', 0)
        return fn(*a, retained=retained, **kw)
    runner._frame_call = frame_call
    runner._send = lambda *a, **kw: runner.events.append((a, kw))
    return runner


def test_source_final_acceptance_is_not_consumed_or_whole_eoi():
    with memory_source(1) as (reader, peer):
        runner = original_runner(reader, peer)
        assert advance_source_chunk(runner, reader.split.source_id, reader.split.split_id,
            reader, max_records=1, deadline_ms=10) == 1
        assert runner._metrics[reader.split.source_id]['rows_output'] == 1
        value = reader._ready[0][0]
        assert runner.events[0][0][0] == 'chunk_ready'
        assert value.input_ref.block_id in runner.e._transport._published
        reader.accept_chunk(value)
        # Local source EOF does not invent global domain EOI or body release.
        assert advance_source_chunk(runner, reader.split.source_id, reader.split.split_id,
            reader, max_records=1, deadline_ms=10) == 1
        assert runner._finished_splits == {reader.split.split_id}
        assert runner._finished == {reader.split.source_id}
        assert len(runner.events) == 1
        assert reader.consumed_through == -1
        assert value.input_ref.peer['key'] in peer._buffers
        assert value.input_ref.block_id in runner.e._transport._published
        peer.release(value.input_ref.peer['key'])
        reader.advance_consumed(domain_id=value.domain_id, split_ordinal=0, through_chunk_ordinal=0)
        assert reader.consumed_through == 0



@pytest.mark.parametrize('native', [False, True])
def test_whole_chunk_peer_keeps_every_original_row_and_sequence(native):
    b = make_bounds(max_row_bytes=4096, max_resident_bytes=4*1024**2)
    producer = TransportEndpoint('writer', None, 'writer-boot', 'host', 'writer-process', None,
        ('local_channel', 'tcp'), ('buffer_views', 'record_frames') if native else ('record_frames',))
    receiver = TransportEndpoint('reader', None, 'reader-boot', 'host', 'reader-process', None,
        ('local_channel', 'tcp'), ('buffer_views', 'record_frames'))
    # Real endpoint sockets; distinct process identity requires wire transport.
    with memory_source(0) as (reader, _):
        sender = PeerBuffers(bounds=b, serve=True, endpoint=producer)
        consumer = PeerBuffers(bounds=b, serve=True, endpoint=receiver)
        sender.bind_peer(receiver, shared_allowed=False)
        consumer.bind_peer(producer, shared_allowed=False)
        runner = original_runner(reader, sender)
        runner.bounds = b
        runner._transfer_records = WorkerGraphRunner._transfer_records.__get__(runner)
        import numpy as np
        rows = tuple(replace(record({'id': np.array([i]) if native else i}, b), sequence=i) for i in range(3))
        try:
            locator = put_chunk_records(runner, rows, format='records', row_count=3,
                                       encoded_bytes=sum(row.encoded_bytes for row in rows))
            assert locator['format'] == ('buffer_views' if native else 'record_frames')
            releases = []
            received = read_peer(locator, bounds=b, receiver=receiver, transport=consumer, deadline_ms=1000,
                                 on_released=lambda: releases.append(True))
            try:
                actual = tuple(runner._transfer_records(received.body, received.format))
                assert [r.record_id for r in actual] == [r.record_id for r in rows]
                assert [r.sequence for r in actual] == [0, 1, 2]
                values = [(r.inline['id'].item() if native else r.inline['id']) for r in actual]
                assert values == [0, 1, 2]
                derived = actual[-1].inline['id'] if native else None
            finally:
                actual = ()
                received.close()
                consumer.drain_releases()
                if native:
                    assert releases == []  # The actual derived ndarray still owns the borrow.
                    del derived
                    consumer.drain_releases()
                assert releases == [True]
            sender.release(locator['key'])
        finally:
            consumer.close(cancelled=True)
            sender.close(cancelled=True)


def test_source_options_do_not_infer_policy_from_a_new_dto_or_fused_stage():
    value, p = assignment()
    split = SimpleNamespace(split_id=p.source_split_ids[0])
    work = SimpleNamespace(stage_id=value.stages[0].stage_id, chunk=None,
                           source_split_ids=(split.split_id,))
    executor = SimpleNamespace(assignment=value, _services=SimpleNamespace(work=work),
        _physical=SimpleNamespace(chunk_policies={p.domain_id: p}))
    options = source_chunk_options(executor, p.occurrences[0], split)
    assert options['chunk_policy'] is p and callable(options['put_peer'])
    fused = replace(value, stages=(replace(value.stages[0], occurrences=p.occurrences),))
    executor.assignment = fused
    with pytest.raises(DataflowError, match='independent'):
        source_chunk_options(executor, p.occurrences[0], split)
    executor.assignment = replace(value, chunk_policies={}) if not value.outputs else SimpleNamespace(
        schema='demiflow.dataflow_assignment.v8', chunk_policies={}, stages=value.stages)
    with pytest.raises(DataflowError, match='independent'):
        source_chunk_options(executor, p.occurrences[0], split)


def test_chunk_publication_rejects_invented_counts_before_peer_allocation():
    with memory_source(0) as (reader, peer):
        runner = original_runner(reader, peer)
        rows = (record({'id': 1}, runner.bounds),)
        for count, size in ((True, rows[0].encoded_bytes), (2, rows[0].encoded_bytes),
                            (1, rows[0].encoded_bytes + 1)):
            with pytest.raises(DataflowError, match='original record tuple'):
                put_chunk_records(runner, rows, format='records', row_count=count, encoded_bytes=size)
            assert not peer._buffers and not runner.e._transport._published
