"""The original source reader freezes a source-only completion and keeps live W."""
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow import PartitionWork
from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id, decode_wire
from demiflow.execution.contracts.execution_shares import SourceWindowGrant
from demiflow.execution.contracts.local_boundary import decode_completed_source_boundary
from demiflow.execution.exchange.dataflow_state import ChannelSetState
from demiflow.execution.worker.source_chunks import SourceWindowUse
from demiflow.execution.worker.snapshot import capture_completion_state, persist_work_completion
from test_module_09_source_fixture import memory_source
from test_runtime_v3_x import make_bounds
from test_runtime_v3_artifact_accounting import store_fixture


@pytest.mark.parametrize('count', [0, 1, 3])
def test_actual_source_cursor_and_usage_survive_completion_without_ordinary_outputs(tmp_path, monkeypatch, count):
    from demiflow.execution.exchange import local_capture
    monkeypatch.setattr(local_capture, 'persist_completion_boundary',
        lambda **kwargs: pytest.fail('Source EOF cannot invent ordinary input/output facts'))
    # Original declared positive capacity includes the full completion format.
    declared = make_bounds(max_row_bytes=128, max_resident_bytes=32 << 20,
                           max_control_bytes=16 << 20, max_state_bytes=16 << 20)
    with store_fixture(tmp_path) as (run, store, port), memory_source(count, bounds=declared, store=store) as (reader, peer):
        bounds = reader.services.bounds
        use = SourceWindowUse(bounds=bounds, admit=lambda size: None)
        use.install(SourceWindowGrant('1', 2, 256))
        status, chunk, _ = reader.next_chunk(max_records=2, deadline_ms=10,
            before_source_read=use.can_read, after_source_accept=use.accept)
        stopped = count == 3
        completed_rows = min(count, 2)
        assert status == 'chunk' and chunk.last_in_split is (not stopped)
        reader.accept_chunk(chunk)
        if not stopped:
            assert reader.next_chunk(max_records=2, deadline_ms=10,
                before_source_read=use.can_read, after_source_accept=use.accept)[0] == 'eoi'
        action = port._action.action_id
        work = PartitionWork('demiflow.partition_work.v1',
            compute_whole_work_id(action, 1, 'source', 'p0'), 'source', 'p0', (reader.split.split_id,), ())
        assignment = NS(run_id=run.ref.run_id, action_id=action, attempt=run.attempt,
            fence=run.fence, plan_id='a' * 64, plan_revision=1,
            lease=NS(allocation_id='allocation', boot_id='boot'))
        services = NS(bounds=bounds, assignment=assignment, work=work, store=store)
        executor = NS(_input_specs=(), _output_specs=(NS(chunk_domain_id=reader.policy.domain_id, mode='memory_incremental'),),
            _readers={reader.split.split_id: reader.reader}, _kernels={}, _effect_refs=(),
            _node_specs={reader.split.source_id: NS(kind='source')})
        # This source-only fixture supplies its finite preparation facts;
        # production start_work derives them from the complete sealed plan.
        from demiflow.execution.contracts.completion_bounds import CompletionMemberLimit as Limit, work_completion_format_bound
        executor._completion_limits = dict(sources=Limit(1, reader.policy.source_cursor_metadata_bytes + 2, 512),
            operator_states=Limit(0,0,0), channels=Limit(1,32768,64), buffers=Limit(0,0,0),
            effects=Limit(0,0,0), sinks=Limit(0,0,0), boundary_ref=Limit(1,16384,32),
            source_window_usage=Limit(2,256,32),work_satisfactions=Limit(0,0,0))
        executor._completion_format = work_completion_format_bound(executor._completion_limits, schema='demiflow.work_completion.v5')
        def frame_call(function, *args, **kwargs):
            kwargs.pop('_frame_retained', None)
            return function(*args, **kwargs)
        runner = NS(e=executor, bounds=bounds, services=services, _work_binding=(work, 1),
            _source_readers={reader.split.split_id: reader}, _terminal_spec=None,
            _checkpoint_exact=True, _checkpoint_replay=None, _checkpoint_window=None,
            _source_window=use, _frame_call=frame_call)
        if stopped:
            _authorize_original_source_stop(runner, reader, assignment)
            executor._completion_limits['work_satisfactions'] = Limit(1, 65536, 512)
            executor._completion_format = work_completion_format_bound(executor._completion_limits, schema='demiflow.work_completion.v5')
        captured = capture_completion_state(runner, reason='terminal_satisfied' if stopped else 'source_exhausted',
            channels=ChannelSetState((), bounds=bounds), frontier={}, source_chunk=True)
        runner._completion_capture = captured
        assert not use.can_read() and captured.source_captures[0].cursor.next_sequence == completed_rows
        reference = persist_work_completion(runner, captured)
        value = decode_wire(b''.join(store.read(reference, max_bytes=bounds.max_state_bytes)),
                            type_name='WorkCompletion', bounds=bounds)
        boundary = decode_completed_source_boundary(
            b''.join(store.read(value.boundary_ref, max_bytes=bounds.max_state_bytes)), bounds=bounds)
        assert value.sources[0].next_sequence == boundary['source_cursor']['next_sequence'] == completed_rows
        assert value.source_window_usage == captured.source_window_usage
        assert value.source_window_usage[0].consumed_rows == completed_rows
        if stopped:
            assert not value.sources[0].end_of_input and not reader.input_exhausted
            assert boundary['schema'] == 'demiflow.completed_source_boundary.v2'
            assert boundary['satisfaction_ids'] == tuple(f['satisfaction_id'] for f in value.work_satisfactions)
        assert boundary['work_id'] == work.work_id and boundary['domain_id'] == reader.policy.domain_id
        assert not value.operator_states and not value.channels and not value.buffers and not value.sinks
        assert not {'inputs', 'outputs', 'state_ids'} & set(boundary)
        reader.close()
        assert chunk.input_ref.peer['key'] in peer._buffers  # EOF/completion is no W/body release.
        assert store.inspect(value.boundary_ref)
        assert persist_work_completion(runner, captured) == reference


def _authorize_original_source_stop(runner, reader, assignment):
    """Explicit03 authorization fixture;09 capture/save and05 reader are real."""
    import json
    from dataclasses import asdict
    from demiflow.execution.contracts.dataflow import SourceCursor
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    from demiflow.execution.contracts.work_satisfaction import make_work_satisfaction, work_satisfied_command
    from demiflow.execution.contracts.local_boundary import checkpoint_input_id, checkpoint_source_version
    from demiflow.execution.contracts.checkpoint import cursor_json
    source, terminal, edge_id = reader.split.source_id, 'c'*64, 'e'*64
    work, epoch = runner._work_binding
    consumer=PartitionWork('demiflow.partition_work.v1',compute_whole_work_id(
        assignment.action_id,1,'consumer','p1'),'consumer','p1',(),())
    wire=json.loads(encode_wire(consumer,type_name='PartitionWork',bounds=runner.bounds))['payload']
    origin=make_work_satisfaction(dict(schema='demiflow.work_satisfaction.v2',kind='local_limit',
        action_id=assignment.action_id,plan_id=assignment.plan_id,plan_revision=1,work_id=consumer.work_id,
        assignment_epoch=1,occurrence_id=terminal,limit=1,accepted_rows=1,
        satisfied_ports=[dict(occurrence_id=terminal,input_port='main')],affected_inputs=[],
        boundary_frontier=dict(inputs=[],pending_inputs=[])),bounds=runner.bounds)
    cursor=SourceCursor(reader.split.split_id,{'next':reader.read_sequence},reader.read_sequence,False,None,())
    port=dict(occurrence_id=source,input_port=None)
    stream=dict(kind='source',source_id=source,split_id=reader.split.split_id,
        source_version=checkpoint_source_version(reader.reader._snapshot))
    entry=dict(input_id=checkpoint_input_id(work.work_id,port,stream),port=port,stream=stream,
        coverage=dict(kind='source',through=reader.read_sequence,complete=[]),cursor=cursor_json(cursor),state_ids=[])
    fact=make_work_satisfaction(dict(schema='demiflow.work_satisfaction.v3',kind='downstream_satisfied',
        action_id=assignment.action_id,plan_id=assignment.plan_id,plan_revision=1,work_id=work.work_id,
        assignment_epoch=epoch,affected_inputs=[port],boundary_frontier=dict(inputs=[entry],pending_inputs=[]),
        origins=[dict(run_id=assignment.run_id,allocation_id='consumer',boot_id='consumer-boot',work=wire,satisfaction=origin)],
        demand_edges=[dict(stream=dict(kind='edge',edge_id=edge_id,producer_partition='p0',target_partition='p1',route_epoch=1),
            consumer_work=wire,consumer_assignment_epoch=1,origin_ids=[origin['satisfaction_id']])]),bounds=runner.bounds)
    assignment.stages=(NS(stage_id=work.stage_id,occurrences=(source,)),)
    assignment.exchanges=()
    stop=work_satisfied_command(fact,run_id=assignment.run_id,allocation_id=assignment.lease.allocation_id,
        boot_id=assignment.lease.boot_id,work=work,assignment_epoch=epoch,bounds=runner.bounds)
    runner._terminal_stop=stop;runner._terminal_stops={fact['satisfaction_id']:(stop,0)}
    runner.e.assignment=assignment
    runner.e._graph=NS(edges=(NS(edge_id=edge_id,producer=source,consumer=terminal,input_port='main',output_port='main'),))
    runner.e._output_specs[0].edge_id=edge_id
    runner.services.source_snapshots={source:reader.reader._snapshot}
    runner._source_splits=(reader.split,)
    runner._finite_input=NS(checkpoint_inputs=lambda:())
    runner._checkpoint_prefix={'inputs':[],'outputs':[],'output_positions':[]}
    runner._checkpoint_output_blocks={}
    runner._metrics={source:{'rows_output':reader.read_sequence}}
    runner._closed_inputs=set()
