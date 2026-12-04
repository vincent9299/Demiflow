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


@pytest.mark.parametrize('count', [0, 1])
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
        assert status == 'chunk' and chunk.last_in_split
        reader.accept_chunk(chunk)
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
        captured = capture_completion_state(runner, reason='source_exhausted',
            channels=ChannelSetState((), bounds=bounds), frontier={}, source_chunk=True)
        runner._completion_capture = captured
        assert not use.can_read() and captured.source_captures[0].cursor.next_sequence == count
        reference = persist_work_completion(runner, captured)
        value = decode_wire(b''.join(store.read(reference, max_bytes=bounds.max_state_bytes)),
                            type_name='WorkCompletion', bounds=bounds)
        boundary = decode_completed_source_boundary(
            b''.join(store.read(value.boundary_ref, max_bytes=bounds.max_state_bytes)), bounds=bounds)
        assert value.sources[0].next_sequence == boundary['source_cursor']['next_sequence'] == count
        assert value.source_window_usage == captured.source_window_usage
        assert value.source_window_usage[0].consumed_rows == count
        assert boundary['work_id'] == work.work_id and boundary['domain_id'] == reader.policy.domain_id
        assert not value.operator_states and not value.channels and not value.buffers and not value.sinks
        assert not {'inputs', 'outputs', 'state_ids'} & set(boundary)
        reader.close()
        assert chunk.input_ref.peer['key'] in peer._buffers  # EOF/completion is no W/body release.
        assert store.inspect(value.boundary_ref)
        assert persist_work_completion(runner, captured) == reference
