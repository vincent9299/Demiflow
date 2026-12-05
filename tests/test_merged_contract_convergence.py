"""Merged-owner regressions through the original public execution boundary."""
import pytest
from contextlib import nullcontext
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow import RequestClient, data
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.contracts.request_shares import RequestPolicyDeclaration, RequestResourceDeclaration


@pytest.mark.parametrize('terminal_bytes', [4096, 16 << 20])
def test_default_request_map_runs_real_http_and_returns_confirmed_output(tmp_path, terminal_bytes):
    from test_request_client_resource import fetch, server
    with server() as (origin, calls):
        config = ExecutionConfig(request_policies={'policy': RequestPolicyDeclaration()},
            request_resources={'target': RequestResourceDeclaration('target', 'site', origins=(origin,))})
        assert config.memory_bytes is None and not config.has_request_quotas
        expected = pytest.raises(DataflowError, match='bounded terminal window') if terminal_bytes == 4096 else nullcontext()
        with expected as failure:
            with RunContext.start(tmp_path / 'run', execution=config) as run:
                assert run.limits['memory_bytes'] == 256 << 20
                result = data.from_items([{'url': origin + '/ok'}]).map(fetch,
                    fn_kwargs={'client': RequestClient('policy')}).take_all(max_rows=1, max_bytes=terminal_bytes)
                assert result == [{'value': 'xx'}]
                assert run._request_shares is None
        if terminal_bytes == 4096:
            assert failure.value.code == 'BUDGET_EXCEEDED'
            assert not any('cleanup' in note or 'Bad file descriptor' in note
                           for note in getattr(failure.value, '__notes__', ())), getattr(failure.value, '__notes__', ())
        assert [path for path, _ in calls] == ['/ok']


@pytest.mark.parametrize('schema', ['demiflow.work_completion.v2', 'demiflow.work_completion.v3',
                                     'demiflow.work_completion.v4', 'demiflow.work_completion.v5'])
@pytest.mark.parametrize('text', ['x', '\x01', '😀'])
def test_complete_format_bounds_cover_maximal_closed_reference_fields(schema, text):
    from dataclasses import asdict
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.contracts import dataflow_codec as wire
    from demiflow.execution.contracts.completion_bounds import (
        CompletionMemberLimit as Limit, validate_work_completion_limits)
    from demiflow.execution.contracts.control_memory import owned_control_memory, control_frame_memory
    from demiflow.execution.contracts.execution_shares import SourceWindowGrant, SourceWindowUsage
    from demiflow.execution.contracts.local_boundary import COMPLETED_BOUNDARY_MEDIA
    from test_module_16_source_completion import completion, bounds
    ref = ArtifactRef('a'*64, 2**63-1, 's'*128, text*1024, text*256)
    boundary = ArtifactRef('b'*64, 2**63-1, 's'*128, text*1024, COMPLETED_BOUNDARY_MEDIA)
    usage = () if schema.endswith('.v2') else (SourceWindowUsage(
        SourceWindowGrant(str(2**63-1), 2**63-1, 2**63-1), 2**63-1, 2**63-1),)
    value = completion(schema=schema, run_id='r'*128, fence='f'*128,
        allocation_id='a'*128, boot_id='b'*128, attempt=2**63-1, assignment_epoch=2**63-1,
        operator_states={'o'*128:ref}, channels={'c'*128:{'kind':'whole_frontier','state_ref':asdict(ref)}},
        buffers=(ref,), sinks={'s'*128:ref}, boundary_ref=boundary,
        source_window_usage=None if schema.endswith('.v2') else usage,
        work_satisfactions=() if schema.endswith(('.v4','.v5')) else None)
    ref_wire = 6*(1024+256)+128+64+19+256
    limits = dict(sources=Limit(0,0,0), operator_states=Limit(1,ref_wire+144,7),
        channels=Limit(1,ref_wire+240,48), buffers=Limit(1,ref_wire+2,7),
        effects=Limit(0,0,0), sinks=Limit(1,ref_wire+144,7), boundary_ref=Limit(1,ref_wire,6),
        source_window_usage=Limit(len(usage),512,8),
        **{('work_satisfactions' if schema.endswith(('.v4','.v5')) else 'work_satisfaction'):Limit(0,0,0)})
    proof = validate_work_completion_limits(value, limits, bounds=bounds())
    raw = wire.encode_wire(value, type_name='WorkCompletion', bounds=bounds())
    restored = wire.decode_wire(raw, type_name='WorkCompletion', bounds=bounds())
    retained = owned_control_memory(restored, maximum=2**63-1)
    assert len(raw) <= proof.encoded_bytes and retained <= proof.decoded_resident_bytes
    assert proof.peak_bytes >= 6*retained+4*len(raw)
    assert proof.peak_bytes >= control_frame_memory(raw)+retained+len(raw)


def test_whole_input_bound_counts_channel_images_not_their_deliveries():
    from demiflow.execution.contracts.whole_registration import whole_input_reference_limit
    assert whole_input_reference_limit(finite_channels=2, durable_producers=3, max_pending_events=4096) == 5
    assert whole_input_reference_limit(finite_channels=2, durable_producers=3, max_pending_events=4) == 4
    with pytest.raises(DataflowError):
        whole_input_reference_limit(finite_channels=False, durable_producers=3, max_pending_events=4096)
