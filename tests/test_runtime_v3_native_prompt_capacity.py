"""Original native journal backpressure survives authenticated worker RPC."""
from demiflow import data
from demiflow.execution.contracts.dataflow_failures import failure_payload, restore_failure
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.operator_llm.parser import parse_prompt_pack
from demiflow.execution.contracts.errors import _CapacityPending
from test_runtime_v3_native_execution import PACK, native_server
from test_runtime_v3_native_rpc_replay import interrupted_run, service, event


def test_native_capacity_retry_preserves_exact_type():
    error = restore_failure(failure_payload(_CapacityPending()))
    assert type(error) is _CapacityPending


def test_native_capacity_refusal_is_not_memoized_or_charged(tmp_path, monkeypatch):
    import pytest
    from test_release_work_authority import _bound_worker
    from test_native_request_budget import _declarations, _command
    from demiflow.execution.journal import request_budget
    with _bound_worker(tmp_path, configure=_declarations) as (_, authority, _, _, client, _):
        request = _command(authority)
        def full(*args, **kwargs):
            raise _CapacityPending()
        with monkeypatch.context() as patch:
            patch.setattr(request_budget, 'reserve', full)
            with pytest.raises(_CapacityPending):
                client.native_request(request)
        assert request.operation_id not in authority._native_reserve_replies
        assert authority._journal.budget_consumed('requests') == 0
        with authority._journal._connection() as db:
            assert db.execute("SELECT 1 FROM sqlite_master WHERE name='calls'").fetchone() is None
        assert client.native_request(request).value is True
        assert client.native_request(request).value is True
        assert authority._journal.budget_consumed('requests') == 1


def test_real_eight_concurrent_prompts_use_quota_without_response_store(tmp_path, native_server, monkeypatch):
    import time
    from types import SimpleNamespace
    from test_native_budget_without_records import _reject_record_store, _no_records
    _reject_record_store(monkeypatch)
    native_server.barrier = SimpleNamespace(wait=lambda timeout: time.sleep(.05))
    from demiflow.data.api import DataAPI
    # Preserve the original 64 MiB control budget and 8 MiB response limit.
    with RunContext.start(tmp_path/'run', limits={'memory_bytes': 512*1024**2,
            'max_row_bytes': 16*1024**2, 'max_batch_bytes': 16*1024**2}) as run:
        saved = DataAPI().from_items([{'item': str(i)} for i in range(8)]).map_prompt('enrich',
                config=parse_prompt_pack(PACK), inputs={'payload': 'item'}, output='answer', concurrency=8,
                max_requests=8, options={'trust_env': False}).materialize()
    try:
        assert run.limits['max_control_bytes'] == 64*1024**2
        rows = saved.take_all(max_rows=1_000_000, max_bytes=1024**3)
        assert len(rows) == len(native_server) == 8
        assert all(row['answer'] == 'ok' for row in rows)
        _no_records(run, 8)
        assert run.journal.execution_commits('action-1')[-1]['status'] == 'acked'
    finally:
        saved.release()
