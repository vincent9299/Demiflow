"""Admitted prompt usage survives failure/cancellation and worker teardown."""
import threading
import pytest

from demiflow.data.api import DataAPI
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.executors.local import LocalDatasetExecutor
from demiflow.execution.pipeline.local_kernel import LocalKernelOptions
from demiflow.operator_llm.errors import PromptBudgetExceededError, PromptResponseContractError
from demiflow.operator_llm.parser import parse_prompt_pack
from test_map_prompt_async import PACK, server


def suppress_periodic_progress(monkeypatch):
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    threads = []
    def suppress(runner):
        threads.append(threading.get_ident())
    monkeypatch.setattr(WorkerGraphRunner, '_flush_metrics', suppress)
    return threads


@pytest.mark.parametrize('method', ['map_prompt'])
@pytest.mark.parametrize('exhausted', [False, True])
@pytest.mark.parametrize('action', ['materialize', 'run'])
def test_final_prompt_usage_does_not_depend_on_progress_delivery(tmp_path, server, monkeypatch, method, exhausted, action):
    # No periodic progress can rescue the counters. Use the real worker Drain
    # response after calls finish, including budget failure before HTTP starts.
    progress_threads = suppress_periodic_progress(monkeypatch)
    api = DataAPI(LocalDatasetExecutor(workers=4, block_size=1,
                  local_kernel=LocalKernelOptions(workers=4, worker_mode='thread')))
    kwargs = {'concurrency': 4} if method == 'map_prompt' else {}
    ds = getattr(api.from_items([{'item': n} for n in range(8 if exhausted else 2)]), method)(
        'enrich', config=parse_prompt_pack(PACK), inputs={'payload': 'item'}, output='answer',
        max_requests=2, **kwargs)
    if action == 'run' and method == 'map_prompt':
        # run_stream needs an explicit streaming operation; retain the sync
        # prompt upstream while making the public action admissible.
        ds = ds.map(lambda row: row, concurrency=1)
    if exhausted:
        with pytest.raises(PromptBudgetExceededError), RunContext.start(tmp_path/'run') as run:
            getattr(ds, action)()
    else:
        with RunContext.start(tmp_path/'run') as run:
            result = getattr(ds, action)()
            assert (result.committed_output_rows if action == 'run' else len(result.take_all(max_rows=1_000_000, max_bytes=1024**3))) == 2
    charged = run.journal.budget_consumed('requests')
    # Logical slots can be cancelled before obtaining a real send admission.
    # Actual admissions remain charged, including a cancelled granted send.
    assert 0 < len(server['requests']) <= charged <= 2
    if not exhausted:
        assert charged == 2
    assert progress_threads and threading.get_ident() not in progress_threads
    assert run.journal.budget_consumed('requests') == charged


@pytest.mark.parametrize('method', ['map_prompt'])
@pytest.mark.parametrize('request_failed', [False, True])
@pytest.mark.parametrize('metadata_failed', [False, True])
def test_final_prompt_usage_survives_client_close_failure(tmp_path, server, monkeypatch, method, request_failed, metadata_failed):
    from demiflow.execution.journal import run_telemetry as dataflow_api
    from demiflow.operator_llm.client import AsyncOperatorLLMClient

    progress_threads = suppress_periodic_progress(monkeypatch)
    closed = []
    close = AsyncOperatorLLMClient.aclose

    async def fail_close(client):
        await close(client)
        closed.append(client)
        raise LookupError('actual prompt client close failure')

    monkeypatch.setattr(AsyncOperatorLLMClient, 'aclose', fail_close)
    if metadata_failed:
        record = dataflow_api.record_execution_metadata
        def fail_metadata(request, execution):
            record(request, execution)
            raise RuntimeError('actual final metadata failure')
        monkeypatch.setattr(dataflow_api, 'record_execution_metadata', fail_metadata)
    if request_failed:
        server['status'] = 503
    # Fault injection must reach the real worker's transport instance; spawned
    # Python processes would import a fresh, unpatched client class.
    api = DataAPI(LocalDatasetExecutor(workers=1, block_size=1,
                  local_kernel=LocalKernelOptions(workers=1, worker_mode='thread')))
    kwargs = {'concurrency': 1} if method == 'map_prompt' else {}
    ds = getattr(api.from_items([{'item': 1}]), method)(
        'enrich', config=parse_prompt_pack(PACK), inputs={'payload': 'item'}, output='answer',
        max_requests=1, **kwargs)
    expected = PromptResponseContractError if request_failed else LookupError
    detail = 'HTTP 503' if request_failed else 'actual prompt client close failure'
    with pytest.raises(expected, match=detail) as failed:
        with RunContext.start(tmp_path/'run') as run:
            ds.materialize()
    assert len(closed) == 1
    assert len(server['requests']) == 1
    assert progress_threads and threading.get_ident() not in progress_threads
    if request_failed:
        assert any('worker cleanup failed' in note for note in failed.value.__notes__)
    if metadata_failed:
        assert any('actual final metadata failure' in note for note in failed.value.__notes__)
    assert run.journal.budget_consumed('requests') == 1


@pytest.mark.parametrize('handling_unrelated_error', [False, True])
@pytest.mark.parametrize('action', ['materialize', 'run'])
def test_final_metadata_failure_is_not_suppressed_after_success(tmp_path, server, monkeypatch, handling_unrelated_error, action):
    from demiflow.execution.journal import run_telemetry as dataflow_api
    record = dataflow_api.record_execution_metadata
    def fail_metadata(request, execution):
        record(request, execution)
        raise RuntimeError('actual final metadata failure')
    monkeypatch.setattr(dataflow_api, 'record_execution_metadata', fail_metadata)
    api = DataAPI()
    ds = api.from_items([{'item': 1}]).map_prompt(
        'enrich', config=parse_prompt_pack(PACK), inputs={'payload': 'item'}, output='answer', max_requests=1)
    if action == 'run':
        ds = ds.map(lambda row: row, concurrency=1)
    def execute():
        with pytest.raises(RuntimeError, match='actual final metadata failure'):
            with RunContext.start(tmp_path/'run'):
                getattr(ds, action)()
    if handling_unrelated_error:
        try:
            raise ValueError('unrelated caller error already being handled')
        except ValueError:
            execute()
    else:
        execute()
    assert len(server['requests']) == 1
    from demiflow.execution.journal.run_journal import RunJournal
    assert RunJournal(tmp_path/'run').budget_consumed('requests') == 1
