"""Provider and response failures of a prompt node reach the caller with their own type."""
import json

import pytest

from demiflow.data.api import DataAPI
from demiflow.execution.contracts.dataflow_failures import failure_payload, restore_failure
from demiflow.execution.operator_bindings.failures import restore_operator_failure
from demiflow.operator_llm.errors import (
    PromptProviderCapabilityError, PromptProviderUnavailableError, PromptResponseContractError,
    PromptResponseParseError, PromptStreamError)
from demiflow.operator_llm.parser import parse_prompt_pack
from test_map_prompt_async import PACK, server


@pytest.mark.parametrize('kind', [
    PromptProviderUnavailableError, PromptProviderCapabilityError, PromptResponseParseError,
    PromptResponseContractError, PromptStreamError])
def test_prompt_failure_type_and_message_survive_the_worker_boundary(kind):
    try:
        raise kind('provider detail')
    except kind as error:
        payload = json.loads(json.dumps(failure_payload(error)))
    restored = restore_operator_failure(restore_failure(payload))
    assert type(restored) is kind and str(restored) == 'provider detail'


def prompt_node(api, method):
    kwargs = {'concurrency': 1} if method == 'map_prompt' else {}
    return getattr(api.from_items([{'item': 1}]), method)(
        'enrich', config=parse_prompt_pack(PACK), inputs={'payload': 'item'}, output='answer', **kwargs)


@pytest.mark.parametrize('method', ['map_prompt'])
def test_provider_http_error_reaches_the_caller_as_a_prompt_error_without_retry(server, method, tmp_path):
    server['status'] = 503
    api = DataAPI()
    from demiflow.execution.pipeline.run_context import RunContext
    with pytest.raises(PromptResponseContractError, match='HTTP 503'):
        with RunContext.start(tmp_path / 'run', limits={'max_requests': 1}) as run:
            prompt_node(api, method).take_all(max_rows=1_000_000, max_bytes=1024**3)
    assert len(server['requests']) == 1
    assert run.journal.budget_consumed('requests') == 1
    with run.journal._connection() as db:
        assert db.execute("SELECT 1 FROM sqlite_master WHERE name='calls'").fetchone() is None


@pytest.mark.parametrize('method', ['map_prompt'])
def test_missing_provider_environment_reaches_the_caller_as_provider_unavailable(server, monkeypatch, method):
    monkeypatch.delenv('TEST_PROMPT_URL')
    with pytest.raises(PromptProviderUnavailableError, match='TEST_PROMPT_URL'):
        prompt_node(DataAPI(), method).take_all(max_rows=1_000_000, max_bytes=1024**3)
    assert not server['requests']
