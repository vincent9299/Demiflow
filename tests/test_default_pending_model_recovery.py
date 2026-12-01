"""A saved input/scope is not proof that a paid response can be regenerated."""
import asyncio
from types import SimpleNamespace

import httpx
import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.operator_bindings.dataflow_model_journal import (
    RemotePromptRecovery, validate_model_pending_restore,
)
from demiflow.execution.worker.row_scope import RowScope, set_row_scope
from driver_operator_test_support import bound_embedding
from test_upgrade_v2_unit_M007 import _actor, _request, _response


def test_paid_embedding_pending_with_spare_quota_refuses_before_another_send(tmp_path):
    actor = _actor(max_requests=5)
    sent = []
    with bound_embedding(tmp_path, actor) as (run, recovery):
        async def exercise():
            await actor.astart()
            await actor._client.aclose()
            actor._client = httpx.AsyncClient(transport=httpx.MockTransport(
                lambda request: sent.append(request) or _response()))
            set_row_scope(RowScope('original-pending-scope'))
            try:
                request, encoded = _request(actor)
                await actor._exchange(request, encoded)
                assert len(sent) == run.journal.budget_consumed('requests') == 1
                assert recovery.action.context.limits['max_requests'] > 1
                pending = [{'slot':0, 'scope':'a'*64, 'input':{'text':'hello'}, 'emitted':0}]
                with pytest.raises(DataflowError, match='no confirmed response or unsent proof') as refused:
                    validate_model_pending_restore(actor, pending)
                assert refused.value.code == 'UNKNOWN_EFFECT'
                assert len(sent) == run.journal.budget_consumed('requests') == 1
                validate_model_pending_restore(actor, [])
            finally:
                set_row_scope(None)
                await actor.aclose()
        asyncio.run(exercise())


@pytest.mark.parametrize('options,allowed', [({},False), ({'offline_dir':'/sealed'},True),
    ({'offline_store':{'path':'/sealed.sqlite'}},True), ({'offline_dir':'/sealed','extra':1},False)])
def test_prompt_pending_only_allows_the_original_strict_offline_input(options, allowed):
    # Construction/state policy is passive: no store, HTTP client or callback is opened.
    owner = SimpleNamespace(_runtime=SimpleNamespace(options=options))
    recovery = RemotePromptRecovery.__new__(RemotePromptRecovery)
    recovery.actor = owner
    owner._runtime.native_recovery = recovery
    if allowed:
        validate_model_pending_restore(owner, [{'slot':0}])
    else:
        with pytest.raises(DataflowError, match='Start a new run') as refused:
            validate_model_pending_restore(owner, [{'slot':0}])
        assert refused.value.code == 'UNKNOWN_EFFECT'
