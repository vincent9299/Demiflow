"""Retry an unadmitted request without renewing identity or ignoring completion."""
import pytest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.action_driver import work_satisfaction as driver
from test_m03_r4_contracts import scenario


@pytest.mark.parametrize('completed', [False, True])
def test_action_take_keeps_original_pending_request_until_admitted_or_completed(completed):
    ex, works, ends, _, _, _ = scenario()
    del ex._demand_frontier_requests  # Isolate action-take control; no downstream proof.
    ex._physical.plan_revision = 0
    ex._limit = 3
    work, endpoint = works['source'], ends['source']
    calls = []
    def request(**command):
        calls.append(command)
        if len(calls) == 1:
            raise DataflowError('CAPACITY_PENDING', 'original handoff pending', retryable=True)
    endpoint.request_work_frontier = request
    driver.request_terminal_frontier(ex, endpoint, work, 3)
    item = ex._terminal_frontier_requests[work.work_id]
    assert not item.get('sent') and item['reply'] is None
    if completed:
        ex._pending_completions[work.work_id] = object()
    driver.advance_terminal_frontiers(ex)
    assert len(calls) == (1 if completed else 2)
    if not completed:
        assert calls[0] == calls[1] and item['sent']
    assert item['reply'] is None and item.get('authorized') is None
