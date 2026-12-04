"""Minimal local admission never refunds cumulative requests or reads usage."""
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest

from demiflow.operator_llm.runtime import InProcessOperatorLLMCoordinator
from demiflow.operator_llm.errors import PromptBudgetExceededError


def test_cumulative_limit_is_atomic_and_completion_does_not_read_response():
    coordinator = InProcessOperatorLLMCoordinator(3)
    def reserve(_):
        try:
            return coordinator.reserve()
        except PromptBudgetExceededError:
            return None
    with ThreadPoolExecutor(max_workers=4) as pool:
        tokens = [token for token in pool.map(reserve, range(8)) if token is not None]
    assert len(tokens) == coordinator._reserved_count == 3
    class NoUsage:
        @property
        def usage(self):
            raise AssertionError('No default diagnostic response scan')
    for token in tokens:
        coordinator.started(token)
        coordinator.completed(token, NoUsage())
        with pytest.raises(RuntimeError, match='unknown'):
            coordinator.failed(token)
    coordinator.release_execution()
    assert not coordinator._reservations
    with pytest.raises(PromptBudgetExceededError):
        coordinator.reserve()
    assert not hasattr(coordinator, '_usage') and not hasattr(coordinator, '_on_change')


def test_original_run_budget_failure_cannot_create_local_send_permit():
    checked, reserved = [], []
    def reject(fence, operation, charges):
        reserved.append(charges)
        raise PromptBudgetExceededError('original run exhausted')
    context = SimpleNamespace(limits={'max_requests': 10}, check_stop=lambda: checked.append(True),
        fence='original', journal=SimpleNamespace(reserve_budgets=reject))
    coordinator = InProcessOperatorLLMCoordinator(2)
    coordinator.bind_execution(context, 'model')
    with pytest.raises(PromptBudgetExceededError, match='original run'):
        coordinator.reserve()
    assert len(checked) == len(reserved) == 1
    assert reserved[0]['requests'] == (1, 10)
    assert coordinator._reserved_count == 0 and not coordinator._reservations
