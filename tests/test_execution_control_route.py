"""K3 may deliver journal replies, never consume 07 execution commands as no-ops."""
from collections import deque
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.hosts.endpoints import LocalHostEndpoint
from demiflow.execution.journal.dataflow_authority import DriverJournalService


def test_k3_journal_drain_preserves_execution_events_for_original_driver():
    submitted = []
    journal = SimpleNamespace(control_account_bound=lambda: True,
        submit=lambda event: submitted.append(event) or True,
        poll_worker_replies=lambda **kw: ())
    owner = object.__new__(LocalHostEndpoint)
    owner._allocation_id, owner._boot_id = 'allocation', 'boot'
    owner._services = SimpleNamespace(journal_service=journal,
                                      bounds=SimpleNamespace(max_pending_events=8))
    demand = SimpleNamespace(kind='execution_demand')
    returned = SimpleNamespace(kind='execution_share_return')
    request = SimpleNamespace(kind='execution_share_request')
    artifact = SimpleNamespace(kind='artifact')
    progress = SimpleNamespace(kind='progress')
    owner._events = deque((demand, artifact, progress, returned, request))
    owner.deliver_pending_journal_replies()
    assert submitted == [artifact]
    assert tuple(owner._events) == (demand, progress, returned, request)


@pytest.mark.parametrize('kind', ['execution_demand', 'execution_share_return', 'execution_share_request'])
@pytest.mark.parametrize('entry', ['submit', 'dispatch'])
def test_ordinary_journal_never_acknowledges_an_unexecuted_scheduler_command(kind, entry):
    journal = object.__new__(DriverJournalService)
    journal._closed = False
    with pytest.raises(DataflowError, match='original scheduler control route'):
        getattr(journal, entry)(SimpleNamespace(kind=kind))
