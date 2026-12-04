"""An original physical instance never substitutes for an assigned business work."""
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow import JOURNAL_EVENT_KINDS
from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_module_15_request_lifecycle import _service


def _event(kind, **changes):
    return SimpleNamespace(kind=kind, allocation_id='a', boot_id='boot-a', fence='fence',
                           work_id=None, assignment_epoch=None, **changes)


@pytest.mark.parametrize('business_enabled', (False, True))
def test_unbound_business_is_rejected_even_when_instance_is_enabled(tmp_path, business_enabled):
    service, journal = _service(tmp_path)
    worker = service._leases['a']
    try:
        service.register_worker(worker, (), business_enabled=business_enabled)
        original = service._worker_binding('a')
        for kind in (JOURNAL_EVENT_KINDS - {'artifact', 'check_grant'}) | {'read_configuration'}:
            with pytest.raises(DataflowError, match='requires its original assigned work'):
                service._authorize_worker_rpc(_event(kind), {})
        assert service._authorize_worker_rpc(_event('check_grant'), {}) == (worker, original)
        assert service._worker_binding('a') == original
        assert journal.budget_consumed('requests') == 0
    finally:
        service.close(deadline_ms=1000)


def test_unbound_program_scratch_preserves_original_phase_birth_and_grant(tmp_path):
    service, _ = _service(tmp_path)
    worker = service._leases['a']
    try:
        for loading in (False, True):
            service.register_worker(worker, (), business_enabled=False, program_loading=loading)
            for kind in ('begin_staging', 'grow_staging', 'inspect', 'release_staging'):
                if loading or kind in ('inspect', 'release_staging'):
                    assert service._authorize_worker_rpc(_event('artifact'), {'kind': kind})[0] is worker
                else:
                    with pytest.raises(DataflowError, match='Physical program loading'):
                        service._authorize_worker_rpc(_event('artifact'), {'kind': kind})
            for kind in ('pin', 'settle_staging', 'release_closure', 'retire_scope'):
                with pytest.raises(DataflowError, match='Physical program loading'):
                    service._authorize_worker_rpc(_event('artifact'), {'kind': kind})
        event = _event('check_grant')
        event.boot_id = 'foreign'
        with pytest.raises(DataflowError, match='live worker authority'):
            service._authorize_worker_rpc(event, {})
        service._action.context.attempt += 1
        with pytest.raises(DataflowError, match='current owner'):
            service._authorize_worker_rpc(_event('check_grant'), {})
    finally:
        service._action.context.attempt = 1
        service.close(deadline_ms=1000)
