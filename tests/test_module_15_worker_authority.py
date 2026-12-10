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


@pytest.mark.parametrize('document', [b'{}', '[]', '{', 'oversized'])
def test_unproven_allocation_is_rejected_before_full_observation_fetch(tmp_path, document):
    from demiflow.resources.contracts import MAX_DOCUMENT_BYTES
    service, journal = _service(tmp_path)
    try:
        if document == 'oversized':
            document = '{"unrelated":"' + 'x' * MAX_DOCUMENT_BYTES + '"}'
        with journal.execution_guard('fence') as db:
            db.execute('CREATE TABLE resource_allocations (allocation_id TEXT,cleanup TEXT,scope_id TEXT,document TEXT)')
            db.execute('INSERT INTO resource_allocations VALUES (?,?,?,?)', ('a', 'CONFIRMED', 'scope', document))
        # The SQL trace distinguishes metadata probes from the full text fetch.
        statements = []
        from contextlib import contextmanager
        connection = journal._connection
        @contextmanager
        def observed():
            with connection() as db:
                db.set_trace_callback(statements.append)
                yield db
        journal._connection = observed
        try:
            with pytest.raises(DataflowError):
                service._worker_allocation('a')
            assert not any('SELECT cleanup, scope_id, document' in sql for sql in statements)
        finally:
            journal._connection = connection
    finally:
        service.close(deadline_ms=1000)


def test_worker_forget_remains_retryable_after_original_transaction_rolls_back(tmp_path, monkeypatch):
    from contextlib import contextmanager
    import sqlite3
    service, journal = _service(tmp_path)
    worker = service._leases['a']
    try:
        service.register_worker(worker, (), business_enabled=False)
        original = service._worker_binding('a')
        guard = journal.execution_guard
        @contextmanager
        def interrupted(fence):
            with guard(fence) as db:
                yield db
                raise sqlite3.OperationalError('original commit failed')
        with monkeypatch.context() as patch:
            patch.setattr(journal, 'execution_guard', interrupted)
            with pytest.raises(sqlite3.OperationalError, match='original commit failed'):
                service._forget_worker(worker)
        assert service._leases['a'] is worker
        assert service._worker_binding('a') == original
        assert service._forget_worker(worker) is True
        assert 'a' not in service._leases
        assert service._worker_binding('a') is None
    finally:
        service.close(deadline_ms=1000)


@pytest.mark.parametrize('field', ['a.scope_id', 'a.cleanup', 's.run_id', 's.state'])
def test_sender_exit_coordinates_bound_provider_metadata_before_fetch(field):
    import sqlite3
    from demiflow.execution.journal.request_sender_history import _coordinates
    db = sqlite3.connect(':memory:')
    try:
        db.executescript('CREATE TABLE resource_allocations(allocation_id,scope_id,cleanup,document);'
                         'CREATE TABLE resource_scopes(scope_id,run_id,document,state);'
                         'CREATE TABLE runtime_sources(action_id,document);')
        wide = 'x' * 2000000
        scope = wide if field == 'a.scope_id' else 'scope'
        db.execute('INSERT INTO resource_allocations VALUES (?,?,?,?)',
                   ('allocation', scope, wide if field == 'a.cleanup' else 'CONFIRMED', '{}'))
        db.execute('INSERT INTO resource_scopes VALUES (?,?,?,?)',
                   (scope, wide if field == 's.run_id' else 'run', '{}', wide if field == 's.state' else 'CLOSED'))
        def bounded(cursor, row):
            assert all(type(value) not in (str, bytes) or len(value) <= 128 for value in row)
            return row
        db.row_factory = bounded
        from demiflow.planning.dataflow_policy import resolve_runtime_policy
        _,bounds=resolve_runtime_policy({}, {}, provider='local')
        with pytest.raises(DataflowError):
            _coordinates(db, dict(allocation_id='allocation', action_id='action'), exited=True,bounds=bounds)
    finally:
        db.close()
