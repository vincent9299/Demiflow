"""No-body request admission stays on the original work, wire and quota tables."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
import json
import sqlite3

import pytest

from demiflow.execution.contracts.dataflow import NativeJournalCommand
from demiflow.execution.contracts.dataflow_codec import decode_native_command, decode_wire, encode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.errors import ExecutionBudgetExceeded
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, identity
from demiflow.execution.contracts.request_budget import RequestBudgetDeclaration, budget_operation_id
from demiflow.execution.journal.request_budget import migrate
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.pipeline.run_context import RunContext
from test_release_work_authority import _bound_worker


def _declarations(service, *, replay_forbidden=False):
    ceiling = service._action.context.limits['max_requests']
    primary = RequestBudgetDeclaration(identity('sealed request capability'),
        {'requests': ceiling, 'requests-node': 8}, (500, 503), 3, replay_forbidden=replay_forbidden)
    other = RequestBudgetDeclaration(identity('other sealed alternative'), {'requests': ceiling})
    service.bind_request_budget_declarations({identity('occurrence'): (primary, other)}, scope_id='scope-1', plan_revision=0)
    service._bounds = replace(service._bounds, max_pending_events=1)


def _command(service, reservation='actual-call-1', *, key=None, operation='reserve', options=None, components=None):
    action = service._action.action_id
    key = key or identity('original request')
    ceilings = components or service._request_budget_declarations[identity('occurrence')][0].components
    return NativeJournalCommand(budget_operation_id(action, identity('occurrence'), key, operation, reservation),
        operation, action, identity('occurrence'), key, None, None,
        (reservation, {name: (1, value) for name, value in ceilings.items()}), options or {})


def _rows(journal):
    with journal._connection() as db:
        return db.execute('SELECT name,reservation_id,amount,request_binding FROM runtime_reservations '
                          'ORDER BY name,reservation_id').fetchall()


def test_actual_worker_port_budget_has_no_body_or_record_store_and_replays_after_eviction(tmp_path, monkeypatch):
    with _bound_worker(tmp_path, configure=_declarations) as (_, service, _, _, client, _):
        def forbidden(*args, **kwargs):
            pytest.fail('Necessary request budget touched optional record storage')
        monkeypatch.setattr(service, '_native_request', forbidden)
        assert not hasattr(service, '_native_journal')
        first, second = _command(service), _command(service, 'actual-call-2')
        for command in (first, second, first):
            assert client.native_request(command).value is True
        assert len(service._native_reserve_replies) == 1
        journal = service._journal
        assert journal.budget_consumed('requests') == journal.budget_consumed('requests-node') == 2
        rows = _rows(journal)
        assert len(rows) == 4 and all(len(row[3]) == 64 for row in rows)
        assert {row[1] for row in rows} == {'actual-call-1', 'actual-call-2'}
        with journal._connection() as db:
            assert db.execute("SELECT 1 FROM sqlite_master WHERE name IN ('calls','journal_state')").fetchone() is None
            assert db.execute('PRAGMA page_count').fetchone()[0] * db.execute('PRAGMA page_size').fetchone()[0] <= service._bounds.max_control_bytes


@pytest.mark.parametrize('change', ['request', 'components', 'ceiling', 'declaration', 'owner'])
def test_same_actual_reservation_cannot_change_its_identity_or_complete_components(tmp_path, change):
    with _bound_worker(tmp_path, configure=_declarations) as (_, service, lease, work, client, _):
        command = _command(service)
        assert client.native_request(command).value is True
        before = _rows(service._journal)
        # Force the authoritative SQL path, not an in-memory transport receipt.
        service._native_reserve_replies.clear()
        service._native_reserve_owners.clear()
        if change == 'request':
            command = _command(service, key=identity('changed request'))
        elif change == 'components':
            command = _command(service, components={'requests': service._action.context.limits['max_requests']})
        elif change == 'ceiling':
            command = _command(service, components={'requests': service._action.context.limits['max_requests'], 'requests-node': 9})
        elif change == 'declaration':
            old = service._request_budget_declarations[identity('occurrence')]
            service._request_budget_declarations[identity('occurrence')] = (replace(old[0], declaration_digest=identity('changed seal')), old[1])
        else:
            from demiflow.execution.worker.runtime import WorkerJournalClient
            other = replace(lease, allocation_id='other-allocation', boot_id='other-boot')
            service.register_worker(other, (identity('occurrence'),), work=work, assignment_epoch=4)
            root = WorkerJournalClient(transport=client._root._transport, lease=other,
                bounds=client._root._bounds, action_id=service._action.action_id,
                assignment=replace(client._root._grant_assignment, lease=other))
            root._grant_doc = dict(client._root._grant_doc)
            client = root.bind_work(work, assignment_epoch=4)
        with pytest.raises((DataflowError, RecoveryContractError)):
            client.native_request(command)
        assert _rows(service._journal) == before
        assert service._journal.budget_consumed('requests') == 1


def test_bounded_retry_uses_a_new_actual_reservation_without_saved_response(tmp_path):
    with _bound_worker(tmp_path, configure=_declarations) as (_, service, _, _, client, _):
        first = _command(service)
        assert client.native_request(first).value
        retry = _command(service, 'actual-retry-2', operation='reserve_http_retry',
            options={'expected_attempt': 1, 'expected_status': 500, 'max_attempts': 3})
        assert client.native_request(retry).value
        assert client.native_request(retry).value
        assert service._journal.budget_consumed('requests') == 2
        before = _rows(service._journal)
        for changed in (
                _command(service, 'actual-call-1', operation='reserve_http_retry', options=dict(retry.options)),
                _command(service, 'not-allowed', operation='reserve_http_retry', options={**retry.options, 'expected_status': 429})):
            with pytest.raises((DataflowError, RecoveryContractError)):
                client.native_request(changed)
        assert _rows(service._journal) == before


def test_budget_wire_is_closed_and_private_record_wire_stays_distinct(tmp_path):
    with _bound_worker(tmp_path, configure=_declarations) as (_, service, lease, _, _, _):
        original = _command(service)
        raw = encode_wire(original, type_name='NativeJournalCommand', bounds=service._bounds)
        frame = json.loads(raw)
        assert frame['schema'] == 'demiflow.runtime_wire.v5'
        assert decode_wire(raw, type_name='NativeJournalCommand', bounds=service._bounds) == original
        frame['schema'] = 'demiflow.runtime_wire.v3'
        with pytest.raises(DataflowError, match='wire schema'):
            decode_wire(json.dumps(frame).encode(), type_name='NativeJournalCommand', bounds=service._bounds)
        private = NativeJournalCommand(identity('private rpc'), 'reserve', original.action_id,
            original.node_id, original.request_key, lease.grant_ref, None, None,
            {'row_scope': identity('row'), 'prompt_route': 'route'})
        raw = encode_wire(private, type_name='NativeJournalCommand', bounds=service._bounds)
        assert decode_wire(raw, type_name='NativeJournalCommand', bounds=service._bounds) == private
        invalid = [dict(request_ref=lease.grant_ref), dict(value_ref=lease.grant_ref),
                   dict(options={'extra': 1}), dict(operation_id=identity('changed RPC')),
                   dict(reservation=('actual-call-1', {'requests': (0, 4)}))]
        for fields in invalid:
            with pytest.raises((DataflowError, RecoveryContractError)):
                replace(original, **fields)
        with pytest.raises(DataflowError):
            replace(private, request_ref=None)
        payload = json.loads(encode_wire(original, type_name='NativeJournalCommand', bounds=service._bounds))['payload']
        with pytest.raises(DataflowError, match='closed'):
            decode_native_command({**payload, 'unlisted': 1})


def test_explicit_zero_component_refuses_before_charging_any_other_component(tmp_path):
    def configure(service):
        declaration = RequestBudgetDeclaration(identity('zero node budget'),
            {'requests': service._action.context.limits['max_requests'], 'requests-node': 0})
        service.bind_request_budget_declarations({identity('occurrence'): (declaration,)}, scope_id='scope-1', plan_revision=0)
    with _bound_worker(tmp_path, configure=configure) as (_, service, _, _, client, _):
        with pytest.raises((DataflowError, ExecutionBudgetExceeded), match='requests-node'):
            client.native_request(_command(service))
        assert service._journal.budget_consumed('requests') == 0
        assert _rows(service._journal) == []


def test_reply_failure_after_quota_mutation_rolls_back_identity_and_all_components(tmp_path, monkeypatch):
    with _bound_worker(tmp_path, configure=_declarations) as (_, service, _, _, client, _):
        original = service._journal.reserve_budgets_in_transaction
        def failed(db, reservation, charges, **kwargs):
            original(db, reservation, charges, **kwargs)
            raise RuntimeError('injected before request budget commit')
        with monkeypatch.context() as patch:
            patch.setattr(service._journal, 'reserve_budgets_in_transaction', failed)
            with pytest.raises((DataflowError, RuntimeError), match='injected before request budget commit'):
                client.native_request(_command(service))
        assert _rows(service._journal) == []
        assert service._journal.budget_consumed('requests') == 0
        assert client.native_request(_command(service)).value
        assert service._journal.budget_consumed('requests') == 1


@pytest.mark.parametrize('changed', ['work_id', 'assignment_epoch', 'boot_id', 'fence', 'scope_id', 'plan_revision'])
def test_budget_rejects_stale_outer_authority_before_any_charge(tmp_path, monkeypatch, changed):
    with _bound_worker(tmp_path, configure=_declarations) as (_, service, _, _, client, _):
        transport = client._root._transport
        original = transport.request
        def tamper(event, *, deadline_ms):
            value = getattr(event, changed)
            value = value + 1 if type(value) is int else identity('wrong ' + changed)
            return original(replace(event, **{changed: value}), deadline_ms=deadline_ms)
        monkeypatch.setattr(transport, 'request', tamper)
        with pytest.raises((DataflowError, RecoveryContractError)):
            client.native_request(_command(service))
        assert service._journal.budget_consumed('requests') == 0


def test_original_budget_rows_migrate_without_claiming_null_identity(tmp_path):
    journal = RunJournal(tmp_path)
    journal.initialize({'historical': True})
    charges = {'requests': (1, 10), 'requests-node': (1, 10)}
    with journal._transaction() as db:
        journal.reserve_budgets_in_transaction(db, 'old-call', charges)
        db.execute('DROP INDEX runtime_request_reservations')
        db.execute('ALTER TABLE runtime_reservations DROP COLUMN request_binding')
    before = journal.path.read_bytes()
    assert journal.budget_consumed('requests') == 1
    assert journal.path.read_bytes() == before  # Read-only history does not migrate.
    with journal._transaction() as db:
        assert all(row[0] is None for row in db.execute('SELECT request_binding FROM runtime_reservations'))
        with pytest.raises(RecoveryContractError, match='Historical budget'):
            journal.reserve_budgets_in_transaction(db, 'old-call', charges, request_binding=identity('new claimant'))
    assert journal.budget_consumed('requests') == 1


@pytest.mark.parametrize('null_first', [False, True])
def test_raw_reservation_cannot_mix_old_null_and_new_bound_components(tmp_path, null_first):
    journal = RunJournal(tmp_path)
    journal.initialize({'test': 'same original table'})
    with journal._transaction() as db:
        if null_first:
            journal.reserve_budgets_in_transaction(db, 'same-id', {'other-component': (1, 5)})
        else:
            journal.reserve_budgets_in_transaction(db, 'same-id', {'requests': (1, 5)}, request_binding=identity('owner'))
    before = _rows(journal)
    with pytest.raises(RecoveryContractError), journal._transaction() as db:
        journal.reserve_budgets_in_transaction(db, 'same-id',
            {'requests': (1, 5)} if null_first else {'other-component': (1, 5)},
            request_binding=identity('owner') if null_first else None)
    assert _rows(journal) == before


def test_concurrent_original_transaction_replay_binds_once_and_new_attempt_is_new_charge(tmp_path):
    with RunContext.start(tmp_path) as run:
        charges = {'requests': (1, 4), 'requests-node': (1, 4)}
        owner = identity({'attempt': 1, 'work': 'original', 'epoch': 3})
        def reserve(_):
            return run.journal.reserve_budgets(run.fence, 'real-attempt-1', charges, request_binding=owner)
        with ThreadPoolExecutor(4) as pool:
            assert all(value == {'requests': 1, 'requests-node': 1} for value in pool.map(reserve, range(20)))
        for different in ({'attempt': 2, 'work': 'original', 'epoch': 3},
                          {'attempt': 1, 'work': 'other', 'epoch': 3},
                          {'attempt': 1, 'work': 'original', 'epoch': 4}):
            with pytest.raises(RecoveryContractError):
                run.journal.reserve_budgets(run.fence, 'real-attempt-1', charges, request_binding=identity(different))
        run.journal.reserve_budgets(run.fence, 'real-attempt-2', charges,
                                   request_binding=identity({'attempt': 2, 'work': 'original', 'epoch': 4}))
        assert run.journal.budget_consumed('requests') == 2


def test_binding_migration_and_index_fit_the_original_control_database(tmp_path):
    db = sqlite3.connect(tmp_path / 'old.sqlite')
    try:
        db.execute('CREATE TABLE runtime_reservations(name TEXT,reservation_id TEXT,amount INTEGER,PRIMARY KEY(name,reservation_id))')
        db.execute('CREATE TABLE runtime_identity(document TEXT)')
        db.executemany('INSERT INTO runtime_reservations(name,reservation_id,amount) VALUES (?,?,1)',
                       [('requests', identity(n)) for n in range(600)])
        page_size = db.execute('PRAGMA page_size').fetchone()[0]
        pages = db.execute('PRAGMA page_count').fetchone()[0]
        db.execute('INSERT INTO runtime_identity(document) VALUES (?)',
                   (json.dumps({'limits': {'max_control_bytes': pages * page_size}}),))
        db.commit()
        with pytest.raises(sqlite3.OperationalError, match='full'):
            migrate(db)
        assert 'request_binding' not in {row[1] for row in db.execute('PRAGMA table_info(runtime_reservations)')}
        assert db.execute('SELECT count(*) FROM runtime_reservations').fetchone()[0] == 600
        assert db.execute('PRAGMA page_count').fetchone()[0] <= pages
    finally:
        db.close()


def test_corrupt_extra_components_cannot_be_loaded_or_completed_as_one_request(tmp_path):
    journal = RunJournal(tmp_path)
    journal.initialize({'fixture': 'bounded corrupt original rows'})
    with journal._transaction() as db:
        db.executemany('INSERT INTO runtime_reservations(name,reservation_id,amount,request_binding) VALUES (?,?,1,?)',
                       [('component-' + str(i), 'corrupt-call', identity('broken')) for i in range(6)])
    with pytest.raises(RecoveryContractError, match='identity or components'), journal._transaction() as db:
        journal.reserve_budgets_in_transaction(db, 'corrupt-call', {'requests': (1, 10)}, request_binding=identity('owner'))
    assert journal.budget_consumed('requests') == 0
    assert len(_rows(journal)) == 6


def test_declaration_memory_stays_on_original_account_until_actual_service_exit(tmp_path):
    import threading
    from demiflow.execution.scheduler.control_budget import ControlBudget
    entered, finish = threading.Event(), threading.Event()
    budget = ControlBudget(capacity_bytes=1024**2, completion_bytes=65536)
    def configure(service):
        service.bind_control_budget(budget)
        with service.request_declaration_workspace(128 * 1024) as token:
            assert token is None
            _declarations(service)
    with _bound_worker(tmp_path, configure=configure) as (_, service, _, _, _, _):
        hold = service._request_budget_hold
        assert hold is not None and hold.size > 0 and not hold.released
        # Actual retained service consumer: close may signal, never pretend exit.
        def consume():
            original = service._request_budget_declarations
            entered.set()
            finish.wait(5)
            assert original
        worker = threading.Thread(target=consume)
        service._workers.append(worker)
        worker.start()
        assert entered.wait(1)
        try:
            service.close(deadline_ms=0)
            assert not service.physically_stopped()
            assert not hold.released and service._request_budget_declarations
        finally:
            finish.set();worker.join(2)
        # close(0) only requested retirement. Wait for the original service
        # workers as well as the deliberately blocked consumer, never infer
        # their exit from the consumer's Event or manufacture a release.
        for original_worker in tuple(service._workers):
            original_worker.join(2)
            assert not original_worker.is_alive()
        assert service.physically_stopped()
        assert hold.released and not service._request_budget_declarations


def test_declaration_memory_cannot_borrow_completion_room(tmp_path):
    from demiflow.execution.scheduler.control_budget import ControlBudget
    def configure(service):
        service.bind_control_budget(ControlBudget(capacity_bytes=65536, completion_bytes=65000))
        with pytest.raises(DataflowError, match='resident|control'):
            with service.request_declaration_workspace(128 * 1024):
                _declarations(service)
        assert service._request_budget_scope is None and service._request_budget_hold is None
    with _bound_worker(tmp_path, configure=configure):
        pass


def test_failed_declaration_conversion_returns_only_its_actual_workspace(tmp_path):
    from demiflow.execution.scheduler.control_budget import ControlBudget
    budget = ControlBudget(capacity_bytes=1024**2, completion_bytes=65536)
    def configure(service):
        service.bind_control_budget(budget)
        with pytest.raises(ValueError, match='conversion'):
            with service.request_declaration_workspace(65536) as token:
                assert token is None
                hold = service._request_budget_workspace
                assert not hold.released
                raise ValueError('conversion failed before binding')
        assert hold.released and service._request_budget_workspace is None
        assert not service._request_budget_declarations
    with _bound_worker(tmp_path, configure=configure):
        pass


def test_nonreplayable_request_reuses_only_the_original_rpc_without_new_charge(tmp_path):
    from functools import partial
    with _bound_worker(tmp_path, configure=partial(_declarations, replay_forbidden=True)) as (_, service, _, _, client, _):
        original = _command(service)
        assert client.native_request(original).value is True
        before = _rows(service._journal)
        service._native_reserve_replies.clear()
        service._native_reserve_owners.clear()
        assert client.native_request(original).value is True
        assert _rows(service._journal) == before
        with pytest.raises(DataflowError, match='UNKNOWN_EFFECT'):
            client.native_request(_command(service, reservation='another-call'))
        assert _rows(service._journal) == before
        # A distinct original row occurrence remains distinct despite any
        # equal business value. Its already scoped request key is different.
        assert client.native_request(_command(service, reservation='next-row',
            key=identity('another original occurrence'))).value is True
        assert service._journal.budget_consumed('requests') == 2
