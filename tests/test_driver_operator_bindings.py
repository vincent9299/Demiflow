"""Closed operator ports use original work authentication, quota and storage."""
from functools import partial
from types import SimpleNamespace
from dataclasses import replace
from threading import Event, Thread
import json
import sqlite3

import pytest

from demiflow.execution.contracts.dataflow import NativeJournalCommand
from demiflow.execution.contracts.dataflow_codec import private_embedding_rpc_id
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.journal.driver_operator_ports import operator_ports, bind_operator_bindings
from demiflow.execution.operator_bindings.work import bind_driver_services
from demiflow.execution.scheduler.control_budget import ControlBudget
from demiflow.operator_llm.journal import RequestRecord
from demiflow.operator_llm.call_ref import PromptRecordRef
from test_release_work_authority import _bound_worker


@pytest.fixture(autouse=True)
def original_history_storage_ceiling(monkeypatch):
    # The borrowed work-auth fixture normally caps an artifact test at 4 MiB.
    # A private SQLite path has an existing 4 MiB minimum in the reserved half;
    # use this run's original resolved ceiling, exactly as engine preparation.
    from contextlib import contextmanager
    import test_release_work_authority as helpers
    from test_runtime_v3_artifact_accounting import store_fixture
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    @contextmanager
    def original(tmp_path):
        from demiflow.planning.dataflow_policy import execution_limits
        _, bounds = resolve_runtime_policy({}, execution_limits(), provider='local')
        with store_fixture(tmp_path, ceiling=bounds.max_spill_bytes) as resources:
            yield resources
    monkeypatch.setattr(helpers, 'store_fixture', original)


def configure(path, observed, *, read_only=False):
    def bind(service):
        service._action.declaration['kind'] = 'take_all'
        from demiflow.planning.dataflow_policy import resolve_runtime_policy
        policy, _ = resolve_runtime_policy({}, service._action.context.limits, provider='local')
        service.bind_recovery_policy(policy)
        service.bind_control_budget(ControlBudget(capacity_bytes=4 * 1024**2,
            completion_bytes=512 * 1024, failure_bytes=512 * 1024))
        node = SimpleNamespace(occurrence_id='occurrence', kernel=SimpleNamespace(kind='embedding',
            configuration={'private_journal': {'path': str(path), 'read_only': read_only},
                           'max_requests': 2, 'max_batch': 2}))
        ports = operator_ports(service)
        observed['ports'] = ports
        bind_driver_services((node,), action_id=service._action.action_id,
            action_kind='take_all', replaying=False, managed=False, bounds=service._bounds,
            limits={'max_requests': service._action.context.limits['max_requests']}, ports=ports,
            bind_request_budgets=lambda declaration: pytest.fail('Private cache must retain original independent budget'),
            request_workspace=service.request_declaration_workspace,
            bind_operator_bindings=partial(bind_operator_bindings, service))
        observed['hold'] = service._request_budget_hold
        from demiflow.execution.operator_bindings.driver_model_records import model_binding_workspace_bound
        observed['cold_peak'] = model_binding_workspace_bound((node,))
    return bind


def command(store, service, operation, *, body=None, value=None, scope='original'):
    record = RequestRecord({'model': 'test', 'body': body or {'input': 'a'}})
    raw = json.dumps(record).encode()
    ref = store.put(iter((raw,)), max_bytes=len(raw), media_type='application/json')
    value_ref = None
    if value is not None:
        raw = json.dumps(value).encode()
        value_ref = store.put(iter((raw,)), max_bytes=len(raw), media_type='application/json')
    result = NativeJournalCommand(identity('pre-id'), operation, service._action.action_id, 'occurrence',
        record.request_key, ref, value_ref, None,
        {'row_scope': identity(scope), 'request_part': 0})
    return replace(result, operation_id=private_embedding_rpc_id(result))


def test_authenticated_private_records_keep_original_budget_and_confirmed_refs(tmp_path):
    observed = {}
    path = tmp_path / 'private.sqlite'
    with _bound_worker(tmp_path / 'run', configure=configure(path, observed)) as (root, service, _, _, client, _):
        assert observed['hold'] is not None and not observed['hold'].released
        assert 0 < observed['hold'].size < observed['cold_peak']
        from demiflow.execution.journal.driver_operator_ports import binding_retained_bytes
        assert observed['hold'].size == binding_retained_bytes(service)
        first = command(root, service, 'reserve')
        assert client.native_request(first).value is True
        assert client.native_request(first).value is True
        record = {'status_code': 200, 'body': {'value': 'original'}}
        refs = client.native_request(command(root, service, 'response', value=record)).value
        assert PromptRecordRef.from_dict(dict(refs['response_ref'])).read() == record
        assert dict(client.native_request(command(root, service, 'lookup')).value)['body']['value'] == 'original'
        assert service._journal.budget_consumed('requests') == 1
        with service._journal._connection() as db:
            assert db.execute("SELECT 1 FROM sqlite_master WHERE name='calls'").fetchone() is None
        with sqlite3.connect(path) as db:
            stored = db.execute('SELECT request_json,response_json FROM calls').fetchall()
            assert len(stored) == 1 and 'native_occurrence' not in stored[0][0]
    assert observed['hold'].released


def test_ports_cannot_open_history_or_charge_outside_original_dispatch(tmp_path):
    observed = {}
    path = tmp_path / 'private.sqlite'
    with _bound_worker(tmp_path / 'run', configure=configure(path, observed)) as (_, service, _, _, _, _):
        declaration, = service._operator_history_declarations
        ports = observed['ports']
        with pytest.raises(DataflowError, match='authenticated dispatch'):
            ports.open_history(declaration)
        with pytest.raises(DataflowError, match='authenticated dispatch'):
            ports.reserve_private('charge', declaration_id=declaration)
        assert service._journal.budget_consumed('requests') == 0 and not path.exists()
        assert not hasattr(ports, 'service') and not hasattr(ports, 'db')


def test_actual_domain_close_retains_cold_hold_until_it_returns(tmp_path):
    observed = {}
    entered, release = Event(), Event()
    with _bound_worker(tmp_path / 'run', configure=configure(tmp_path / 'private.sqlite', observed)) as (_, service, _, _, _, _):
        binding = service._operator_bindings
        original_close = binding.close
        def close(deadline):
            entered.set()
            assert release.wait(5)
            original_close(deadline)
        service._operator_bindings = replace(binding, close=close)
        service.close(deadline_ms=0)
        assert entered.wait(2)
        try:
            assert not service.physically_stopped() and not observed['hold'].released
        finally:
            release.set()
            service._private_close_thread.join(2)
        assert service.physically_stopped() and observed['hold'].released
        assert service._operator_bindings is None and not service._operator_histories


def test_offline_declaration_is_complete_sealed_json_and_rejects_missing_fields():
    from demiflow.execution.operator_bindings.driver_model_records import offline_declaration
    model = {'name': 'offline', 'transport': 'openai_compatible', 'base_url_env': 'BASE',
        'api_key_env': 'KEY', 'base_url': '', 'api_version': '', 'provider': {}, 'deployment': None}
    options, result = offline_declaration({'options': {'offline_dir': '/declared'}, 'model': model})
    assert offline_declaration({'options': {'offline_dir': '/declared', 'response_records': None},
                                'model': model}) == (options, result)
    assert options == {'offline_dir': '/declared'} and result.name == 'offline'
    for changed in ({name: value for name, value in model.items() if name != 'provider'}, {**model, 'unknown': 1}):
        with pytest.raises(DataflowError, match='complete model shape'):
            offline_declaration({'options': {'offline_dir': '/declared'}, 'model': changed})
    with pytest.raises(DataflowError, match='exact offline input store'):
        offline_declaration({'options': {'offline_dir': '/declared', 'trust_env': False}, 'model': model})


def configure_optional(observed):
    def bind(service):
        service.bind_control_budget(ControlBudget(capacity_bytes=4 * 1024**2,
            completion_bytes=512 * 1024, failure_bytes=512 * 1024))
        node = SimpleNamespace(occurrence_id='occurrence', program_ref=SimpleNamespace(digest='a' * 64),
            kernel=SimpleNamespace(kind='prompt', configuration={
                'options': {'response_records': {'reuse': True}}, 'max_requests': 2}))
        ports = operator_ports(service)
        bind_driver_services((node,), action_id=service._action.action_id,
            action_kind='take_all', replaying=False, managed=False, bounds=service._bounds,
            limits={'max_requests': service._action.context.limits['max_requests']}, ports=ports,
            bind_request_budgets=lambda declaration: None,
            request_workspace=service.request_declaration_workspace,
            bind_operator_bindings=partial(bind_operator_bindings, service))
        observed['ports'] = ports
    return bind


def optional_command(service, *, number=0, read=False):
    from demiflow.operator_llm.journal import canonical
    request = RequestRecord({'model': 'original', 'native_occurrence': identity(['member', number]),
                             'body': {'input': number}})
    return NativeJournalCommand(identity(['optional-rpc', number, read]), 'optional_document',
        service._action.action_id, 'occurrence', request.request_key, None, None, None,
        {'schema': 'demiflow.optional_document.v1', 'method': 'read' if read else 'store',
         'input_document': canonical(request),
         'value_document': None if read else canonical({'status_code': 200, 'body': {'value': number}}),
         'arguments': {'with_references': False} if read else {'failed': False}})


def test_optional_inline_records_never_grow_necessary_control_or_staging_rows(tmp_path):
    def contents(service):
        with service._journal._connection() as db:
            tables = [row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")]
            return {name: db.execute('SELECT * FROM "' + name + '"').fetchall()
                    for name in tables if name != 'runtime_artifacts'}
    with _bound_worker(tmp_path, configure=configure_optional({})) as (_, service, _, _, client, _):
        transport = client._root._transport
        request = transport.request
        def delivered(event, *, deadline_ms):
            reply = request(event, deadline_ms=deadline_ms)
            service.acknowledge_inline_reply(event)
            return reply
        transport.request = delivered
        before = contents(service)
        assert client.native_request(optional_command(service)).value is True
        declared = contents(service)
        assert {name for name in before if before[name] != declared[name]} == {'runtime_storage'}
        assert len(declared['runtime_storage']) == 1
        for i in range(12):
            assert client.native_request(optional_command(service, number=i)).value is True
            reply = client.native_request(optional_command(service, number=i, read=True))
            assert reply.value['body']['value'] == i
        assert contents(service) == declared  # Includes every staging/settlement/closure/budget table.
        with service._journal._connection() as db:
            assert db.execute("SELECT count(*) FROM runtime_artifacts WHERE path LIKE 'state/optional-materials.sqlite%'"
                              ).fetchone()[0] == 2


@pytest.mark.parametrize('fault', ['ref', 'reservation', 'extra', 'double_value', 'schema', 'unknown'])
def test_optional_document_wire_rejects_unknown_or_dual_payloads(tmp_path, fault):
    from demiflow.execution.contracts.dataflow_codec import decode_native_command, _thaw_json
    with _bound_worker(tmp_path, configure=configure_optional({})) as (root, service, _, _, _, _):
        command = optional_command(service, read=fault == 'double_value')
        payload = {name: _thaw_json(getattr(command, name)) for name in command.__dataclass_fields__}
        if fault == 'ref':
            from dataclasses import asdict
            payload['request_ref'] = asdict(root.put(iter((b'x',)), max_bytes=1, media_type='application/octet-stream'))
        elif fault == 'reservation':
            payload['reservation'] = ['original', {'requests': [1, 2]}]
        elif fault == 'extra':
            payload['options']['extra'] = 1
        elif fault == 'double_value':
            payload['options']['value_document'] = '{}'
        elif fault == 'schema':
            payload['options']['schema'] = 'unknown'
        else:
            payload['operation'] = 'lookup'  # Ref-only original path cannot become optional.
        with pytest.raises(DataflowError):
            decode_native_command(payload)


def test_optional_document_preserves_epoch_node_route_and_semantic_fences(tmp_path):
    with _bound_worker(tmp_path, configure=configure_optional({})) as (_, service, lease, work, client, _):
        command = optional_command(service)
        from demiflow.execution.contracts.dataflow_codec import _thaw_json
        options = _thaw_json(command.options)
        with pytest.raises(DataflowError, match='occurrence'):
            client.native_request(replace(command, node_id='not-owned', options=options))
        arguments = {**dict(command.options['arguments']), 'route': 'not-declared'}
        with pytest.raises(DataflowError, match='sealed optional'):
            client.native_request(replace(command, options={**dict(command.options), 'arguments': arguments}))
        with pytest.raises(DataflowError, match='request/member'):
            client.native_request(replace(command, request_key='wrong', options=options))
        # Build a genuine old-epoch wire identity while leaving the driver's
        # live work untouched; stale RPCs cannot acquire its current capability.
        payload = {name: _thaw_json(getattr(command, name)) for name in command.__dataclass_fields__}
        client._work_binding = (work.work_id, 2)
        try:
            stale = client._event('native_request', command.operation_id, payload)
        finally:
            client._work_binding = (work.work_id, 3)
        reply = service.dispatch_reply(stale)
        service.acknowledge_inline_reply(stale)
        assert reply.status == 'error' and reply.error_code == 'FENCED'
