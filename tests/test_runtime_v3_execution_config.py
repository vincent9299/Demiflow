"""Job settings reach the original action and keep the original recovery authority."""

from dataclasses import replace
import json
import os

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from demiflow.execution.contracts.request_shares import (
    QuotaLimit, RateLimit, RequestPolicyDeclaration, RequestResourceDeclaration, ShareWait,
)
from demiflow.execution.journal.dataflow_authority import DriverJournalService
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.pipeline.run_context import ExecutionConfig, RunContext
from demiflow.execution.seal.sealed_plans import load_execution_plan
from demiflow.operator_llm.parser import parse_prompt_pack
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from demiflow.secrets import Secret
from test_runtime_v3_request_shares import binding, request, worker_lease


class Interrupted(Exception):
    pass


def request_state(run):
    bounds = resolve_runtime_policy({}, run.limits, provider='local')[1]
    return run.get_request_shares(bounds=bounds)


def config(*, rate=False, **settings):
    quota = QuotaLimit(1, RateLimit(1, 30) if rate else None)
    return ExecutionConfig(request_policies={'request-policy': RequestPolicyDeclaration()},
        request_resources={'target': RequestResourceDeclaration('target', 'service',
                           limit=quota, origins=('https://native.example',))}, **settings)


@pytest.fixture(autouse=True)
def private_host_resources(tmp_path, monkeypatch):
    monkeypatch.setenv('DEMIFLOW_RESOURCE_ROOT', str(tmp_path / 'private-capacity'))


def test_execution_config_copies_bounds_and_does_not_create_paths(tmp_path, monkeypatch):
    groups = {'process': 2}
    root = tmp_path / 'future-root'
    account = RequestResourceDeclaration('account', 'acct', credential_ref=Secret('DEMI_TEST_SECRET'),
                                         origins=('https://native.example',))
    resources = {'account': account}
    policies = {'control': RequestPolicyDeclaration(accounts=('account',))}
    planning = {'limits': {'max_parallelism': 8}}
    cfg = ExecutionConfig(workers=2, partitions=300, resource_root=root, native_resources={'partitions': 3},
                          node_groups=groups, request_resources=resources, request_policies=policies, planning=planning)
    groups['process'] = 3
    resources.clear()
    policies.clear()
    planning['limits']['max_parallelism'] = 1
    assert not root.exists()
    assert cfg.node_groups == {'process': 2}
    assert cfg.request_resources['account'] == account
    assert cfg.planning['limits']['max_parallelism'] == 8
    assert cfg.native_resources == (('partitions', 3),)
    assert not cfg.has_request_quotas
    with pytest.raises(TypeError):
        cfg.node_groups['process'] = 9
    monkeypatch.setenv('DEMI_TEST_SECRET', 'actual-credential-never-sealed')
    raw = cfg.durable_value()
    assert 'actual-credential-never-sealed' not in json.dumps(raw)
    assert raw['requests']['resources']['account']['credential_ref'] == {'secret_env': 'DEMI_TEST_SECRET'}
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    assert ExecutionConfig.from_durable_value(raw, bounds=bounds) == cfg
    corrupt = {**raw, 'requests': {**raw['requests'], 'transport_override': True}}
    with pytest.raises(RecoveryContractError, match='invalid'):
        ExecutionConfig.from_durable_value(corrupt, bounds=bounds)
    assert ExecutionConfig(native_resources={}, planning={}).durable_value() == ExecutionConfig().durable_value()


@pytest.mark.parametrize('fields,error', [
    ({'workers': True}, TypeError),
    ({'workers': 9, 'planning': {'limits': {'max_parallelism': 8}}}, ValueError),
    ({'partitions': 100_000}, ValueError),
    ({'block_size': 0}, ValueError),
    ({'node_groups': {'a': False}}, TypeError),
    ({'diagnostics': (('callback_timing', float('nan')),), 'diagnostic_buffer_bytes': 1024}, ValueError),
    ({'diagnostics': (('resource_samples', 1.0),), 'diagnostic_buffer_bytes': 1024}, ValueError),
    ({'diagnostics': (('callback_timing', 1.0), ('callback_timing', 0.1)), 'diagnostic_buffer_bytes': 1}, ValueError),
    ({'diagnostic_buffer_bytes': 1}, ValueError),
    ({'exchange_shared_min_bytes': 2**63}, ValueError),
])
def test_invalid_execution_configuration_is_rejected(fields, error):
    with pytest.raises(error):
        ExecutionConfig(**fields)


def test_normal_actions_share_the_bound_run_configuration(tmp_path, monkeypatch):
    ctx = RunContext.start(tmp_path / 'configured', execution=config(workers=1, partitions=3, worker_mode='process',
        batch_rows=2, block_size=3, memory_bytes=128 << 20, resource_root=tmp_path / 'input-root',
        node_groups={'preparation': 2}), limits={'max_row_bytes': 8192, 'max_batch_bytes': 65536})
    assert ctx._request_shares is None and not ctx.directory.exists()
    observed = []
    init = DriverJournalService.__init__

    def collect(service, action, **fields):
        observed.append((action.action_id, fields.get('request_shares')))
        init(service, action, **fields)

    monkeypatch.setattr(DriverJournalService, '__init__', collect)
    with ctx as run:
        dataset = data.range(6)
        assert dataset._executor is run.default_executor
        assert dataset._executor.resource_root == tmp_path / 'input-root'
        rows = dataset.map(lambda row: {'id': row['id'], 'pid': os.getpid()}).take(20)
        assert [entry['id'] for entry in rows] == list(range(6))
        assert all(entry['pid'] != os.getpid() for entry in rows)
        assert data.range(3).take(20) == [{'id': i} for i in range(3)]
        assert observed == [('action-1', request_state(run)), ('action-2', request_state(run))]
        assert request_state(run) is not None and run.execution_binding[:3] == (run.ref.run_id, run.attempt, run.fence)
        physical = load_execution_plan(run.directory, 'action-1')['physical']
        assert (physical.policy.worker_mode or 'process') == 'process'
        assert physical.policy.default_partitions == 3
        assert physical.policy.max_active_workers == 1
        assert physical.bounds.max_resident_bytes == 128 << 20
        assert run.journal.recovery_identity()['execution']['batch_rows'] == 2
    assert ctx.default_executor._local_kernel_closed


def test_ceiling_refusal_precedes_journal_initialization(tmp_path):
    directory = tmp_path / 'invalid'
    with pytest.raises(ValueError, match='admitted run ceiling'), RunContext.start(directory,
            execution=ExecutionConfig(memory_bytes=256 << 20), limits={'memory_bytes': 128 << 20}):
        pytest.fail('invalid scope became active')
    assert not (directory / 'run.sqlite').exists()


def test_confirmed_output_replays_with_changed_diagnostics_and_missing_sender_history(tmp_path):
    cfg = config(rate=True, workers=1, worker_mode='thread')
    with pytest.raises(Interrupted), RunContext.start(tmp_path / 'run', execution=cfg) as original:
        reference = original.ref
        state = request_state(original)
        assert data.range(4).take(20) == [{'id': n} for n in range(4)]
        receipts = original.journal.execution_commits('action-1')
        durable = original.journal.recovery_identity()
        raise Interrupted()
    with pytest.raises(RecoveryContractError, match='configuration changed'), RunContext.resume(
            reference, execution=replace(cfg, partitions=2)):
        pytest.fail('different compute identity was admitted')
    assert original.journal.execution_status()['attempt'] == 1
    target = replace(cfg.request_resources['target'], limit=QuotaLimit(1, RateLimit(1, 30.0)))
    updated = replace(cfg, request_resources={'target': target},
                      diagnostics=(('callback_timing', 0.5),), diagnostic_buffer_bytes=1024,
                      diagnostics_root=tmp_path / 'diagnostics', exchange_shared_min_bytes=2 << 20)
    with RunContext.resume(reference, execution=updated) as resumed:
        assert resumed.attempt == 2 and request_state(resumed) is not state
        assert resumed.execution.diagnostics == (('callback_timing', 0.5),)
        assert resumed.journal.recovery_identity() == durable
        assert resumed.execution_binding[3] == original.execution_binding[3]
        assert data.range(4).take(20) == [{'id': n} for n in range(4)]
        assert resumed.journal.execution_commits('action-1') == receipts
        state = request_state(resumed)
        probe = binding(state, 'probe')
        state.register_sender(probe)
        try:
            wait = state.dispatch_authenticated(probe, request(state, probe, 1))
            assert isinstance(wait, ShareWait) and wait.reason == 'cooldown' and 0 < wait.retry_after_ms <= 30_000
        finally:
            # This synthetic probe created no physical sender; return exactly
            # its original holder while retaining the recovered cooldown.
            state.confirm_sender_exit(probe)


def test_ever_authorized_sender_keeps_recovered_admission_unknown_without_exact_exit(tmp_path):
    with pytest.raises(Interrupted), RunContext.start(tmp_path / 'run', execution=config()) as original:
        reference = original.ref
        state = request_state(original)
        with original.action({'kind': 'run', 'purpose': 'trusted sender binding'}) as action:
            _, bounds = resolve_runtime_policy({}, original.limits, provider='local')
            control = DriverJournalService(action, store=None, bounds=bounds, request_shares=state)
            try:
                owner = binding(state, 'original')
                control.register_worker(worker_lease(owner), ('operator',))
                control.bind_request_sender(owner)
                assert original.journal.source_binding('request-share-sender-origin')['run_id'] == reference.run_id
                assert len(control.request_share(owner, request(state, owner, 1))) == 1
                action.complete({'done': True})
            finally:
                control.close(deadline_ms=1000)
        raise Interrupted()
    with pytest.raises(RecoveryContractError, match='senders or recovery gate remain unconfirmed'):
        with RunContext.resume(reference) as resumed:
            assert resumed.execution.has_request_quotas
            assert resumed.journal.execution_action('action-1')['result'] == {'done': True}
            state = request_state(resumed)
            with resumed.action({'kind': 'run', 'purpose': 'different trusted sender'}, action_id='action-new') as action:
                _, bounds = resolve_runtime_policy({}, resumed.limits, provider='local')
                control = DriverJournalService(action, store=None, bounds=bounds, request_shares=state)
                try:
                    owner = binding(state, 'replacement', action=action.action_id)
                    control.register_worker(worker_lease(owner), ('operator',))
                    control.bind_request_sender(owner)
                    with pytest.raises(DataflowError, match='Previous request senders lack original exit evidence'):
                        control.request_share(owner, request(state, owner, 1))
                    action.complete({'done': True})
                finally:
                    control.close(deadline_ms=1000)


def test_unused_request_policy_has_no_second_ledger_and_applying_it_does_not_bypass_transport(tmp_path, monkeypatch):
    # Keep the HTTP-only fixture's runtime dependencies local to this scenario.
    from runtime_native_http_fixture import PACK, native_server
    from contextlib import contextmanager
    with contextmanager(native_server.__wrapped__)(monkeypatch) as requests:
        _check_unused_request_policy(tmp_path, requests, PACK)


def _check_unused_request_policy(tmp_path, native_server, pack):
    cfg = ExecutionConfig(request_policies={'declared': RequestPolicyDeclaration()})
    with pytest.raises(RecoveryContractError, match='unconfirmed'), RunContext.start(tmp_path / 'run', execution=cfg) as run:
        assert request_state(run) is None
        assert data.range(1).take(20) == [{'id': 0}]
        with pytest.raises(DataflowError, match='undeclared credential or physical egress'):
            data.from_items([{'item': 'value'}]).map_prompt('enrich',
                config=parse_prompt_pack(pack), inputs={'payload': 'item'}, output='answer',
                request_policy='declared').take(20)
        assert len(native_server) == 0
        assert run.journal.execution_commits('action-2') == []
        # The current graph is sealed before dispatch. A named policy alone
        # still grants neither a credential nor physical network access.
        assert run.journal.source_binding('action-2-dataflow-sealed') is not None


def test_preconfiguration_run_does_not_gain_new_computation_settings_on_resume(tmp_path):
    class PreconfigurationRun(RunContext):
        """Create the old absent-field fixture before its first publication.

        New production runs now freeze defaults. Keep this historical fixture
        absent at birth without rewriting any persisted seal or result bytes.
        The current compiler uses the same transient default to create rows.
        """
        def _bind_execution_configuration(self, configuration, *, existing):
            bounds = super()._bind_execution_configuration(configuration, existing=existing)
            assert not existing
            configuration.pop('execution')
            return bounds

    with pytest.raises(Interrupted), PreconfigurationRun.start(tmp_path / 'run') as run:
        ref = run.ref
        assert 'execution' not in run.journal.recovery_identity()
        assert data.range(2).take(20) == [{'id': 0}, {'id': 1}]
        raise Interrupted()
    with pytest.raises(RecoveryContractError, match='configuration changed'), RunContext.resume(
            ref, execution=config()):
        pytest.fail('older run was given new active quota identity')
    with RunContext.resume(ref) as resumed:
        assert resumed.execution is None and request_state(resumed) is None
        assert data.range(2).take(20) == [{'id': 0}, {'id': 1}]


def test_host_attach_borrows_the_original_admitted_attempt(tmp_path):
    cfg = ExecutionConfig(workers=1, worker_mode='thread')
    with pytest.raises(RecoveryContractError, match='admitted host run'):
        RunContext.attach(RunJournal(tmp_path / 'absent'), execution=cfg)
    with pytest.raises(Interrupted), RunContext.start(tmp_path / 'run', execution=cfg) as run:
        assert data.range(2).take(20) == [{'id': 0}, {'id': 1}]
        original = run.journal.recovery_identity()
        raise Interrupted()
    journal = RunJournal(run.directory)
    state = journal.execution_status()
    journal.begin_attempt(expected_attempt=state['attempt'], expected_revision=state['revision'])
    journal.transition({'prepared'}, 'running')
    with RunContext.attach(journal, execution=cfg) as attached:
        assert attached.attempt == 2 and attached.ref == run.ref
        assert attached.journal.recovery_identity() == original
        assert data.range(2).take(20) == [{'id': 0}, {'id': 1}]
    assert journal.execution_status()['attempt'] == 2
