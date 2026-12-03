"""Actual host probes and original facts precede collector physical access."""
from contextlib import contextmanager
import json
import time

import pytest

from demiflow import data
from demiflow.execution.action_driver.services import make_driver_services
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.errors import UnprovenGC
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.hosts.capacity import local_capacity_domain
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.storage.lease import collector_domain, collector_fact_here, shared_here
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from test_host_domain_proofs import declaration
from test_runtime_v3_artifact_accounting import consumed
from test_runtime_v3_real_seams import PreparationOnly


@contextmanager
def prepared_domain(tmp_path):
    from demiflow.execution.executors.dataflow_api import declare_action_v3
    with local_capacity_domain(str(tmp_path / 'capacity'), store_capabilities=declaration(tmp_path)):
        with pytest.raises(PreparationOnly), RunContext.start(tmp_path / 'run') as run:
            dataset = data.from_items([])
            original = declare_action_v3(dataset._source, dataset._plan, kind='take',
                                         arguments={'limit': 1}, sink_declaration=None)
            with run.action(original) as action:
                policy, bounds = resolve_runtime_policy({}, run.limits, provider='local')
                services = make_driver_services(action, policy=policy, bounds=bounds,
                    exchange_shared_min_bytes=1, deadline=time.monotonic() + 10)
                try:
                    assert services.hosts[0].online_reclamation_domains == (services.store.store_id,)
                    yield run, services.store, services.store._journal
                finally:
                    try:
                        services.journal_service.close(deadline_ms=5000)
                    finally:
                        services.store.close()
                raise PreparationOnly()


def enter(run, store, port, *, deadline=None):
    return collector_domain(run.journal, store_id=store.store_id, bounds=store._bounds,
        deadline=time.monotonic() + 5 if deadline is None else deadline, action_id=port._action.action_id)


def test_original_driver_preparation_proves_collector_and_holds_actual_root(tmp_path):
    with prepared_domain(tmp_path) as (run, store, port):
        before, slots = consumed(run), store.open_file_slots
        original = store.reclamation_binding['root_identity']['root_v2']
        with pytest.raises(DataflowError, match='No original collector'):
            collector_fact_here(store.root, store_id=store.store_id, host_id='local')
        with enter(run, store, port) as (view, binding, host):
            assert host == 'local' and binding == store.reclamation_binding
            assert view._readonly and shared_here(store.root, original)
            assert store.open_file_slots == slots + 1
            from demiflow.execution.contracts.dataflow import thaw_json
            fact = collector_fact_here(store.root, store_id=store.store_id, host_id=host)
            assert thaw_json(fact) == run.journal.artifact_domain_proof(store_id=store.store_id,
                host_id=host, action_id=port._action.action_id, max_bytes=65536)
            with pytest.raises(TypeError):
                fact['proof']['payload']['namespace_digest'] = 'f' * 64
            with pytest.raises(DataflowError, match='No original collector'):
                collector_fact_here(store.root, store_id=store.store_id, host_id='other')
        with pytest.raises(DataflowError, match='No original collector'):
            collector_fact_here(store.root, store_id=store.store_id, host_id='local')
        assert not shared_here(store.root, original)
        assert consumed(run) == before and store.open_file_slots == slots


@pytest.mark.parametrize('fault', ('missing_fact', 'changed_namespace', 'changed_challenge'))
def test_original_domain_or_physical_content_loss_never_grants_collector_access(tmp_path, fault):
    with prepared_domain(tmp_path) as (run, store, port):
        before, slots = consumed(run), store.open_file_slots
        key = identity(['artifact-domain-proof-v1', port._action.action_id, store.store_id, 'local'])
        fact = run.journal.source_binding(key)
        if fault == 'changed_challenge':
            (store._objects / fact['challenge_ref']['digest']).write_bytes(b'x' * 32)
        else:
            with run.journal.execution_guard(run.fence) as db:
                if fault == 'missing_fact':
                    db.execute('DELETE FROM runtime_sources WHERE action_id=?', (key,))
                else:
                    fact['proof']['payload']['namespace_digest'] = 'f' * 64
                    db.execute('UPDATE runtime_sources SET document=? WHERE action_id=?', (json.dumps(fact), key))
        with pytest.raises((UnprovenGC, DataflowError)):
            with enter(run, store, port):
                pytest.fail('Unproven original domain granted collector access')
        assert consumed(run) == before and store.open_file_slots == slots


def test_collector_requires_original_live_deadline_and_exact_action_or_scope(tmp_path):
    with prepared_domain(tmp_path) as (run, store, port):
        with pytest.raises(DataflowError, match='DEADLINE_EXCEEDED'):
            with enter(run, store, port, deadline=time.monotonic() - 1):
                pytest.fail('Expired collector admitted')
        with pytest.raises(DataflowError, match='action or scope'):
            with collector_domain(run.journal, store_id=store.store_id, bounds=store._bounds,
                                  deadline=time.monotonic() + 5):
                pytest.fail('Unbound collector admitted')
