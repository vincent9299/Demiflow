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
                    deployment=run.worker_host.control,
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
        assert shared_here(store.root, original)  # The original writer is still held.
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


def test_native_collector_and_owner_claim_use_the_actual_machine_observation(tmp_path):
    from contextlib import closing
    from demiflow.execution.contracts.dataflow import HostDescriptor, thaw_json
    from demiflow.execution.action_driver.services import _domain_proof_callbacks
    from demiflow.execution.hosts.configuration import _prepare_host_domain, store_reclamation_binding
    from demiflow.execution.hosts.domain_probe import _OriginalCollectorProbe
    from demiflow.execution.hosts.native_provider import NativeWorkerProvider
    from demiflow.execution.storage.objects import RunArtifactStore
    from demiflow.execution.storage.staging import StagingLease, staging_paths, inspect_chunk_staging_owner, staging_claim_here
    from demiflow.resources.process_observation import machine_identity
    from test_runtime_v3_artifact_accounting import store_fixture
    actual = identity(['demiflow-native-host-v1', machine_identity()])
    # Administrator declaration plus actual08 bidirectional probe, original03
    # source fact and14 real collector; no fabricated DomainProof or host text.
    with store_fixture(tmp_path) as (run, base, port):
        host = HostDescriptor(actual, 'native_remote', '0' * 64, (base.store_id,), {}, ())
        provider = NativeWorkerProvider({}, {}, hosts=(host,), deployment_ref='collector-only', control_timeout_ms=5000)
        path = declaration(tmp_path, provider='native_remote', hosts=(actual,))
        with local_capacity_domain(str(tmp_path / 'capacity'), store_capabilities=path):
            binding = store_reclamation_binding(base, provider=provider)
        with closing(RunArtifactStore(root=base.root, store_id=base.store_id, journal=port,
                bounds=base._bounds, reclamation_binding=binding)) as store:
            deadline = time.monotonic() + 10
            read, record = _domain_proof_callbacks(port._action, store, store._bounds, deadline=deadline)
            _prepare_host_domain(host, probe=_OriginalCollectorProbe(host, store.reclamation_binding),
                store=store, bounds=store._bounds, deadline=deadline, provider=None,
                read_domain_proof=read, record_domain_proof=record, shared_memory=False)
            run.journal.bind_source(run.fence, identity(['artifact-reclamation-binding-v1', store.store_id]),
                                    thaw_json(store.reclamation_binding))
            owner, _ = staging_paths(store.root, store.store_id, 'native-owner')
            writer = StagingLease.create(owner)
            try:
                with inspect_chunk_staging_owner(port._action, store_id=store.store_id,
                        reservation_id='native-owner', bounds=store._bounds, deadline=deadline) as (inode, proof):
                    assert proof['creator_host'] == actual
                    assert StagingLease.claim(owner, inode, physical_proof=proof,
                        reclamation_binding=binding, collector_host=actual) is None
                writer.close()
                with collector_domain(run.journal, store_id=store.store_id, bounds=store._bounds,
                        deadline=deadline, action_id=port._action.action_id):
                    claim = StagingLease.claim(owner, (inode[0] + 1, inode[1]), physical_proof=proof,
                                               reclamation_binding=binding, collector_host=actual)
                    assert claim is not None
                    try:
                        assert staging_claim_here(store.root, store_id=store.store_id,
                            reservation_id='native-owner')['creator_host'] == actual
                        claim.remove()
                    finally:
                        claim.close()
            finally:
                writer.close()
                owner.unlink(missing_ok=True)
        base.close()
