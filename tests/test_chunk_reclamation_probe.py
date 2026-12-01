"""Online capability comes from actual provider operations, not a read hash."""
from dataclasses import replace

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.hosts.configuration import verify_host_domain
from demiflow.execution.hosts.reclamation import local_reclamation_proof
from demiflow.planning.dataflow_chunks import _compile_chunk_candidate
from test_checkpoint_work_window import prepared
from test_chunk_physical_candidate import LIMITS


def test_actual_local_probe_binds_store_and_enables_original_durable_candidate(tmp_path):
    with prepared(tmp_path, data.range(8).select_columns(['id']), limits=LIMITS,
                  options={'default_partitions': 1, 'max_active_workers': 1}) as execution:
        store, host = execution.services.store, execution.services.hosts[0]
        binding = store.reclamation_binding
        assert binding and host.online_reclamation_domains == (store.store_id,)
        run = execution._action.context
        original = run.journal.source_binding(identity(['artifact-reclamation-binding-v1', store.store_id]))
        assert original['capability_digest'] == binding['capability_digest']
        assert original['root_identity']['host_ids'] == ['local']
        assert all(value is True for value in original['root_identity']['semantics'].values())
        candidate = _compile_chunk_candidate(execution._graph, execution._physical,
            hosts=execution.services.hosts, source_domains=execution._source_access_domains)
        assert candidate is not execution._physical
        chunk, = candidate.chunk_policies.values()
        assert chunk.handoff_mode == 'durable_incremental'
        assert not tuple((run.directory / 'scratch').glob('.reclamation-*'))
        with run.journal._connection() as db:
            assert db.execute("SELECT count(*) FROM runtime_artifacts WHERE path LIKE 'scratch/.reclamation-%'").fetchone() == (0,)
        challenge = store.put(iter([b'access']), max_bytes=6, media_type='application/octet-stream')
        read = verify_host_domain(host, store=store, challenge=challenge, bounds=execution._bounds)
        assert read.durable and not read.online_reclamation and read.root_identity is None


def test_probe_uses_original_byte_ledger_and_cleans_before_return(tmp_path):
    with prepared(tmp_path, data.range(1)) as execution:
        run, store = execution._action.context, execution.services.store
        run._local_reclamation_observation = None
        before = run.journal.storage_usage()
        result = local_reclamation_proof(execution._action, execution.services.hosts[0],
            store=store, bounds=execution._bounds, deadline_ms=2000)
        assert result == store.reclamation_binding
        assert run.journal.storage_usage() == before
        assert not tuple((run.directory / 'scratch').glob('.reclamation-*'))
        with pytest.raises(TypeError):
            store.reclamation_binding['root_identity']['semantics']['coherent_flock'] = False
        # A local operation can never attest an unprobed other host/provider.
        other = replace(execution.services.hosts[0], host_id='other')
        assert local_reclamation_proof(execution._action, other, store=store,
                                      bounds=execution._bounds, deadline_ms=2000) is None


def test_false_lock_observation_has_no_online_capability_and_keeps_original_execution(tmp_path, monkeypatch):
    from demiflow.execution.hosts import reclamation
    monkeypatch.setattr(reclamation, '_observe_lock', lambda *args, **kwargs: {'held': True})
    with prepared(tmp_path, data.range(2).select_columns(['id'])) as execution:
        assert execution.services.store.reclamation_binding is None
        assert all(not host.online_reclamation_domains for host in execution.services.hosts)
        assert not execution._physical.chunk_policies
        assert not tuple((execution._action.context.directory / 'scratch').glob('.reclamation-*'))


def test_probe_deadline_is_a_finite_original_bound(tmp_path):
    with prepared(tmp_path, data.range(1)) as execution:
        run, store = execution._action.context, execution.services.store
        for bad in (True, 0, -1, 2**63):
            with pytest.raises(DataflowError, match='finite positive'):
                local_reclamation_proof(execution._action, execution.services.hosts[0],
                    store=store, bounds=execution._bounds, deadline_ms=bad)


def test_actual_optional_probe_timeout_preserves_real_whole_execution(tmp_path, monkeypatch):
    from demiflow.execution.hosts import reclamation
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.pipeline.execution_config import ExecutionConfig
    original, timed_out = reclamation.local_reclamation_proof, []
    def short_original_deadline(*args, **kwargs):
        try:
            return original(*args, **dict(kwargs, deadline_ms=1))
        except DataflowError as error:
            assert error.code == 'DEADLINE_EXCEEDED'
            timed_out.append(True)
            raise
    monkeypatch.setattr(reclamation, 'local_reclamation_proof', short_original_deadline)
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(worker_mode='thread')) as run:
        assert data.range(3).take_all(max_rows=3, max_bytes=65536) == [{'id': 0}, {'id': 1}, {'id': 2}]
        assert run.journal.source_binding(identity(['artifact-reclamation-binding-v1', 'local'])) is None
    assert timed_out == [True]
