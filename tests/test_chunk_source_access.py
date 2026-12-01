"""Actual source access facts reach original split, placement and assignment."""
from dataclasses import replace

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow import SourceSnapshot, WorkerLease
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.hosts.configuration import source_access_domains
from demiflow.planning.dataflow_chunks import _compile_chunk_candidate
from test_checkpoint_work_window import prepared
from test_chunk_physical_candidate import LIMITS
from demiflow.execution.hosts.capacity import local_capacity_domain
from test_host_domain_proofs import declaration


@pytest.fixture(autouse=True)
def explicit_provider(tmp_path):
    with local_capacity_domain(str(tmp_path / 'capacity'), store_capabilities=declaration(tmp_path)):
        yield


def test_real_range_facts_produce_candidate_without_declaring_host_capabilities(tmp_path):
    with prepared(tmp_path, data.range(8).select_columns(['id']), limits=LIMITS,
                  options={'default_partitions': 1}) as execution:
        graph, physical = execution._graph, execution._physical
        domains = execution._source_access_domains
        assert set(domains) == set(graph.sources)
        assert all(split.required_domain == domains[split.source_id] for split in physical.splits)
        assert all(set(domains.values()) <= set(host.source_domains) for host in execution.services.hosts)
        assert all(host.online_reclamation_domains == (physical.policy.store_id,)
                   for host in execution.services.hosts)
        candidate = _compile_chunk_candidate(graph, physical, hosts=execution.services.hosts,
                                            source_domains=domains)
        assert candidate is not physical and not physical.chunk_policies
        chunk, = candidate.chunk_policies.values()
        assert chunk.handoff_mode == 'memory_incremental'
        # The access domain is deployment capability, not count/version/host-list identity.
        changed = replace(physical.sources[0], immutable_identity={'kind': 'RangeSource', 'count': 99})
        _, other = source_access_domains(execution.services.hosts, (changed,), store=execution.services.store,
                                         bounds=physical.bounds, deadline_ms=1000)
        assert other == domains


def test_real_assignment_and_original_scheduler_require_same_host_fact(tmp_path):
    with prepared(tmp_path, data.range(8).select_columns(['id']), limits=LIMITS,
                  options={'default_partitions': 1}) as execution:
        graph, physical = execution._graph, execution._physical
        source = next(stage for stage in physical.stages if graph.sources[0] in stage.occurrences)
        downstream = next(stage for stage in physical.stages if not set(graph.sources) & set(stage.occurrences))
        actual = execution.services.hosts[0]
        lease = WorkerLease('lease', 'boot', source.stage_id, source.partitions, actual.host_id,
                            'endpoint', execution._sealed.code_pin_ref, 2**62)
        assignment = execution._assignment(lease, source)
        assert assignment.source_splits and assignment.schema == 'demiflow.dataflow_assignment.v8'
        missing = replace(actual, source_domains=())
        execution._services = replace(execution.services, hosts=(missing,))
        execution._scheduler._hosts = (missing,)
        with pytest.raises(DataflowError, match='actual host access'):
            execution._assignment(lease, source)
        with pytest.raises(DataflowError, match='No verified host'):
            execution._scheduler._place_demands(((source.stage_id, source.profile, 'a'*64, source.resident_bytes),))
        assert execution._scheduler._place_demands(((downstream.stage_id, downstream.profile,
                  'b'*64, downstream.resident_bytes),)) == {'b'*64: actual.host_id}


def test_literal_access_requires_probed_artifact_domain_but_does_not_run_reader(tmp_path):
    with prepared(tmp_path, data.from_items([{'id': 1}]).select_columns(['id']),
                  options={'default_partitions': 1}) as execution:
        physical = execution._physical
        assert execution._source_access_domains
        hosts = tuple(replace(host, store_domains=(), source_domains=(), online_reclamation_domains=()) for host in execution.services.hosts)
        with pytest.raises(DataflowError, match='No original host'):
            source_access_domains(hosts, physical.sources, store=execution.services.store,
                                  bounds=physical.bounds, deadline_ms=1000)
        foreign = replace(physical.sources[0], kind='sql')
        with pytest.raises(DataflowError, match='original deployment access binding'):
            source_access_domains(execution.services.hosts, (foreign,), store=execution.services.store,
                                  bounds=physical.bounds, deadline_ms=1000)
        for bad in (True, 0, -1, 2**63):
            with pytest.raises(DataflowError, match='finite positive'):
                source_access_domains(execution.services.hosts, physical.sources, store=execution.services.store,
                                      bounds=physical.bounds, deadline_ms=bad)


def test_unknown_source_keeps_existing_whole_and_has_no_new_access_fact(tmp_path):
    with prepared(tmp_path, data.from_iter(lambda: iter([{'id': 1}])).select_columns(['id'])) as execution:
        assert execution._source_access_domains is None
        assert not execution._physical.chunk_policies
        assert all(not host.source_domains for host in execution.services.hosts)
