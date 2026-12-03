"""Original phase scenarios with the current independently admitted control plane."""
from dataclasses import replace
from contextlib import contextmanager
from contextvars import ContextVar

from _publication_window_fixtures import execution_bytes_for
from runtime_v3_resource_scenarios import observe_execution

_CUTS = ContextVar('phase_test_observed_cuts', default=None)


def phase_states(run, facts):
    """Inspect ACK-time bytes before normal GC, without retaining engine roots."""
    observed = _CUTS.get()
    return [observed[str(run.directory), fact['commit_id']] for fact in facts]


def run_limits(original, *, provider='local'):
    """Fund actual control owners; retain every declared business/time bound."""
    return {**original, 'memory_bytes': execution_bytes_for(provider)}


@contextmanager
def phase_contract(monkeypatch, *, provider='local', fused=False, finite_phases=False, incremental_prefix=False, proof_path=None):
    """Seal the intended topology, then observe real placement and grants."""
    from demiflow.execution.action_driver import services
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.storage.state_artifacts import StateArtifacts
    from demiflow.execution.contracts.dataflow_codec import decode_wire_document
    from demiflow.execution.contracts.checkpoint import cut_json, contribution_json, cursor_json
    resolve = services.resolve_action_runtime
    published = DataflowExecution._finish_publication
    cuts = {}

    def observe_ack(execution, image):
        run = execution._action.context
        fact = run.journal.execution_commit(image.commit_id)
        assert fact['status'] == 'acked'
        carrier = StateArtifacts(run).read(fact['prepared']['state']['dataflow-cut-v3'])
        original = decode_wire_document(carrier['image'], type_name='RecoveryImage', bounds=execution._physical.bounds)
        assert original == image and len(cuts) < 128
        cuts[str(run.directory), image.commit_id] = {
            'image': original, 'cut': cut_json(original.cut, bounds=execution._physical.bounds),
            'contributions': [contribution_json(c, bounds=execution._physical.bounds)
                              for c in original.contributions],
            'dataflow.sources.v3': [cursor_json(c) for c in original.source_vector],
            'residency': carrier['residency'],
        }
        return published(execution, image)

    def policy(request):
        actual, bounds = resolve(request)
        return replace(actual, fusion=fused), bounds

    if incremental_prefix:
        # Seal only the historical source+Limit cohort with the original 04
        # fusion function. Its summed profiles still undergo normal validation,
        # placement and admission; no actual worker grant is rewritten.
        from demiflow.planning import dataflow_single_worker
        fuse = dataflow_single_worker.fuse_single_worker_dag
        def prefix(graph, stages, **kwargs):
            nodes = {node.occurrence_id: node for node in graph.nodes}
            assert len(stages) == 5 and nodes[stages[0].occurrences[0]].kind == 'source'
            assert [nodes[stage.occurrences[0]].kernel.kind for stage in stages[1:4]] == [
                'LimitOp', 'SortOp', 'SortOp']
            cohort = fuse(graph, stages[:2], **kwargs)
            assert len(cohort) == 1 and len(cohort[0].occurrences) == 2
            return cohort + stages[2:]
        monkeypatch.setattr(dataflow_single_worker, 'fuse_single_worker_dag', prefix)
    elif finite_phases:
        # Keep finite producer phases observable; only disable the optional
        # whole-DAG co-location shortcut. Original finite suffix fusion, sealed
        # profiles, placement, admission and real grants remain authoritative.
        from demiflow.planning import dataflow_single_worker
        monkeypatch.setattr(dataflow_single_worker, 'fuse_single_worker_dag',
                            lambda graph, stages, **kwargs: stages)
    monkeypatch.setattr(services, 'resolve_action_runtime', policy)
    monkeypatch.setattr(DataflowExecution, '_finish_publication', observe_ack)
    token = _CUTS.set(cuts)
    try:
        with observe_execution(workers=1, memory_bytes=execution_bytes_for(provider)) as observed:
            yield observed
    finally:
        _CUTS.reset(token)
    for entry in observed['plans']:
        physical = entry['physical']
        assert physical['policy']['max_active_workers'] == 1
        assert all(len(group) == 1 for group in physical['residency']['simultaneous_groups'])
        assert physical['bounds']['max_resident_bytes'] == execution_bytes_for(provider)
    if proof_path is not None:
        import json
        proof_path.write_text(json.dumps(observed, default=str, indent=2))
    if observed['launches']:
        assert observed['charged_peak']['workers'] == 1
        assert observed['charged_peak']['memory_bytes'] <= execution_bytes_for(provider)
