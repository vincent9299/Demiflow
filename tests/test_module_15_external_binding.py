"""Actual challenge publication and host proof precede original domain facts."""
from dataclasses import asdict, replace

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow import ExternalContent, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.hosts.configuration import verify_external_content_domain
from demiflow.execution.journal.artifact_domains import worker_external_binding, _source
from demiflow.execution.journal.control_decode import ControlDecode
from demiflow.execution.scheduler.control_budget import ControlBudget
from demiflow.execution.storage.owned_content import publish_external_challenge
from test_module_14_runtime_fixture import prepared
from test_module_15_external_challenge import external_reader, original


def test_original_publication_and_actual_host_proof_bind_only_sealed_occurrences(tmp_path):
    root = tmp_path / 'provider'
    root.mkdir()
    reader = external_reader(root)
    with prepared(tmp_path, data.range(1).map(reader).map(external_reader(root)),
                  options={'max_active_workers': 1, 'fusion': True}) as ex:
        journal, fence, args = ex._action.context.journal, ex._action.context.fence, original(ex)
        nodes = [n for n in ex._graph.nodes if n.kernel.configuration.get('external_content_stores')]
        assert len(nodes) == 2
        deadline = ex._preparation_deadline
        with publish_external_challenge(ex._action, occurrence_id=args['occurrence_id'],
                declaration=args['declaration'], store=ex._store, bounds=ex._bounds, deadline=deadline) as (challenge, observed):
            host = ex.services.hosts[0]
            proof = verify_external_content_domain(host, declaration=args['declaration'],
                challenge_ref=challenge, store=ex._store, bounds=ex._bounds,
                deadline=deadline, provider=ex.services.resources.provider)
            assert proof.namespace_digest == observed['namespace_digest']
            with pytest.raises(DataflowError, match='settled actual publication'):
                journal.register_external_content_binding(fence, **args,
                    challenge_ref=challenge, proof=replace(proof, namespace_digest='f' * 64))
            for node in nodes:
                journal.register_external_content_binding(fence, **(args | {'occurrence_id': node.occurrence_id}),
                                                          challenge_ref=challenge, proof=proof)
            journal.register_external_content_binding(fence, **args, challenge_ref=challenge, proof=proof)
        reference = ExternalContent('external_content', 'local_sha256_v1', proof.store_id,
                                    asdict(challenge), 32, proof, 'provider_persistent')
        before = journal.path.read_bytes()
        binding = journal.external_content_binding(reference, bounds=ex._bounds)
        assert binding['occurrence_id'] == nodes[0].occurrence_id
        assert binding['challenge_ref'] == asdict(challenge)
        budget = ControlBudget(capacity_bytes=4 << 20, completion_bytes=1 << 20)
        hold = budget.acquire(('external-query',), 4096, lane='control')
        try:
            port = ControlDecode(hold)
            for node in nodes:
                value = worker_external_binding(journal, action_id=args['action_id'],
                    occurrence_id=node.occurrence_id, host_id=host.host_id, provider=reference.provider,
                    store_identity=thaw_json(args['declaration']['store_identity']),
                    bounds=ex._bounds, memory_admission=port)
                assert value['proof'] == asdict(proof)
            with pytest.raises(DataflowError, match='original occurrence and admitted host'):
                worker_external_binding(journal, action_id=args['action_id'],
                    occurrence_id=args['occurrence_id'], host_id='foreign-host', provider=reference.provider,
                    store_identity=thaw_json(args['declaration']['store_identity']),
                    bounds=ex._bounds, memory_admission=port)
        finally:
            hold.release()
        assert journal.path.read_bytes() == before
        with pytest.raises(DataflowError, match='Missing registered original external binding'):
            journal.external_content_binding(replace(reference, domain=replace(proof, host_id='foreign-host')),
                                             bounds=ex._bounds)
        with pytest.raises(DataflowError, match='No original external challenge'):
            journal.settle_external_challenge(fence, operation_id=binding['operation_id'], bounds=ex._bounds)


def test_native_fact_raw_text_cannot_escape_original_control_room(tmp_path):
    from test_module_15_typed_closures import stored
    with stored(tmp_path) as (journal, _, bounds):
        journal.bind_source('fence', 'bounded-original-fact', {'value': 'x' * 8000})
        budget = ControlBudget(capacity_bytes=8192, completion_bytes=1024)
        hold = budget.acquire(('external-query',), 4096, lane='control')
        statements = []
        try:
            with journal._connection() as db:
                db.set_trace_callback(statements.append)
                with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
                    _source(db, 'bounded-original-fact', 65536, memory_admission=ControlDecode(hold))
            assert not any('THEN document' in text for text in statements)
        finally:
            hold.release()


def test_write_publication_query_requires_original_child_target_and_actual_driver(tmp_path):
    from demiflow.collect.document_library import DocumentLibrary
    from demiflow.collect.document_library_target import DocumentLibraryTarget
    from demiflow.execution.outputs.sinks import write_external_content_declarations
    from demiflow.execution.hosts.configuration import verify_external_publication_domain
    from test_module_15_external_challenge import sealed_before_external_publication
    target = DocumentLibraryTarget(DocumentLibrary(tmp_path / 'index', tmp_path / 'objects'), 'request',
                                   max_bytes=4096, max_document_bytes=4096, max_receipt_bytes=4096, index_cache_mb=1)
    (tmp_path / 'objects').mkdir()
    dataset = data.from_items([{'value': 1}]).write(target, mode='append')
    with sealed_before_external_publication(tmp_path, dataset) as ex:
        node = next(node for node in ex._graph.nodes if node.kernel.kind == 'WriteOp')
        declaration, = write_external_content_declarations(node.kernel)
        run = ex._action.context
        args = dict(action_id=ex._action.action_id, occurrence_id=node.occurrence_id,
                    declaration=declaration, bounds=ex._bounds)
        with publish_external_challenge(ex._action, occurrence_id=node.occurrence_id,
                declaration=declaration, store=ex._store, bounds=ex._bounds,
                deadline=ex._preparation_deadline) as (challenge, observed):
            proof = verify_external_publication_domain(declaration=declaration, challenge_ref=challenge,
                store=ex._store, bounds=ex._bounds, deadline=ex._preparation_deadline,
                provider=ex.services.resources.provider)
            assert proof.namespace_digest == observed['namespace_digest']
            run.journal.register_external_content_binding(run.fence, **args,
                                                          challenge_ref=challenge, proof=proof)
        scope_declaration = dict(schema='demiflow.write.v1', node_id=node.occurrence_id,
            sink_id=node.occurrence_id, target=thaw_json(node.kernel.configuration['target']), no_effect=None)
        run.journal.bind_commit_scope(run.fence, 'original-child', ex._action.action_id, scope_declaration)
        query = dict(parent_action_id=ex._action.action_id, scope_action_id='original-child',
            occurrence_id=node.occurrence_id, target_identity=scope_declaration['target'],
            provider=declaration['provider'], store_identity=thaw_json(declaration['store_identity']),
            host_id=proof.host_id, bounds=ex._bounds)
        before = run.journal.path.read_bytes()
        result = run.journal.external_publication_binding(run.fence, **query)
        assert result['proof'] == asdict(proof)
        assert run.journal.path.read_bytes() == before
        with pytest.raises(TypeError):
            result['proof']['host_id'] = 'foreign'
        for change in ({'host_id': 'foreign'}, {'scope_action_id': ex._action.action_id},
                       {'target_identity': {**scope_declaration['target'], 'request': 'foreign'}}):
            with pytest.raises(DataflowError):
                run.journal.external_publication_binding(run.fence, **(query | change))
