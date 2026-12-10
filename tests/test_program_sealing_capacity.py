"""Sealing owns real scratch and publication in the same run budget."""
from dataclasses import replace

import cloudpickle
import time
import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from demiflow.execution.seal import program_pickle
from demiflow.execution.storage.scratch import KernelScratch
from test_runtime_v3_artifact_accounting import store_fixture


def consumed(run):
    with run.journal._connection() as db:
        row = db.execute("SELECT consumed FROM runtime_budgets WHERE name='artifact_staging_bytes'").fetchone()
        return 0 if row is None else row[0]


def test_program_staging_counts_both_physical_copies_and_bounds_io(tmp_path, monkeypatch):
    with store_fixture(tmp_path, ceiling=512 * 1024) as (run, store, port):
        original_files = store.open_file_slots
        payload = b'x' * (128 * 1024 + 7)
        bounds = replace(store._bounds, max_resident_bytes=8192)
        writes, coexistence = [], []
        append = KernelScratch.append
        apply = port.artifact

        def observed_append(scratch, raw):
            writes.append(len(raw))
            return append(scratch, raw)

        def observed_artifact(command):
            result = apply(command)
            pending = list((store.root / store.store_id / 'staging').glob('.pending-*'))
            if len(pending) == 2:
                physical = sum(path.stat().st_size for path in pending)
                assert consumed(run) >= physical
                coexistence.append((consumed(run), physical))
            return result

        monkeypatch.setattr(KernelScratch, 'append', observed_append)
        monkeypatch.setattr(port, 'artifact', observed_artifact)
        proof = {}
        ref = program_pickle.stage_payload(payload, store=store, media_type='application/x-program', bounds=bounds, proof=proof)
        assert writes and max(writes) <= 8192 and sum(writes) == ref.size_bytes
        assert coexistence and max(total for total, _ in coexistence) >= 2 * ref.size_bytes
        assert consumed(run) == ref.size_bytes
        assert program_pickle.load_private_payload(store, ref,
            loading_bytes=store._bounds.max_resident_bytes,
            deadline=time.monotonic() + store._bounds.timeout_ms / 1000, proof=proof) == payload
        assert store.open_file_slots == original_files
        assert not list((store.root / store.store_id / 'staging').iterdir())


def test_program_cannot_publish_when_two_copies_exceed_original_run_budget(tmp_path):
    with store_fixture(tmp_path, ceiling=100 * 1024) as (run, store, port):
        original_files = store.open_file_slots
        # One copy fits; scratch + immutable publication must be admitted
        # together. allow_live cannot turn this capacity refusal into success.
        payload = b'x' * (70 * 1024)
        with pytest.raises(RecoveryContractError, match='budget exhausted'):
            program_pickle.stage_payload(payload, store=store, media_type='application/x-program',
                bounds=store._bounds, allow_live=True)
        assert consumed(run) == 0
        assert store.open_file_slots == original_files
        assert not list((store.root / store.store_id / 'staging').iterdir())
        assert not list((store.root / store.store_id / 'objects').iterdir())


@pytest.mark.parametrize('error', [OSError('disk full'), MemoryError('allocation refused'),
    DataflowError('BUDGET_EXCEEDED', 'original write grant exhausted')])
def test_physical_serialization_failure_does_not_become_live_program(tmp_path, monkeypatch, error):
    with store_fixture(tmp_path) as (run, store, port):
        original_files = store.open_file_slots
        write_at = KernelScratch.write_at
        def fail_after_partial_write(scratch, offset, raw):
            write_at(scratch, offset, raw)
            assert scratch.size and consumed(run) > 0
            raise error
        monkeypatch.setattr(KernelScratch, 'write_at', fail_after_partial_write)
        with pytest.raises(type(error)) as caught:
            program_pickle.stage_payload(b'program', store=store, media_type='application/x-program',
                bounds=store._bounds, allow_live=True)
        assert caught.value is error
        assert consumed(run) == 0 and store.open_file_slots == original_files
        assert not list((store.root / store.store_id / 'staging').iterdir())


def test_unsupported_live_handle_closes_original_scratch(tmp_path):
    import threading
    with store_fixture(tmp_path) as (run, store, port):
        original_files = store.open_file_slots
        result = program_pickle.stage_payload(threading.Lock(), store=store,
            media_type='application/x-program', bounds=store._bounds, allow_live=True)
        assert result is None
        assert consumed(run) == 0 and store.open_file_slots == original_files
        assert not list((store.root / store.store_id / 'staging').iterdir())


def _constants_graph(port, store):
    from demiflow import data
    from demiflow.execution.executors.dataflow_api import make_action_request
    from demiflow.planning.dataflow_compile import lower_action
    from demiflow.execution.contracts.dataflow_codec import compute_graph_digest
    dataset = data.from_items([])
    request = make_action_request(dataset._executor, dataset._source, dataset._plan,
                                  kind='take', arguments={'limit': 1})
    graph = lower_action(request, bounds=store._bounds).graph
    node = graph.nodes[0]
    node = replace(node, kernel=replace(node.kernel, configuration={**node.kernel.configuration, 'seed': None}))
    graph = replace(graph, nodes=(node, *graph.nodes[1:]))
    return request.action, replace(graph, dag_id=compute_graph_digest(graph)), node.occurrence_id


def test_constants_are_bound_once_and_keep_original_seed(tmp_path, monkeypatch):
    from demiflow.execution.seal import plan
    with store_fixture(tmp_path) as (run, store, port):
        action, graph, occurrence = _constants_graph(port, store)
        ref = plan.resolve_execution_constants(graph, action=action, store=store, bounds=store._bounds,
            column_bindings={occurrence: {'resolved_columns': ['x']}})
        original = plan.read_execution_constants(ref, store=store, bounds=store._bounds)
        assert type(original['constants'][occurrence]['seed']) is int
        assert original['constants'][occurrence]['resolved_columns'] == ['x']
        def never_regenerate(*args):
            raise AssertionError('resuming constants must not regenerate seed')
        monkeypatch.setattr(plan.secrets, 'randbelow', never_regenerate)
        before = consumed(run)
        assert plan.resolve_execution_constants(graph, action=action, store=store, bounds=store._bounds) == ref
        assert consumed(run) == before
        assert plan.read_execution_constants(ref, store=store, bounds=store._bounds) == original


@pytest.mark.parametrize('wrong', ['action_id', 'dag_id', 'membership', 'schema', 'dag_shape', 'occurrence_shape'])
def test_bound_constants_are_verified_before_reuse(tmp_path, wrong, monkeypatch):
    from demiflow.execution.seal import plan
    from demiflow.execution.contracts.recovery_contract import document, identity
    from demiflow.execution.contracts.dataflow_codec import artifact_reference_fields
    with store_fixture(tmp_path) as (run, store, port):
        action, graph, occurrence = _constants_graph(port, store)
        value = dict(schema=plan.CONSTANTS_SCHEMA, action_id=action.action_id,
                     dag_id=graph.dag_id, constants={occurrence: {'seed': 7}})
        if wrong == 'membership':
            value['constants'] = {identity('foreign occurrence'): {'seed': 7}}
        elif wrong == 'schema':
            value['schema'] = 'unsupported'
        elif wrong == 'dag_shape':
            value['dag_id'] = 'not-a-graph-digest'
        elif wrong == 'occurrence_shape':
            value['constants'] = {'not-an-occurrence-digest': {'seed': 7}}
        else:
            value[wrong] = identity('foreign identity')
        raw = document(value)
        ref = store.put([raw], max_bytes=len(raw), media_type=plan.CONSTANTS_MEDIA)
        run.journal.bind_source(run.fence, action.action_id + plan._CONSTANTS_KEY, artifact_reference_fields(ref))
        def never_regenerate(*args):
            raise AssertionError('invalid original constants must not be regenerated')
        monkeypatch.setattr(plan.secrets, 'randbelow', never_regenerate)
        with pytest.raises(DataflowError) as caught:
            plan.resolve_execution_constants(graph, action=action, store=store, bounds=store._bounds)
        assert caught.value.code == ('INVALID_CONTRACT' if wrong in {'schema', 'dag_shape', 'occurrence_shape'} else 'CORRUPT_ARTIFACT')
        assert run.journal.source_binding(action.action_id + plan._CONSTANTS_KEY) == artifact_reference_fields(ref)


@pytest.mark.parametrize('kind', ['foreign', 'seed', 'duplicate'])
def test_constant_declarations_cannot_replace_original_fields(tmp_path, monkeypatch, kind):
    from demiflow.execution.seal import plan
    from demiflow.execution.contracts.recovery_contract import identity
    with store_fixture(tmp_path) as (run, store, port):
        action, graph, occurrence = _constants_graph(port, store)
        binding = {occurrence: {'resolved_columns': ['x']}}
        if kind == 'foreign':
            binding = {identity('foreign occurrence'): {'resolved_columns': ['x']}}
        elif kind == 'seed':
            binding = {occurrence: {'seed': 0}}
        else:
            monkeypatch.setattr(plan, 'service_constants', lambda *args, **kwargs: binding)
        before = consumed(run)
        with pytest.raises(DataflowError, match='binding'):
            plan.resolve_execution_constants(graph, action=action, store=store, bounds=store._bounds,
                column_bindings=binding)
        assert consumed(run) == before
        assert run.journal.source_binding(action.action_id + plan._CONSTANTS_KEY) is None


def test_constants_writer_and_reader_share_smallest_document_limit(tmp_path):
    from demiflow.execution.seal import plan
    with store_fixture(tmp_path) as (run, store, port):
        action, graph, occurrence = _constants_graph(port, store)
        bounds = replace(store._bounds, max_control_bytes=4096, max_state_bytes=512)
        before = consumed(run)
        with pytest.raises(RecoveryContractError):
            plan.resolve_execution_constants(graph, action=action, store=store, bounds=bounds,
                column_bindings={occurrence: {'resolved_columns': ['x' * 1024]}})
        assert consumed(run) == before
        assert run.journal.source_binding(action.action_id + plan._CONSTANTS_KEY) is None
        ref = plan.resolve_execution_constants(graph, action=action, store=store, bounds=store._bounds,
            column_bindings={occurrence: {'resolved_columns': ['x' * 1024]}})
        with pytest.raises(DataflowError, match='size|bound|budget|limit'):
            plan.read_execution_constants(ref, store=store, bounds=bounds)


@pytest.mark.parametrize('fault', [None, 'kind', 'occurrence', 'media', 'missing_payload', 'live_payload'])
def test_passive_program_requirement_verifies_manifest_without_executing_payload(tmp_path, fault):
    from demiflow.execution.seal import plan
    from demiflow.execution.contracts.recovery_contract import document, identity
    from demiflow.execution.contracts.dataflow_codec import artifact_reference_fields
    marker = tmp_path / 'payload-executed'
    class Effect:
        def __reduce__(self):
            return eval, (f"open({str(marker)!r}, 'w').write('executed')",)
    with store_fixture(tmp_path) as (_, store, _):
        raw = cloudpickle.dumps(Effect())
        payload = store.put([raw], max_bytes=len(raw), media_type=plan.PAYLOAD_MEDIA)
        pin = {'source': 'sealed-test-program'}
        manifest = dict(schema=plan.PROGRAM_SCHEMA, kind='callable', occurrence_id=identity('original'),
            code_identity=pin, payload_ref=artifact_reference_fields(payload))
        from demiflow.execution.seal.loading import manifest_loading
        manifest['loading'] = manifest_loading(manifest, {})
        if fault == 'kind': manifest['kind'] = 'unknown'
        if fault == 'occurrence': manifest['occurrence_id'] = 'foreign'
        if fault == 'media': manifest['payload_ref']['media_type'] = 'application/unknown'
        if fault == 'missing_payload': del manifest['payload_ref']
        if fault == 'live_payload': manifest['thread_attempt'] = {}
        encoded = document(manifest)
        ref = store.put([encoded], max_bytes=len(encoded), media_type=plan.PROGRAM_MEDIA)
        if fault is None:
            assert plan.program_load_scratch_bytes(ref, expected_pin=pin, store=store, bounds=store._bounds) == len(raw)
        else:
            with pytest.raises(DataflowError):
                plan.program_load_scratch_bytes(ref, expected_pin=pin, store=store, bounds=store._bounds)
        assert not marker.exists()


@pytest.mark.parametrize('native', [False, True])
def test_sink_program_delegation_preserves_original_sealed_identity(tmp_path, monkeypatch, native):
    from demiflow.data.datasink import Datasink
    from demiflow.lance.model import LanceWriteSpec
    from demiflow.execution.outputs.lance_sink import LanceSink
    from demiflow.execution.seal.plan import _base_code_identity_from_value
    from demiflow.execution.seal.program_identity import describe
    from demiflow.execution.seal.business_sources import stable_code_identity
    from demiflow.execution.contracts.recovery_contract import document, identity

    def forbidden(*args, **kwargs):
        pytest.fail('program identity cannot construct or start a target adapter')

    class Target(Datasink):
        def recovery_identity(self):
            return {'target': 'original', 'version': 3}
        on_write_start = prepare = commit = inspect = forbidden

    monkeypatch.setattr(LanceSink, '__init__', forbidden)
    target = LanceWriteSpec(str(tmp_path / 'absent.lance'), mode='create') if native else Target()
    # These are the original persisted code-pin fields, before module 12 took
    # ownership of their description. Do not compute the expected pin through
    # the new adapter: doing that would conceal a historical format change.
    expected = ({'sink': 'demiflow.lance.spec', 'declaration': target.to_dict()} if native else
                {'sink': stable_code_identity(describe(Target)),
                 'declaration': {'target': 'original', 'version': 3}})
    actual = _base_code_identity_from_value('sink', target)
    assert document(actual) == document(expected)
    assert identity(actual) == identity(expected)
    assert not (tmp_path / 'absent.lance').exists()
