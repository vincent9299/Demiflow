"""Image domain admission over real artifacts, scratch and object publication."""
from contextlib import contextmanager
from dataclasses import asdict, replace
import json
from types import MappingProxyType

import pytest

from demiflow.data.plan import CallableSpec
from demiflow.execution.contracts.dataflow import GraphNode, NativeJournalCommand, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity, RecoveryContractError
from demiflow.execution.operator_bindings.dataflow_model_factory import PromptFactory, RoutedPromptFactory
from demiflow.execution.operator_bindings.dataflow_model_media import (
    ImageCommandHandler, declaration_driver_workspace, image_binding_workspace_bound,
    image_operation_workspace,
)
from demiflow.execution.outputs.object_sink import ObjectSink, bind_object_outputs
from demiflow.execution.outputs.block_sink import BlockSink
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.storage.objects import RunArtifactStore
from demiflow.execution.storage.staging import DriverArtifactPort
from demiflow.execution.storage.temporary_bytes import owned_temporary_bytes
from demiflow.objects import ObjectRef
from demiflow.operator_llm.declaration import PromptCallSpec
from demiflow.operator_llm.parser import parse_prompt_pack
from demiflow.planning.dataflow_models import build_model_factory
from demiflow.planning.dataflow_policy import resolve_runtime_policy

from image_http_fixture import definition, json_definition, picture
from test_object_participant import context


def image_declaration(root, *, size=4096, private=False):
    pack = parse_prompt_pack(json.dumps(definition('http://127.0.0.1:1/v1')))
    options = {'object_store': str(root), 'timeout_s': 2,
               'limits': {'max_image_bytes': size, 'max_pixels': 64}}
    if private:
        options['sqlite_journal'] = {'directory': str(root / 'private')}
    operation = PromptCallSpec('generate', pack, {'instruction': 'instruction'},
                                output='image', options=options, max_requests=2)
    return CallableSpec.create(PromptFactory, fn_constructor_args=(operation, {}))


def node_for(declaration, bounds):
    kernel = build_model_factory(declaration.constructor_args[0], program_ref=None, bounds=bounds)
    return GraphNode(identity('image-occurrence'), identity('image-semantic'), 'transform',
                     kernel, None, '0')


def seal_original_store(action, store, bounds):
    """Real 06 seal for this component's artifact and owned-content identity."""
    from test_runtime_v3_d import make_graph, make_physical
    from demiflow.execution.contracts.dataflow_codec import compute_graph_digest, compute_physical_digest
    from demiflow.execution.seal.plan import seal_dataflow
    graph = make_graph(action.action_id, kinds=('terminal',))
    graph = replace(graph, nodes=(replace(graph.nodes[0], kernel=replace(
        graph.nodes[0].kernel, kind='take_all')),), sources=())
    graph = replace(graph, dag_id=compute_graph_digest(graph))
    physical = make_physical(action.action_id, graph, store, partitions=('p0',), bounds=bounds)
    physical = replace(physical, schema='demiflow.physical_dataflow.v5',
                       policy=replace(physical.policy, store_id=store.store_id))
    physical = replace(physical, plan_id=compute_physical_digest(physical))
    seal_dataflow(action, graph, physical, store=store)


@contextmanager
def image_fixture(tmp_path, *, grant='exact'):
    with RunContext.start(tmp_path / 'run') as run:
        with run.action({'kind': 'materialize', 'source': {'fixture': 'image-domain'}}) as action:
            policy, bounds = resolve_runtime_policy({}, run.limits, provider='local')
            port = DriverArtifactPort(action, bounds=bounds)
            store = RunArtifactStore(root=run.directory / '.dataflow-store',
                                     store_id=policy.store_id, journal=port, bounds=bounds)
            try:
                seal_original_store(action, store, bounds)
                declaration = image_declaration(tmp_path / 'objects')
                node = node_for(declaration, bounds)
                raw = picture()
                ref = store.put(iter((raw,)), max_bytes=4096, media_type='application/octet-stream')
                events = []
                active = []

                @contextmanager
                def workspace(size):
                    # Controlled implementation of the approved owner port.
                    # Actual 07/15 lane admission is verified by its own owner.
                    events.append(('grant', size))
                    active.append(size)
                    try:
                        yield size if grant == 'exact' else grant
                    finally:
                        events.append(('release', size))
                        active.pop()

                def read(ref, *, max_bytes):
                    assert active
                    events.append(('read', ref.size_bytes))
                    return store.read(ref, max_bytes=max_bytes)

                def temporary(raw, **limits):
                    assert active
                    events.append(('scratch', len(raw)))
                    return owned_temporary_bytes(run, raw, **limits)

                def reserve(maximum, byte_limit, node_id):
                    run.reserve('output_admission_bytes', maximum * byte_limit,
                                reservation_id='images-' + identity(node_id),
                                ceiling=run.limits['max_output_bytes'])
                    run.reserve('image_scratch_admission_bytes', maximum * (3 * byte_limit + 65536) + 1024,
                                reservation_id='images-' + identity(node_id),
                                ceiling=run.limits['max_scratch_bytes'])
                    run.journal.storage_usage()

                sinks = {'output': BlockSink(action, 'rows')}
                def bind(specs, watermark):
                    outputs = bind_object_outputs(action, sinks, specs, watermark, store=store, bounds=bounds)
                    def writer(publish):
                        def received(value):
                            assert active
                            events.append(('publish', len(value)))
                            return publish(value)
                        return received
                    return {root: writer(publish) for root, publish in outputs.items()}
                args = dict(bounds=bounds, limits=MappingProxyType({'max_requests': 2}),
                    read_artifact=read, temporary_bytes=temporary,
                    persist_received=run.persist_admitted_effect, bind_object_outputs=bind,
                    reserve_storage=reserve, effect_watermark=lambda: 1,
                    driver_operation_workspace=workspace)
                handler = ImageCommandHandler((node,), **args)
                command = NativeJournalCommand(identity('image-command'), 'stage_image', action.action_id,
                    node.occurrence_id, 'image-key', ref, None, None, {})
                yield dict(run=run, action=action, bounds=bounds, declaration=declaration,
                    store=store, node=node, ref=ref, raw=raw, events=events, active=active, handler=handler,
                    command=command, request={'image_ref': asdict(ref)}, args=args, sinks=sinks)
                handler.close()
                action.complete({'fixture': True})
            finally:
                store.close()


def test_passive_workspace_covers_every_original_private_and_routed_child(tmp_path, monkeypatch):
    with RunContext.start(tmp_path / 'run') as run:
        _, bounds = resolve_runtime_policy({}, run.limits, provider='local')
        small = image_declaration(tmp_path / 'small', size=4096)
        private = image_declaration(tmp_path / 'private', size=8192, private=True)
        text = PromptCallSpec('answer', parse_prompt_pack(json.dumps(json_definition('http://127.0.0.1:1/v1'))),
                              {'instruction': 'instruction'}, output='answer', max_requests=1)
        text = CallableSpec.create(PromptFactory, fn_constructor_args=(text, {}))
        routed = CallableSpec.create(RoutedPromptFactory,
            fn_constructor_args=({'small': small, 'private': private, 'text': text},
                                 {'small': 1, 'private': 1, 'text': 1}, 'route', False, 2))
        def forbidden(*args, **kwargs):
            raise AssertionError('passive workspace constructed an actor')
        monkeypatch.setattr(PromptFactory, '__new__', forbidden)
        monkeypatch.setattr(RoutedPromptFactory, '__new__', forbidden)
        decoder = max(64 * 1024**2, min(512 * 1024**2, bounds.max_resident_bytes // 4))
        assert declaration_driver_workspace(text, bounds) == 0
        assert declaration_driver_workspace(CallableSpec.create(str), bounds) == 0
        assert declaration_driver_workspace(private, bounds) == decoder + 3 * 8192 + 1024**2
        assert declaration_driver_workspace(routed, bounds) == declaration_driver_workspace(private, bounds)
        assert declaration_driver_workspace(small, bounds) < declaration_driver_workspace(private, bounds)


def test_passive_workspace_does_not_expand_an_insufficient_original_bound(tmp_path):
    with RunContext.start(tmp_path / 'run') as run:
        _, bounds = resolve_runtime_policy({}, run.limits, provider='local')
        with pytest.raises(RecoveryContractError, match='at least 64 MiB'):
            declaration_driver_workspace(image_declaration(tmp_path / 'objects'),
                replace(bounds, max_resident_bytes=32 * 1024**2))


@pytest.mark.parametrize('grant', [None, True, 64 * 1024**2])
def test_actual_workspace_must_cover_complete_peak_before_read_or_decode(tmp_path, grant):
    with image_fixture(tmp_path, grant=grant) as f:
        with pytest.raises(DataflowError, match='insufficient actual workspace'):
            f['handler'](f['command'], f['request'])
        assert [event[0] for event in f['events']] == ['grant', 'release']
        assert not list((f['run'].directory / 'scratch').glob('**/encoded'))


def test_real_bytes_decoder_and_publication_stay_inside_operation_hold(tmp_path, monkeypatch):
    import demiflow.collect.image_decode as decoder
    with image_fixture(tmp_path) as f:
        original = decoder.decode_image
        decoded = []
        def observed(*args, **kwargs):
            assert f['active']
            decoded.append(args[2]['decode_memory_bytes'])
            return original(*args, **kwargs)
        monkeypatch.setattr(decoder, 'decode_image', observed)
        reply = f['handler'](f['command'], f['request'])
        assert ObjectRef(**reply.value['value']).read(max_bytes=4096) == f['raw']
        assert f['handler'](f['command'], f['request']) == reply
        assert len(decoded) == 1  # Proof saves decode only, never the hold/read/publication.
        assert [event[0] for event in f['events']] == [
            'grant', 'read', 'scratch', 'publish', 'release',
            'grant', 'read', 'publish', 'release']
        assert not f['active'] and not list((f['run'].directory / 'scratch').glob('**/encoded'))
        assert f['handler'].workspace_bound == image_binding_workspace_bound((f['node'],), f['bounds'])


def test_corrupt_original_artifact_cannot_reach_decoder_or_publication(tmp_path):
    with image_fixture(tmp_path) as f:
        path = f['store']._object_path(f['ref'])
        path.write_bytes(b'x' * len(f['raw']))
        try:
            with pytest.raises(DataflowError):
                f['handler'](f['command'], f['request'])
            assert [event[0] for event in f['events']] == ['grant', 'read', 'release']
            assert not f['active']
        finally:
            path.write_bytes(f['raw'])


@pytest.mark.parametrize('raw', [b'not pixels', picture(width=16, height=16)])
def test_actual_bad_or_oversize_pixels_do_not_publish(tmp_path, raw):
    with image_fixture(tmp_path) as f:
        ref = f['store'].put(iter((raw,)), max_bytes=4096, media_type='application/octet-stream')
        with pytest.raises(ValueError):
            f['handler'](f['command'], {'image_ref': asdict(ref)})
        assert [event[0] for event in f['events']] == ['grant', 'read', 'scratch', 'release']
        assert not f['active'] and not list((f['run'].directory / 'scratch').glob('**/encoded'))


def test_stop_after_receipt_still_persists_with_the_same_physical_workspace(tmp_path):
    with image_fixture(tmp_path) as f:
        original = f['args']['read_artifact']
        def stopped():
            raise RecoveryContractError('controlled cooperative stop')
        def received(*args, **kwargs):
            yield from original(*args, **kwargs)
            f['run'].check_stop_callback = stopped
        f['handler']._read_artifact = received
        try:
            reply = f['handler'](f['command'], f['request'])
            assert ObjectRef(**reply.value['value']).read(max_bytes=4096) == f['raw']
            assert [event[0] for event in f['events']] == ['grant', 'read', 'scratch', 'publish', 'release']
        finally:
            f['run'].check_stop_callback = None


@pytest.mark.parametrize('fault', ['node', 'operation', 'extra', 'oversize', 'missing-capability'])
def test_unsealed_or_unbound_requests_do_not_touch_artifacts(tmp_path, fault):
    with image_fixture(tmp_path) as f:
        command, request = f['command'], f['request']
        if fault == 'node':
            command = replace(command, node_id='unknown')
        elif fault == 'operation':
            command = replace(command, operation='lookup')
        elif fault == 'extra':
            request = {**request, 'options': {}}
        elif fault == 'oversize':
            request = {'image_ref': asdict(replace(f['ref'], size_bytes=4097))}
        with pytest.raises(DataflowError):
            if fault == 'missing-capability':
                ImageCommandHandler((f['node'],), **{**f['args'], 'driver_operation_workspace': None})
            else:
                f['handler'](command, request)
        assert f['events'] == []


def test_generic_objects_have_no_implicit_image_budget_and_history_is_readonly(tmp_path):
    with RunContext.start(tmp_path / 'run') as run:
        with run.action({'kind': 'materialize', 'source': {'fixture': 'object-watermark'}}) as action:
            sink = ObjectSink(action, max_object_bytes=4096)
            sink.stage(picture())
            original = run.journal.budget_consumed
            run.journal.budget_consumed = lambda *args: (_ for _ in ()).throw(AssertionError('implicit budget read'))
            prepared = sink.prepare(None, context(run, action, 'plain'))
            assert prepared['image_requests'] == 0
            assert sink.inspect(prepared, context(run, action, 'plain')) is None
            run.journal.budget_consumed = original
            action.complete({'fixture': True})


def test_effect_watermark_is_sealed_at_original_detach_and_prepare_points(tmp_path):
    with RunContext.start(tmp_path / 'run') as run:
        with run.action({'kind': 'materialize', 'source': {'fixture': 'object-watermark'}}) as action:
            values = iter((2, 5))
            sink = ObjectSink(action, max_object_bytes=4096, effect_watermark=lambda: next(values))
            sink.stage(picture())
            detached = sink.detach()
            assert detached.prepare(None, context(run, action, 'first'))['image_requests'] == 2
            assert sink.prepare(None, context(run, action, 'next'))['image_requests'] == 5
            action.complete({'fixture': True})


def test_owned_material_hold_releases_only_after_original_last_owner(tmp_path):
    from demiflow.execution.contracts.dataflow_codec import decode_record_material_reference
    from demiflow.execution.storage.gc import material_closure_members
    from demiflow.execution.contracts.recovery_contract import identity
    with image_fixture(tmp_path) as f:
        reply = f['handler'](f['command'], f['request'])
        material = decode_record_material_reference(thaw_json(reply.value['material_ref']))
        from test_module_15_typed_closures import record_leaf
        ref = record_leaf(f['store'], 'original received image', materials=(material,))
        value = ObjectRef(**reply.value['value'])
        members = material_closure_members(f['run'], f['bounds'], (ref,))
        assert members == (ref,)
        journal, run = f['run'].journal, f['run']
        journal.retain_artifact_closure(run.fence, ref, owner='content-consumer',
            operation_id=identity('content-consumer-retain'), bounds=f['bounds'])
        journal.clean_orphans(run.fence)
        assert value.read(max_bytes=4096) == f['raw']
        journal.release_artifact_closure(run.fence, ref, owner='content-consumer',
            operation_id=identity('content-consumer-release'))
        journal.clean_orphans(run.fence)
        with pytest.raises((FileNotFoundError, ValueError, OSError)):
            value.read(max_bytes=4096)


@pytest.mark.parametrize('damage', ['missing', 'bytes', 'unregistered'])
def test_owned_material_closure_refuses_unproved_content(tmp_path, damage):
    from demiflow.execution.contracts.dataflow_codec import decode_record_material_reference
    from demiflow.execution.storage.gc import material_closure_members
    from demiflow.objects import _local_path
    checked = False
    # Corrupt owned bodies also keep cleanup unconfirmed; no missing-file refund.
    with pytest.raises(DataflowError), image_fixture(tmp_path) as f:
        reply = f['handler'](f['command'], f['request'])
        material = decode_record_material_reference(thaw_json(reply.value['material_ref']))
        from test_module_15_typed_closures import record_leaf
        ref = record_leaf(f['store'], 'original received image', materials=(material,))
        path = _local_path(reply.value['value']['uri'])
        if damage == 'missing':
            path.unlink()
        elif damage == 'bytes':
            path.write_bytes(b'x' * len(f['raw']))
        else:
            from demiflow.execution.journal.owned_content_facts import reference_identity
            with f['run'].journal.execution_guard(f['run'].fence) as db:
                db.execute('UPDATE runtime_artifacts SET external_binding=NULL WHERE external_identity=?',
                    (reference_identity(material),))
        with pytest.raises(DataflowError, match='material|content|closure|checksum'):
            material_closure_members(f['run'], f['bounds'], (ref,))
        checked = True
    assert checked
    assert f['run'].journal.storage_usage() >= len(f['raw'])
