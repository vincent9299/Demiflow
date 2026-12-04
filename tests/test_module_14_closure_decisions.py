"""Closure dispatch: real14/15 storage, with explicitly isolated provider doubles.

Public-boundary contract doubles cover failure injection separately from actual
06/11/13/16 production and14/15 cold storage integration. No14 code is replaced.
The actual13 test enters at its authenticated-current-ACK test seam, so it does
not establish full ACK publication or physical worker startup.
"""
from dataclasses import asdict, replace
import json
import sys
import time
from types import ModuleType, SimpleNamespace as NS

import pytest

from demiflow.execution.contracts import dataflow as d, dataflow_codec as wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.errors import UnprovenGC
from demiflow.execution.contracts.recovery_contract import identity, document
from demiflow.execution.storage import gc
from demiflow.execution.storage.objects import RunArtifactStore
from demiflow.execution.storage.segments import SegmentForest, RECORDS_MEDIA, SEGMENTS_MEDIA, range_segments
from test_module_14_contract_followthrough import original_store
from test_module_14_restore_roots import materials

ORIGIN = 'application/x-demiflow-recovery-member-origin-v1'
INDEX = 'application/x-demiflow-participant-restore-index-v3'
PROGRAM = 'application/x-demiflow-program-v4'


def put(store, value, media='application/octet-stream'):
    raw = value if type(value) is bytes else document(value)
    return store.put(iter((raw,)), max_bytes=max(1, len(raw)), media_type=media)


def staged_program(store, bounds, directory):
    """Produce the complete current06 carrier even in projection-fault tests."""
    from demiflow.data.plan import CallableSpec
    from demiflow.execution.seal import plan as seal
    from demiflow.execution.seal.business_sources import SourceFile
    source_path = directory / 'original_business.py'
    source_path.write_text('value = 7\n')
    declaration = d.ProgramDeclaration(identity('occurrence'), CallableSpec.create(lambda row: row),
                                       None, None, {})
    root = seal._stage_one_program(declaration, store=store, bounds=bounds,
        sources={'original_business': SourceFile.capture(source_path)})
    assert root.media_type == PROGRAM
    return root, json.loads(b''.join(store.read(root, max_bytes=root.size_bytes)))


def trace(journal, root, bounds):
    return gc._Trace(journal, bounds, typed_roots=True).walk(roots=(root,))


def hold(journal, root, owner, bounds):
    return journal.retain_artifact_closure('fence', root, owner=owner,
        operation_id=identity(['closure-hold', root.digest, owner]), bounds=bounds)


def release(journal, root, owner):
    return journal.release_artifact_closure('fence', root, owner=owner,
        operation_id=identity(['closure-release', root.digest, owner]))


def collect(journal, store, bounds):
    store.close()
    result = gc._collect(journal, 'fence', bounds=bounds, deadline=time.monotonic() + 10)
    assert result['blocked'] is None
    return result


def reopen(journal, store, bounds):
    from demiflow.execution.journal.run_journal import RunJournal
    from demiflow.execution.storage.staging import DriverArtifactPort
    journal = RunJournal(journal.directory)
    action = NS(action_id='action', context=NS(journal=journal, fence='fence', directory=journal.directory,
        deadline=time.time() + 60, started=time.monotonic(), limits=journal.recovery_identity()['limits']))
    return journal, RunArtifactStore(root=store.root, store_id=store.store_id,
        journal=DriverArtifactPort(action, bounds=bounds), bounds=bounds)


def unused_channel_materials(store, bounds):
    """Use11's actual unused-tail producer and cut binding, without inventing JSON."""
    from demiflow.execution.exchange import dataflow_channels as channels
    from demiflow.execution.exchange.finite_boundary import project_finite_completion_coverage
    from test_finite_boundary_proof import finite_fixture, consumer_completion
    from test_module_11_finite_unused import authorized, setup
    items, producer = finite_fixture(store)
    _, _, physical, spec, member, state = setup(items, producer)
    work, cut = items[5]['c'], items[4]
    proof = authorized(items)
    exact = project_finite_completion_coverage(spec=spec, partition='c', channel_state=state,
        consumed_positions={'p': 2}, work_satisfactions=(proof,), store=store, bounds=bounds)
    refs = channels.snapshot_channels(state, cut=None, store=store, work_id=work.work_id,
        frontier=dict(closed_inputs=[spec.edge_id], emitted_eoi=[], durable_deliveries={},
                      consumed_deliveries={}, transport_tails={}), exact_coverage=exact)
    from demiflow.execution.exchange.local_capture import persist_completion_boundary
    boundary = items[-1][work.work_id]
    natural = persist_completion_boundary(work=work, inputs=boundary['inputs'], outputs=boundary['outputs'],
        pending_inputs=[], gaps=[], prefix=boundary['prefix'], state_ids=[], store=store, bounds=bounds)
    done = replace(consumer_completion(items, member), schema='demiflow.work_completion.v4',
        completion_reason='terminal_satisfied', source_window_usage=(), work_satisfactions=(proof,), boundary_ref=natural,
        channels={
        key: dict(kind='whole_frontier', state_ref=asdict(ref)) for key, ref in refs.items()})
    saved = channels.bind_completion_channels(done, cut=cut, physical=physical, store=store, bounds=bounds)
    return refs[spec.channel_id], saved[spec.channel_id], spec, producer.buffers[0], physical.plan_revision


@pytest.mark.parametrize('kind', ['completion', 'state'])
def test_unused_channel_current_media_keeps_real_children_across_cold_read_and_last_gc(tmp_path, kind):
    from demiflow.execution.exchange import dataflow_channels as channels
    with original_store(tmp_path) as (journal, store, bounds):
        completed, saved, spec, material, revision = unused_channel_materials(store, bounds)
        root = completed if kind == 'completion' else saved
        assert root.media_type.endswith('completion.v5' if kind == 'completion' else 'state.v7')
        reached = trace(journal, root, bounds)
        assert (material.store_id, material.digest) in reached and len(reached) > 2
        for owner in ('launch', 'installed'):
            assert hold(journal, root, owner, bounds).present
        release(journal, root, 'launch')
        collect(journal, store, bounds)
        journal, cold = reopen(journal, store, bounds)
        try:
            assert trace(journal, root, bounds) == reached
            assert journal.artifact_owners(material, limit=8)[0]
            if kind == 'state':
                restored = channels.restore_channels((spec,), {spec.channel_id: root},
                    services=NS(store=cold, bounds=bounds, check_stop=lambda: None, assignment=NS(plan_revision=revision)))
                assert restored.seal_ref(spec.channel_id) is not None
            release(journal, root, 'installed')
        finally:
            collect(journal, cold, bounds)
        assert journal.storage_usage() == 0


@pytest.mark.parametrize('fault', ['bad_document', 'missing_child', 'bad_digest', 'deadline'])
def test_unused_channel_failure_cannot_register_or_refund_children(tmp_path, fault):
    with original_store(tmp_path) as (journal, store, bounds):
        root, _, _, material, _ = unused_channel_materials(store, bounds)
        if fault == 'bad_document':
            value = json.loads(b''.join(store.read(root, max_bytes=root.size_bytes)))
            value['unexpected'] = True
            root = put(store, value, root.media_type)
        elif fault == 'missing_child':
            (store._objects / material.key).unlink()
        elif fault == 'bad_digest':
            (store._objects / root.key).write_bytes(b'X' * root.size_bytes)
        charged = journal.storage_usage()
        with pytest.raises((DataflowError, UnprovenGC)):
            if fault == 'deadline':
                gc._Trace(journal, bounds, typed_roots=True, deadline=time.monotonic() - 1).walk(roots=(root,))
            else:
                hold(journal, root, 'rejected', bounds)
        assert not journal.artifact_owners(material, limit=8)[0]
        assert journal.storage_usage() == charged


@pytest.fixture
def provider_contracts(monkeypatch):
    """Freeze exact provider values/roots at public06/16 projection boundaries.

    Accepted fixtures declare only the new ruling's typed material refs. A
    changed document is rejected, cancellation propagates, and provider copying
    spends the supplied bounds. Historical provider methods remain real.
    """
    from demiflow.execution.contracts import restore_index
    from demiflow.execution.seal import plan
    from demiflow.execution.contracts.record_codec import admit_workspace, metadata_bytes
    accepted, calls = {}, []
    state = NS(cancel=False)
    def register(media, value, roots):
        accepted[(media, document(value))] = tuple(roots)
        return value
    def projection(value, *, media_type, bounds):
        calls.append(media_type)
        if state.cancel:
            raise DataflowError('CANCELLED', 'Original provider cancelled')
        if type(value) is bytes:
            value = json.loads(value)
        admit_workspace(4 * metadata_bytes(value) + 4096, bounds)
        key = (media_type, document(value))
        if key not in accepted:
            raise DataflowError('FENCED', 'Changed frozen provider contract value')
        return accepted[key]
    module = ModuleType('demiflow.execution.contracts.recovery_member_origin')
    module.recovery_member_origin_roots = lambda value, *, bounds: projection(value, media_type=ORIGIN, bounds=bounds)
    monkeypatch.setitem(sys.modules, module.__name__, module)
    old_index, old_program = restore_index.restore_index_roots, plan.sealed_material_refs
    def index(value, *, bounds):
        if value.get('schema') == 'demiflow.participant_restore_index.v3':
            return projection(value, media_type=INDEX, bounds=bounds)
        return old_index(value, bounds=bounds)
    def program(value, *, media_type, bounds):
        if media_type == PROGRAM:
            return projection(value, media_type=media_type, bounds=bounds)
        return old_program(value, media_type=media_type, bounds=bounds)
    monkeypatch.setattr(restore_index, 'restore_index_roots', index)
    monkeypatch.setattr(plan, 'sealed_material_refs', program)
    return NS(register=register, state=state, calls=calls)


def origin_value(state, old_image, *, bounds, generation=0):
    work = d.PartitionWork('demiflow.partition_work.v1', wire.compute_whole_work_id('action', 0, 'stage', 'p'),
                           'stage', 'p', (), ())
    participant = wire.compute_participant_id(work.stage_id, work.partition_id)
    cut = identity(['origin-cut', generation])
    contribution = d.CutContribution(cut, participant, 'boot', (), {'state': state}, {}, (), (), {}, False,
        schema='demiflow.dataflow_cut_contribution.v4', work_id=work.work_id, allocation_id='allocation', assignment_epoch=1)
    return dict(schema='demiflow.recovery_member_origin.v1', run_id='run', action_id='action', plan_id=identity('plan'),
        plan_revision=0, origin_commit_id=identity(['origin-commit', generation]), origin_sequence=generation,
        origin_cut_id=cut, origin_image_digest=old_image.digest, participant_id=participant, assignment_epoch=1,
        work=json.loads(wire.encode_wire(work, type_name='PartitionWork', bounds=bounds)),
        contribution=json.loads(wire.encode_wire(contribution, type_name='CutContribution', bounds=bounds)))


def test_origin_v1_and_index_v3_keep_only_current_typed_roots_after_handoff(tmp_path, provider_contracts):
    """Q13-01 storage boundary only:15 real handoff/GC,13 ACK authority is not simulated."""
    provider = provider_contracts
    with original_store(tmp_path) as (journal, store, bounds):
        value, old_image, state, leaf, business = materials(store, bounds)
        origin = origin_value(state, old_image, bounds=bounds)
        provider.register(ORIGIN, origin, (state,))
        origin_ref = put(store, origin, ORIGIN)
        # Current image and the parked origin are distinct original carriers.
        current_value = json.loads(b''.join(store.read(old_image, max_bytes=old_image.size_bytes)))
        current_value['payload']['commit_id'] = identity('current-ack')
        current = put(store, current_value, old_image.media_type)
        member = {**value['members'][0], 'phase': 'parked', 'origin_commit_id': origin['origin_commit_id'],
                  'origin_image_ref': asdict(origin_ref), 'prior_assignment_epoch': 1}
        index = {**value, 'schema': 'demiflow.participant_restore_index.v3',
                 'commit_id': identity('current-ack'), 'image_ref': asdict(current), 'members': [member]}
        provider.register(INDEX, index, (current, state, origin_ref))
        root = put(store, index, INDEX)
        assert hold(journal, old_image, 'old-ack-storage', bounds).present
        assert hold(journal, root, 'new-ack-storage', bounds).present
        charged = journal.storage_usage()
        assert hold(journal, root, 'new-ack-storage', bounds).present  # Same operation, no duplicate charge.
        assert journal.storage_usage() == charged
        release(journal, old_image, 'old-ack-storage')
        reached = trace(journal, root, bounds)
        assert reached == {(r.store_id, r.digest) for r in (root, current, origin_ref, state, leaf)}
        collect(journal, store, bounds)
        assert not (store._objects / old_image.key).exists()
        assert not (store._objects / business.key).exists()
        journal, cold = reopen(journal, store, bounds)
        try:
            assert trace(journal, root, bounds) == reached
            release(journal, root, 'new-ack-storage')
        finally:
            collect(journal, cold, bounds)
        assert journal.storage_usage() == 0


@pytest.mark.parametrize('fault', ['origin', 'epoch', 'material', 'cancel', 'budget', 'wrong_media', 'generic_json'])
def test_origin_failure_preserves_prior_owner_and_no_guessed_root(tmp_path, provider_contracts, fault):
    provider = provider_contracts
    with original_store(tmp_path) as (journal, store, bounds):
        _, old_image, state, leaf, _ = materials(store, bounds)
        value = origin_value(state, old_image, bounds=bounds)
        provider.register(ORIGIN, value, (state,))
        assert hold(journal, state, 'original', bounds).present
        if fault == 'origin': value['origin_image_digest'] = identity('wrong-origin')
        elif fault == 'epoch': value['assignment_epoch'] = 2
        elif fault == 'material': (store._objects / leaf.key).unlink()
        elif fault == 'cancel': provider.state.cancel = True
        elif fault == 'budget': bounds = replace(bounds, max_resident_bytes=32768)
        media = ('application/json' if fault == 'generic_json' else INDEX if fault == 'wrong_media' else ORIGIN)
        root = put(store, value, media)
        charged = journal.storage_usage()
        with pytest.raises((DataflowError, UnprovenGC, OSError)):
            # Inspect the complete original bytes, without using15's already
            # retained subclosure proof as a substitute for a corruption read.
            trace(journal, root, bounds)
        assert journal.artifact_owners(leaf, limit=8)[0]
        assert journal.storage_usage() == charged


def test_program_v4_uses_only_public_sealed_payload_and_source_projection(tmp_path, provider_contracts):
    with original_store(tmp_path) as (journal, store, bounds):
        _, value = staged_program(store, bounds, tmp_path)
        payload = d.ArtifactRef(**value['payload_ref'])
        source = d.ArtifactRef(**value['business_sources']['original_business'])
        business = put(store, b'not a material dependency')
        value['code_identity']['ordinary'] = asdict(business)
        provider_contracts.register(PROGRAM, value, (payload, source))
        root = put(store, value, PROGRAM)
        assert hold(journal, root, 'loaded', bounds).present
        reached = trace(journal, root, bounds)
        assert reached == {(r.store_id, r.digest) for r in (root, payload, source)}
        collect(journal, store, bounds)
        assert not (store._objects / business.key).exists()
        journal, cold = reopen(journal, store, bounds)
        try:
            assert trace(journal, root, bounds) == reached
            release(journal, root, 'loaded')
        finally:
            collect(journal, cold, bounds)
        assert journal.storage_usage() == 0


@pytest.mark.parametrize('version', [3, 4])
def test_actual_program_producer_and_roots_survive_gc_and_cold_read(tmp_path, version):
    from demiflow.execution.seal import plan as seal
    with original_store(tmp_path) as (journal, store, bounds):
        root, manifest = staged_program(store, bounds, tmp_path)
        if version == 3:
            # Retain the exact historical field grammar after current06's
            # real producer has supplied the original payload/source bytes.
            manifest['schema'] = 'demiflow.dataflow_program.v3'
            del manifest['loading']
            root = put(store, manifest, 'application/x-demiflow-program-v3')
        children = seal.sealed_material_refs(manifest, media_type=root.media_type, bounds=bounds)
        assert {r.media_type for r in children} == {seal.PAYLOAD_MEDIA, 'text/x-python'}
        junk = put(store, b'unowned bytes')
        assert hold(journal, root, 'program-user', bounds).present
        reached = trace(journal, root, bounds)
        assert reached == {(r.store_id, r.digest) for r in (root, *children)}
        collect(journal, store, bounds)
        assert not (store._objects / junk.key).exists()
        journal, cold = reopen(journal, store, bounds)
        try:
            assert trace(journal, root, bounds) == reached
            for child in children:
                assert len(b''.join(cold.read(child, max_bytes=child.size_bytes))) == child.size_bytes
            release(journal, root, 'program-user')
        finally:
            collect(journal, cold, bounds)
        assert journal.storage_usage() == 0


def test_actual_origin_codec_and_m13_alternating_members_gc_and_cold_index(tmp_path):
    """Actual13/14/15/16 components; only13's authenticated-ACK entry is a test seam.

    No store, codec, root projection, closure transaction or GC is substituted.
    Full ACK publication/physical startup remains a separate integration test.
    """
    from demiflow.execution.checkpoint import recovery_members
    from demiflow.execution.contracts import state_codec, restore_index
    from demiflow.execution.contracts.recovery_member_origin import decode_recovery_member_origin, recovery_member_origin_roots
    from test_module_13_input_gap_contracts import bare
    from test_module_13_origin_contract import image
    from test_runtime_v3_d import make_graph, make_physical
    with original_store(tmp_path) as (journal, original, bounds):
        store = original
        graph = make_graph('action', kinds=('terminal',))
        physical = replace(make_physical('action', graph, store, partitions=('a', 'b'), plan_revision=0), bounds=bounds)
        owner, _ = bare(physical, store)
        works = tuple(d.PartitionWork('demiflow.partition_work.v1', wire.compute_whole_work_id('action', 0, 'stage-0', p),
                                     'stage-0', p, (), ()) for p in ('a', 'b'))
        def state(sequence):
            leaf = put(store, ('original-member-' + str(sequence)).encode())
            return put(store, state_codec.dumps({'material': leaf}, max_bytes=65536),
                       'application/x-demiflow-kernel-image-v3')
        current_image, active = image(owner, works[0], 1)
        active = replace(active, operator_states={'state': state(1)})
        current_image = replace(current_image, contributions=(active,), material_roots=tuple(active.operator_states.values()))
        owner._last_image = current_image
        previous = put(store, wire.encode_wire(current_image, type_name='RecoveryImage', bounds=bounds),
                       'application/x-demiflow-recovery-image-v3')
        hold(journal, previous, 'confirmed-storage', bounds)
        counts = []
        try:
            for sequence in range(2, 8):
                old_image_ref = put(store, wire.encode_wire(current_image, type_name='RecoveryImage', bounds=bounds),
                                    'application/x-demiflow-recovery-image-v3')
                roots = recovery_members.inherited_roots(owner, (active,), store=store, bounds=bounds,
                                                         deadline=time.monotonic() + 10)
                origin_ref, = roots
                assert origin_ref.media_type == ORIGIN
                roots = d.canonical_recovery_roots((*roots, *active.operator_states.values()), ())[0]
                next_image, next_active = image(owner, works[(sequence - 1) % 2], sequence, (active,), roots)
                next_active = replace(next_active, operator_states={'state': state(sequence)})
                next_image = replace(next_image, contributions=(active, next_active),
                    material_roots=d.canonical_recovery_roots((*roots, *next_active.operator_states.values()), ())[0])
                image_ref = put(store, wire.encode_wire(next_image, type_name='RecoveryImage', bounds=bounds),
                                'application/x-demiflow-recovery-image-v3')
                hold(journal, image_ref, 'candidate-storage', bounds)
                # Enter13 at its authenticated-current-ACK boundary, retaining
                # both original storage owners across the simulated handoff.
                owner._last_image = next_image
                members = owner.recovery_members(next_image, bounds=bounds, deadline=time.monotonic() + 10)
                work_refs = {m['work'].work_id: put(store, wire.encode_wire(m['contribution'],
                    type_name='CutContribution', bounds=bounds), 'application/x-demiflow-cut-contribution-v4') for m in members}
                index = owner.project_restore_index(next_image, image_ref=image_ref, restore_refs=work_refs)
                assert index['schema'] == 'demiflow.participant_restore_index.v3'
                index_ref = put(store, restore_index.encode_restore_index(index, bounds=bounds), INDEX)
                binding = restore_index.restore_index_binding(index, index_ref=index_ref, bounds=bounds)
                assert binding['schema'] == 'demiflow.participant_restore_binding.v3'
                hold(journal, index_ref, 'confirmed-storage', bounds)
                release(journal, image_ref, 'candidate-storage')
                release(journal, previous, 'confirmed-storage')
                collect(journal, store, bounds)
                assert not (store._objects / old_image_ref.key).exists()
                journal, store = reopen(journal, store, bounds)
                owner._store = store
                raw = b''.join(store.read(image_ref, max_bytes=image_ref.size_bytes))
                current_image = wire.decode_wire(raw, type_name='RecoveryImage', bounds=bounds)
                owner._last_image = current_image
                cold_members = owner.recovery_members(current_image, bounds=bounds, deadline=time.monotonic() + 10)
                assert {m['phase'] for m in cold_members} == {'parked', 'resume'}
                assert next(m for m in cold_members if m['phase'] == 'parked')['contribution'] == active
                decoded = restore_index.decode_restore_index(b''.join(store.read(index_ref, max_bytes=index_ref.size_bytes)),
                                                            binding=binding, bounds=bounds)
                assert decoded == index
                origin = decode_recovery_member_origin(b''.join(store.read(origin_ref, max_bytes=origin_ref.size_bytes)), bounds=bounds)
                assert recovery_member_origin_roots(origin, bounds=bounds) == tuple(active.operator_states.values())
                assert trace(journal, index_ref, bounds)
                counts.append(len(tuple(store._objects.iterdir())))
                previous, active = index_ref, next_active
            assert len(set(counts)) == 1 and counts[0] <= 10
            release(journal, previous, 'confirmed-storage')
            collect(journal, store, bounds)
            assert journal.storage_usage() == 0
        finally:
            store.close()


@pytest.mark.parametrize('fault', ['changed_fields', 'missing_payload', 'cancel', 'deadline'])
def test_program_v4_projection_failure_preserves_original_bytes(tmp_path, provider_contracts, fault):
    with original_store(tmp_path) as (journal, store, bounds):
        _, value = staged_program(store, bounds, tmp_path)
        child = d.ArtifactRef(**value['payload_ref'])
        source = d.ArtifactRef(**value['business_sources']['original_business'])
        provider_contracts.register(PROGRAM, value, (child, source))
        if fault == 'changed_fields': value['unrecognized'] = True
        root = put(store, value, PROGRAM)
        if fault == 'missing_payload': (store._objects / child.key).unlink()
        if fault == 'cancel': provider_contracts.state.cancel = True
        charged, slots = journal.storage_usage(), store.open_file_slots
        with pytest.raises((DataflowError, UnprovenGC, OSError)):
            if fault == 'deadline':
                gc._Trace(journal, bounds, typed_roots=True, deadline=time.monotonic() - 1).walk(roots=(root,))
            else:
                trace(journal, root, bounds)
        assert journal.storage_usage() == charged and store.open_file_slots == slots
        assert not journal.artifact_owners(root, limit=8)[0]


@pytest.mark.parametrize('count', [40, 270])
def test_dynamic_segment_window_keeps_original_small_budgets_and_clears_retained(tmp_path, count):
    with original_store(tmp_path) as (_, store, original):
        bounds = replace(original, max_control_bytes=4096, max_resident_bytes=256 * 1024, max_state_bytes=4096)
        forest = SegmentForest(store, bounds)
        refs = []
        for i in range(count):
            ref = put(store, str(i).encode(), RECORDS_MEDIA)
            refs.append(ref)
            forest.append(ref, rows=1)
        root = forest.seal()
        retained, peak = [0], [0]
        def account(size):
            retained[0] = size
            peak[0] = max(peak[0], size)
        def frame(function, *args, **kwargs):
            return function(*args, resident_bytes=256 * 1024, retained=retained[0], **kwargs)
        for start, end in ((0, count), (3, count - 1), (count, count)):
            found = list(range_segments(store, root, bounds, start=start, end=end, frame_call=frame, on_retained=account))
            assert found == [(refs[i], i, 1) for i in range(start, end)]
            assert retained[0] == 0
        stream = range_segments(store, root, bounds, start=0, end=count, frame_call=frame, on_retained=account)
        next(stream)
        assert retained[0] > 0
        stream.close()
        assert retained[0] == 0 and 0 < peak[0] < 256 * 1024
        with pytest.raises(DataflowError, match='budget|window'):
            list(range_segments(store, root, bounds, start=0, end=count, frame_call=frame,
                                on_retained=account, workspace_bytes=1024))
        assert retained[0] == 0


@pytest.mark.parametrize('fault', ['large_page', 'depth', 'deep_stack'])
def test_dynamic_segment_window_rejects_actual_overflow_and_releases_holdings(tmp_path, fault):
    from demiflow.execution.storage.segments import SCHEMA, _entry, _read
    with original_store(tmp_path) as (_, store, original):
        bounds = replace(original, max_control_bytes=4096, max_resident_bytes=256 * 1024,
                         max_state_bytes=4096, max_depth=64)
        leaf = put(store, b'one row', RECORDS_MEDIA)
        root, rows = leaf, 1
        pages = []
        for height in range(1, 41):
            value = dict(schema=SCHEMA, height=height, rows=rows + 1, bytes=(rows + 1) * leaf.size_bytes,
                children=[_entry(root, rows=rows, size=rows * leaf.size_bytes, height=height - 1),
                          _entry(leaf, rows=1, size=leaf.size_bytes, height=0)])
            root = put(store, value, SEGMENTS_MEDIA)
            pages.append(root)
            rows += 1
        if fault == 'large_page':
            entry = _entry(leaf, rows=1, size=leaf.size_bytes, height=0)
            root = put(store, dict(schema=SCHEMA, height=1, rows=32, bytes=32 * leaf.size_bytes,
                                  children=[entry] * 32), SEGMENTS_MEDIA)
            assert root.size_bytes > bounds.max_control_bytes
        elif fault == 'depth':
            bounds = replace(bounds, max_depth=4)
        else:
            # Every page fits the same window by itself. Refusal must include
            # the actual DFS siblings/ancestors retained along this deep path.
            for page in pages:
                _read(store, page, bounds, workspace_bytes=64 * 1024)
        retained, peak = [0], [0]
        def account(size):
            retained[0] = size
            peak[0] = max(peak[0], size)
        def frame(function, *args, **kwargs):
            return function(*args, resident_bytes=256 * 1024, retained=retained[0], **kwargs)
        slots = store.open_file_slots
        with pytest.raises(DataflowError, match='bound|budget|window'):
            list(range_segments(store, root, bounds, start=0, end=rows, frame_call=frame,
                                on_retained=account, workspace_bytes=64 * 1024))
        assert retained[0] == 0 and store.open_file_slots == slots
        if fault == 'deep_stack':
            assert peak[0] > 16 * 1024
