"""Second-round contracts through actual store, journal, codecs and terminal owner."""
from dataclasses import replace
from types import SimpleNamespace
import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.storage.objects import run_file_slots
from demiflow.execution.storage.segments import SegmentForest, RECORDS_MEDIA, range_segments, segment_traversal_workspace_bound
from test_module_14_contract_followthrough import original_store, register_cut
from demiflow.planning.dataflow_policy import execution_limits, resolve_runtime_policy


@pytest.fixture
def owned_projection_contract(tmp_path, monkeypatch):
    """M06-Q02-G-5: substitute only15's public registered-binding read.

    The sealed SDK preparation remains a separate integration test. This
    boundary fixture supplies its frozen authenticated binding contract;14's
    original namespace, body verification, trace, bounded copy and12's actual
    collector are all exercised, with real15 artifact registrations. It is
    neither a sealed-plan proof nor a production authority fallback.
    """
    import hashlib
    import time
    from dataclasses import asdict
    from pathlib import Path
    from demiflow.execution.contracts.dataflow import DomainProof, ExternalContent, _freeze_json
    from demiflow.execution.contracts.record_codec import encode_frame
    from demiflow.execution.hosts.store_capabilities import owned_content_namespace
    from demiflow.execution.outputs.object_sink import ObjectRowsSink
    from demiflow.execution.storage.object_resources import object_name, owner_bytes
    from demiflow.execution.storage.owned_content import _hold_engine_owned_body
    from demiflow.execution.storage.segments import MATERIAL_RECORDS_MEDIA
    from test_module_14_runtime_fixture import record
    with original_store(tmp_path) as (journal, store, bounds):
        run = SimpleNamespace(journal=journal, directory=tmp_path, ref=SimpleNamespace(run_id='run'),
                              fence='fence', check_stop=lambda: None)
        action = SimpleNamespace(context=run, action_id='action')
        caller = ObjectRowsSink(action, rows_sink=SimpleNamespace(sink_id='rows'), max_object_bytes=4096)
        sink = caller.objects
        journal.register_object_root('fence', sink.resource)
        namespace = Path(sink.resource['physical_root'])
        namespace.mkdir(parents=True)
        (namespace / '.owner').write_bytes(owner_bytes(sink.resource))
        raw = b'original body from an authenticated binding'
        reference = sink.store.reference(hashlib.sha256(raw).hexdigest())
        path = sink.root / reference.sha256[:2] / reference.sha256
        journal.allocate_artifact('fence', object_name(sink.resource, path), size=len(raw), atomic=False)
        assert sink.store.put(raw, max_bytes=4096) == reference
        deadline = time.monotonic() + 30
        domain = DomainProof('contract-test-host', sink.resource['root_id'],
            hashlib.sha256(owner_bytes(sink.resource)).hexdigest(),
            owned_content_namespace(sink.resource, deadline=deadline), True)
        typed = ExternalContent('external_content', 'run_owned_sha256_v1', sink.resource['root_id'],
                                asdict(reference), len(raw), domain, 'engine_owned')
        binding = dict(action_id='action', resource=sink.resource, content_identity=sink.store.recovery_identity(),
            fact=dict(path=object_name(sink.resource, path), bytes=len(raw), sha256=reference.sha256),
            artifact_store_id=store.store_id)
        with _hold_engine_owned_body(typed, binding, store=store, bounds=bounds, deadline=deadline,
                                    check=run.check_stop, verify=True) as observation:
            binding['physical_version'] = dict(observation.version)
        state = SimpleNamespace(binding=_freeze_json(binding, 'Test original binding'), calls=0, cancel=False)
        def registered(original, *, bounds):
            assert original == typed
            assert 0 < bounds.max_resident_bytes <= store._bounds.max_resident_bytes
            state.calls += 1
            if state.cancel:
                raise DataflowError('CANCELLED', 'Original registration read cancelled')
            return state.binding
        monkeypatch.setattr(journal, 'engine_owned_content_binding', registered)
        frame = encode_frame(record({'uri': 'ordinary business value'}, bounds, materials=(typed,)), bounds)
        root = store.put(iter((frame,)), max_bytes=len(frame), media_type=MATERIAL_RECORDS_MEDIA)
        caller._write_parent = action
        caller._material_roots, caller._object_bounds, caller._object_deadline = (root,), bounds, deadline
        yield SimpleNamespace(journal=journal, store=store, bounds=bounds, deadline=deadline, root=root,
            caller=caller, binding=binding, state=state, path=path, typed=typed, raw=raw)


def test_registered_material_projection_bounded_copy_and_real_output_caller(owned_projection_contract):
    from demiflow.execution.storage.owned_content import engine_owned_material_facts
    f = owned_projection_contract
    charge, slots = f.journal.storage_usage(), f.store.open_file_slots
    project = lambda: engine_owned_material_facts(f.journal, (f.root, f.root), bounds=f.bounds, deadline=f.deadline)
    facts = project()
    assert len(facts) == 1 and facts[0]['fact'] == f.binding['fact']
    with pytest.raises(TypeError):
        facts[0]['fact']['bytes'] = 0
    assert project() == facts
    f.caller._collect_write_objects()
    f.caller._collect_write_objects()
    assert f.caller.objects.objects == {f.typed.object_ref['sha256']: f.binding['fact']}
    assert f.journal.storage_usage() == charge and f.store.open_file_slots == slots


@pytest.mark.parametrize('fault', ['changed_version', 'corrupt_body', 'deadline', 'cancel', 'budget'])
def test_registered_material_projection_preserves_failure_and_release(owned_projection_contract, fault):
    import time
    from demiflow.execution.contracts.dataflow import _freeze_json
    from demiflow.execution.storage.owned_content import engine_owned_material_facts
    f = owned_projection_contract
    bounds, deadline = f.bounds, f.deadline
    if fault == 'changed_version':
        value = {**f.binding, 'physical_version': {**f.binding['physical_version'], 'ino': 0}}
        f.state.binding = _freeze_json(value, 'Changed binding test')
    elif fault == 'corrupt_body':
        f.path.write_bytes(b'X' * len(f.raw))
    elif fault == 'deadline':
        deadline = time.monotonic() - 1
    elif fault == 'cancel':
        f.state.cancel = True
    else:
        bounds = replace(bounds, max_resident_bytes=8192)
    slots, charge = f.store.open_file_slots, f.journal.storage_usage()
    with pytest.raises(DataflowError):
        engine_owned_material_facts(f.journal, (f.root,), bounds=bounds, deadline=deadline)
    assert f.store.open_file_slots == slots and f.journal.storage_usage() == charge
    assert not f.caller.objects.objects


def test_recovery_slots_precede_store_share_and_release_original_ledger(tmp_path):
    _, bounds = resolve_runtime_policy({}, execution_limits({}), provider='local')
    view = run_file_slots(tmp_path, bounds=bounds)
    assert not (tmp_path / '.dataflow-store').exists()
    assert [name for name in dir(view) if not name.startswith('_')] == ['file_slots']
    lease = view.file_slots(2)
    lease.__enter__()
    del view
    with original_store(tmp_path) as (_, store, actual):
        assert store.open_file_slots == 3
        strict = run_file_slots(tmp_path, bounds=replace(actual, max_open_files=4))
        with strict.file_slots(1):
            with pytest.raises(DataflowError, match='budget'):
                with store.file_slots(1):
                    pass
        lease.__exit__(None, None, None)
        assert store.open_file_slots == 1
        with pytest.raises(RuntimeError):
            with strict.file_slots(2):
                raise RuntimeError('cleanup')
        assert store.open_file_slots == 1


def test_recovery_slots_refuse_replaced_directory_and_symlink(tmp_path):
    _, bounds = resolve_runtime_policy({}, execution_limits({}), provider='local')
    original = tmp_path / 'run'
    original.mkdir()
    view = run_file_slots(original, bounds=bounds)
    original.rename(tmp_path / 'old')
    original.mkdir()
    with pytest.raises(DataflowError, match='identity'):
        with view.file_slots(1):
            pass
    (original / '.dataflow-store').symlink_to(tmp_path / 'old', target_is_directory=True)
    with pytest.raises(DataflowError, match='symlink'):
        run_file_slots(original, bounds=bounds)


def test_forest_facts_and_seek_use_control_window_with_4k_state(tmp_path):
    with original_store(tmp_path) as (_, store, original):
        bounds = replace(original, max_state_bytes=4096)
        forest = SegmentForest(store, bounds)
        first = forest.metadata_facts(bounds=bounds)
        refs = []
        for i in range(11):
            raw = str(i).encode()
            ref = store.put(iter([raw]), max_bytes=len(raw), media_type=RECORDS_MEDIA)
            refs.append(ref)
            forest.append(ref, rows=1)
        facts = forest.metadata_facts(bounds=bounds)
        assert facts['root_count'] == 3 and facts['metadata_bytes'] > 0
        assert facts['revision'] > first['revision']
        with pytest.raises(TypeError):
            facts['root_count'] = 0
        root = forest.seal()
        budget = segment_traversal_workspace_bound(max_depth=5, bounds=bounds)
        found = list(range_segments(store, root, bounds, start=3, end=10, workspace_bytes=budget))
        assert found == [(refs[i], i, 1) for i in range(3, 10)]
        with pytest.raises(DataflowError, match='budget|window|frame'):
            list(range_segments(store, root, bounds, start=3, end=10, workspace_bytes=1024))
        assert list(range_segments(store, root, bounds, start=3, end=3)) == []


def _native(kind, bounds=None):
    import pyarrow as pa
    dictionary = pa.DictionaryArray.from_arrays(pa.array([0, 1, 0], type=pa.int8()), pa.array(['alpha', 'beta']))
    if kind == 'dictionary':
        return pa.record_batch([dictionary], names=['value'])
    if kind == 'nested_dictionary':
        array = pa.ListArray.from_arrays(pa.array([0, 2, 3]), dictionary)
        return pa.record_batch([array], names=['value'])
    if kind == 'slice':
        return pa.record_batch({'value': list(range(1000))}).slice(100, 3)
    if kind == 'source_metadata':
        from demiflow.execution.contracts.source_native import SourceNativeIdentity
        from demiflow.execution.outputs.arrow_rows import source_batch_leaf
        from demiflow.execution.contracts.recovery_contract import identity
        batch = pa.record_batch({'value': [1, 2, 3]})
        identities = tuple(SourceNativeIdentity(identity(['source-row', i]), {'offset': i}, i, None, ()) for i in range(3))
        return source_batch_leaf(batch, identities, bounds=bounds)
    return pa.record_batch({'value': [1, 2, 3]})


@pytest.mark.parametrize('kind', ['plain', 'dictionary', 'nested_dictionary', 'slice', 'source_metadata'])
def test_native_full_stream_bound_capture_save_actual_bytes(tmp_path, kind):
    import pyarrow as pa
    from demiflow.execution.outputs.terminal_blocks import TerminalBlocks
    from demiflow.execution.storage.block_capture import capture_record_blocks, restore_record_blocks
    from demiflow.execution.storage.segments import tree_refs
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.contracts.buffer_layout import native_ipc_storage_bound
    with original_store(tmp_path) as (journal, store, bounds):
        batch = _native(kind, bounds)
        bound = native_ipc_storage_bound(batch, bounds=bounds)
        live = TerminalBlocks(SimpleNamespace(store=store, bounds=bounds), 'p')
        wakeups = []
        live.bind_native_wakeup(lambda: wakeups.append('live'))
        assert live.append_arrow_batch(batch, durable=False) is None
        snapshot = live.native_holdings(bounds=bounds)
        assert len(snapshot.holdings) == 1
        assert snapshot.holdings[0][1].backing_bytes >= batch.get_total_buffer_size()
        captured = capture_record_blocks(live, bounds=bounds)
        captured.bind_native_wakeup(lambda: wakeups.append('capture'))
        assert live.native_holdings(bounds=bounds).revision > snapshot.revision
        second = captured.native_holdings(bounds=bounds)
        assert snapshot.holdings[0][1].parent_spans == second.holdings[0][1].parent_spans
        assert snapshot.holdings[0][0] != second.holdings[0][0]
        assert journal.storage_usage() == 0
        view = store.for_checkpoint(register_cut(journal, bounds))
        saved = restore_record_blocks(captured, services=SimpleNamespace(store=view, bounds=bounds), frame_call=None, blocks_type=TerminalBlocks)
        try:
            # Q3: these returned snapshots are real additional pins. Release
            # the observations before asserting the last underlying owner exit.
            del snapshot, second
            live.close()
            captured.close()
            assert not live.native_holdings(bounds=bounds).holdings
            assert not captured.native_holdings(bounds=bounds).holdings
            assert saved.native_holdings(bounds=bounds).holdings
            part, = saved.manifest_partitions()
            root = ArtifactRef(**part['data_ref'])
            leaf, = tree_refs(view, root, bounds, leaves_only=True)
            raw = b''.join(view.read(leaf, max_bytes=leaf.size_bytes))
            assert len(raw) <= bound['storage_bytes']
            assert saved.bytes == len(raw)
            assert pa.ipc.open_stream(raw).read_next_batch().equals(batch, check_metadata=True)
            assert journal.storage_usage() == root.size_bytes + len(raw)
            assert not saved.native_holdings(bounds=bounds).holdings
            assert wakeups.count('live') >= 3 and wakeups.count('capture') >= 2
        finally:
            live.close(); captured.close(); saved.close()


def test_native_close_with_reader_preserves_snapshot_until_actual_release(tmp_path):
    from demiflow.execution.outputs.terminal_blocks import TerminalBlocks
    from demiflow.execution.storage.block_capture import capture_record_blocks
    with original_store(tmp_path) as (_, store, bounds):
        live = TerminalBlocks(SimpleNamespace(store=store, bounds=bounds), 'p')
        live.append_arrow_batch(_native('slice'), durable=False)
        capture = capture_record_blocks(live, bounds=bounds)
        reader = capture.native[0].borrow()
        reader.__enter__()
        live.close(); capture.close()
        closed = capture.native_holdings(bounds=bounds)
        assert closed.holdings
        reader.__exit__(None, None, None)
        closed_revision = closed.revision
        del closed  # The observation itself pins the original parent under Q3.
        released = capture.native_holdings(bounds=bounds)
        assert released.revision > closed_revision and not released.holdings


@pytest.mark.parametrize('phase', ['begin_staging', 'prepare_staging', 'settle_staging'])
def test_same_operation_lost_reply_retries_original_inode_and_charge(tmp_path, monkeypatch, phase):
    from demiflow.execution.contracts.recovery_contract import identity
    with original_store(tmp_path) as (journal, store, bounds):
        operation = identity(['retry', phase])
        actual = store._journal.artifact
        fired = []
        def lost_reply(command):
            reply = actual(command)
            if command.kind == phase and not fired:
                fired.append(True)
                raise TimeoutError('lost original reply')
            return reply
        monkeypatch.setattr(store._journal, 'artifact', lost_reply)
        with pytest.raises(TimeoutError):
            store.put(iter([b'original-body']), max_bytes=13, media_type='application/octet-stream', operation_id=operation)
        before = journal.dataflow_staging_owner('fence', operation)
        assert before is not None
        charged = journal.storage_admission_usage()
        if phase != 'begin_staging':
            with pytest.raises(DataflowError, match='changed'):
                store.put(iter([b'changed-body!']), max_bytes=13, media_type='application/octet-stream', operation_id=operation)
            assert journal.storage_admission_usage() == charged
        ref = store.put(iter([b'original-body']), max_bytes=13, media_type='application/octet-stream', operation_id=operation)
        after = journal.dataflow_staging_owner('fence', operation)
        assert before[:3] == after[:3] and after[4]
        assert store.put(iter([b'original-body']), max_bytes=13, media_type='application/octet-stream', operation_id=operation) == ref
        assert journal.storage_usage() == 13
        assert not journal.pending_dataflow_staging('fence')
        assert store.open_file_slots == 1


def test_same_scratch_operation_unknown_begin_and_close_are_retryable(tmp_path, monkeypatch):
    from demiflow.execution.contracts.recovery_contract import identity, RecoveryContractError
    from demiflow.execution.storage.staging import staging_paths
    with original_store(tmp_path) as (journal, store, bounds):
        operation = identity('scratch-retry')
        actual = store._journal.artifact
        failed = set()
        def lose(command):
            reply = actual(command)
            if command.kind in ('begin_staging', 'release_staging') and command.kind not in failed:
                failed.add(command.kind)
                raise TimeoutError('lost scratch reply')
            return reply
        monkeypatch.setattr(store._journal, 'artifact', lose)
        with pytest.raises(TimeoutError):
            with store.scratch(max_bytes=32, max_io_bytes=16, operation_id=operation):
                pytest.fail('unknown admission returned success')
        before = journal.dataflow_staging_owner('fence', operation)
        owner, _ = staging_paths(store.root, store.store_id, operation)
        original_inode, charged = owner.stat().st_ino, journal.storage_admission_usage()
        wrong = store.scratch(max_bytes=64, max_io_bytes=16, operation_id=operation)
        with pytest.raises(RecoveryContractError):
            wrong.__enter__()
        wrong.__exit__(None, None, None)
        assert owner.stat().st_ino == original_inode
        assert journal.storage_admission_usage() == charged
        scratch = store.scratch(max_bytes=32, max_io_bytes=16, operation_id=operation)
        scratch.__enter__()
        scratch.append(b'actual bytes')
        assert journal.dataflow_staging_owner('fence', operation)[:3] == before[:3]
        with pytest.raises(TimeoutError):
            scratch.__exit__(None, None, None)
        scratch.__exit__(None, None, None)
        assert journal.storage_usage() == 0 and not journal.pending_dataflow_staging('fence')
        assert store.open_file_slots == 1


def test_retryable_scratch_failed_reopen_preserves_original_extent(tmp_path, monkeypatch):
    """Q1: reopening failure preserves crashed scratch bytes and its charge."""
    import os
    from demiflow.execution.contracts.recovery_contract import identity
    with original_store(tmp_path) as (journal, store, bounds):
        operation = identity('reopen-original-scratch')
        first = store.scratch(max_bytes=32, max_io_bytes=16, operation_id=operation)
        first.__enter__()
        first.append(b'original prefix')
        # Simulate loss of only the process's local descriptors, keeping the
        # actual original journal, owner inode and file for recovery.
        os.close(first.fd)
        first.fd = None
        first.lease.close()
        first.lease = None
        first._release_file_slots()
        store._io_gate.remove_scratch(first)
        charged, inode = journal.storage_admission_usage(), first.owner.stat().st_ino
        original_open = os.open
        def unavailable(path, flags, *args, **kwargs):
            if path == first.path:
                raise OSError('original file reopening unavailable')
            return original_open(path, flags, *args, **kwargs)
        retry = store.scratch(max_bytes=32, max_io_bytes=16, operation_id=operation)
        with monkeypatch.context() as patch:
            patch.setattr(os, 'open', unavailable)
            with pytest.raises(OSError, match='reopening unavailable'):
                retry.__enter__()
        retry.__exit__(None, None, None)
        assert first.path.read_bytes() == b'original prefix'
        assert first.owner.stat().st_ino == inode and journal.storage_admission_usage() == charged
        with store.scratch(max_bytes=32, max_io_bytes=16, operation_id=operation) as recovered:
            assert recovered.read_at(0, 15) == b'original prefix'
        assert not first.path.exists() and store.open_file_slots == 1


def test_public_native_snapshots_feed_actual_frame_union_and_final_release(tmp_path):
    import pyarrow as pa
    from demiflow.execution.outputs.terminal_blocks import TerminalBlocks
    from demiflow.execution.storage.block_capture import capture_record_blocks
    from demiflow.execution.worker.frame_workspace import FrameWorkspace
    with original_store(tmp_path) as (_, store, bounds):
        live = TerminalBlocks(SimpleNamespace(store=store, bounds=bounds), 'p')
        parent = pa.record_batch({'value': list(range(16384))})
        live.append_arrow_batch(parent.slice(0, 1), durable=False)
        capture = capture_record_blocks(live, bounds=bounds)
        frame = FrameWorkspace(bounds.max_resident_bytes, lambda kind: None)
        frame.register_native_owner('live', bounds=bounds)
        frame.register_native_owner('capture', bounds=bounds)
        first = live.native_holdings(bounds=bounds)
        frame.update_native_holdings('live', first)
        one = frame.native_bytes
        frame.update_native_holdings('capture', capture.native_holdings(bounds=bounds))
        assert frame.native_bytes - one < parent.get_total_buffer_size()
        with pytest.raises(DataflowError, match='backwards'):
            frame.update_native_holdings('live', replace(first, revision=first.revision - 1))
        del first  # The consumer index keeps numeric facts, not this query pin.
        live.close()
        frame.update_native_holdings('live', live.native_holdings(bounds=bounds))
        assert frame.native_bytes >= parent.get_total_buffer_size()
        capture.close()
        frame.update_native_holdings('capture', capture.native_holdings(bounds=bounds))
        # The explicit test-owned registrations also own ordinary metadata.
        # Publish their actual empty lifetime only after the providers disappear.
        import gc, weakref
        from demiflow.execution.contracts.buffer_layout import NativeHoldingSnapshot
        revisions = [live.native_holdings(bounds=bounds).revision,
                     capture.native_holdings(bounds=bounds).revision]
        refs = [weakref.ref(live), weakref.ref(capture)]
        del live, capture
        gc.collect()
        assert all(ref() is None for ref in refs)
        for key, revision in zip(('live', 'capture'), revisions):
            frame.update_native_holdings(key, NativeHoldingSnapshot(revision + 1, (), 0))
            frame.retire_native_owner(key)
        assert frame.native_bytes == 0


def test_source_native_schema_and_typed_material_are_real_gc_dependencies(tmp_path):
    import pyarrow as pa
    from demiflow.execution.contracts.source_native import SourceNativeIdentity
    from demiflow.execution.outputs.arrow_rows import source_batch_leaf, PublishedArrowRows
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.storage.record_schema import RecordSchemas
    from demiflow.execution.outputs.terminal_blocks import TerminalBlocks
    from demiflow.execution.storage import gc
    with original_store(tmp_path) as (journal, store, bounds):
        batch = pa.record_batch({'value': [1]})
        schemas = RecordSchemas(store=store, bounds=bounds)
        schema = schemas.put(batch.schema)
        material = store.put(iter([b'original-source-material']), max_bytes=24, media_type='application/octet-stream')
        ident = SourceNativeIdentity(identity('source-record'), {'position':0}, 0, schema, (material,))
        batch = source_batch_leaf(batch, (ident,), bounds=bounds)
        live = TerminalBlocks(SimpleNamespace(store=store, bounds=bounds), 'p')
        try:
            leaf = live.append_arrow_batch(batch)
            reached = gc._Trace(journal, bounds, typed_roots=True).walk(roots=(leaf,))
            assert reached == {(r.store_id,r.digest) for r in (leaf,schema,material)}
            schemas.clear_cache()
            reader = PublishedArrowRows(leaf, rows=1, first=None, schema_ref=schema, schemas=schemas)
            record = reader.record()
            assert (record.record_id, record.sequence, record.schema_ref, record.material_refs) == (
                ident.record_id, ident.sequence, ident.schema_ref, ident.material_refs)
            assert record.source_position == ident.source_position and record.inline == {'value': 1}
        finally:
            live.close()


def test_failed_native_save_keeps_original_capture_then_retry_saves_dictionary(tmp_path, monkeypatch):
    from demiflow.execution.outputs.terminal_blocks import TerminalBlocks
    from demiflow.execution.storage.block_capture import capture_record_blocks, restore_record_blocks
    with original_store(tmp_path) as (journal, store, bounds):
        live = TerminalBlocks(SimpleNamespace(store=store, bounds=bounds), 'p')
        live.append_arrow_batch(_native('nested_dictionary'), durable=False)
        capture = capture_record_blocks(live, bounds=bounds)
        saved = restore_record_blocks(capture, services=SimpleNamespace(store=store, bounds=bounds), frame_call=None, blocks_type=TerminalBlocks)
        live.close(); capture.close()
        before = saved.native_holdings(bounds=bounds)
        original = store._publish_staged
        def fail(operation, pending, ref):
            raise OSError('save interrupted before original publication')
        with monkeypatch.context() as patch:
            patch.setattr(store, '_publish_staged', fail)
            with pytest.raises(OSError, match='save interrupted'):
                saved.manifest_partitions()
        after = saved.native_holdings(bounds=bounds)
        assert before.revision == after.revision and before.holdings == after.holdings
        assert saved.rows == 2
        del before, after  # Keep both original failure assertions, then retire their query pins.
        try:
            assert saved.manifest_partitions()[0]['rows'] == 2
            assert not saved.native_holdings(bounds=bounds).holdings
        finally:
            saved.close()


def test_source_native_empty_batch_keeps_original_schema_and_zero_rows(tmp_path):
    import pyarrow as pa
    from demiflow.execution.outputs.terminal_blocks import TerminalBlocks
    from demiflow.execution.outputs.arrow_rows import source_batch_leaf
    with original_store(tmp_path) as (_, store, bounds):
        batch = pa.record_batch([pa.array([], type=pa.int64())], names=['x'])
        batch = source_batch_leaf(batch, (), bounds=bounds)
        live = TerminalBlocks(SimpleNamespace(store=store, bounds=bounds), 'p')
        try:
            ref = live.append_arrow_batch(batch)
            raw = b''.join(store.read(ref,max_bytes=ref.size_bytes))
            assert pa.ipc.open_stream(raw).read_next_batch().equals(batch,check_metadata=True)
            assert live.rows == 0 and live.bytes == len(raw)
        finally:live.close()


def test_native_frame_rejects_before_pending_then_tracks_capture_and_last_exit(tmp_path):
    from demiflow.execution.outputs.terminal_blocks import TerminalBlocks
    from demiflow.execution.storage.block_capture import capture_record_blocks
    from demiflow.execution.worker.frame_workspace import FrameWorkspace
    with original_store(tmp_path) as (_, store, bounds):
        wakes = []
        frame = FrameWorkspace(bounds.max_resident_bytes, wakes.append)
        live = TerminalBlocks(SimpleNamespace(store=store,bounds=bounds),'p')
        def account(owner, snapshot):
            frame.account_native(owner, snapshot, bounds=bounds)
        live.bind_native_accounting(account,bounds=bounds)
        original = frame.limit
        frame.limit = frame.native_bytes + 1
        with pytest.raises(DataflowError,match='Native holding'):
            live.append_arrow_batch(_native('slice'),durable=False)
        assert live.rows == live.bytes == 0 and not live.native_holdings(bounds=bounds).holdings
        frame.limit = original
        live.append_arrow_batch(_native('slice'),durable=False)
        capture = capture_record_blocks(live,bounds=bounds)
        live.close()
        assert frame.native_bytes >= 8000
        capture.close()
        import gc, weakref
        refs = [weakref.ref(live), weakref.ref(capture)]
        del live, capture
        gc.collect()
        assert all(ref() is None for ref in refs)
        assert frame.native_bytes == 0 and 'native' in wakes


def test_original_operation_partial_stream_cancel_and_reordered_retry(tmp_path):
    """Q1: cancellation retains the original prefix; reordered bytes cannot replace it."""
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.storage.staging import staging_paths
    with original_store(tmp_path) as (journal, store, bounds):
        operation = identity('partial-cancelled-operation')
        def cancelled():
            yield b'first'
            raise DataflowError('CANCELLED', 'Original producer cancelled')
        slots = store.open_file_slots
        with pytest.raises(DataflowError, match='cancelled'):
            store.put(cancelled(), max_bytes=10, media_type=RECORDS_MEDIA, operation_id=operation)
        owner, pending = staging_paths(store.root, store.store_id, operation)
        inode, charge = owner.stat().st_ino, journal.storage_admission_usage()
        assert pending.read_bytes() == b'first'
        with pytest.raises(DataflowError, match='prefix'):
            store.put(iter((b'other', b'first')), max_bytes=10, media_type=RECORDS_MEDIA, operation_id=operation)
        assert owner.stat().st_ino == inode and journal.storage_admission_usage() == charge
        ref = store.put(iter((b'first', b'other')), max_bytes=10, media_type=RECORDS_MEDIA, operation_id=operation)
        assert b''.join(store.read(ref, max_bytes=10)) == b'firstother'
        assert not owner.exists() and not pending.exists() and store.open_file_slots == slots


def test_native_close_finishes_all_holds_when_observer_fails(tmp_path):
    """Q3: observer failure cannot leave a second native parent silently retained."""
    from demiflow.execution.outputs.terminal_blocks import TerminalBlocks
    from demiflow.execution.storage.block_capture import capture_record_blocks
    with original_store(tmp_path) as (_, store, bounds):
        live = TerminalBlocks(SimpleNamespace(store=store, bounds=bounds), 'p')
        live.append_arrow_batch(_native('plain'), durable=False)
        live.append_arrow_batch(_native('dictionary'), durable=False)
        capture = capture_record_blocks(live, bounds=bounds)
        def failed():
            raise RuntimeError('Original instance wakeup failed')
        live.bind_native_wakeup(failed)
        capture.bind_native_wakeup(failed)
        for owner in (live, capture):
            with pytest.raises(RuntimeError, match='wakeup'):
                owner.close()
            assert not owner.native_holdings(bounds=bounds).holdings
            owner.close()
