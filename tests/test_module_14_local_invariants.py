"""Regression boundaries found by the complete M14 implementation review."""
from contextlib import contextmanager
from dataclasses import asdict, replace
import hashlib
import io
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow import BlockPartition
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from demiflow.execution.storage import lease
from demiflow.execution.storage.arrow_payload import batch_cache
from demiflow.execution.storage.scratch import KernelScratch
from demiflow.execution.storage.segments import RecordBlocks, SegmentForest
from demiflow.execution.storage.segment_prefix import verify_segment_head
from demiflow.execution.storage.state_artifacts import StateArtifacts, atomic_bytes
from test_runtime_v3_artifact_accounting import store_fixture, consumed
from test_runtime_v3_c import bounds, make


@pytest.mark.parametrize('invalid', [-1, True, 1.5, 2**63])
def test_invalid_file_admission_never_changes_original_occupation(tmp_path, invalid):
    with store_fixture(tmp_path) as (_, store, _):
        original = store.open_file_slots
        with pytest.raises(DataflowError):
            with store.file_slots(invalid):
                pytest.fail('invalid file count admitted')
        with pytest.raises(DataflowError):
            store.require_file_slots(invalid)
        with pytest.raises(DataflowError):
            store.available_file_slots(maximum=invalid)
        assert store.open_file_slots == original
        store.close()


def test_scratch_cannot_reenter_or_lose_original_lease(tmp_path):
    with store_fixture(tmp_path) as (run, store, _):
        original = store.open_file_slots
        scratch = KernelScratch(store, max_bytes=1024, max_io_bytes=1024)
        with scratch:
            fd, held, charged = scratch.fd, store.open_file_slots, consumed(run)
            with pytest.raises(DataflowError, match='reopen'):
                scratch.__enter__()
            assert scratch.fd == fd and store.open_file_slots == held and consumed(run) == charged
            scratch.write_at(0, b'original')
            assert scratch.read_at(0, 8) == b'original'
        with pytest.raises(DataflowError, match='reopen'):
            scratch.__enter__()
        assert store.open_file_slots == original and consumed(run) == 0
        store.close()


@pytest.mark.parametrize('kind', ['fifo', 'oversized'])
def test_protocol_header_rejects_unbounded_or_blocking_carrier(tmp_path, monkeypatch, kind):
    path = tmp_path / lease.HEADER
    if kind == 'fifo':
        os.mkfifo(path)
    else:
        path.write_bytes(b' ' * 257)
    original = os.open
    def checked(path, flags, *args, **kwargs):
        assert flags & os.O_NONBLOCK
        return original(path, flags, *args, **kwargs)
    monkeypatch.setattr(os, 'open', checked)
    with pytest.raises(DataflowError, match='bounded regular metadata'):
        lease.protocol_identity(tmp_path)


def test_protocol_replacement_after_read_is_fenced(tmp_path, monkeypatch):
    lease.record_protocol(tmp_path, (1, 2))
    path = tmp_path / lease.HEADER
    original = os.fdopen
    @contextmanager
    def replaced(*args, **kwargs):
        with original(*args, **kwargs) as stream:
            yield stream
        raw = path.read_bytes()
        path.unlink()
        path.write_bytes(raw)
    monkeypatch.setattr(os, 'fdopen', replaced)
    with pytest.raises(DataflowError, match='changed while reading'):
        lease.protocol_identity(tmp_path)


def test_arrow_narrowing_discards_old_batch_and_projection():
    store = SimpleNamespace()
    old = batch_cache(store, bounds())
    old.batch, old._projection = object(), object()
    current = batch_cache(store, bounds(max_resident_bytes=100000))
    assert current is not old and old.batch is None and old._projection is None
    current._projection = object()
    current.close()
    assert current._projection is None


def test_record_frame_head_accepts_same_leaf_and_reads_index_once(tmp_path, monkeypatch):
    from demiflow.execution.contracts.record_codec import RECORD_FRAMES_MEDIA_TYPE
    with store_fixture(tmp_path) as (_, store, _):
        leaf = store.put(iter((b'frame',)), max_bytes=5, media_type=RECORD_FRAMES_MEDIA_TYPE)
        assert verify_segment_head(store, leaf, store._bounds, rows=1, size=5)['height'] == 0
        forest = SegmentForest(store, store._bounds)
        forest.append(leaf, rows=1)
        root = forest.seal()
        read, calls = store.read, []
        def counted(ref, **options):
            calls.append(ref)
            return read(ref, **options)
        monkeypatch.setattr(store, 'read', counted)
        verify_segment_head(store, root, store._bounds, rows=1, size=5)
        assert calls == [root]
        store.close()


def test_restore_mixed_partition_counts_is_atomic(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        live = RecordBlocks(store, store._bounds, 'p', check_stop=lambda: None)
        live._block(None)
        original = live.blocks
        from demiflow.execution.storage.segments import RECORDS_MEDIA
        leaf = store.put(iter((b'',)), max_bytes=1, media_type=RECORDS_MEDIA)
        parts = [dict(partition_id='p' + str(index), data_ref=asdict(leaf), rows=0, bytes=0,
                      block_partition=asdict(BlockPartition('a' * 64, index, count)))
                 for index, count in ((0, 2), (1, 3))]
        from demiflow.execution.outputs.manifests import build_work_manifest
        manifest = build_work_manifest(action_id='action', sink_id='sink', work=make('PartitionWork'),
            partitions=parts, columns=None, schema_ref=None, non_mapping_values=False, bounds=store._bounds)
        with pytest.raises(DataflowError, match='block count'):
            live.restore(manifest)
        assert live.blocks is original and len(live.blocks) == 1
        live.close()
        store.close()


def test_interrupted_layout_creation_retries_missing_empty_blocks(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (_, store, _):
        live = RecordBlocks(store, store._bounds, 'p', check_stop=lambda: None)
        tag = BlockPartition('a' * 64, 0, 3)
        record = replace(make('Record'), block_partition=tag)
        block = live._block
        def interrupted(value):
            if value is not None and value.index == 1:
                raise DataflowError('BUDGET_EXCEEDED', 'injected finite admission failure')
            return block(value)
        with monkeypatch.context() as patch:
            patch.setattr(live, '_block', interrupted)
            with pytest.raises(DataflowError, match='injected'):
                live.append(record, b'row\n')
        assert not live._layouts
        live.append(record, b'row\n')
        assert len(live.blocks) == 3 and live._layouts == {(tag.occurrence_id, 3)}
        live.close()
        store.close()


def test_atomic_write_preserves_preexisting_staging_and_target(tmp_path):
    target = tmp_path / 'state'
    target.write_bytes(b'old')
    pending = tmp_path / 'state.staging'
    pending.write_bytes(b'other original writer')
    with pytest.raises(FileExistsError):
        atomic_bytes(target, b'new')
    assert pending.read_bytes() == b'other original writer' and target.read_bytes() == b'old'


def state(tmp_path, raw=b'{"value":1}'):
    digest = hashlib.sha256(raw).hexdigest()
    (tmp_path / 'state').mkdir()
    path = tmp_path / 'state' / (digest + '.json')
    path.write_bytes(raw)
    context = SimpleNamespace(directory=tmp_path, limits={'max_state_bytes': 1024})
    return StateArtifacts(context), path, dict(state_id='state', path='state/' + path.name,
        bytes=len(raw), sha256=digest)


def test_historical_state_needs_no_live_run_or_clock(tmp_path):
    reader, _, reference = state(tmp_path)
    assert reader.read(reference) == {'value': 1}


@pytest.mark.parametrize('reader_kind', ['state', 'manifest'])
def test_native_carrier_growth_is_bounded_by_original_extent(tmp_path, monkeypatch, reader_kind):
    reader, path, reference = state(tmp_path)
    original, reads = os.read, []
    def growing(fd, maximum):
        reads.append(maximum)
        with path.open('ab') as stream:
            stream.write(b' ' * 65536)
        return original(fd, maximum)
    monkeypatch.setattr(os, 'read', growing)
    with pytest.raises(RecoveryContractError):
        if reader_kind == 'state':
            reader.read(reference)
        else:
            from demiflow.execution.storage.artifact_manifest import _read
            _read(path, 1024, size=reference['bytes'], digest=reference['sha256'])
    assert reads == [reference['bytes'] + 1]


def test_model_read_pins_body_and_rejects_replacement(tmp_path):
    from demiflow.execution.storage.model_store import open_regular_file
    path = tmp_path / 'model'
    path.write_bytes(b'original')
    with pytest.raises(RecoveryContractError, match='changed'):
        with open_regular_file(path) as stream:
            assert stream.read() == b'original'
            path.unlink()
            path.write_bytes(b'original')


def test_model_transfer_checks_original_deadline_after_eof():
    from demiflow.execution.storage.model_store import _transfer
    source = io.BytesIO(b'')
    count = 0
    def check():
        nonlocal count
        count += 1
        if count == 2:
            raise TimeoutError('original deadline')
    with pytest.raises(TimeoutError, match='original deadline'):
        _transfer(source, hashlib.sha256(b'').hexdigest(), 0, check_stop=check)


@pytest.mark.parametrize('suffix', ['', '-journal', '-wal', '-shm'])
def test_private_sqlite_history_rejects_symlink_sidecars(tmp_path, suffix):
    from demiflow.execution.storage.private_journals import inspect_private_journal
    outside = tmp_path / 'outside'
    outside.write_bytes(b'')
    path = tmp_path / 'private.sqlite'
    Path(str(path) + suffix).symlink_to(outside)
    with pytest.raises(RecoveryContractError, match='regular files'):
        inspect_private_journal(path, 1024 * 1024)
    assert outside.read_bytes() == b''


def test_private_lease_history_does_not_follow_relocated_directory(tmp_path):
    from demiflow.execution.storage.private_journals import inspect_private_lease_history
    outside = tmp_path / 'outside'
    outside.mkdir()
    path = tmp_path / 'private.sqlite'
    Path(str(path) + '.leases').symlink_to(outside, target_is_directory=True)
    with pytest.raises(RecoveryContractError, match='original directory'):
        inspect_private_lease_history(path, 1024)


def test_restore_requires_versioned_work_and_keeps_explicit_historical_prefix(tmp_path):
    from demiflow.execution.storage.segments import FINITE_RECORDS_MEDIA, block_chunks, block_totals
    from demiflow.execution.outputs.manifests import build_work_manifest
    from demiflow.execution.contracts.dataflow import ArtifactRef
    with store_fixture(tmp_path) as (_, store, _):
        blocks = RecordBlocks(store, store._bounds, 'p', check_stop=lambda: None, partitioned=False)
        old = b'{"target":"p","n":1}\n'
        leaf = store.put(iter((old,)), max_bytes=len(old), media_type=FINITE_RECORDS_MEDIA)
        prefix = dict(data_ref=asdict(leaf), rows=1, bytes=len(old))
        for value in (dict(rows=1, bytes=len(old), partitions=[prefix]),
                      dict(schema='unknown', rows=1, bytes=len(old), partitions=[prefix])):
            with pytest.raises(DataflowError):
                blocks.restore(value)
            assert blocks.blocks == {} and blocks.rows == 0
        blocks.restore(prefix)
        new = b'{"target":"p","n":2}\n'
        blocks.append(make('Record'), new)
        key = blocks.prepare_blocks()[0]
        tag, combined, rows, size = blocks.seal_block(key)
        assert block_totals(store, combined, store._bounds) == (2, len(old + new))
        assert b''.join(block_chunks(store, combined, store._bounds)) == old + new
        work = build_work_manifest(action_id='action', sink_id='sink', work=make('PartitionWork'),
            partitions=[dict(partition_id='p', data_ref=asdict(combined), rows=rows, bytes=size)],
            columns=['n'], schema_ref=None, non_mapping_values=False, bounds=store._bounds)
        restored = RecordBlocks(store, store._bounds, 'p', check_stop=lambda: None, partitioned=False)
        restored.restore(work)
        assert restored.rows == 2 and restored.columns == ('n',)
        assert restored.seal_block(restored.prepare_blocks()[0])[1] == combined
        restored.close()
        blocks.close()
        store.close()
