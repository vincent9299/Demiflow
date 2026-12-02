"""Closing a storage view retires growth while preserving its actual cleanup."""
from dataclasses import replace
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow import ArtifactCommand
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.storage.staging import CheckpointArtifactPort
from test_runtime_v3_artifact_accounting import consumed, store_fixture


def test_closed_writer_cannot_pin_or_grow_but_existing_scratch_cleans(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (run, store, port):
        ref = store.put(iter([b'original']), max_bytes=8, media_type='application/octet-stream')
        store.retain(ref, owner='original-owner')
        commands = []
        original = port.artifact
        def observed(command):
            commands.append(command.kind)
            return original(command)
        monkeypatch.setattr(port, 'artifact', observed)
        with store.scratch(max_bytes=128 * 1024, max_io_bytes=16) as scratch:
            scratch.append(b'work')
            assert consumed(run) > ref.size_bytes
            store.close()
            before = len(commands)
            with pytest.raises(DataflowError, match='scope is closed'):
                store.retain(ref, owner='new-owner')
            with pytest.raises(DataflowError, match='scope is closed'):
                store.retain_observed(ref, owner='new-owner', observe=lambda chunks: tuple(chunks), chunk_bytes=8)
            with pytest.raises(DataflowError, match='scope is closed'):
                scratch.append(b'more')  # Even if the earlier reservation has spare bytes.
            with pytest.raises(DataflowError, match='scope is closed'):
                scratch.reserve_capacity(100 * 1024)
            assert len(commands) == before
            store.release(ref, owner='original-owner')
        assert commands[-1] == 'release_staging'
        assert consumed(run) == ref.size_bytes
        assert b''.join(store.read(ref, max_bytes=8)) == b'original'
        assert not list((store.root / store.store_id / 'staging').iterdir())


def test_checkpoint_view_rejects_foreign_purpose_before_forwarding():
    seen = []
    port = CheckpointArtifactPort(SimpleNamespace(artifact=lambda command: seen.append(command) or command),
        allocation_scope_id='a' * 64, checkpoint_id='cut', checkpoint_capture_id='b' * 64)
    base = ArtifactCommand(identity('operation'), 'begin_staging', None, 'run', 16)
    forwarded = port.artifact(base)
    assert (forwarded.allocation_scope_id, forwarded.checkpoint_id, forwarded.checkpoint_capture_id) == (
        'a' * 64, 'cut', 'b' * 64)
    for changes in ({'allocation_scope_id': 'c' * 64},
                    {'checkpoint_id': 'foreign', 'checkpoint_capture_id': 'b' * 64},
                    {'checkpoint_id': 'cut', 'checkpoint_capture_id': 'c' * 64}):
        with pytest.raises(DataflowError, match='original checkpoint capture'):
            port.artifact(replace(base, **changes))
    assert seen == [forwarded]
