"""Logical work retirement keeps genuine capture RPC responsibility alive."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Event

import pytest

from demiflow.execution.contracts.dataflow import ArtifactCommand
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from test_checkpoint_capture_registration import _register, _scoped
from test_release_work_authority import _bound_worker


def test_registered_saver_rpc_survives_logical_work_close_with_original_pending_charge(tmp_path, monkeypatch):
    with _bound_worker(tmp_path) as (_, service, lease, work, client, store):
        registration, _, capture_id, _ = _register(service, lease, work, size=4096)
        view = _scoped(store, registration, capture_id)
        physical = client._root
        entered, release = Event(), Event()
        request = physical._transport.request
        calls = []
        def blocked(event, *, deadline_ms):
            if not calls:
                calls.append(event)
                entered.set()
                assert release.wait(4)
            return request(event, deadline_ms=deadline_ms)
        monkeypatch.setattr(physical._transport, 'request', blocked)
        try:
            with ThreadPoolExecutor(1) as pool:
                result = pool.submit(view.put, iter((b'actual saved bytes',)), max_bytes=128,
                                     media_type='application/octet-stream')
                assert entered.wait(2)
                original = dict(physical._pending)
                assert len(original) == 1 and set(original) == physical._capture_pending
                client.close_work()
                assert client._work_closed and physical._active_work is None
                assert physical._pending == original  # No cancellation, refund or fabricated completion.
                new_work = replace(work, work_id=identity('next original local work'))
                later = physical.bind_work(new_work, assignment_epoch=4)
                with pytest.raises(DataflowError):
                    later.artifact(ArtifactCommand(identity('borrow other capture'), 'begin_staging',
                        None, store.store_id, 128, checkpoint_id=registration['cut_id'],
                        checkpoint_capture_id=capture_id))
                assert physical._pending == original
                with pytest.raises(DataflowError, match='closed'):
                    client.reserve(identity('closed business'), {'io_tokens': 1})
                release.set()
                ref = result.result(4)
                assert b''.join(view.read(ref, max_bytes=128)) == b'actual saved bytes'
                assert not physical._pending and not physical._capture_pending
                later.close_work()
        finally:
            release.set()
            view.close()


def test_ordinary_rpc_still_blocks_work_release_and_incomplete_capture_cannot_bypass(tmp_path, monkeypatch):
    with _bound_worker(tmp_path) as (_, _, _, _, client, store):
        physical = client._root
        entered, release = Event(), Event()
        request = physical._transport.request
        def blocked(event, *, deadline_ms):
            entered.set()
            assert release.wait(4)
            return request(event, deadline_ms=deadline_ms)
        monkeypatch.setattr(physical._transport, 'request', blocked)
        try:
            with ThreadPoolExecutor(1) as pool:
                result = pool.submit(store.put, iter((b'ordinary',)), max_bytes=128,
                                     media_type='application/octet-stream')
                assert entered.wait(2)
                assert physical._pending and not physical._capture_pending
                with pytest.raises(DataflowError, match='have not drained'):
                    client.close_work()
                assert not client._work_closed
                release.set()
                result.result(4)
            client.close_work()
            with pytest.raises(DataflowError):
                client.artifact(ArtifactCommand(identity('capture without cut'), 'begin_staging',
                    None, store.store_id, 128, checkpoint_capture_id=identity('unregistered')))
            with pytest.raises(DataflowError, match='must be paired'):
                client.artifact(ArtifactCommand(identity('cut without capture'), 'begin_staging',
                    None, store.store_id, 128, checkpoint_id=identity('legacy cut')))
            assert not physical._pending and not physical._capture_pending
        finally:
            release.set()
