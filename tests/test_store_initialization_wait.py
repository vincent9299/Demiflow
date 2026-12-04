"""Concurrent Actions may wait for the same original physical lease, boundedly."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Event
import time

import pytest

from demiflow.execution.storage.lease import exclusive_access
from demiflow.execution.storage.objects import RunArtifactStore
from test_runtime_v3_artifact_accounting import store_fixture


def test_store_initialization_waits_for_original_inode_and_keeps_it_after_open(tmp_path):
    with store_fixture(tmp_path) as (_, store, port):
        identity = store._lease_identity
        root, bounds = store.root, store._bounds
        store.close()
        entered = Event()
        def open_store():
            entered.set()
            return RunArtifactStore(root=root, store_id=store.store_id, journal=port, bounds=bounds)
        with ThreadPoolExecutor(1) as executor:
            with exclusive_access(root, identity):
                future = executor.submit(open_store)
                assert entered.wait(1)
                time.sleep(.03)
                assert not future.done()
            opened = future.result(2)
            try:
                assert opened._lease_identity == identity
                with pytest.raises(BlockingIOError):
                    with exclusive_access(root, identity):
                        pass
            finally:
                opened.close()


def test_initialization_wait_expires_within_original_bound_and_returns_file_slots(tmp_path):
    with store_fixture(tmp_path) as (_, store, port):
        identity, root = store._lease_identity, store.root
        store.close()
        before = store.open_file_slots
        with exclusive_access(root, identity):
            started = time.monotonic()
            with pytest.raises(BlockingIOError):
                RunArtifactStore(root=root, store_id=store.store_id, journal=port,
                                 bounds=replace(store._bounds, timeout_ms=25))
            elapsed = time.monotonic() - started
            assert .02 <= elapsed < 1
        assert store.open_file_slots == before
