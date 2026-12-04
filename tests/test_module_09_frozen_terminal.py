"""Natural and periodic terminal saves consume one immutable output prefix."""
from dataclasses import replace
from types import SimpleNamespace as NS
import copy
import json
import time

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document
from demiflow.execution.contracts.record_codec import frame_parts
from demiflow.execution.outputs.manifests import MANIFEST_MEDIA
from demiflow.execution.worker import snapshot
from demiflow.execution.worker.dataflow_graph_runner import _capture_sink_manifests
from test_module_09_terminal_restore import terminal_owner
from test_runtime_v3_artifact_accounting import store_fixture
from test_runtime_v3_k import rec
from test_runtime_v3_small_terminal_metadata import unfinished


def close(runner):
    snapshot.close_capture_cleanup_roots(runner)
    runner._terminal_blocks.close()


def test_natural_save_reuses_fixed_roots_after_live_writer_and_metadata_change(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (_, store, _):
        runner, _, expected = terminal_owner(store)
        runner._restore_terminal()
        try:
            capture = snapshot.capture_completion_terminal(runner)
            live = runner._terminal_blocks
            row = rec({'later': 3})
            size, parts = frame_parts(row, runner.bounds)
            try:
                live.append_parts(row, parts, size=size)
            finally:
                parts.close()
            runner._terminal_rows, runner._terminal_bytes = live.rows, live.bytes
            runner._terminal_non_mapping_values = True
            runner.e._prepared_sinks = {'foreign': object()}
            monkeypatch.setattr(live, 'manifest_partitions', lambda: pytest.fail('save inspected live output'))
            writes, put = [], store.put
            def record(chunks, *, max_bytes, media_type):
                result = put(chunks, max_bytes=max_bytes, media_type=media_type)
                if media_type == MANIFEST_MEDIA:
                    writes.append(result)
                return result
            monkeypatch.setattr(store, 'put', record)
            result = runner._terminal_manifests(final=True, retained=({}, {}, {}))
            assert snapshot.capture_completion_terminal(runner) is capture
            assert runner._terminal_manifests(final=False, retained=({}, {}, {})) == result
            assert len(writes) == 1 and capture.frozen.blocks.rows == 2 and live.rows == 3
            actual = json.loads(b''.join(store.read(result['write_lance'], max_bytes=runner.bounds.max_control_bytes)))
            assert actual == expected
        finally:
            close(runner)


@pytest.mark.parametrize('chunked', [False, True])
def test_periodic_and_natural_writer_use_exact_same_frozen_material(tmp_path, chunked):
    with store_fixture(tmp_path) as (_, store, _):
        runner, _, expected = terminal_owner(store, chunked=chunked)
        runner._restore_terminal()
        try:
            capture = snapshot.capture_completion_terminal(runner)
            frozen = capture.frozen
            # Unit handoff of the same frozen prefix to the actual periodic
            # writer; this does not claim checkpoint registration authority.
            handle = snapshot.SnapshotHandle(NS(capture_id='periodic', cut=NS(final=False)),
                frozen.work, runner.services, time.monotonic()+10, 'boundary', (), (), {}, (), None, b'',
                frozen.blocks, frozen.terminal_spec, frozen.schema_ref, frozen.non_mapping_values,
                (), (), frozen.retained_bytes, prepared_sinks=frozen.prepared_sinks,
                prepared_sink_bytes=frozen.metadata_bytes)
            result = snapshot._persist_terminal(handle, ({}, {}, {}))
            assert runner._terminal_manifests(final=True, retained=({}, {}, {})) == result
            actual = json.loads(b''.join(store.read(result['write_lance'], max_bytes=runner.bounds.max_control_bytes)))
            assert actual == expected and not handle.save_roots
        finally:
            close(runner)


def test_prepared_reference_is_frozen_and_reused_only_for_same_actual_roots(tmp_path, monkeypatch):
    with store_fixture(tmp_path) as (_, store, _):
        runner, ref, _ = terminal_owner(store)
        runner._restore_terminal()
        runner.e._prepared_sinks = {'write_lance': ref}
        try:
            capture = snapshot.capture_completion_terminal(runner)
            runner.e._prepared_sinks.clear()
            put = store.put
            def no_new_manifest(chunks, *, max_bytes, media_type):
                assert media_type != MANIFEST_MEDIA, 'prepared original manifest was rewritten'
                return put(chunks, max_bytes=max_bytes, media_type=media_type)
            monkeypatch.setattr(store, 'put', no_new_manifest)
            assert runner._terminal_manifests(final=True, retained=({}, {}, {})) == {'write_lance': ref}
            assert dict(capture.frozen.prepared_sinks) == {'write_lance': ref}
        finally:
            close(runner)


def test_same_work_and_totals_cannot_replace_prepared_content_roots(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        runner, _, expected = terminal_owner(store)
        runner._restore_terminal()
        _, other = unfinished(store, columns=3)
        forged = copy.deepcopy(expected)
        forged['partitions'][0]['data_ref'] = other['partitions'][0]['data_ref']
        raw = document(forged)
        ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=MANIFEST_MEDIA)
        runner.e._prepared_sinks = {'write_lance': ref}
        try:
            with pytest.raises(DataflowError, match='frozen roots or prefix'):
                runner._terminal_manifests(final=False, retained=({}, {}, {}))
            assert runner._terminal_capture.saved is None
            assert not runner._terminal_capture.save_roots
        finally:
            close(runner)


def test_frozen_plan_cannot_be_rebound_during_save(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        runner, _, _ = terminal_owner(store)
        runner._restore_terminal()
        try:
            capture = snapshot.capture_completion_terminal(runner)
            changed = replace(capture.frozen, plan_revision=1)
            with pytest.raises(DataflowError, match='sealed plan'):
                _capture_sink_manifests(changed, services=capture.services, final=False,
                    retained_metadata=({}, {}, {}), save_owner=capture)
            assert not capture.save_roots
        finally:
            close(runner)


def test_closed_capture_releases_original_roots_and_runner_binding(tmp_path):
    with store_fixture(tmp_path) as (_, store, _):
        runner, _, _ = terminal_owner(store)
        runner._restore_terminal()
        try:
            capture = snapshot.capture_completion_terminal(runner)
            runner._terminal_manifests(final=True, retained=({}, {}, {}))
            snapshot.close_capture_cleanup_roots(runner)
            assert capture.closed and capture.retained_bytes == 0
            assert capture.frozen is capture.services is capture._frame_call is capture.saved is None
            with pytest.raises(DataflowError, match='original work'):
                snapshot.capture_completion_terminal(runner)
            with pytest.raises(DataflowError, match='already closed'):
                capture.persist(final=True, retained=({}, {}, {}))
            capture.close()
        finally:
            close(runner)
