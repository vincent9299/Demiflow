"""Confirmed restore admits caller metadata and both real range readers."""
from contextlib import contextmanager, nullcontext
from dataclasses import replace
import gc
import tracemalloc
import weakref

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import encode_frame
from demiflow.execution.contracts.recovery_contract import document
from demiflow.execution.executors.dataflow_api import make_action_request
from demiflow.execution.outputs.manifests import (
    MANIFEST_MEDIA, PUBLICATION_SCHEMA, build_work_manifest,
)
from demiflow.execution.outputs.terminals import TerminalSubscription
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.storage.objects import RunArtifactStore
from demiflow.execution.storage.staging import DriverArtifactPort
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from test_chunk_contract import chunk, done, work
from test_output_combine_v4 import blocks, combine
from test_runtime_v3_real_seams import PreparationOnly
from test_runtime_v3_record_materials import record


@contextmanager
def original_control_store(path):
    with pytest.raises(PreparationOnly):
        with RunContext.start(path / 'run', limits={'max_control_bytes': 1024**2}) as run:
            dataset = data.from_items([])
            request = make_action_request(dataset._executor, dataset._source, dataset._plan,
                                          kind='take', arguments={'limit': 1})
            policy, bounds = resolve_runtime_policy({}, run.limits, provider='local')
            bounds = replace(bounds, max_spill_bytes=4 * 1024**2)
            port = DriverArtifactPort(request.action, bounds=bounds)
            store = RunArtifactStore(root=run.directory / '.dataflow-store',
                                     store_id=policy.store_id, journal=port, bounds=bounds)
            assert run.limits['max_control_bytes'] == bounds.max_control_bytes == 1024**2
            yield store, bounds
            raise PreparationOnly()


def wide_confirmed_material(store, bounds):
    original = work(chunk())
    writer = blocks(store, bounds)
    try:
        value = record({'id': 0, 'body': 'x' * 16000}, bounds)
        writer.append(value, encode_frame(value, bounds))
        manifest = build_work_manifest(action_id='action-1', sink_id='sink', work=original,
            partitions=writer.manifest_partitions(), columns=['id', 'body'], schema_ref=None,
            non_mapping_values=False, bounds=bounds)
        raw = document(manifest, bounds.max_control_bytes)
        ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=MANIFEST_MEDIA)
    finally:
        writer.close()
    cumulative = combine([ref], [original], store, bounds)
    publication = dict(schema=PUBLICATION_SCHEMA, commit_id='commit-1',
                       sink_id='sink', manifest=cumulative)
    facts = ((original, ref, done(original.chunk, channels={}, sinks={'sink': ref})),)
    return publication, facts


@pytest.mark.parametrize('maximum,accepted', [(98304, False), (131072, False), (262144, True)])
def test_original_wide_record_restore_shares_one_real_read_window(tmp_path, maximum, accepted):
    with original_control_store(tmp_path) as (store, bounds):
        publication, facts = wide_confirmed_material(store, bounds)

        def restore(limit):
            value = TerminalSubscription(replace(bounds, max_resident_bytes=limit), None,
                                         batch_commands=nullcontext, store=store)
            try:
                value.restore(publication, store=store, work_outputs=facts)
                assert value.replay_pending
            finally:
                value.close()

        # Imports and first-path caches are outside the measured restore. The
        # caller's already-owned facts remain outside tracemalloc, so this is
        # only a lower bound on total resident use, not an RSS measurement.
        restore(bounds.max_resident_bytes)
        gc.collect()
        tracemalloc.start()
        try:
            if accepted:
                restore(maximum)
            else:
                with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
                    restore(maximum)
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        assert peak < maximum


def test_caller_facts_are_admitted_before_reading_any_original_manifest(tmp_path, monkeypatch):
    with original_control_store(tmp_path) as (store, bounds):
        publication, facts = wide_confirmed_material(store, bounds)
        value = TerminalSubscription(replace(bounds, max_resident_bytes=4096), None,
                                     batch_commands=nullcontext, store=store)
        def unexpected_read(*args, **kwargs):
            pytest.fail('caller facts must be admitted before artifact reads')
        monkeypatch.setattr(store, 'read', unexpected_read)
        try:
            with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
                value.restore(publication, store=store, work_outputs=facts)
        finally:
            value.close()


def test_closed_restore_readers_release_callbacks_without_cycle_gc(tmp_path, monkeypatch):
    from demiflow.execution.outputs.replay import PublishedRecordReader
    with original_control_store(tmp_path) as (store, bounds):
        publication, facts = wide_confirmed_material(store, bounds)
        original = PublishedRecordReader.__init__
        readers = []
        def observed(self, *args, **kwargs):
            original(self, *args, **kwargs)
            readers.append(weakref.ref(self))
        monkeypatch.setattr(PublishedRecordReader, '__init__', observed)
        enabled = gc.isenabled()
        gc.disable()
        try:
            value = TerminalSubscription(bounds, None, batch_commands=nullcontext, store=store)
            try:
                value.restore(publication, store=store, work_outputs=facts)
            finally:
                value.close()
            assert len(readers) >= 3  # Both comparison readers plus the one replay reader.
            assert all(ref() is None for ref in readers)
        finally:
            if enabled:
                gc.enable()
