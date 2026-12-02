"""Work-scoped artifact operations use the original Worker and SQLite authority."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
from dataclasses import asdict, replace

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow import ArtifactCommand, Record, WORK_COMPLETION_MEDIA
from demiflow.execution.contracts.dataflow_codec import encode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import _encode_payload, encode_record
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.journal.dataflow_authority import DriverJournalService
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.storage.gc import collect_published_orphans
from demiflow.execution.storage.objects import RunArtifactStore
from demiflow.execution.worker import runtime
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from test_runtime_v3_artifact_accounting import consumed, store_fixture
from test_runtime_v3_published_gc import put
from test_work_completion_contract import completion


def test_complete_work_hold_retains_typed_leaves_and_collects_after_last_owner(tmp_path):
    with store_fixture(tmp_path) as (run, store, port):
        shared = put(store, b'shared leaf')
        other = put(store, b'other leaf')
        same_shape_as_ref = asdict(replace(shared, digest='c' * 64, key='c' * 64))
        row = {'user-data': same_shape_as_ref}
        record = Record(identity(['row']), {'index': 0}, None, row,
                        len(_encode_payload(row, max_bytes=4096)), 0, material_refs=(shared,))
        row_ref = put(store, encode_record(record, port._bounds), 'application/x-demiflow-record-v3')
        first = put(store, encode_wire(completion(buffers=(row_ref,)), type_name='WorkCompletion',
                                       bounds=port._bounds), WORK_COMPLETION_MEDIA)
        second = put(store, encode_wire(completion(buffers=(shared, other)), type_name='WorkCompletion',
                                        bounds=port._bounds), WORK_COMPLETION_MEDIA)
        owner = 'one-owner-two-roots'
        receipt = store.retain_closure(first, owner=owner)
        assert receipt.present is True and receipt.charged_bytes == 0
        assert store.retain_closure(first, owner=owner) == receipt
        assert store.retain_closure(second, owner=owner).present
        store.retain(shared, owner=owner)
        charge = consumed(run)
        assert store.release_closure(first, owner=owner).present is None
        store.release(shared, owner=owner)
        assert consumed(run) == charge
        with run.journal._connection() as db:
            assert db.execute('SELECT digest FROM runtime_artifact_closure_members WHERE owner=?', (owner,)).fetchall() == sorted(
                [(ref.digest,) for ref in (second, shared, other)], key=lambda row: row[0])

        store.close()
        assert not collect_published_orphans(port._action, bounds=port._bounds)['blocked']
        assert not store.inspect(first) and not store.inspect(row_ref)
        assert all(store.inspect(ref) for ref in (second, shared, other))
        root = RunArtifactStore(root=store.root, store_id=store.store_id, journal=port, bounds=port._bounds)
        try:
            released = root.release_closure(second, owner=owner)
            assert root.release_closure(second, owner=owner) == released
            assert consumed(run) > 0
        finally:
            root.close()
        result = collect_published_orphans(port._action, bounds=port._bounds)
        assert result['removed'] == 3 and consumed(run) == 0


def test_material_hold_rejects_missing_leaf_or_unknown_typed_carrier(tmp_path):
    with store_fixture(tmp_path) as (run, store, port):
        absent = put(store, b'absent')
        store._object_path(absent).unlink()
        root = put(store, encode_wire(completion(buffers=(absent,)), type_name='WorkCompletion',
                                      bounds=port._bounds), WORK_COMPLETION_MEDIA)
        unknown = put(store, b'unknown carrier', 'application/x-unregistered-material')
        for ref in (root, unknown):
            with pytest.raises(DataflowError, match='CORRUPT_ARTIFACT'):
                store.retain_closure(ref, owner='attempted')
        with run.journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_artifact_closures').fetchone() == (0,)


def test_repeated_leaf_across_roots_still_counts_in_the_original_membership_window(tmp_path, monkeypatch):
    from demiflow.execution.journal import run_journal

    monkeypatch.setattr(run_journal, '_MAX_ARTIFACT_OWNERS', 3)
    with store_fixture(tmp_path) as (run, store, port):
        leaf = put(store, b'one shared leaf')
        first, second = (
            put(store, encode_wire(completion(buffers=(leaf,), **options), type_name='WorkCompletion',
                                   bounds=port._bounds), WORK_COMPLETION_MEDIA)
            for options in ({}, {'completion_reason': 'terminal_satisfied'})
        )
        assert store.retain_closure(first, owner='same-owner').present
        with pytest.raises(DataflowError, match='membership exceeds the owner bound'):
            store.retain_closure(second, owner='same-owner')
        with run.journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_artifact_closure_members').fetchone() == (2,)
            assert db.execute('SELECT status FROM runtime_artifact_closures').fetchall() == [('complete',)]
        store.release_closure(first, owner='same-owner')
        assert store.retain_closure(second, owner='same-owner').present
        store.close()


def test_handoff_and_cut_channel_wrappers_hold_the_same_actual_buffer(tmp_path):
    from demiflow.execution.exchange import dataflow_channels as exchange
    from test_runtime_v3_x import make_record
    from test_whole_channel_completion import _channel, _cut, _frontier, _physical, _services, _snapshot

    with store_fixture(tmp_path) as (run, store, port):
        spec = _channel('outgoing', 'p1', 'p2')
        physical = _physical(store, (), spec)
        state = exchange.open_channels((spec,), services=_services(store))
        state.restore_channel(spec.channel_id, {**state.snapshot_document(spec.channel_id),
            'sequence_next': 1})  # Original historical frontier for this retained row.
        seq = 0  # Original producer route ordinal; the channel never issues it.
        record = make_record({'body': 7}, sequence=seq)
        state.enqueue(spec.channel_id, seq, exchange.encode_record(record, bounds=physical.bounds))
        completed, original = _snapshot(state, physical, store, _frontier(emitted=(spec.edge_id,)))
        wrapped = exchange.bind_completion_channels(completed, cut=_cut(completed), physical=physical,
                                                   store=store, bounds=physical.bounds)
        for owner, ref in (('producer', original[spec.channel_id]), ('checkpoint', wrapped[spec.channel_id])):
            assert store.retain_closure(ref, owner=owner).present
        with run.journal._connection() as db:
            producer = {row[0] for row in db.execute(
                "SELECT digest FROM runtime_artifact_closure_members WHERE owner='producer'")}
            checkpoint = {row[0] for row in db.execute(
                "SELECT digest FROM runtime_artifact_closure_members WHERE owner='checkpoint'")}
        assert len(producer & checkpoint) == 1
        assert producer - checkpoint == {original[spec.channel_id].digest}
        assert checkpoint - producer == {wrapped[spec.channel_id].digest}
        store.close()


def test_authentic_worker_loading_admits_only_original_kernel_scratch(tmp_path, monkeypatch):
    original = runtime.load_worker_programs
    seen = []

    def load(assignment, *, store, **kwargs):
        with store.scratch(max_bytes=100000, max_io_bytes=70000) as scratch:
            scratch.append(b'a' * 70000)
            assert scratch.read_at(69999, 1) == b'a'
            seen.append(scratch.operation)
        with pytest.raises(DataflowError, match='does not prove the original program scratch owner'):
            put(store, b'unrelated publication')
        return original(assignment, store=store, **kwargs)

    monkeypatch.setenv('DEMIFLOW_RESOURCE_ROOT', str(tmp_path / 'capacity'))
    monkeypatch.setattr(runtime, 'load_worker_programs', load)
    with RunContext.start(tmp_path / 'run') as run, _local_execution(worker_mode='thread', workers=1):
        assert data.range(1).map(lambda row: row).take_all(max_rows=1, max_bytes=65536) == [{'id': 0}]
        assert seen
        with run.journal._connection() as db:
            rows = db.execute('SELECT worker_origin,publication FROM runtime_dataflow_staging '
                              'WHERE reservation_id IN (%s)' % ','.join('?' for _ in seen), seen).fetchall()
        assert len(rows) == len(seen) and all(origin and publication is None for origin, publication in rows)


def test_real_worker_wait_release_only_cleans_its_original_material(tmp_path, monkeypatch):
    registrations = {}
    original_register = DriverJournalService.register_worker
    original_push = WorkerGraphRunner._push_node
    done = []

    def register(service, lease, occurrences, **options):
        result = original_register(service, lease, occurrences, **options)
        if options.get('work') is not None and options.get('business_enabled', True):
            registrations[lease.allocation_id] = (service, lease, occurrences, options)
        return result

    def push(runner, occurrence, input_port, record):
        if done or runner.e._node_specs[occurrence].kind != 'transform':
            return original_push(runner, occurrence, input_port, record)
        store = runner.services.store
        client = runner.services.journal
        service, lease, occurrences, options = registrations[client._lease.allocation_id]
        ref = put(store, b'original work material')
        assert b''.join(store.read(ref, max_bytes=1024)) == b'original work material'
        store.retain(ref, owner='work-direct')
        store.retain_closure(ref, owner='work-closure')
        # A distinct trusted driver owner must not be released by the work view.
        service.artifact(ArtifactCommand(identity(['independent-pin']), 'pin', ref, 'driver-owner', 0),
                         lease=None)
        with store.scratch(max_bytes=128, max_io_bytes=128) as scratch:
            scratch.append(b'cleanup extent')
            prior = service._worker_binding(lease.allocation_id)['revision']
            original_register(service, lease, occurrences, **{**options, 'business_enabled': False})
            assert service._worker_binding(lease.allocation_id)['revision'] == prior + 1
            for forbidden in (ArtifactCommand(identity(['late pin']), 'pin', ref, 'late-pin', 0),
                              ArtifactCommand(identity(['late material']), 'begin_staging', None, store.store_id, 32),
                              ArtifactCommand(identity(['late growth']), 'grow_staging', None, scratch.operation, 256)):
                event = client._event('artifact', forbidden.operation_id, asdict(forbidden))
                assert service.dispatch(event).error_code == 'FENCED'
            cleanup = ArtifactCommand(identity(['stale-inspect', scratch.operation]),
                                      'inspect', None, scratch.operation, 0)
            stale = client._event('artifact', cleanup.operation_id, asdict(cleanup))
            stale = replace(stale, assignment_epoch=stale.assignment_epoch + 1, payload=asdict(cleanup))
            assert service.dispatch(stale).error_code == 'FENCED'
            with pytest.raises(DataflowError, match='FENCED'):
                store.release(ref, owner='driver-owner')
            assert client.artifact(ArtifactCommand(identity(['inspect', scratch.operation]),
                                   'inspect', None, scratch.operation, 0)).present
            assert store.release_closure(ref, owner='work-closure').present is None
            store.release(ref, owner='work-direct')
        done.append(ref)
        raise DataflowError('CANCELLED', 'original material cleanup probe ended')

    monkeypatch.setenv('DEMIFLOW_RESOURCE_ROOT', str(tmp_path / 'capacity'))
    monkeypatch.setattr(DriverJournalService, 'register_worker', register)
    monkeypatch.setattr(WorkerGraphRunner, '_push_node', push)
    with (pytest.raises(DataflowError, match='original material cleanup probe ended'),
          RunContext.start(tmp_path / 'run') as run, _local_execution(worker_mode='thread', workers=1)):
        data.range(1).map(lambda row: row).take_all(max_rows=1, max_bytes=65536)
    assert len(done) == 1
    owners, _ = run.journal.artifact_owners(done[0], limit=10)
    assert owners == ('driver-owner',)


def test_binding_revision_change_between_worker_auth_and_sql_leaves_no_reservation(tmp_path, monkeypatch):
    attempt = identity(['binding race scratch'])
    registrations = {}
    original_register = DriverJournalService.register_worker
    original_artifact = DriverJournalService.artifact
    original_push = WorkerGraphRunner._push_node

    def register(service, lease, occurrences, **options):
        result = original_register(service, lease, occurrences, **options)
        if options.get('work') is not None:
            registrations[lease.allocation_id] = (occurrences, options)
        return result

    def change_phase(service, command, *, lease, binding=None):
        if command.operation_id == attempt and command.kind == 'begin_staging':
            occurrences, options = registrations[lease.allocation_id]
            assert binding[4] == service._worker_binding(lease.allocation_id)['revision']
            original_register(service, lease, occurrences, **{**options, 'business_enabled': False})
        return original_artifact(service, command, lease=lease, binding=binding)

    def push(runner, occurrence, input_port, record):
        if runner.e._node_specs[occurrence].kind == 'transform':
            with runner.services.store.scratch(max_bytes=32, max_io_bytes=32, stage_id=attempt):
                raise AssertionError('old binding acquired storage after the phase changed')
        return original_push(runner, occurrence, input_port, record)

    monkeypatch.setenv('DEMIFLOW_RESOURCE_ROOT', str(tmp_path / 'capacity'))
    monkeypatch.setattr(DriverJournalService, 'register_worker', register)
    monkeypatch.setattr(DriverJournalService, 'artifact', change_phase)
    monkeypatch.setattr(WorkerGraphRunner, '_push_node', push)
    with (pytest.raises(DataflowError, match='binding changed before the transaction'),
          RunContext.start(tmp_path / 'run') as run, _local_execution(worker_mode='thread', workers=1)):
        data.range(1).map(lambda row: row).take_all(max_rows=1, max_bytes=65536)
    with run.journal._connection() as db:
        assert db.execute('SELECT 1 FROM runtime_dataflow_staging WHERE reservation_id=?',
                          (attempt,)).fetchone() is None
