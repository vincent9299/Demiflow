"""Capture admission reads original facts; only staging mutations take GC/write locks."""
from contextlib import contextmanager
from dataclasses import replace
import json
from demiflow.execution.contracts.dataflow_codec import encode_wire
from threading import Event
import time

import pytest

from demiflow.errors import ExecutionConflict
from demiflow.execution.contracts.dataflow import ArtifactCommand, thaw_record_value
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.storage.staging import StagingLease, staging_paths
from test_checkpoint_capture_registration import _amounts, _bound_worker, _register


def _command(store, root, capture):
    return ArtifactCommand(identity('admission writer'), 'begin_staging', None, store.store_id, 128,
        checkpoint_id=root['cut_id'], checkpoint_capture_id=capture)


def test_capture_preflight_is_a_consistent_read_without_gc_or_mutation(tmp_path, monkeypatch):
    with _bound_worker(tmp_path) as (_, service, lease, work, client, store):
        root, cut_key, capture, _ = _register(service, lease, work)
        command = _command(store, root, capture)
        event = client._event('artifact', command.operation_id, json.loads(encode_wire(command, type_name='ArtifactCommand', bounds=service._bounds))['payload'])
        payload = thaw_record_value(event.payload)
        journal = service._journal
        original_connection = journal._connection
        statements = []

        @contextmanager
        def traced(*, write=False):
            assert not write
            with original_connection() as db:
                db.set_trace_callback(statements.append)
                try:
                    yield db
                finally:
                    db.set_trace_callback(None)

        def no_writer(*args, **kwargs):
            pytest.fail('Preflight must not acquire the publication/GC transaction')

        with monkeypatch.context() as patch:
            patch.setattr(journal, '_connection', traced)
            patch.setattr(journal, 'execution_guard', no_writer)
            actual_lease, _ = service._authorize_worker_rpc(event, payload)
            assert actual_lease == lease
            with pytest.raises(DataflowError, match='different work'):
                service._authorize_worker_rpc(replace(event, work_id=identity('wrong work')), payload)
            with pytest.raises(DataflowError, match='original authorization'):
                service._authorize_worker_rpc(replace(event, fence=identity('wrong fence')), payload)
            with original_connection() as db:
                db.execute('BEGIN')
                with pytest.raises(ExecutionConflict, match='Stale execution owner'):
                    journal._check_execution_owner(db, identity('wrong owner'), readonly=True)
        assert statements.count('BEGIN') == 3
        assert all(sql.upper().startswith(('SELECT ', 'BEGIN', 'PRAGMA PAGE_SIZE', 'PRAGMA PAGE_COUNT'))
                   for sql in statements)
        assert _amounts(journal) == (1024, {cut_key: 1024})
        journal.close_checkpoint_storage(service._fence, cut_key=cut_key, bounds=service._bounds)
        with pytest.raises(DataflowError, match='closed'):
            service._authorize_worker_rpc(event, payload)


@pytest.mark.parametrize('close_at', ['queued', 'before_staging'])
def test_capture_close_is_rechecked_at_dispatch_and_at_actual_staging(tmp_path, monkeypatch, close_at):
    with _bound_worker(tmp_path) as (_, service, lease, work, client, store):
        root, cut_key, capture, _ = _register(service, lease, work)
        command = _command(store, root, capture)
        event = client._event('artifact', command.operation_id, json.loads(encode_wire(command, type_name='ArtifactCommand', bounds=service._bounds))['payload'])
        owner_path, pending_path = staging_paths(store.root, store.store_id, command.operation_id)
        held = StagingLease.create(owner_path)
        entered, proceed, finished = Event(), Event(), Event()
        original_dispatch, original_artifact = service.dispatch, service.artifact
        original_authorize = service._authorize_worker_rpc
        authorizations = []

        def authorize(*args, **kwargs):
            authorizations.append(args[0].operation_id)
            return original_authorize(*args, **kwargs)

        def dispatch(event):
            if close_at == 'queued':
                entered.set()
                assert proceed.wait(3)
            try:
                return original_dispatch(event)
            finally:
                finished.set()

        def artifact(*args, **kwargs):
            service._journal.close_checkpoint_storage(service._fence, cut_key=cut_key, bounds=service._bounds)
            return original_artifact(*args, **kwargs)

        try:
            with monkeypatch.context() as patch:
                patch.setattr(service, '_authorize_worker_rpc', authorize)
                patch.setattr(service, 'dispatch', dispatch)
                if close_at == 'before_staging':
                    patch.setattr(service, 'artifact', artifact)
                assert service.submit(event)
                if close_at == 'queued':
                    assert entered.wait(3)
                    assert authorizations == [event.operation_id]
                    service._journal.close_checkpoint_storage(service._fence, cut_key=cut_key, bounds=service._bounds)
                    proceed.set()
                assert finished.wait(3)
                deadline = time.monotonic() + 3
                while not (replies := service.poll_replies(max_replies=1)) and time.monotonic() < deadline:
                    time.sleep(.005)
                reply, = replies
                assert reply.reply.status == 'error' and reply.reply.error_code == 'FENCED'
                assert authorizations == [event.operation_id] * 2
                assert _amounts(service._journal)[0] == 0
                service.acknowledge_reply(reply)
        finally:
            proceed.set()
            pending_path.unlink(missing_ok=True)
            held.remove()
            held.close()


def test_read_staging_owner_cannot_authorize_settlement_after_binding_changes(tmp_path, monkeypatch):
    with _bound_worker(tmp_path) as (_, service, lease, work, client, store):
        root, cut_key, capture, _ = _register(service, lease, work)
        command = _command(store, root, capture)
        owner_path, pending_path = staging_paths(store.root, store.store_id, command.operation_id)
        held = StagingLease.create(owner_path)
        journal = service._journal
        original_owner = journal.dataflow_staging_owner
        try:
            client.artifact(command)
            before = _amounts(journal)
            with monkeypatch.context() as patch:
                def no_writer(*args, **kwargs):
                    pytest.fail('Reading staging ownership must not take the publication/GC transaction')
                patch.setattr(journal, 'execution_guard', no_writer)
                assert original_owner(service._fence, command.operation_id)[-1] is False
                with pytest.raises(ExecutionConflict, match='Stale execution owner'):
                    original_owner(identity('old fence'), command.operation_id)

            def read_then_change(*args, **kwargs):
                result = original_owner(*args, **kwargs)
                service.register_worker(lease, ('occurrence',), work=work, assignment_epoch=3,
                                        business_enabled=False)
                return result

            release = replace(command, operation_id=identity('release read staging'),
                kind='release_staging', owner=command.operation_id, size_bytes=0)
            with monkeypatch.context() as patch:
                patch.setattr(journal, 'dataflow_staging_owner', read_then_change)
                with pytest.raises(DataflowError, match='FENCED'):
                    client.artifact(release)
            assert _amounts(journal) == before
            assert original_owner(service._fence, command.operation_id)[-1] is False
            client.artifact(release)
            journal.close_checkpoint_storage(service._fence, cut_key=cut_key, bounds=service._bounds)
            assert _amounts(journal)[0] == 0
        finally:
            pending_path.unlink(missing_ok=True)
            held.remove()
            held.close()


def test_replaced_database_owner_keeps_original_fenced_reply(tmp_path):
    with _bound_worker(tmp_path) as (_, service, lease, work, client, store):
        root, cut_key, capture, _ = _register(service, lease, work)
        command = _command(store, root, capture)
        event = client._event('artifact', command.operation_id, json.loads(encode_wire(command, type_name='ArtifactCommand', bounds=service._bounds))['payload'])
        journal = service._journal
        before = _amounts(journal)
        try:
            with journal._connection(write=True) as db:
                db.execute('UPDATE runtime_owner SET fence=?', (identity('replacement owner'),))
                db.commit()
            reply = service.dispatch_reply(event)
            assert reply.status == 'error' and reply.error_code == 'FENCED', dict(reply.payload or {})
            assert _amounts(journal) == before
        finally:
            with journal._connection(write=True) as db:
                db.execute('UPDATE runtime_owner SET fence=?', (service._fence,))
                db.commit()
        journal.close_checkpoint_storage(service._fence, cut_key=cut_key, bounds=service._bounds)
