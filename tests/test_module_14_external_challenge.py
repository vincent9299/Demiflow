"""Actual sealed provider intent, held publication and original SQL budget."""
from contextlib import contextmanager
import fcntl
import os
import sqlite3
import time

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.storage.owned_content import external_challenge_here, publish_external_challenge
from test_module_14_runtime_fixture import prepared as _prepared
from test_module_15_external_challenge import external_reader, original


@contextmanager
def prepared(*args, **kwargs):
    """Pause only automatic publication for faults at its original boundary.

    The real action, seal, host preparation and journal remain intact. These
    publication component tests never start work; the live worker test uses
    the normal unmodified prepare path instead.
    """
    from contextlib import ExitStack
    from unittest.mock import patch
    from demiflow.execution.storage import owned_content
    with ExitStack() as stack:
        with patch.object(owned_content, 'prepare_external_bindings', return_value=None):
            execution = stack.enter_context(_prepared(*args, **kwargs))
        assert not execution._started
        yield execution


@contextmanager
def original_provider(tmp_path):
    root = tmp_path / 'provider'
    root.mkdir()
    with prepared(tmp_path, data.range(1).map(external_reader(root)),
                  options={'max_active_workers': 1, 'fusion': True}) as execution:
        arguments = original(execution)
        journal = execution._action.context.journal
        before = journal.storage_usage()
        intent = journal.prepare_external_challenge(execution._action.context.fence, **arguments)
        yield execution, root, intent, before


def publish(execution):
    arguments = original(execution)
    arguments.pop('action_id')
    return publish_external_challenge(execution._action, **arguments, store=execution._store,
                                      deadline=execution._preparation_deadline)


def paths(root, intent):
    digest = intent['challenge_ref']['sha256']
    return root / digest[:2] / digest, root / digest[:2] / intent['pending_name']


def test_original_publication_closes_writer_before_sql_refund_and_reuses_same_version(tmp_path, monkeypatch):
    with original_provider(tmp_path) as (execution, root, intent, before):
        journal, store = execution._action.context.journal, execution._store
        slots = store.open_file_slots
        opened = []
        actual_write = os.write
        def write(descriptor, value):
            if value == bytes.fromhex(intent['nonce_hex']):
                assert journal.storage_usage() == before + 64
                opened.append(descriptor)
            return actual_write(descriptor, value)
        monkeypatch.setattr(os, 'write', write)
        with publish(execution) as (reference, observed):
            assert journal.storage_usage() == before + 32
            assert observed['physical_version']['size'] == 32
            assert external_challenge_here(journal.directory, operation_id=intent['operation_id']) == observed
            with pytest.raises(TypeError):
                observed['physical_version']['size'] = 0
            final, pending = paths(root, intent)
            assert final.read_bytes() == bytes.fromhex(intent['nonce_hex']) and not pending.exists()
            # The integer can be reused by a held read FD; it may never remain
            # writable when the original transaction refunds pending storage.
            assert opened and all((fcntl.fcntl(fd, fcntl.F_GETFL) & os.O_ACCMODE) == os.O_RDONLY
                                  for fd in opened)
            assert store.open_file_slots == slots + 3
            first = reference, observed
        assert store.open_file_slots == slots
        with pytest.raises(DataflowError, match='No original external challenge'):
            external_challenge_here(journal.directory, operation_id=intent['operation_id'])
        with publish(execution) as replay:
            assert replay == first
        assert len(opened) == 1 and journal.storage_usage() == before + 32


def test_run_gc_recognizes_only_settled_original_external_challenge_bytes(tmp_path):
    from demiflow.execution.journal.run_reader import has_unowned_staging_reservation
    from demiflow.execution.journal.artifact_domains import (
        external_challenge_charge_is_settled, _publication_key,
    )
    with original_provider(tmp_path) as (execution, root, intent, before):
        journal = execution._action.context.journal
        operation = intent['operation_id']
        assert has_unowned_staging_reservation(journal)
        with publish(execution):
            pass
        assert not has_unowned_staging_reservation(journal)
        assert journal.storage_usage() == before + 32
        assert paths(root, intent)[0].is_file()
        with sqlite3.connect(journal.path) as db:
            assert external_challenge_charge_is_settled(db, operation, maximum=65536)
            db.execute('BEGIN')
            db.execute('DELETE FROM runtime_sources WHERE action_id=?', (_publication_key(operation),))
            assert not external_challenge_charge_is_settled(db, operation, maximum=65536)
            db.rollback()
            db.execute('BEGIN')
            db.execute("UPDATE runtime_reservations SET amount=64 WHERE reservation_id=?", (operation,))
            assert not external_challenge_charge_is_settled(db, operation, maximum=65536)
            db.rollback()
            db.execute('BEGIN')
            db.execute('DELETE FROM runtime_sources WHERE action_id=?', (intent['action_id'] + '-dataflow-sealed',))
            assert not external_challenge_charge_is_settled(db, operation, maximum=65536)
            db.rollback()
        assert not has_unowned_staging_reservation(journal)
        journal.reserve_budget(execution._action.context.fence, 'artifact_staging_bytes',
            'unknown-original-32-byte-charge', 32, execution._bounds.max_spill_bytes)
        assert has_unowned_staging_reservation(journal)


def test_unknown_pending_writer_is_never_adopted_or_refunded(tmp_path):
    with original_provider(tmp_path) as (execution, root, intent, before):
        final, pending = paths(root, intent)
        pending.parent.mkdir()
        pending.write_bytes(bytes.fromhex(intent['nonce_hex']))
        original_inode = pending.stat().st_ino
        with pytest.raises(DataflowError, match='UNKNOWN_EFFECT'):
            with publish(execution):
                pytest.fail('Unknown pending writer was adopted')
        assert pending.stat().st_ino == original_inode and pending.stat().st_size == 32
        assert not final.exists() and execution._action.context.journal.storage_usage() == before + 64


def test_partial_write_closes_only_own_pending_and_retains_original_charge(tmp_path, monkeypatch):
    with original_provider(tmp_path) as (execution, root, intent, before):
        actual_write, opened = os.write, []
        nonce = bytes.fromhex(intent['nonce_hex'])
        def write(descriptor, value):
            if value == nonce:
                opened.append(descriptor)
                return actual_write(descriptor, value[:7])
            return actual_write(descriptor, value)
        with monkeypatch.context() as fault:
            fault.setattr(os, 'write', write)
            with pytest.raises(OSError, match='not fully written'):
                with publish(execution):
                    pytest.fail('Partial challenge was published')
        assert opened
        for fd in opened:
            with pytest.raises(OSError):
                os.fstat(fd)
        final, pending = paths(root, intent)
        assert not final.exists() and not pending.exists()
        assert execution._action.context.journal.storage_usage() == before + 64
        with publish(execution):
            assert final.read_bytes() == nonce
            assert execution._action.context.journal.storage_usage() == before + 32


def test_corrupt_existing_challenge_cannot_settle_original_charge(tmp_path):
    with original_provider(tmp_path) as (execution, root, intent, before):
        final, pending = paths(root, intent)
        final.parent.mkdir()
        final.write_bytes(b'x' * 32)
        with pytest.raises(DataflowError, match='CORRUPT_ARTIFACT'):
            with publish(execution):
                pytest.fail('Wrong immutable challenge bytes admitted')
        assert final.read_bytes() == b'x' * 32 and not pending.exists()
        assert execution._action.context.journal.storage_usage() == before + 64


@pytest.mark.parametrize('target', ('root', 'body', 'pending'))
def test_held_observation_rechecks_actual_live_paths_before_each_transaction(tmp_path, target):
    with original_provider(tmp_path) as (execution, root, intent, before):
        journal = execution._action.context.journal
        with publish(execution):
            final, pending = paths(root, intent)
            if target == 'root':
                root.rename(root.with_name('detached'))
                root.mkdir()
            elif target == 'body':
                final.unlink()
                final.write_bytes(bytes.fromhex(intent['nonce_hex']))
            else:
                pending.write_bytes(b'writer')
            with pytest.raises(DataflowError, match='FENCED|UNKNOWN_EFFECT'):
                journal.settle_external_challenge(execution._action.context.fence,
                    operation_id=intent['operation_id'], bounds=execution._bounds)
            assert journal.storage_usage() == before + 32


def test_expired_original_deadline_does_not_publish_or_refund(tmp_path):
    with original_provider(tmp_path) as (execution, root, intent, before):
        arguments = original(execution)
        arguments.pop('action_id')
        with pytest.raises(DataflowError, match='DEADLINE_EXCEEDED'):
            with publish_external_challenge(execution._action, **arguments, store=execution._store,
                                            deadline=time.monotonic() - 1):
                pytest.fail('Expired original publication admitted')
        assert not list(root.iterdir())
        assert execution._action.context.journal.storage_usage() == before + 64


def test_already_settled_challenge_cannot_create_replacement_bytes(tmp_path):
    with original_provider(tmp_path) as (execution, root, intent, before):
        with publish(execution):
            pass
        final, pending = paths(root, intent)
        final.unlink()
        with pytest.raises((DataflowError, FileNotFoundError)):
            with publish(execution):
                pytest.fail('Settled challenge was recreated without original publication custody')
        assert not final.exists() and not pending.exists()
        assert execution._action.context.journal.storage_usage() == before + 32


def test_original_writer_transaction_prevents_fence_handoff_during_physical_write(tmp_path, monkeypatch):
    with original_provider(tmp_path) as (execution, root, intent, before):
        journal = execution._action.context.journal
        actual_write, checked = os.write, []
        def write(descriptor, value):
            if value == bytes.fromhex(intent['nonce_hex']):
                # A replacement owner's transaction cannot enter between this
                # physical write and settlement under the original fence.
                other = sqlite3.connect(journal.path, timeout=0)
                try:
                    with pytest.raises(sqlite3.OperationalError, match='locked'):
                        other.execute('BEGIN IMMEDIATE')
                    checked.append(True)
                finally:
                    other.close()
            return actual_write(descriptor, value)
        monkeypatch.setattr(os, 'write', write)
        with publish(execution):
            assert checked and journal.storage_usage() == before + 32


def test_original_preparer_proves_one_namespace_and_binds_each_sealed_occurrence(tmp_path):
    from dataclasses import asdict
    from demiflow.execution.contracts.dataflow import DomainProof, ExternalContent, thaw_json
    from demiflow.execution.journal.artifact_domains import worker_external_binding
    from demiflow.execution.journal.control_decode import ControlDecode
    from demiflow.execution.scheduler.control_budget import ControlBudget
    from demiflow.execution.storage.owned_content import prepare_external_bindings
    root = tmp_path / 'provider'
    root.mkdir()
    with prepared(tmp_path, data.range(1).map(external_reader(root)).map(external_reader(root)),
                  options={'max_active_workers': 1, 'fusion': True}) as ex:
        journal = ex._action.context.journal
        before = journal.storage_usage()
        args = dict(graph=ex._graph, hosts=ex.services.hosts, store=ex._store,
                    bounds=ex._bounds, deadline=ex._preparation_deadline, provider=ex.services.resources.provider)
        prepare_external_bindings(ex._action, **args)
        assert journal.storage_usage() == before + 32
        budget = ControlBudget(capacity_bytes=4 << 20, completion_bytes=1 << 20)
        hold = budget.acquire(('read-actual-external-bindings',), 4096, lane='control')
        proofs = []
        try:
            for node in ex._graph.nodes:
                for declaration in node.kernel.configuration.get('external_content_stores', ()):
                    value = worker_external_binding(journal, action_id=ex._action.action_id,
                        occurrence_id=node.occurrence_id, host_id=ex.services.hosts[0].host_id,
                        provider=declaration['provider'], store_identity=thaw_json(declaration['store_identity']),
                        bounds=ex._bounds, memory_admission=ControlDecode(hold))
                    proofs.append(DomainProof(**thaw_json(value['proof'])))
            assert len(proofs) == 2 and proofs[0] == proofs[1]
        finally:
            hold.release()
        final = root / proofs[0].challenge_digest[:2] / proofs[0].challenge_digest
        reference = ExternalContent('external_content', 'local_sha256_v1', proofs[0].store_id,
            {'uri': final.as_uri(), 'sha256': final.name}, 32, proofs[0], 'provider_persistent')
        actual = journal.external_content_binding(reference, bounds=ex._bounds)
        assert actual['proof'] == asdict(proofs[0])
        prepare_external_bindings(ex._action, **args)
        assert journal.storage_usage() == before + 32
        assert [path for path in root.rglob('*') if path.is_file()] == [final]
