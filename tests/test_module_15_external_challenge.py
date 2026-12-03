"""Original sealed declarations and U/L/P admission precede external writes."""

import pytest

from demiflow import data
from demiflow.objects import LocalObjectStore, ReadLocalObject
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.errors import ExecutionBudgetExceeded
from test_checkpoint_work_window import prepared


def external_reader(root):
    return ReadLocalObject(store=LocalObjectStore(root, store_id='external'),
        reference='ref', output='body', root=str(root), relocations=[], layout='sha256_prefix2',
        max_bytes=4096, error_output='error', concurrency=1, queue_depth=None, label='read')


def original(execution):
    node = next(node for node in execution._graph.nodes
                if node.kernel.configuration.get('external_content_stores'))
    declaration, = node.kernel.configuration['external_content_stores']
    return dict(action_id=execution._action.action_id, occurrence_id=node.occurrence_id,
                declaration=declaration, bounds=execution._bounds)


def test_original_nonce_replays_without_io_and_arbitrary_declaration_cannot_admit(tmp_path):
    root = tmp_path / 'provider'
    with prepared(tmp_path, data.range(1).map(external_reader(root)),
                  options={'max_active_workers': 1}) as execution:
        journal, fence = execution._action.context.journal, execution._action.context.fence
        arguments = original(execution)
        before = journal.storage_usage()
        intent = journal.prepare_external_challenge(fence, **arguments)
        assert journal.storage_usage() == before + 64
        assert journal.prepare_external_challenge(fence, **arguments) == intent
        assert len(bytes.fromhex(intent['nonce_hex'])) == 32
        with pytest.raises(TypeError):
            intent['declaration']['store_identity']['directory'] = str(tmp_path / 'other')
        from hashlib import sha256
        digest = sha256(bytes.fromhex(intent['nonce_hex'])).hexdigest()
        assert intent['challenge_ref'] == dict(uri=(root / digest[:2] / digest).as_uri(), sha256=digest)
        assert not root.exists()
        changed = thaw_json(arguments['declaration'])
        changed['store_identity']['directory'] = str(tmp_path / 'other')
        with pytest.raises(DataflowError, match='original sealed occurrence'):
            journal.prepare_external_challenge(fence, **(arguments | {'declaration': changed}))
        with pytest.raises(DataflowError, match='original sealed occurrence'):
            journal.prepare_external_challenge(fence, **(arguments | {'occurrence_id': 'f' * 64}))
        assert journal.storage_usage() == before + 64


def test_external_intent_and_charge_roll_back_when_original_combined_capacity_is_short(tmp_path):
    from demiflow.execution.journal.artifact_domains import _challenge_key
    root = tmp_path / 'provider'
    with prepared(tmp_path, data.range(1).map(external_reader(root)),
                  options={'max_active_workers': 1}) as execution:
        journal, fence = execution._action.context.journal, execution._action.context.fence
        arguments = original(execution)
        # Fill the original storage budget, including its existing P. The
        # challenge may not spend that P or the other real reservations.
        with journal._connection() as db:
            u, l, p, limit = journal._storage_quantities(db)
        journal.reserve_budget(fence, 'artifact_staging_bytes', 'other-original-storage',
            limit - u - l - p - 63, execution._physical.bounds.max_spill_bytes)
        before = journal.storage_usage()
        with pytest.raises(ExecutionBudgetExceeded):
            journal.prepare_external_challenge(fence, **arguments)
        key = _challenge_key(arguments['action_id'], arguments['occurrence_id'],
                             thaw_json(arguments['declaration']))
        assert journal.source_binding(key) is None
        assert journal.storage_usage() == before
        assert not root.exists()


def test_original_writer_custody_spans_physical_permission_and_keeps_unknown_charge(tmp_path):
    import sqlite3
    root = tmp_path / 'provider'
    with prepared(tmp_path, data.range(1).map(external_reader(root)),
                  options={'max_active_workers': 1}) as execution:
        journal, fence = execution._action.context.journal, execution._action.context.fence
        arguments = original(execution)
        intent = journal.prepare_external_challenge(fence, **arguments)
        before = journal.storage_usage()
        with pytest.raises(RuntimeError, match='physical outcome unknown'):
            with journal.external_challenge_publication(fence,
                    operation_id=intent['operation_id'], bounds=execution._bounds) as prior:
                assert prior is None
                with sqlite3.connect(journal.path, timeout=0) as other:
                    with pytest.raises(sqlite3.OperationalError, match='locked'):
                        other.execute('BEGIN IMMEDIATE')
                raise RuntimeError('physical outcome unknown')
        assert journal.storage_usage() == before
        assert journal.prepare_external_challenge(fence, **arguments) == intent
        assert not root.exists()
