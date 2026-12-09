"""M15 metadata corruption cannot authorize deletion or erase byte charges.

The fixture is a persisted original ledger, not a physical provider simulation.
No test here asserts that a body was actually published or deleted by M14.
"""
import json

import pytest

from demiflow.execution.contracts.dataflow import DomainProof, ExternalContent
from demiflow.execution.contracts.dataflow_codec import encode_record_material_reference
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document, identity
from demiflow.execution.journal import owned_content_facts as facts
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.planning.dataflow_policy import execution_limits, resolve_runtime_policy


@pytest.fixture
def original(tmp_path):
    journal = RunJournal(tmp_path / 'run')
    journal.initialize({}, attempts=True)
    limits = execution_limits(dict(max_control_bytes=64 * 1024**2, timeout_s=60))
    journal.claim_execution(dict(run_id='run', limits=limits), 'fence')
    journal.bind_execution_action('fence', 'action', {})
    _, bounds = resolve_runtime_policy({}, limits, provider='local')
    logical = str(tmp_path / 'objects')
    root = identity({'logical_root': logical})
    physical = tmp_path / 'objects' / '.demiflow-objects' / 'run'
    resource = dict(root_id=root, logical_root=logical, physical_root=str(physical), run_id='run')
    journal.register_object_root('fence', resource)
    digest = 'a' * 64
    directory = physical / 'action' / 'sink'
    reference = ExternalContent('external_content', facts.PROVIDER, root,
        {'uri': (directory / digest[:2] / digest).as_uri(), 'sha256': digest}, 16,
        DomainProof('host', root, 'b' * 64, 'c' * 64, True), 'engine_owned')
    fact = dict(path='materializations/@objects-' + root + '/action/sink/aa/' + digest,
                bytes=16, sha256=digest)
    version = dict(dev=1, ino=2, size=16, mtime_ns=3, ctime_ns=4)
    binding = dict(schema=facts.SCHEMA, action_id='action', resource=resource,
        reference=encode_record_material_reference(reference), fact=fact, physical_version=version,
        content_identity=dict(directory=str(directory), read_domain='host', domain_id=None,
                              store_id='content', layout='sha256_prefix2'), artifact_store_id='artifact-store')
    journal.bind_source('fence', 'action-dataflow-sealed', {'physical_ref': {'store_id': 'artifact-store'}})
    with journal.execution_guard('fence') as db:
        db.execute('INSERT INTO runtime_artifacts(path,bytes) VALUES (?,?)', (fact['path'], 16))
        db.execute('UPDATE runtime_artifacts SET external_identity=?,external_binding=? WHERE path=?',
                   (facts.reference_identity(reference), document(binding, facts.MAXIMUM).decode(), fact['path']))
    return journal, reference, binding, bounds


def test_original_binding_read_is_immutable_and_does_not_change_charge(original):
    journal, reference, binding, bounds = original
    before = journal.path.read_bytes()
    result = journal.engine_owned_content_binding(reference, bounds=bounds)
    assert result['physical_version'] == binding['physical_version']
    with pytest.raises(TypeError):
        result['fact']['bytes'] = 0
    assert journal.path.read_bytes() == before
    assert journal.storage_usage() == 16


def test_small_binding_window_preserves_original_seal_budget_and_identity(original):
    from dataclasses import replace
    journal, reference, binding, bounds = original
    # A large graph seal remains in SQLite; this reader returns one bounded
    # store identifier alongside the small original object binding.
    raw = json.dumps({'physical_ref': {'store_id': 'artifact-store'}, 'programs': ['p' * 32768]})
    with journal.execution_guard('fence') as db:
        db.execute('UPDATE runtime_sources SET document=? WHERE action_id=?',
                   (raw, 'action-dataflow-sealed'))
    small = replace(bounds, max_control_bytes=8192, max_state_bytes=8192, max_resident_bytes=512 * 1024)
    assert len(raw) > small.max_control_bytes
    assert journal.engine_owned_content_binding(reference, bounds=small)['fact'] == binding['fact']
    with journal.execution_guard('fence') as db:
        db.execute("UPDATE runtime_sources SET document=json_set(document,'$.physical_ref.store_id','foreign') "
                   "WHERE action_id='action-dataflow-sealed'")
    with pytest.raises(DataflowError, match='original sealed artifact store'):
        journal.engine_owned_content_binding(reference, bounds=small)
    with journal.execution_guard('fence') as db:
        db.execute('UPDATE runtime_sources SET document=? WHERE action_id=?', (raw, 'action-dataflow-sealed'))
        db.execute("UPDATE runtime_identity SET document=json_set(document,'$.limits.max_control_bytes',8192)")
    with pytest.raises(DataflowError, match='original sealed artifact store'):
        journal.engine_owned_content_binding(reference, bounds=small)
    assert journal.storage_usage() == 16


@pytest.mark.parametrize('column,value', [
    ('external_binding', b'{}'), ('external_binding', 1),
    ('external_reclamation', b'{}'), ('external_reclamation', '[]'),
])
def test_invalid_typed_metadata_is_rejected_without_refund(original, column, value):
    journal, reference, _, bounds = original
    with journal.execution_guard('fence') as db:
        db.execute('UPDATE runtime_artifacts SET ' + column + '=?', (value,))
    with journal._connection() as db, pytest.raises(DataflowError):
        facts.read(db, reference, bounds=bounds, include_reclamation=True)
    assert journal.storage_usage() == 16


def install_closure(journal, external, count):
    # Deliberately damage only M15's own persisted ownership index.
    with journal.execution_guard('fence') as db:
        db.execute("INSERT INTO runtime_artifact_closures(operation_id,store_id,digest,key,root_document,owner,"
                   "members_digest,member_count,status,external_count,external_dependencies) VALUES "
                   "('other','store',?,'key','{}','holder','original-members',0,'registering',?,?)", ('d' * 64, count, external))


@pytest.mark.parametrize('mutation', ['wrong_count', 'wrong_container', 'missing_reference', 'blob', 'duplicate'])
def test_unproven_other_holder_blocks_reclamation(original, mutation):
    journal, reference, binding, bounds = original
    member = dict(reference=encode_record_material_reference(reference),
                  physical_version=binding['physical_version'], role='material')
    external, count = document([member], bounds.max_state_bytes).decode(), 1
    if mutation == 'wrong_count':
        count = 0
    elif mutation == 'wrong_container':
        external = '{}'
    elif mutation == 'missing_reference':
        external = '[{}]'
    elif mutation == 'blob':
        external = external.encode()
    elif mutation == 'duplicate':
        external, count = document([member, member], bounds.max_state_bytes).decode(), 2
    install_closure(journal, external, count)
    with journal._connection() as db, pytest.raises(DataflowError):
        facts._eligible(db, binding, reference, None, bounds)
    assert journal.storage_usage() == 16


def test_other_original_holder_is_found_independent_of_json_key_order(original):
    journal, reference, binding, bounds = original
    member = dict(reference=dict(reversed(list(encode_record_material_reference(reference).items()))),
                  physical_version=binding['physical_version'], role='material')
    install_closure(journal, json.dumps([member]), 1)
    with journal._connection() as db:
        assert not facts._eligible(db, binding, reference, None, bounds)


def test_oversized_binding_is_rejected_before_raw_fetch(original):
    journal, reference, _, bounds = original
    with journal.execution_guard('fence') as db:
        db.execute('UPDATE runtime_artifacts SET external_binding=?', ('x' * (facts.MAXIMUM + 1),))
    statements = []
    with journal._connection() as db, pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        db.set_trace_callback(statements.append)
        facts.read(db, reference, bounds=bounds)
    assert not any('SELECT external_binding,external_reclamation' in sql for sql in statements)


def test_missing_active_authority_cannot_start_owned_deletion(original):
    journal, reference, _, bounds = original
    with pytest.raises(DataflowError, match='FENCED'):
        journal.prepare_engine_owned_reclamation(None, reference, retiring_closure=None, bounds=bounds)
    assert journal.storage_usage() == 16


def reclamation_intent(reference, binding, *, status='prepared'):
    operation = identity(['run-owned-reclamation-v1', facts.reference_identity(reference), binding['physical_version']])
    return dict(schema='demiflow.run-owned-reclamation.v1', operation_id=operation,
        reference_identity=facts.reference_identity(reference), physical_version=binding['physical_version'],
        quarantine_name='.reclaim-' + operation, retiring_closure=None, status=status,
        quarantine_version=None if status == 'prepared' else binding['physical_version'])


def test_prepared_without_durable_quarantine_cannot_settle_charge(original):
    journal, reference, binding, bounds = original
    intent = reclamation_intent(reference, binding)
    with journal.execution_guard('fence') as db:
        db.execute('UPDATE runtime_artifacts SET external_reclamation=?', (document(intent, facts.MAXIMUM).decode(),))
    with pytest.raises(DataflowError, match='durable quarantine'):
        journal.finish_engine_owned_reclamation('fence', reference, operation_id=intent['operation_id'],
                                               retiring_closure=None, bounds=bounds)
    assert journal.storage_usage() == 16


def test_pagination_probe_does_not_fetch_next_full_binding(original):
    journal, reference, binding, bounds = original
    intent = reclamation_intent(reference, binding)
    with journal.execution_guard('fence') as db:
        db.execute('UPDATE runtime_artifacts SET external_reclamation=?', (document(intent, facts.MAXIMUM).decode(),))
        db.execute('INSERT INTO runtime_artifacts(path,bytes,external_identity,external_binding,external_reclamation) '
                   'VALUES (?,?,?,?,?)', ('state/later', 0, 'f' * 64, 'x' * (facts.MAXIMUM + 1), '{}'))
    page, cursor = journal.engine_owned_reclamation_page(limit=1, bounds=bounds)
    assert len(page) == 1 and cursor == facts.reference_identity(reference)
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        journal.engine_owned_reclamation_page(after=cursor, limit=1, bounds=bounds)
    assert journal.storage_usage() == 16


@pytest.mark.parametrize('bad_binding', ['wrong_type', 'missing_fields'])
def test_bad_replayed_deletion_receipt_cannot_masquerade_as_settled(original, bad_binding):
    journal, reference, binding, bounds = original
    intent = reclamation_intent(reference, binding, status='quarantined')
    receipt = dict(schema='demiflow.run-owned-deletion.v1', operation_id=intent['operation_id'],
                   reference=encode_record_material_reference(reference),
                   binding=[] if bad_binding == 'wrong_type' else {'physical_version': binding['physical_version']},
                   intent=intent, bytes=16)
    journal.bind_source('fence', intent['operation_id'], receipt)
    with pytest.raises(DataflowError, match='CORRUPT_ARTIFACT|FENCED'):
        journal.finish_engine_owned_reclamation('fence', reference, operation_id=intent['operation_id'],
                                               retiring_closure=None, bounds=bounds)
    assert journal.storage_usage() == 16


@pytest.mark.parametrize('another_holder', [False, True])
def test_after_run_relation_release_does_not_invent_physical_authority(original, another_holder):
    from demiflow.execution.journal.artifact_closures import drain
    journal, reference, binding, bounds = original
    member = dict(reference=encode_record_material_reference(reference),
                  physical_version=binding['physical_version'], role='material')
    raw = document([member], bounds.max_state_bytes).decode()
    install_closure(journal, raw, 1)
    with journal.execution_guard('fence') as db:
        db.execute("UPDATE runtime_artifact_closures SET status='released',closure_state='retiring'")
        if another_holder:
            db.execute("INSERT INTO runtime_artifact_closures(operation_id,store_id,digest,key,root_document,owner,"
                       "members_digest,member_count,status,external_count,external_dependencies) VALUES "
                       "('survivor','store',?,'key','{}','another','original',0,'registering',1,?)", ('d' * 64, raw))
    with pytest.raises(DataflowError, match='original cleanup authority'):
        drain(journal)  # No unscoped queue traversal, even if a second holder exists.
    with journal._connection() as db:
        assert db.execute("SELECT external_count FROM runtime_artifact_closures "
                          "WHERE operation_id='other'").fetchone() == (1,)
        if another_holder:
            assert db.execute("SELECT external_count FROM runtime_artifact_closures "
                              "WHERE operation_id='survivor'").fetchone() == (1,)
    assert journal.storage_usage() == 16
