"""Original resource observations cannot silently change identity or exceed their read budget."""
from contextlib import contextmanager
import json
import sqlite3
from types import SimpleNamespace

import pytest

from demiflow.execution.hosts.run_state import RunResourceState
from demiflow.resources.contracts import MAX_DOCUMENT_BYTES, ResourceError


@pytest.fixture
def original_state(tmp_path):
    db = sqlite3.connect(tmp_path / 'original.sqlite')
    db.execute('CREATE TABLE resource_allocations (scope_id, allocation_id, spec_hash, document)')
    observation = dict(allocation_id='allocation', phase='RUNNING', observation='FRESH',
                       observed_at_ms=1, cleanup='NONE', observation_revision=1)
    db.execute('INSERT INTO resource_allocations VALUES (?,?,?,?)',
               ('scope', 'allocation', 'a' * 64, json.dumps(observation)))
    db.commit()

    @contextmanager
    def connection():
        yield db

    state = object.__new__(RunResourceState)
    state.journal = SimpleNamespace(_connection=connection)
    try:
        yield state, db, observation
    finally:
        db.close()


@pytest.mark.parametrize('method', ['read_allocation', 'read_allocation_identity'])
def test_original_allocation_read_is_exact_and_bounded_before_decode(original_state, monkeypatch, method):
    state, db, observation = original_state
    read = getattr(state, method)
    expected = observation if method == 'read_allocation' else {'spec_hash': 'a' * 64, 'observation': observation}
    assert read('scope', 'allocation') == expected
    assert read('another-scope', 'allocation') is None
    assert read('scope', 'missing') is None
    db.execute('UPDATE resource_allocations SET document=?', (' ' * (MAX_DOCUMENT_BYTES * 2),))
    original = state._read_document
    def bounded(raw, *, bounded):
        assert bounded and len(raw) == MAX_DOCUMENT_BYTES + 1
        return original(raw, bounded=bounded)
    monkeypatch.setattr(state, '_read_document', bounded)
    with pytest.raises(ResourceError, match='byte budget'):
        read('scope', 'allocation')


@pytest.mark.parametrize('corruption', ['identity', 'schema', 'spec_hash', 'json'])
def test_invalid_original_observation_is_not_missing_or_confirmed(original_state, corruption):
    state, db, observation = original_state
    if corruption == 'identity':
        observation['allocation_id'] = 'another-allocation'
    elif corruption == 'schema':
        observation['cleanup'] = 'CONFIRMED'  # No actual physical exit evidence.
    elif corruption == 'spec_hash':
        db.execute('UPDATE resource_allocations SET spec_hash=?', ('a' * 65,))
    db.execute('UPDATE resource_allocations SET document=?',
               ('{' if corruption == 'json' else json.dumps(observation),))
    for read in (state.read_allocation, state.read_allocation_identity):
        with pytest.raises((ResourceError, ValueError)):
            read('scope', 'allocation')
