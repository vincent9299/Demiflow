"""M06 contract behavior; provider stand-ins below are explicitly local seams."""
from contextlib import contextmanager
from dataclasses import dataclass, replace
import hashlib
import json
import time

import cloudpickle
import pytest

from demiflow.execution.contracts.control_memory import owned_control_memory
from demiflow.execution.contracts.dataflow import ArtifactRef, ArtifactFileWindow
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document
from demiflow.execution.seal.program_identity import describe, literal_source_digest
from demiflow.execution.seal.program_pickle import load_payload
from demiflow.execution.seal.read_budget import SealReadBudget
from demiflow.execution.seal.sealed_plans import sealed_read_bounds, load_execution_plan
from demiflow.execution.seal import plan as seal
from demiflow.lance.model import LanceWriteSpec
from test_m06_program_seal_contracts import sealed_action
from test_runtime_v3_d import env, ACTION


def test_lance_whole_preserves_original_eight_field_bytes(tmp_path):
    whole = LanceWriteSpec(str(tmp_path / 'table'), commit_scope='whole')
    original = {'type': 'demiflow.lance.model.LanceWriteSpec', 'fields': {
        name: describe(getattr(whole, name), 1) for name in (
            'uri', 'expected_version', 'storage_options', 'mode', 'schema', 'on',
            'update_columns', 'when_not_matched')}}
    assert document(describe(whole)) == document(original)
    assert literal_source_digest(whole) == hashlib.sha256(document(original)).hexdigest()
    batch = replace(whole, commit_scope='batch')
    assert describe(batch)['fields']['commit_scope'] == 'batch'
    assert document(describe(batch)) != document(original)
    assert literal_source_digest(batch) != literal_source_digest(whole)


def test_scope_omission_is_exact_type_and_executes_no_identity_hook(tmp_path):
    @dataclass
    class Business:
        commit_scope: str = 'whole'
        def recovery_identity(self):
            pytest.fail('business identity hook executed')
    class Derived(LanceWriteSpec):
        def recovery_identity(self):
            pytest.fail('subclass identity hook executed')
    assert describe(Business())['fields']['commit_scope'] == 'whole'
    assert describe(Derived(str(tmp_path / 'table')))['fields']['commit_scope'] == 'whole'


class PublicModeStore:
    """The declared M14 interface, without its private _readonly attribute."""
    def __init__(self, readonly, events, fail=False):
        self.readonly = readonly
        self.events, self.fail = events, fail
    def file_window(self, *, maximum):
        self.events.append(('window', maximum))
        return ArtifactFileWindow(20, 3, 4, 5)
    def require_file_slots(self, count, *, maximum):
        self.events.append(('files', count, maximum))
    @contextmanager
    def scratch(self, **kwargs):
        import tempfile
        self.events.append('scratch-open')
        if self.fail:
            raise DataflowError('FENCED', 'original authority revoked')
        with tempfile.TemporaryFile() as f:
            class Scratch:
                fd = f.fileno()
                def write_at(self, position, raw):
                    f.seek(position); f.write(raw); f.flush()
            try:
                yield Scratch()
            finally:
                self.events.append('scratch-close')


@pytest.mark.parametrize('readonly', [True, False])
def test_public_mode_selects_original_path_and_closes(monkeypatch, readonly):
    import demiflow.resources.capacity as capacity
    events = []
    @contextmanager
    def allocation_temp(**kwargs):
        import tempfile
        events.append('allocation-open')
        try:
            with tempfile.TemporaryFile() as f:
                yield f
        finally:
            events.append('allocation-close')
    monkeypatch.setattr(capacity, 'allocation_temporary_file', allocation_temp)
    raw = cloudpickle.dumps({'original': [1, 2]})
    ref = ArtifactRef(hashlib.sha256(raw).hexdigest(), len(raw), 'store', 'key', seal.PAYLOAD_MEDIA)
    def chunks():
        yield raw
        events.append('eof-verified')
    result = load_payload(chunks(), store=PublicModeStore(readonly, events),
                          payload_ref=ref, bounds=sealed_read_bounds())
    assert result == {'original': [1, 2]}
    assert events[-1] == ('allocation-close' if readonly else 'scratch-close')
    assert 'eof-verified' in events
    assert ('scratch-open' in events) is not readonly
    assert ('allocation-open' in events) is readonly
    if not readonly:
        assert ('files', 8, sealed_read_bounds().max_open_files) in events


def test_revoked_writable_authority_does_not_fall_back(monkeypatch):
    import demiflow.resources.capacity as capacity
    monkeypatch.setattr(capacity, 'allocation_temporary_file',
                        lambda **kw: pytest.fail('changed authority after FENCED'))
    raw = cloudpickle.dumps(1)
    ref = ArtifactRef(hashlib.sha256(raw).hexdigest(), len(raw), 'store', 'key', seal.PAYLOAD_MEDIA)
    with pytest.raises(DataflowError, match='FENCED'):
        load_payload(iter([raw]), store=PublicModeStore(False, [], fail=True),
                     payload_ref=ref, bounds=sealed_read_bounds())


class PublicReader:
    """Public byte stream with exact integrity; no private bounds/state."""
    def __init__(self, raw, *, damage=False):
        self.raw, self.damage, self.reads, self.closed = raw, damage, 0, 0
    def read(self, ref, *, max_bytes):
        self.reads += 1
        try:
            yield self.raw
            if self.damage:
                raise DataflowError('CORRUPT_ARTIFACT', 'failed final digest')
        finally:
            self.closed += 1


def artifact(raw, media='application/json'):
    return ArtifactRef(hashlib.sha256(raw).hexdigest(), len(raw), 'store', 'key', media)


def test_raw_peak_rejects_before_opening_reader():
    raw = b'"' + b'x' * 1000 + b'"'
    store = PublicReader(raw)
    budget = SealReadBudget(replace(sealed_read_bounds(), max_resident_bytes=5000))
    with pytest.raises(DataflowError, match='BUDGET'):
        budget.read_json(store, artifact(raw), media_type='application/json', max_bytes=2000)
    assert store.reads == 0


def test_small_encoded_json_large_decoded_tree_rejected_and_closed():
    raw = b'[' + b','.join([b'0'] * 1000) + b']'
    store = PublicReader(raw)
    budget = SealReadBudget(replace(sealed_read_bounds(), max_resident_bytes=20000))
    with pytest.raises(DataflowError, match='BUDGET'):
        budget.read_json(store, artifact(raw), media_type='application/json', max_bytes=3000)
    assert (store.reads, store.closed) == (1, 1)


@pytest.mark.parametrize('damage', [True, False])
def test_integrity_failure_and_full_chunk_release_reader(damage):
    raw = b'{"a":1}'
    store = PublicReader(raw, damage=damage)
    budget = SealReadBudget(sealed_read_bounds())
    if damage:
        with pytest.raises(DataflowError, match='final digest'):
            budget.read_json(store, artifact(raw), media_type='application/json', max_bytes=100)
    else:
        assert budget.read_json(store, artifact(raw), media_type='application/json', max_bytes=100) == {'a': 1}
    assert store.closed == 1


def test_hold_releases_on_validation_error_and_deadline_is_not_renewed():
    budget = SealReadBudget(sealed_read_bounds(), deadline=time.monotonic() + 10)
    with pytest.raises(RuntimeError):
        with budget.holding({'retained': ['x'] * 5}):
            assert budget.retained > 0
            raise RuntimeError('failure')
    assert budget.retained == 0
    budget.deadline = time.monotonic() - 1
    with pytest.raises(DataflowError, match='deadline'):
        budget.remaining_bounds()


class RemainingFacts:
    """M15's new fact signature stand-in; returns real sealed fixture facts."""
    def __init__(self, reader):
        self.reader, self.path, self.calls = reader, reader.path, []
    def source_binding(self, key, *, bounds):
        self.calls.append(('source', bounds.max_resident_bytes))
        return self.reader.source_binding(key)
    def recovery_identity(self, *, bounds):
        self.calls.append(('identity', bounds.max_resident_bytes))
        return self.reader.recovery_identity()


def test_bounded_loader_authenticates_real_seal_with_remaining_fact_contract(env):
    _, graph, physical, sealed = sealed_action(env)
    bounds = replace(sealed_read_bounds(), max_resident_bytes=64 << 20)
    budget = SealReadBudget(bounds, deadline=time.monotonic() + 30)
    reader = RemainingFacts(env.run.journal)
    actual = seal.load_dataflow(env.run_dir, ACTION, store=env.store, bounds=bounds,
                               _reader=reader, _deadline=budget.deadline, _read_budget=budget)
    assert actual == (graph, physical, sealed)
    assert reader.calls[1][1] < reader.calls[0][1]
    assert budget.retained >= owned_control_memory((graph, physical), maximum=bounds.max_resident_bytes)


@pytest.mark.parametrize('bounded', [True, False])
def test_constants_keep_the_original_state_byte_ceiling(env, monkeypatch, bounded):
    bounds, _, _, _ = sealed_action(env)
    bounds = replace(bounds, max_state_bytes=1)
    budget = SealReadBudget(bounds) if bounded else None
    reader = RemainingFacts(env.run.journal) if bounded else env.run.journal
    read = env.store.read
    media = []
    def observe(ref, **kwargs):
        media.append(ref.media_type)
        return read(ref, **kwargs)
    monkeypatch.setattr(env.store, 'read', observe)
    with pytest.raises(DataflowError, match='BUDGET'):
        seal.load_dataflow(env.run_dir, ACTION, store=env.store, bounds=bounds,
                           _reader=reader, _read_budget=budget)
    assert seal.CONSTANTS_MEDIA not in media


def test_bounded_wrapper_passes_remaining_facts_deadline_and_closes(env, monkeypatch):
    import demiflow.execution.journal.run_reader as readers
    from demiflow.execution.storage import objects
    _, graph, physical, sealed = sealed_action(env)
    original = readers._ReadonlyJournal
    observed = []
    class Provider(RemainingFacts):
        def __init__(self, directory, *, deadline=None):
            super().__init__(original(directory, deadline=deadline))
            observed.append((self, deadline))
    monkeypatch.setattr(readers, '_ReadonlyJournal', Provider)
    closed = []
    real_store = objects.readonly_run_store
    def open_store(*a, **kw):
        store = real_store(*a, **kw)
        close = store.close
        def finish():
            closed.append(True); close()
        store.close = finish
        return store
    monkeypatch.setattr(objects, 'readonly_run_store', open_store)
    deadline = time.monotonic() + 30
    result = load_execution_plan(env.run_dir, ACTION, bounds=sealed_read_bounds(), deadline=deadline)
    assert result['graph'] == graph and result['physical'] == physical and result['sealed'] == sealed
    assert observed[0][1] == deadline and closed == [True]
    limits = [room for _, room in observed[0][0].calls]
    assert limits == sorted(limits, reverse=True) and len(set(limits)) > 1


def test_expired_or_invalid_budget_prevents_initial_journal_read(monkeypatch, tmp_path):
    import demiflow.execution.journal.run_reader as readers
    monkeypatch.setattr(readers, '_ReadonlyJournal', lambda *a, **k: pytest.fail('opened journal'))
    with pytest.raises(DataflowError, match='deadline'):
        load_execution_plan(tmp_path, ACTION, bounds=sealed_read_bounds(), deadline=time.monotonic() - 1)
    with pytest.raises(DataflowError, match='budget'):
        load_execution_plan(tmp_path, ACTION, _max_carrier_bytes=0)


def test_initial_fact_rejection_does_not_open_artifact_store(monkeypatch, tmp_path):
    import demiflow.execution.journal.run_reader as readers
    from demiflow.execution.storage import objects
    bounds = replace(sealed_read_bounds(), max_resident_bytes=1024)
    class Provider:
        def __init__(self, directory, *, deadline):
            self.deadline = deadline
        def source_binding(self, key, *, bounds):
            assert bounds.max_resident_bytes == 1024
            raise DataflowError('BUDGET_EXCEEDED', 'initial fact preflight')
    monkeypatch.setattr(readers, '_ReadonlyJournal', Provider)
    monkeypatch.setattr(objects, 'readonly_run_store',
                        lambda *a, **kw: pytest.fail('opened store after rejected initial fact'))
    with pytest.raises(DataflowError, match='initial fact preflight'):
        load_execution_plan(tmp_path, ACTION, bounds=bounds, deadline=time.monotonic() + 30)


@pytest.mark.parametrize('failure', ['constants', 'bridge', 'deadline'])
def test_nested_failure_closes_store_and_retry_authenticates_same_seal(env, monkeypatch, failure):
    import demiflow.execution.journal.run_reader as readers
    from demiflow.execution.storage import objects
    _, graph, physical, sealed = sealed_action(env)
    original = readers._ReadonlyJournal
    class Provider(RemainingFacts):
        def __init__(self, directory, *, deadline=None):
            super().__init__(original(directory, deadline=deadline))
    monkeypatch.setattr(readers, '_ReadonlyJournal', Provider)
    closed = []
    real_store = objects.readonly_run_store
    def open_store(*a, **kw):
        store = real_store(*a, **kw)
        close = store.close
        def finish():
            closed.append(True)
            close()
        store.close = finish
        return store
    monkeypatch.setattr(objects, 'readonly_run_store', open_store)
    read_json = SealReadBudget.read_json
    fail_once = [True]
    def fail_read(self, store, ref, *, media_type, max_bytes):
        target = seal.BRIDGE_MEDIA if failure == 'bridge' else seal.CONSTANTS_MEDIA
        if fail_once[0] and media_type == target:
            fail_once[0] = False
            if failure == 'deadline':
                self.deadline = time.monotonic() - 1
                self.check()
            raise DataflowError('BUDGET_EXCEEDED', 'nested material workspace')
        return read_json(self, store, ref, media_type=media_type, max_bytes=max_bytes)
    monkeypatch.setattr(SealReadBudget, 'read_json', fail_read)
    deadline = time.monotonic() + 30
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        load_execution_plan(env.run_dir, ACTION, bounds=sealed_read_bounds(), deadline=deadline)
    assert closed == [True]
    retried = load_execution_plan(env.run_dir, ACTION, bounds=sealed_read_bounds(), deadline=deadline)
    assert (retried['graph'], retried['physical'], retried['sealed']) == (graph, physical, sealed)
    assert retried['facts'] == env.run.journal.source_binding(ACTION + seal._SEAL_KEY)
    assert closed == [True, True]


def test_retained_plan_rejects_next_carrier_before_read_and_releases():
    raw = b'{"a":1}'
    bounds = replace(sealed_read_bounds(), max_resident_bytes=10000)
    store = PublicReader(raw)
    budget = SealReadBudget(bounds)
    # Each read alone fits; together with an already returned owner it does not.
    assert budget.read_json(store, artifact(raw), media_type='application/json', max_bytes=100) == {'a': 1}
    with budget.holding(['held'] * 20):
        with pytest.raises(DataflowError, match='BUDGET'):
            budget.read_json(store, artifact(raw), media_type='application/json', max_bytes=100)
    assert store.reads == 1 and budget.retained == 0
    assert budget.read_json(store, artifact(raw), media_type='application/json', max_bytes=100) == {'a': 1}


def test_reader_close_failure_remains_a_failure():
    class BrokenClose(PublicReader):
        def read(self, ref, *, max_bytes):
            try:
                yield self.raw
            finally:
                raise OSError('reader close failed')
    store = BrokenClose(b'{"a":1}')
    with pytest.raises(OSError, match='reader close failed'):
        SealReadBudget(sealed_read_bounds()).read_json(
            store, artifact(store.raw), media_type='application/json', max_bytes=100)


def test_cleanup_failure_does_not_replace_original_deadline():
    budget = SealReadBudget(sealed_read_bounds())
    class BrokenClose(PublicReader):
        def read(self, ref, *, max_bytes):
            try:
                budget.deadline = time.monotonic() - 1
                yield self.raw
            finally:
                raise OSError('reader close failed')
    store = BrokenClose(b'{"a":1}')
    with pytest.raises(DataflowError, match='deadline') as error:
        budget.read_json(store, artifact(store.raw), media_type='application/json', max_bytes=100)
    assert any('reader close failed' in note for note in error.value.__notes__)


@pytest.mark.parametrize('fail', [False, True, 'identity'])
def test_bindings_reader_receives_same_bounds_and_retained_bundle(env, monkeypatch, fail):
    from demiflow.execution.seal import sealed_plans
    from demiflow.execution.storage import objects, reading
    _, graph, physical, sealed = sealed_action(env)
    projection = seal.read_sealed_projection(env.run_dir, ACTION, store=env.store, bounds=sealed_read_bounds())
    bundle = dict(projection, version='v3')
    received, closed = [], []
    actual_open = objects.readonly_run_store
    def open_store(*args, **kwargs):
        result = actual_open(*args, **kwargs)
        received.append(kwargs['bounds'])
        old = result.close
        def close(): closed.append(True); old()
        result.close = close
        return result
    def provider(store, ref, *, max_bytes, bounds, resident_bytes, retained):
        assert bounds is received[0]
        assert retained >= owned_control_memory(bundle, maximum=resident_bytes)
        if fail is True:
            raise DataflowError('BUDGET_EXCEEDED', 'remaining JSON workspace')
        value = json.loads(b''.join(store.read(ref, max_bytes=max_bytes)))
        if fail == 'identity':
            value['action_id'] = 'different-action'
        return value
    monkeypatch.setattr(objects, 'readonly_run_store', open_store)
    monkeypatch.setattr(reading, 'read_json_artifact', provider)
    if fail == 'identity':
        from demiflow.execution.contracts.errors import PlanContractError
        with pytest.raises(PlanContractError, match='action_id'):
            sealed_plans.load_execution_bindings(env.run_dir, ACTION, sealed_plan=bundle)
    elif fail:
        with pytest.raises(DataflowError, match='remaining JSON'):
            sealed_plans.load_execution_bindings(env.run_dir, ACTION, sealed_plan=bundle)
    else:
        assert sealed_plans.load_execution_bindings(env.run_dir, ACTION, sealed_plan=bundle)['version'] == 'v3'
    assert closed == [True]
