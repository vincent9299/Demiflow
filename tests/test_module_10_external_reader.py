"""Native external declarations stay passive; runtime proof comes from M14."""

import pytest

from demiflow.collect.flow_contract import collect_facts
from demiflow.data.plan import CallableSpec
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.operator_bindings.passive_facts import external_content_declarations
from demiflow.objects import LocalObjectStore, ReadLocalObject, _read_bound_local_object


def arguments(root):
    return dict(reference='ref', output='body', root=str(root), relocations=[],
        layout='sha256_prefix2', max_bytes=256000, error_output='error',
        concurrency=1, queue_depth=None, label='read')


def test_exact_store_fact_does_not_create_or_read_the_root(tmp_path, monkeypatch):
    root = tmp_path / 'absent'
    store = LocalObjectStore(root, store_id='original')
    actor = ReadLocalObject(store=store, **arguments(root))
    def forbidden(*a, **k):
        pytest.fail('passive declaration invoked a user hook')
    store.recovery_identity = forbidden
    expected = {'provider': 'local_sha256_v1', 'retention': 'provider_persistent',
        'store_identity': {'directory': str(root), 'store_id': 'original',
            'read_domain': 'host', 'domain_id': None, 'layout': 'sha256_prefix2'}}
    for declaration in (CallableSpec(actor), CallableSpec(actor.__call__),
            CallableSpec(ReadLocalObject, constructor_kwargs={'store': store, **arguments(root)})):
        facts = external_content_declarations(declaration)
        assert facts == (expected,)
        with pytest.raises(TypeError):
            facts[0]['store_identity']['store_id'] = 'forged'
    assert collect_facts(actor)['native']['external_content_stores'] == [expected]
    assert not root.exists()


def test_unknown_callable_attributes_never_supply_external_authority():
    class Arbitrary:
        def __call__(self, row): return row
        @property
        def store(self): pytest.fail('read arbitrary user property')
    assert external_content_declarations(CallableSpec(Arbitrary())) == ()
    assert external_content_declarations(None) == ()


@pytest.mark.parametrize('change', [dict(root='/other'), dict(relocations=['/old']), dict(layout='path')])
def test_external_reader_rejects_nonexact_paths(tmp_path, change):
    with pytest.raises(ValueError, match='exact store root'):
        ReadLocalObject(store=LocalObjectStore(tmp_path), **(arguments(tmp_path) | change))


def test_unbound_external_reader_fences_before_null_or_file_read(tmp_path):
    actor = ReadLocalObject(store=LocalObjectStore(tmp_path), **arguments(tmp_path))
    with pytest.raises(DataflowError, match='original provider binding'):
        actor({'ref': None})
    plain = ReadLocalObject(**arguments(tmp_path))
    assert external_content_declarations(CallableSpec(plain)) == ()
    assert plain({'ref': None})['body'] is None


def test_bounded_body_reads_check_original_stop_and_actual_hash(tmp_path):
    store = LocalObjectStore(tmp_path)
    body = b'content' * 24000
    ref = store.put(body)
    checks = []
    assert _read_bound_local_object(ref, root=tmp_path, max_bytes=len(body),
        check_stop=lambda: checks.append(True)) == body
    assert len(checks) >= 6
    class Stop(Exception): pass
    def stop(): raise Stop()
    with pytest.raises(Stop):
        _read_bound_local_object(ref, root=tmp_path, max_bytes=len(body), check_stop=stop)
    from pathlib import Path
    Path(tmp_path / ref.sha256[:2] / ref.sha256).write_bytes(b'bad')
    with pytest.raises(ValueError, match='SHA256'):
        _read_bound_local_object(ref, root=tmp_path, max_bytes=len(body), check_stop=lambda: None)


def test_provider_failure_is_not_downgraded_to_error_output(tmp_path):
    store = LocalObjectStore(tmp_path)
    ref = store.put(b'actual')
    actor = ReadLocalObject(store=store, **arguments(tmp_path))
    def reject(original, size):
        assert original == ref and size == 6
        raise DataflowError('FENCED', 'original proof unavailable')
    actor._external_make_reference = reject
    actor._external_check_stop = lambda: None
    with pytest.raises(DataflowError, match='original proof unavailable'):
        actor({'ref': ref.to_dict()})


@pytest.mark.parametrize('change', [{'provider': 'custom'}, {'retention': 'engine_owned'},
    {'extra': True}, {'store_identity': {'directory': '/tmp'}}])
def test_closed_declaration_cannot_add_provider_authority(tmp_path, change):
    from demiflow.objects import local_content_declaration, validate_external_content_declaration
    value = dict(local_content_declaration(LocalObjectStore(tmp_path), arguments(tmp_path)))
    with pytest.raises(ValueError):
        validate_external_content_declaration(value | change)
