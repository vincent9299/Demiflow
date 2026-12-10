"""Optional physical connection: ownership, explicit namespace and no SDK import."""
from contextlib import contextmanager
import sys
from types import SimpleNamespace

import pytest
from demiflow.execution.hosts.ray_connection import connect_ray_core


@pytest.fixture
def carrier(monkeypatch):
    state = {'job': None, 'namespace': '', 'calls': []}
    def init(**options):
        state['calls'].append(('init', options))
        state['job'], state['namespace'] = 'owned', options['namespace']
    def shutdown():
        state['calls'].append(('shutdown',))
        state['job'] = None
    fake = SimpleNamespace(init=init, shutdown=shutdown,
        is_initialized=lambda: state['job'] is not None,
        get_runtime_context=lambda: SimpleNamespace(namespace=state['namespace'],
            get_job_id=lambda: state['job']))
    monkeypatch.setitem(sys.modules, 'ray', fake)
    return state


def test_explicit_connection_only_attaches_existing_cluster_and_closes_owned_job(carrier):
    with connect_ray_core(namespace='requested'):
        assert carrier['job'] == 'owned'
        assert carrier['calls'] == [('init', {'address': 'auto', 'namespace': 'requested', 'logging_level': 'ERROR'})]
    assert carrier['calls'][-1] == ('shutdown',)


def test_borrowed_connection_is_never_closed_even_on_failure(carrier):
    carrier.update(job='caller', namespace='requested')
    with pytest.raises(RuntimeError, match='business failed'), connect_ray_core(namespace='requested'):
        raise RuntimeError('business failed')
    assert carrier['job'] == 'caller' and carrier['calls'] == []


def test_existing_namespace_mismatch_rejected_without_connection_change(carrier):
    carrier.update(job='caller', namespace='other')
    with pytest.raises(ValueError, match='namespace'), connect_ray_core(namespace='requested'):
        pytest.fail('foreign namespace was accepted')
    assert carrier['calls'] == [] and carrier['job'] == 'caller'


def test_replaced_job_is_not_closed_by_old_connection_owner(carrier):
    with connect_ray_core(namespace='requested'):
        carrier['job'] = 'replacement'
    assert len(carrier['calls']) == 1 and carrier['job'] == 'replacement'


def test_failed_owned_connection_scope_closes_only_its_job(carrier):
    with pytest.raises(RuntimeError), connect_ray_core(namespace='requested'):
        raise RuntimeError('driver failed')
    assert carrier['calls'][-1] == ('shutdown',)


def test_missing_optional_carrier_is_explicit(monkeypatch):
    monkeypatch.setitem(sys.modules, 'ray', None)
    with pytest.raises(RuntimeError, match='optional Ray dependency'), connect_ray_core():
        pytest.fail('missing deployment dependency was ignored')
