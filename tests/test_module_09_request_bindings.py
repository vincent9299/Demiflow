"""Original stage bindings survive work rotation without configuration fallback."""
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.request_shares import (
    QuotaLimit, RequestBindings, RequestPolicyDeclaration, RequestResourceDeclaration,
)
from demiflow.execution.worker.runtime import WorkerJournalClient


def assignment_v10(item, bindings):
    return replace(item.assignment, schema='demiflow.dataflow_assignment.v10',
                   chunk_policies={}, request_bindings=bindings)


def client_for(item):
    return WorkerJournalClient(transport=item.transport, lease=item.assignment.lease,
        bounds=item.assignment.bounds, action_id=item.assignment.action_id)


def bind_work(item, client, epoch):
    work = item.execution._initial_work(item.stage, item.stage.partitions[0]).work
    return work, client.bind_work(work, assignment_epoch=epoch)


def test_empty_original_bindings_have_no_sender_and_never_read_configuration(tmp_path, monkeypatch):
    from test_runtime_v3_b import worker_env
    with worker_env(tmp_path) as env:
        item = env.make(load=False)
        client = client_for(item)
        assignment = assignment_v10(item, RequestBindings({}, {}, {}))
        monkeypatch.setattr(client, 'read_configuration', lambda: pytest.fail('configuration fallback'))
        assert client.bind_request_control(assignment) is None
        assert client.bind_request_control(assignment) is None
        _, view = bind_work(item, client, 1)
        assert view.sender_request_control() is None
        view.close_work()
        with pytest.raises(DataflowError, match='original work view'):
            view.sender_request_control()


def test_quota_sender_is_one_physical_owner_with_current_work_access(tmp_path, monkeypatch):
    from test_runtime_v3_b import worker_env
    with worker_env(tmp_path) as env:
        item = env.make(load=False)
        client = client_for(item)
        occurrence = item.stage.occurrences[0]
        bindings = RequestBindings({'policy': RequestPolicyDeclaration()}, {
            'api': RequestResourceDeclaration('target', 'api', limit=QuotaLimit(1),
                                              origins=('https://example.test',))}, {})
        client.bind_request_policy_refs({occurrence: ('policy',)})
        assignment = assignment_v10(item, bindings)
        monkeypatch.setattr(client, 'read_configuration', lambda: pytest.fail('configuration fallback'))
        control = client.bind_request_control(assignment)
        assert control.keys.bindings is bindings
        assert client.bind_request_control(assignment) is control
        with pytest.raises(DataflowError, match='original work view'):
            client.sender_request_control()
        work, first = bind_work(item, client, 1)
        assert first.sender_request_control() is control
        first.check_request_share_work(occurrence, 'policy')
        first_identity = first.request_share_sender()
        first.close_work()
        _, second = bind_work(item, client, 2)
        assert second.sender_request_control() is control
        assert second.request_share_sender() == first_identity
        # Retired access cannot start another request, but still names the
        # original physical sender when its late transport returns a grant.
        assert first.request_share_sender() == first_identity
        with pytest.raises(DataflowError, match='current Worker work'):
            first.check_request_share_work(occurrence, 'policy')
        with pytest.raises(DataflowError, match='original work view'):
            first.sender_request_control()
        services = replace(item.services, assignment=assignment,
                           request_bindings=bindings, request_control=control,
                           constants=thaw_json(item.services.constants))
        scoped = services.with_work(work, assignment_epoch=2, journal=second, store=services.store)
        assert scoped.request_control is control and scoped.request_bindings is bindings
        assert scoped.with_journal(second).request_control is control
        assert services.with_source_snapshots({}).request_control is control
        second.close_work()


def test_assignment_cannot_add_a_policy_outside_the_verified_stage(tmp_path):
    from test_runtime_v3_b import worker_env
    with worker_env(tmp_path) as env:
        item = env.make(load=False)
        client = client_for(item)
        bindings = RequestBindings({'foreign': RequestPolicyDeclaration()}, {}, {})
        with pytest.raises(DataflowError, match='verified stage policy closure'):
            client.bind_request_control(assignment_v10(item, bindings))
        assert client._sender_control is None and not client._sender_control_bound


def test_historical_work_does_not_acquire_new_bindings_from_journal_configuration(tmp_path, monkeypatch):
    from test_runtime_v3_b import worker_env
    with worker_env(tmp_path) as env:
        item = env.make(load=False)
        client = client_for(item)
        assert client.bind_request_control(item.assignment) is None
        monkeypatch.setattr(client, 'read_configuration', lambda: pytest.fail('historical upgrade'))
        _, view = bind_work(item, client, 1)
        with pytest.raises(DataflowError, match='original assignment request bindings'):
            view.sender_request_control()
        view.close_work()


def test_runtime_services_install_the_same_explicit_noquota_stage_bindings(tmp_path):
    from test_runtime_v3_b import worker_env, _program_loading
    from demiflow.execution.worker.runtime import make_runtime_services
    with worker_env(tmp_path) as env:
        item = env.make(load=False)
        bindings = RequestBindings({}, {}, {})
        assignment = assignment_v10(item, bindings)
        with _program_loading(item):
            services = make_runtime_services(assignment, transport=item.transport, cache=tmp_path / 'v10-cache',
                                            host_source_domains=item.services.host_source_domains)
        try:
            assert services.request_bindings is bindings and services.request_control is None
            assert services.journal._sender_bindings is bindings
            assert services.journal._sender_control_bound
        finally:
            services.store.close()
