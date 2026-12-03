"""Native transport preserves the same admitted launch facts as local hosts."""
from dataclasses import asdict
import json
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.hosts.native_provider import NativeWorkerProvider
from demiflow.execution.hosts.remote_resources import RemoteResources
from demiflow.execution.hosts import remote_host
from demiflow.execution.hosts.remote_session import open_host_session
from test_module_08_domain_proofs import _declared_binding
from test_runtime_v3_remote_resources import (environment, invocation, ensure, retire, SCOPE, BOOT)
from test_runtime_v3_remote_host_session import deadline


@pytest.mark.parametrize('online', [False, True])
def test_original_native_launch_domains_survive_both_projections(environment, online):
    host, run, store, _, marker, mode, _, _ = environment
    mode['failure'] = 'bootstrap-registration'
    request, grant_ref = invocation(environment, bootstrap=True)
    payload = b'assignment is consumed only after registration'
    ref = store.put(iter((payload,)), max_bytes=len(payload),
                    media_type='application/x-demiflow-worker-assignment-v3')
    binding = _declared_binding(store, host.deployment_id, [host.host_id]) if online else None
    context = dict(entrypoint='dataflow_worker_v3', bounds=asdict(remote_host._PROBE_BOUNDS),
        limits={'max_control_bytes': 16384}, code_pin='a' * 64, assignment={'ref': asdict(ref)},
        source_domains=['original-source'], store_domains=[store.store_id], reclamation_binding=binding)
    provider = NativeWorkerProvider({host.host_id: object()}, {}, hosts=(),
        deployment_ref=host.deployment_id, control_timeout_ms=1000)
    lease = SimpleNamespace(allocation_id=request['allocation_id'], host_id=host.host_id)
    provider.offer_lease(lease)
    launch = dict(scope_id=SCOPE, dataflow_v3={**context, 'store_id': store.store_id,
        'host_id': host.host_id})
    provider.stage(lease.allocation_id, launch)
    original = provider._prepared[lease.allocation_id].launch_context
    assert original == context
    provider.stage(lease.allocation_id, launch)
    with pytest.raises(DataflowError, match='changed after staging'):
        provider.stage(lease.allocation_id, {**launch, 'dataflow_v3': {
            **launch['dataflow_v3'], 'source_domains': ['another-source']}})
    assert provider._prepared[lease.allocation_id].launch_context == original
    with open_host_session(host, run, deadline=deadline()) as session:
        digest = session.describe_and_normalize(SCOPE, request, deadline=deadline())['spec_hash']
        started = ensure(session, request, grant_ref, digest, launch_context=original)
        registered = json.loads(marker.read_text())
        assert (registered['kind'], registered['run_id'], registered['allocation_id'],
                registered['boot_id']) == ('Register', run.run_id, lease.allocation_id, BOOT)
        assert retire(session, lease.allocation_id, provider_uid=started['provider_uid'])['cleanup'] == 'CONFIRMED'
        marker.unlink()


@pytest.mark.parametrize('field', ['source_domains', 'store_domains', 'reclamation_binding'])
def test_native_launch_never_invents_missing_admitted_facts(field):
    resource = object.__new__(RemoteResources)
    resource.connector = object()
    context = dict(entrypoint='dataflow_worker_v3', bounds={}, limits={}, code_pin='a' * 64,
        assignment={}, source_domains=[], store_domains=[], reclamation_binding=None)
    del context[field]
    with pytest.raises(DataflowError, match='fixed v3 carrier'):
        resource._launch_context(context, {})
