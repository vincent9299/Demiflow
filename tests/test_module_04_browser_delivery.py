"""10's browser declaration reaches 04 placement and the original host fact."""
from dataclasses import replace
import pytest
from demiflow import data
from demiflow.collect import SearchConfig
from demiflow.collect.session import WebSession
from demiflow.execution.contracts.dataflow import HostDescriptor
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.planning.dataflow_compile import compile_kernel_spec
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from demiflow.planning.dataflow_place import _host_profile_capable


def test_real_browser_declaration_requires_observed_host_capability(tmp_path):
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    config = SearchConfig(engines=({'name': 'google', 'backend': 'browser'},),
                          workers=1, language='en', max_bytes=65536)
    web = WebSession(cache_path=tmp_path / 'not-opened.sqlite', search=config)
    operation = data.from_items([{'q': []}]).map_search_web(requests='q', output='found',
        session=web, query_concurrency=1, concurrency=1, queue_depth=1)._plan.operations[-1]
    # Keep the original default-budget refusal: browser residency is real.
    with pytest.raises(DataflowError, match='fixed residency'):
        compile_kernel_spec(operation, program_ref=None, bounds=bounds)
    bounds = replace(bounds, max_resident_bytes=2 << 30)
    kernel = compile_kernel_spec(operation, program_ref=None, bounds=bounds)
    assert kernel.configuration['browser_network'] == 'isolated_http_v1'
    assert kernel.profile.requirements['browser_network'] == 'isolated_http_v1'
    host = HostDescriptor('host', 'local', 'test', ('local',),
                          {'cpu': 64, 'memory_bytes': bounds.max_resident_bytes}, ('process',))
    assert not _host_profile_capable(kernel.profile, host)
    assert _host_profile_capable(kernel.profile, replace(host, browser_network='isolated_http_v1'))
    with pytest.raises(DataflowError):
        replace(host, browser_network='supported')
    assert not (tmp_path / 'not-opened.sqlite').exists()
