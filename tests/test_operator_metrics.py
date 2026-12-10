"""D13 has one optional sampler; retired per-operator reports stay retired."""
from dataclasses import fields

from demiflow.execution.operator_bindings import work
from demiflow.execution.operator_bindings.dataflow_search import NativeSearchCall
from demiflow.execution.journal import dataflow_operator_observations as observations
from demiflow.execution.kernels.concurrent_calls import ConcurrentCalls
from demiflow.execution.kernels.operator import OperatorKernel


def test_no_trusted_adapter_or_domain_bridge_recreates_default_metrics():
    assert 'metrics' not in {field.name for field in fields(work.OperatorAdapter)}
    assert not hasattr(work, '_trusted_metrics')
    assert not hasattr(work, 'worker_operator_metrics')
    assert not hasattr(NativeSearchCall, 'metrics')
    for name in ('operator_metrics', 'call_concurrency', 'validated_call_concurrency'):
        assert not hasattr(observations, name)


def test_real_call_controls_do_not_construct_retired_peak_report_state():
    calls = ConcurrentCalls(2, check_stop=lambda: None, byte_limit=8192, output_reserve=1024)
    try:
        assert calls.count == 2 and len(calls.slots) == 2
        assert not calls.pending and calls.bytes_in_flight == 0
        assert (calls.byte_limit, calls.output_reserve) == (8192, 1024)
        for name in ('peak', 'byte_waits', 'concurrency'):
            assert not hasattr(calls, name)
        assert not hasattr(OperatorKernel, 'call_concurrency')
    finally:
        calls.close(timeout=1)


def test_cleanup_does_not_accept_retired_report_frames_as_exit_evidence():
    import pytest
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.hosts.endpoints import _EndpointBase
    from types import SimpleNamespace
    from test_runtime_v3_c import bounds
    endpoint = _EndpointBase.__new__(_EndpointBase)
    endpoint._services=SimpleNamespace(bounds=bounds())
    with pytest.raises(DataflowError) as failure:
        endpoint._accept_final_observations({'final_progress': [{'actor_lifecycle': {'closed': 1}}]})
    assert failure.value.code=='INVALID_CONTRACT'
