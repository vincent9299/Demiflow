"""Business response admission uses the current work, independently of records."""
import asyncio
from dataclasses import replace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.operator_bindings.dataflow_model_journal import bind_embedding_adapter
from demiflow.execution.operator_bindings.work import bind_tasks
from demiflow.execution.worker.row_scope import RowScope, set_row_scope
from test_module_10_embedding_http import server
from test_module_10_embedding_deadline import actor
from demiflow.execution.contracts.dataflow import RuntimeServices
from test_runtime_v3_c import make as make_contract
from test_runtime_v3_m import FakeDriverJournal, FakeStore, make_bounds


def make_services():
    """Current work services with no authority to read host source domains."""
    store = FakeStore()
    port = FakeDriverJournal(store)
    bounds = make_bounds()
    services = RuntimeServices(store=store, journal=port, bounds=bounds,
        assignment=make_contract('WorkerAssignment', action_id='action-1',
                                 fence='fence-1', bounds=bounds),
        clock_ms=lambda: 0, check_stop=lambda: None, constants={}, programs={},
        host_source_domains=(), host_store_domains=('test-store',))
    return services, store, port


@pytest.mark.asyncio
async def test_actual_native_http_accepts_business_ceiling_larger_than_optional_record(server):
    value = actor(server, max_response_bytes=17 << 20,
                  response_records={'max_record_bytes': 1})
    services, _, port = make_services()
    bind_embedding_adapter(value, services=services, node_id='embedding')
    bind_tasks(value, create_task=asyncio.create_task)
    await value.astart()
    recovery = value._native_recovery
    try:
        assert recovery._response_bound > recovery.journal.max_record_bytes
        with set_row_scope(RowScope('a' * 64, record_ids=('b' * 64,), ordinal=0)):
            assert (await value([{'text': 'allowed business response'}]))[0]['embedding'] is not None
            assert len(server['bodies']) == 1
            assert not [c for c in port.commands if c.operation == 'optional_document']
    finally:
        await value.aclose()


def test_current_work_must_fit_every_declared_concurrent_response_before_journal_binding(server):
    value = actor(server, max_response_bytes=65536)
    value.concurrency = 2
    services, _, port = make_services()
    services = replace(services, bounds=replace(services.bounds, max_resident_bytes=2 * 131072 - 1))
    bind_embedding_adapter(value, services=services, node_id='embedding')
    recovery = value._native_recovery
    with pytest.raises(DataflowError, match='resident budget'):
        recovery.bind_actor()
    assert value._journal is None and recovery._response_bound is None
    assert not port.commands and not server['bodies']


def test_response_binding_rechecks_the_original_work_fence(server):
    value = actor(server, max_response_bytes=65536)
    services, _, _ = make_services()
    current = True
    def check():
        if not current:
            raise DataflowError('FENCED', 'Original work retired')
    services = replace(services, check_stop=check)
    bind_embedding_adapter(value, services=services, node_id='embedding')
    current = False
    with pytest.raises(DataflowError, match='Original work retired'):
        value._native_recovery.bind_actor()
    assert value._journal is None and not server['bodies']
