"""10's scoped retry wrapper against the actual 15 private/run budget writer."""
import asyncio
from dataclasses import replace
import json

import pytest

from test_module_15_embedding_retry_contract import original as private_original, charged
from test_module_10_embedding_http import server
from test_module_10_embedding_deadline import actor
from test_runtime_v3_m import make_services


@pytest.mark.asyncio
async def test_actual_http_private_retry_uses_batch_part_without_native_reservation(private_original, server):
    from demiflow.execution.operator_bindings.dataflow_embedding_journal import bind_private_embedding_adapter
    from demiflow.execution.operator_bindings.driver_model_records import private_embedding_request
    from demiflow.execution.worker.row_scope import RowScope, set_row_scope
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.operator_llm.journal import RequestRecord
    owner, private, run = private_original
    services, store, original_port = make_services()
    commands = []
    class Port:
        def read_action(self, action):
            return original_port.read_action(action)
        def native_request(self, command):
            commands.append(command)
            def read(ref):
                return None if ref is None else json.loads(b''.join(store.read(ref, max_bytes=ref.size_bytes)))
            request = RequestRecord(read(command.request_ref))
            return private_embedding_request(owner, command, request, read(command.value_ref))
    services = replace(services, journal=Port())
    config = thaw_json(owner.embedding_nodes['node'])
    value = actor(server, http_error_retry=config['options']['http_error_retry'],
        sqlite_journal=config['private_journal'])
    value.max_requests = config['max_requests']
    bind_private_embedding_adapter(value, services=services, node_id='node', configuration=config)
    server['on_request'] = lambda: server.update(status=401 if len(server['bodies']) == 1 else 200)
    await value.astart()
    try:
        with set_row_scope(RowScope('f' * 64)):
            rows = await value([{'text': 'original private batch'}])
        assert rows[0]['embedding'] == pytest.approx([.6, .8, 0.])
        reserves = [c for c in commands if c.operation in ('reserve', 'reserve_http_retry')]
        assert [c.operation for c in reserves] == ['reserve', 'reserve_http_retry']
        assert all(c.reservation is None and c.options['row_scope'] == 'f' * 64
                   and c.options['request_part'] == 0 for c in reserves)
        assert len(server['bodies']) == charged(run) == 2
        with set_row_scope(RowScope('f' * 64)):
            await value([{'text': 'original private batch'}])
        assert len(server['bodies']) == charged(run) == 2
    finally:
        await value.aclose()
