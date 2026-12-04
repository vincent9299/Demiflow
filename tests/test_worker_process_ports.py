"""Bound child-process ports preserve work admission and original exit custody."""
import asyncio
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.hosts import managed_http_child as control


def test_bound_process_port_rejects_other_operator_and_revoked_work_before_spawn(monkeypatch):
    active = [True]
    def grant():
        if not active[0]:
            raise DataflowError('FENCED', 'Original work revoked')
    ports = control.bind_work_processes(
        assignment=SimpleNamespace(stages=(SimpleNamespace(stage_id='stage', occurrences=('operator',)),),
            lease=SimpleNamespace(stage_id='stage', partition_ids=('p',))),
        work=SimpleNamespace(stage_id='stage', partition_id='p'), assignment_epoch=3,
        constants={}, journal=SimpleNamespace(check_grant=grant), check_stop=lambda: None)
    with pytest.raises(DataflowError, match='admitted operator set'):
        ports.operator('foreign')
    port = ports.operator('operator')
    assert port.device_binding() is None
    active[0] = False
    monkeypatch.setattr(control, 'spawn_command', lambda *a, **kw: pytest.fail('Revoked work spawned a child'))
    with pytest.raises(DataflowError, match='Original work revoked'):
        port.spawn(('false',), cwd='/', env={}, shutdown_timeout_s=1)


def test_process_cleanup_only_accepts_its_original_handle_after_revocation(monkeypatch):
    allowed = [True]
    def grant():
        if not allowed[0]:
            raise DataflowError('FENCED', 'revoked')
    port = control._OwnedProcessControl(constants={}, occurrence_id='op', check=grant)
    actual, foreign = object(), object()
    monkeypatch.setattr(control, 'spawn_command', lambda *a, **kw: actual)
    assert port.spawn(('test',), cwd='/', env={}, shutdown_timeout_s=1) is actual
    with pytest.raises(DataflowError, match='only once'):
        port.spawn(('second',), cwd='/', env={}, shutdown_timeout_s=1)
    allowed[0] = False
    closed = []
    async def close(process, **kwargs):
        closed.append(process)
    monkeypatch.setattr(control, 'close_owned_service', close)
    with pytest.raises(DataflowError, match='original owner'):
        asyncio.run(port.close(foreign, shutdown_timeout_s=1))
    assert not closed
    asyncio.run(port.close(actual, shutdown_timeout_s=1))
    assert closed == [actual]
    asyncio.run(port.close(None, shutdown_timeout_s=1))
