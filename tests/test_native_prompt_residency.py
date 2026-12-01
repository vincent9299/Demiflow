"""Real native Prompt lifecycle and the previous-work drain barrier."""
import asyncio
from contextvars import ContextVar
from dataclasses import replace
from threading import Barrier, Event, get_ident
from time import monotonic
from types import SimpleNamespace

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.kernels.async_instance import AsyncInstance
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.operator_llm.parser import parse_prompt_pack
from test_runtime_v3_native_execution import PACK, native_server
from test_unified_operator_execution import _kernel


_ROWS = 64

def _prompt(*, items=_ROWS, source=None, input_column='item', options=None, **kwargs):
    rows = source if source is not None else data.from_items([{'item': str(i)} for i in range(items)])
    return rows.map_prompt(
        'enrich', config=parse_prompt_pack(PACK), inputs={'payload': input_column}, output='answer',
        concurrency=1, max_requests=items, options={'trust_env': False, **(options or {})}, **kwargs)


def test_native_prompt_residency_is_a_passive_bound_ability(native_server, monkeypatch):
    from demiflow.execution.operator_bindings.dataflow_model_factory import PromptFactory

    monkeypatch.setattr(PromptFactory, '__new__', lambda *args: pytest.fail('compiler created a Prompt actor'))
    spec = _kernel(_prompt())
    assert spec.configuration['execution_contract']['instance_scope'] == 'instance'
    assert spec.configuration['execution_contract']['row_local'] is True
    assert spec.configuration['execution_contract']['replay_equivalence'] == 'unproven'
    conservative = thaw_json(spec.configuration)
    conservative['execution_contract']['instance_scope'] = 'work'
    assert replace(spec, configuration=conservative).state == 'none'
    with_predicate = _kernel(_prompt(when=lambda row: True))
    assert with_predicate.configuration['execution_contract']['instance_scope'] == 'work'
    assert not with_predicate.configuration['execution_contract']['row_local']


def test_resident_holder_refuses_rebind_while_cancelled_to_thread_is_live():
    started, release = Event(), Event()
    old = SimpleNamespace(bounds=SimpleNamespace(timeout_ms=3000), check_stop=lambda: None)
    new = SimpleNamespace(work=object(), **vars(old))
    detached = []

    def blocking():
        started.set()
        assert release.wait(2)

    async def cancel_wrapper():
        task = asyncio.create_task(asyncio.to_thread(blocking))
        while not started.is_set():
            await asyncio.sleep(.001)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    async def detach(_target, *, deadline):
        detached.append(deadline)

    instance = AsyncInstance(cancel_wrapper, old, resident=True)
    try:
        instance.resolve(cancel_wrapper())
        with pytest.raises(DataflowError) as expired:
            instance.detach_work(detach, deadline=monotonic() + .06)
        assert expired.value.code == 'DEADLINE_EXCEEDED'
        assert not detached
        with pytest.raises(DataflowError) as fenced:
            instance.rebind_work(new, lambda target: pytest.fail('rebound a live actor'),
                                 deadline=monotonic() + 1)
        assert fenced.value.code == 'FENCED'
    finally:
        release.set()
        instance.close()


def test_successful_owner_keeps_one_loop_and_never_inherits_first_work_context():
    active = ContextVar('test_prompt_work', default=None)
    events = []

    class Owner:
        async def astart(self):
            events.append(('start', get_ident(), active.get()))

        async def __call__(self, value):
            return value, get_ident(), active.get()

        async def aclose(self):
            events.append(('close', get_ident(), active.get()))

    def services(work):
        return SimpleNamespace(work=work, bounds=SimpleNamespace(timeout_ms=2000), check_stop=lambda: None)

    async def detach(_target, *, deadline):
        events.append(('detach', get_ident(), active.get()))

    context = active.set('old')
    owner = AsyncInstance(Owner(), services('old'), resident=True)
    try:
        owner.start()
        old = owner('old')
        owner.native_call_ordinal = 12
        owner.detach_work(detach, deadline=monotonic() + 1)
        assert owner.services is None and owner.native_call_ordinal == 0
        with pytest.raises(DataflowError, match='no current work'):
            owner('stale')
        active.set('next')
        async def bind_next(target):
            assert not owner._work_open
            await asyncio.sleep(0)
            events.append(('bind', get_ident(), active.get()))
        owner.rebind_work(services('next'), bind_next, deadline=monotonic() + 1)
        owner.start()
        new = owner('next')
        assert old[0::2] == ('old', 'old') and new[0::2] == ('next', 'next')
        assert old[1] == new[1]
    finally:
        active.reset(context)
        owner.close()
    assert events == [('start', old[1], None), ('detach', old[1], 'old'),
                      ('bind', old[1], 'next'), ('close', old[1], None)]


def test_public_prompt_detaches_authenticated_work_before_physical_close(tmp_path, native_server, monkeypatch):
    from demiflow.execution.operator_bindings import dataflow_model_journal
    from demiflow.operator_llm.runtime import PromptActor

    events = []
    bind, detach = dataflow_model_journal.bind_prompt_adapter, dataflow_model_journal.detach_prompt_work
    close = PromptActor.aclose

    def bound(actor, *, services, node_id):
        bind(actor, services=services, node_id=node_id)
        events.append(('bind', actor, services.work.work_id))

    async def detached(actor, *, deadline):
        await detach(actor, deadline=deadline)
        assert actor._runtime.native_recovery is None and not actor._runtime._clients
        events.append(('detach', actor))

    async def closed(actor):
        await close(actor)
        events.append(('close', actor))

    monkeypatch.setattr(dataflow_model_journal, 'bind_prompt_adapter', bound)
    monkeypatch.setattr(dataflow_model_journal, 'detach_prompt_work', detached)
    monkeypatch.setattr(PromptActor, 'aclose', closed)
    config = ExecutionConfig(workers=3, partitions=1, worker_mode='thread', memory_bytes=768 * 1024**2)
    with RunContext.start(tmp_path / 'run', execution=config, limits={'memory_bytes': config.memory_bytes}) as run:
        assert _prompt(items=1).take_all(max_rows=1, max_bytes=65536) == [{'item': '0', 'answer': 'ok'}]
        assert run.journal.budget_consumed('requests') == 1
        assert run.journal.execution_commits('action-1')[-1]['status'] == 'acked'
    assert len(native_server) == 1
    assert [name for name, *_ in events] == ['bind', 'detach', 'close']
    assert len({event[1] for event in events}) == 1


@pytest.mark.parametrize('named', [False, True])
def test_bounded_materialization_reuses_two_actual_owners_across_eight_logical_partitions(
        tmp_path, native_server, monkeypatch, named):
    from demiflow.execution.operator_bindings import dataflow_model_journal
    from demiflow.execution.operator_bindings.dataflow_model_factory import PromptFactory
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    from demiflow.operator_llm.runtime import PromptActor

    factories, starts, closes, bindings, detaches, senders = [], [], [], [], [], []
    construct = PromptFactory.__new__
    start, close = PromptActor.astart, PromptActor.aclose
    bind = dataflow_model_journal.bind_prompt_adapter
    detach = dataflow_model_journal.detach_prompt_work

    def constructed(cls, *args):
        actor = construct(cls, *args)
        factories.append(actor)
        return actor

    async def started(actor):
        await start(actor)
        starts.append(actor)

    async def closed(actor):
        await close(actor)
        closes.append(actor)

    def bound(actor, *, services, node_id):
        bind(actor, services=services, node_id=node_id)
        bindings.append((actor, services.assignment.lease.boot_id, services.work.work_id))

    async def detached(actor, *, deadline):
        sender = actor._runtime._request_sender
        await detach(actor, deadline=deadline)
        assert actor._runtime.native_recovery is None and not actor._runtime._clients
        assert actor._runtime._request_sender is None
        assert actor._runtime.request_gate is None and actor._runtime._batch_binding is None
        if named:
            assert sender is not None and sender.route is sender.pool is None
            assert not sender.pending_close
            senders.append(sender)
        detaches.append(actor)

    monkeypatch.setattr(PromptFactory, '__new__', staticmethod(constructed))
    monkeypatch.setattr(PromptActor, 'astart', started)
    monkeypatch.setattr(PromptActor, 'aclose', closed)
    monkeypatch.setattr(dataflow_model_journal, 'bind_prompt_adapter', bound)
    monkeypatch.setattr(dataflow_model_journal, 'detach_prompt_work', detached)
    # Prove two owners really send concurrently. Repeating this barrier on
    # every row would make a valid checkpoint pause deadlock the test server.
    native_server.barrier = Barrier(2, action=lambda: setattr(native_server, 'barrier', None))
    config = ExecutionConfig(workers=2, partitions=8, worker_mode='thread', memory_bytes=512 * 1024**2)
    if named:
        import os
        from demiflow.secrets import Secret
        from demiflow.execution.contracts.request_shares import (
            QuotaLimit, RequestPolicyDeclaration, RequestResourceDeclaration,
        )
        endpoint = os.environ['DF_V3_NATIVE_TEST_URL']
        origin = endpoint.removesuffix('/v1')
        config = replace(config,
            request_policies={'p': RequestPolicyDeclaration(accounts=('account',),
                egresses=('direct',), services=('replica',))}, request_resources={
                'account': RequestResourceDeclaration('account', 'original',
                    credential_ref=Secret('DF_V3_NATIVE_TEST_KEY'), origins=(origin,)),
                'direct': RequestResourceDeclaration('egress', 'direct', egress_identity_kind='entry'),
                'replica': RequestResourceDeclaration('replica', 'original', endpoint=endpoint),
                'target': RequestResourceDeclaration('target', 'original', origins=(origin,), limit=QuotaLimit(2))})
    # Whole-spool reuse needs a trustworthy source count and explicit finite
    # codec bounds. A collector's output cap cannot prove those input facts.
    limits = {'memory_bytes': config.memory_bytes, 'max_row_bytes': 65536,
              'max_control_bytes': 8 * 1024**2, 'max_scratch_bytes': 16 * 1024**3}
    with RunContext.start(tmp_path / 'run', execution=config, limits=limits) as run:
        result = _prompt(source=data.range(_ROWS), input_column='id',
            options={'max_response_bytes': 65536, 'max_event_bytes': 65536},
            **({'request_policy': 'p'} if named else {})).materialize()
        rows = result.take_all(max_rows=_ROWS, max_bytes=65536)
        assert sorted(rows, key=lambda row: row['id']) == [
            {'id': i, 'answer': 'ok'} for i in range(_ROWS)
        ]
        sealed = load_execution_plan(run.directory, 'action-1')
        prompt = next(node for node in sealed['graph'].nodes if node.kernel.kind == 'prompt')
        physical = sealed['physical']
        stage = next(stage for stage in physical.stages if prompt.occurrence_id in stage.occurrences)
        assert len(stage.partitions) == 8 and stage.replica_target == stage.replica_max == 2
        assert all(len(group) == 1 for group in physical.residency.simultaneous_groups)
        assert all(edge.mode == 'finite_sealed' for edge in physical.exchanges)
        with run.journal._connection() as db:
            assert db.execute("SELECT consumed FROM runtime_budgets WHERE name='requests'").fetchone() == (_ROWS,)
            assert db.execute('SELECT count(*) FROM calls WHERE response_json IS NOT NULL').fetchone() == (_ROWS,)
        if named:
            assert not run.request_shares._senders
    assert len(native_server) == _ROWS
    assert native_server.barrier is None
    assert len(factories) == len(starts) == len(closes) == 2
    assert set(factories) == set(starts) == set(closes)
    assert len(bindings) == len(detaches) == 8
    assert len({work for _, _, work in bindings}) == 8 and len({boot for _, boot, _ in bindings}) == 2
    assert set(detaches) == set(factories)
    if named:
        assert len(senders) == len({id(sender) for sender in senders}) == 8
        assert len({sender.services.work.work_id for sender in senders}) == 8
        # A saved previous attachment cannot acquire or send on the next work.
        async def stale_send(sender):
            async with sender.stream(None, 'POST', endpoint, timeout=1):
                pytest.fail('retired sender obtained a response')
        for sender in senders:
            with pytest.raises(DataflowError, match='has not attached'):
                asyncio.run(stale_send(sender))


@pytest.mark.parametrize('case', ['row_cap', 'byte_cap', 'unknown_count', 'small_disk', 'downstream_callback'])
def test_unproven_whole_residency_keeps_original_incremental_parking(tmp_path, native_server, monkeypatch, case):
    from demiflow.planning import dataflow_place

    class Planned(Exception):
        pass

    select = dataflow_place._select_budgeted_residency
    plans = []

    def stop_after_plan(*args, **kwargs):
        _, edges, residency = select(*args, **kwargs)
        plans.append((edges, residency))
        assert not any('bounded_resident_whole;' in edge.reason for edge in edges)
        assert any(edge.mode == 'durable_incremental' for edge in edges)
        raise Planned()

    monkeypatch.setattr(dataflow_place, '_select_budgeted_residency', stop_after_plan)
    config = ExecutionConfig(workers=2, partitions=8, worker_mode='thread', memory_bytes=512 * 1024**2)
    limits = {'memory_bytes': config.memory_bytes, 'max_row_bytes': 65536,
              'max_control_bytes': 8 * 1024**2,
              'max_scratch_bytes': (4 if case == 'small_disk' else 16) * 1024**3}
    with pytest.raises(Planned), RunContext.start(tmp_path / 'run', execution=config, limits=limits):
        source = data.from_items([{'id': i} for i in range(_ROWS)]) if case == 'unknown_count' else data.range(_ROWS)
        rows = _prompt(source=source, input_column='id',
            options={'max_response_bytes': 65536, 'max_event_bytes': 65536})
        if case == 'downstream_callback':
            rows = rows.select_columns(['answer'])
        if case in {'row_cap', 'byte_cap'}:
            rows.take_all(max_rows=_ROWS - (case == 'row_cap'), max_bytes=1 if case == 'byte_cap' else 65536)
        else:
            rows.materialize()
    assert len(plans) == 1 and not native_server
