"""Bind the real fixed operator entry before the fixture issues a worker lease."""
from contextlib import nullcontext
from functools import partial
from demiflow.execution.journal.driver_operator_ports import operator_ports, bind_operator_bindings
from demiflow.execution.operator_bindings.work import bind_driver_services
from test_runtime_v3_native_rpc_replay import service


def private_service(run, graph, *, pending=4, kind='take_all'):
    def prepare(authority):
        from demiflow.execution.pipeline.checked import current
        authority._action.declaration['kind'] = kind
        bind_driver_services(tuple(graph.nodes), action_id=authority._action.action_id,
            action_kind=kind, replaying=authority._action.replaying, managed=current() is not None,
            bounds=authority._bounds, limits={'max_requests': run.limits['max_requests']},
            ports=operator_ports(authority), bind_operator_bindings=partial(bind_operator_bindings, authority),
            bind_request_budgets=partial(authority.bind_request_budget_declarations, scope_id='stage-1', plan_revision=0),
            request_workspace=lambda size: nullcontext())
    return service(run, pending=pending, prepare=prepare)


class _NoRequests:
    def native_request(self, command):
        raise AssertionError('Lifecycle-only fixture attempted a request')


def remote_embedding(actor, action, node_id):
    """Real worker adapter over frozen facts; lifecycle tests must send nothing."""
    from types import SimpleNamespace
    from demiflow.execution.contracts.dataflow import NativeActionView, NativeRunView
    from demiflow.execution.operator_bindings.dataflow_model_journal import RemoteEmbeddingRecovery
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    run = action.context
    _, bounds = resolve_runtime_policy({}, run.limits, provider='local')
    view = NativeActionView(action.action_id, NativeRunView(run.limits, run.fence, run.check_stop), {}, False)
    services = SimpleNamespace(journal=_NoRequests(), store=object(), bounds=bounds)
    return RemoteEmbeddingRecovery(actor, view, node_id, services=services)


from contextlib import contextmanager

@contextmanager
def bound_embedding(tmp_path, actor):
    """Real authenticated worker RPC and unique driver binder for model sends."""
    from types import SimpleNamespace
    from demiflow import data
    from demiflow.execution.contracts.dataflow import NativeActionView, NativeRunView
    from demiflow.execution.operator_bindings.dataflow_model_journal import RemoteEmbeddingRecovery
    from demiflow.planning.dataflow_compile import compile_kernel_spec
    from test_release_work_authority import _bound_worker
    op = data.from_items([]).map_embeddings(model=actor.model, inputs=actor.inputs,
        max_requests=actor.max_requests, options=actor.options)._plan.operations[-1]
    def prepare(authority):
        spec = compile_kernel_spec(op, program_ref=None, bounds=authority._bounds)
        node = SimpleNamespace(occurrence_id='occurrence', kernel=spec)
        bind_driver_services((node,), action_id=authority._action.action_id,
            action_kind='take_all', bounds=authority._bounds, limits=authority._action.context.limits,
            ports=operator_ports(authority), bind_operator_bindings=partial(bind_operator_bindings, authority),
            bind_request_budgets=partial(authority.bind_request_budget_declarations, scope_id='scope-1', plan_revision=0),
            request_workspace=lambda size: nullcontext())
    with _bound_worker(tmp_path, configure=prepare) as (_, authority, _, _, client, store):
        run = authority._action.context
        action = NativeActionView(authority._action.action_id,
            NativeRunView(run.limits, run.fence, run.check_stop), {}, False)
        services = SimpleNamespace(journal=client, store=store, bounds=authority._bounds)
        rec = RemoteEmbeddingRecovery(actor, action, 'occurrence', services=services)
        actor._native_recovery = rec
        yield run, rec


def private_history_recovery(root, state):
    """Exercise original private ports across runs, including explicit unsent repair.

    An attempt-only delivery is never resumed by inventing a default run writer.
    The explicit user-selected history can instead be read by a new run; repair
    remains an explicit history operation after the original writer exited.
    """
    import json
    from demiflow.operator_llm.journal import RequestRecord, UncertainPromptCall
    from demiflow.operator_llm.sqlite_journal import SQLitePromptJournal
    from test_runtime_v3_private_prompt_journal import _private_graph, _private_event
    from test_runtime_v3_native_rpc_replay import interrupted_run
    path = root/'private.sqlite'
    request = RequestRecord({'protocol':'openai_compatible', 'model_contract':{'name':'fixture'},
                             'body':{'input':state}})
    with interrupted_run(root/'run') as first, private_service(first, _private_graph(path)) as (authority, store, _):
        assert authority.dispatch(_private_event(first, store, seed=state)).payload['value'] is True
        if state != 'unknown':
            value = ({'body':'known', 'status_code':200, 'elapsed_s':0.01, 'computed_at':'fixed'}
                     if state == 'known_completed' else {'type':'RuntimeError', 'detail':'queue cancelled',
                     'elapsed_s':0.01, 'call':{'request_sent':False, 'batch_cancelled_before_dispatch':True}})
            raw = json.dumps(value).encode()
            ref = store.put(iter([raw]), max_bytes=len(raw), media_type='application/json')
            assert authority.dispatch(_private_event(first, store, seed=state,
                operation='response' if state == 'known_completed' else 'failed', value_ref=ref)).status == 'ok'
        assert first.journal.budget_consumed('requests') == 1
    if state == 'confirmed_unsent':
        history = SQLitePromptJournal(path)
        try:
            try:
                history.lookup(request)
            except UncertainPromptCall as error:
                assert error.call['request_sent'] is False and error.call['batch_cancelled_before_dispatch'] is True
            else:
                raise AssertionError('Private failure must not become an automatic cache miss')
            history.requeue_uncertain([request.request_key], actor='fixture-owner',
                reason='Original transport proved the request never left its queue', operation_id='unsent-repair')
        finally:
            history.close()
    reserved, refused = None, False
    with interrupted_run(root/'new-run') as second, private_service(second, _private_graph(path)) as (authority, store, _):
        try:
            reply = authority.dispatch(_private_event(second, store, seed=state))
            reserved = reply.payload['value']
        except UncertainPromptCall:
            if state != 'unknown':
                raise
            refused = True
        assert second.journal.budget_consumed('requests') == int(state == 'confirmed_unsent')
    return {'first':first, 'second':second, 'reused':reserved, 'refused':refused,
            'requests_budget':first.journal.budget_consumed('requests') + second.journal.budget_consumed('requests')}
