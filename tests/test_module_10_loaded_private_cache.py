"""PHYSICAL-COMPOSITION/private: real06 loading into the original10 cache.

Staging, authenticated program loading, private decoding,10's adapter/binding
and09's AsyncInstance are real. The already-admitted work services are a test
boundary; this does not claim full physical dispatch or cross-stage admission.
"""
import gc
import importlib.util
import sys
import time
from types import SimpleNamespace
import weakref

import pytest

from test_module_06_unified_decisions import env


BUSINESS_SOURCE = '''
class PrivateOwner:
    def __init__(self, marker, fail_close):
        with open(marker, 'a') as output:
            output.write('constructed\\n')
        self.calls = self.closed = self.started = 0
        self.fail_close = fail_close
    async def astart(self):
        self.started += 1
    async def __call__(self, row):
        self.calls += 1
        return dict(row, calls=self.calls)
    def snapshot_state(self):
        return {'calls': self.calls}
    def restore_state(self, state):
        self.calls = state['calls']
    async def aclose(self):
        self.closed += 1
        if self.fail_close and self.closed == 1:
            raise RuntimeError('original close still pending')
'''


@pytest.mark.parametrize('fail_close', [False, True])
def test_real_private_cache_load_bind_call_and_last_release(env, monkeypatch, fail_close):
    from demiflow import data
    from demiflow.data.plan import CallableSpec
    from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileAction, CompileInputs
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.kernels.async_instance import AsyncInstance
    from demiflow.execution.operator_bindings.dataflow_model_factory import (
        CacheFactory, instantiate_operator_adapter,
    )
    from demiflow.execution.operator_bindings.work import (
        OperatorStateBinding, bind_work, resolve_operator_adapter,
    )
    from demiflow.execution.seal import plan as seal
    from demiflow.planning.dataflow_compile import lower_action
    from test_runtime_v3_c import make
    from test_runtime_v3_d import current_program_bounds

    source = env.run_dir / 'original_private.py'
    source.write_text(BUSINESS_SOURCE)
    module_spec = importlib.util.spec_from_file_location('m10_original_private', source)
    entry = importlib.util.module_from_spec(module_spec)
    monkeypatch.setitem(sys.modules, module_spec.name, entry)
    module_spec.loader.exec_module(entry)
    marker = env.run_dir / 'constructed'
    rows = data.from_items([{'x': 1}]).map(entry.PrivateOwner,
        fn_constructor_args=(str(marker), fail_close),
        cache={'cache_dir': str(env.run_dir / 'cache'), 'version': 'v1'})
    bounds = current_program_bounds(env.action)
    compiled = lower_action(CompileAction(kind='take', source=rows._source, plan=rows._plan,
        arguments={'limit': 1}, action_id=env.action.action_id),
        bounds=bounds, inputs=CompileInputs())
    graph = seal.stage_dataflow_programs(compiled, action=env.action, store=env.store, bounds=bounds)
    constants = seal.resolve_execution_constants(graph, action=env.action, store=env.store, bounds=bounds)
    stage = make('StageSpec', occurrences=tuple(node.occurrence_id for node in graph.nodes))
    proof = seal.program_loading_bound(graph, (stage,), constants_ref=constants, bounds=bounds)
    assert proof is not None
    node, = (node for node in graph.nodes if node.kernel.kind == 'MapOp')
    manifest = seal._read_json(env.store, node.program_ref,
        max_bytes=bounds.max_control_bytes, media_type=seal.PROGRAM_MEDIA)
    deadline = time.monotonic() + 30
    program = seal.verify_dataflow_program(node.program_ref, expected_pin=manifest['code_identity'],
        store=env.store, bounds=bounds, loading_bytes=proof['loading_bytes'], deadline=deadline)
    assert type(program.value) is CallableSpec and program.value.target is CacheFactory
    assert not marker.exists()

    instances, references = [], []
    services = SimpleNamespace(bounds=bounds, programs={node.occurrence_id: program},
        assignment=SimpleNamespace(model_bindings={}), check_stop=lambda: None)
    try:
        for slot in range(2):
            declaration = program.load_private()
            assert declaration is not program.value and declaration.target is CacheFactory
            call = instantiate_operator_adapter(declaration, node.kernel)
            owner = call.fn
            references.extend((weakref.ref(declaration), weakref.ref(owner)))
            state = OperatorStateBinding(('run', 'action', str(slot)), 1, pytest.fail,
                None, None, None, None)
            bind_work(call, node.kernel, occurrence=node.occurrence_id, services=services,
                state_binding=lambda: state, adapter=resolve_operator_adapter(node.kernel))
            instance = AsyncInstance(call, services)
            instances.append((instance, declaration))
            instance.start()
            assert owner.started == 1
            assert instance({'x': slot}) == {'x': slot, 'calls': 1}
        assert marker.read_text().splitlines() == ['constructed', 'constructed']
        assert instances[0][0].target.fn is not instances[1][0].target.fn
        # Closing loading authority does not revoke already decoded objects.
        with monkeypatch.context() as expired:
            expired.setattr(time, 'monotonic', lambda: deadline + 1)
            with pytest.raises(DataflowError) as failure:
                program.load_private()
            assert failure.value.code == 'DEADLINE_EXCEEDED'
            for slot, (instance, declaration) in enumerate(instances):
                assert instance({'x': 100 + slot}) == {'x': 100 + slot, 'calls': 2}
        for instance, declaration in instances:
            owner = instance.target.fn
            if fail_close:
                with pytest.raises(RuntimeError, match='original close still pending'):
                    instance.close()
                assert instance.target.fn is owner and instance.thread.is_alive()
                assert not instance._closed and owner.closed == 1
            instance.close()
            assert not instance.thread.is_alive()
        assert all(reference() is not None for reference in references)
    finally:
        for instance, declaration in instances:
            instance.close()
    del instance, declaration, call, owner
    instances.clear()
    gc.collect()
    assert all(reference() is None for reference in references)
