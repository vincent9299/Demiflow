"""PHYSICAL-COMPOSITION/private, CLOSURE20261204 loading-proof.

06's load_private closure is a test-only provider of admitted declarations.
09's original AsyncInstance and10's actual CacheFactory/binding/hooks execute.
This verifies10 does not reload/cache private programs, or retire an unknown
close; it is not a claim about06's decoder peak or09's physical admission.
"""
import gc
from types import SimpleNamespace as NS
import weakref
import pytest

from demiflow.data.plan import CallableSpec
from demiflow.execution.contracts.dataflow import LoadedProgram
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.kernels.async_instance import AsyncInstance
from demiflow.execution.operator_bindings.dataflow_model_factory import CacheFactory
from demiflow.execution.operator_bindings.work import bind_work, resolve_operator_adapter, OperatorStateBinding
from demiflow.planning.dataflow_policy import resolve_runtime_policy
from test_runtime_v3_k import spec


class PrivateActor:
    def __init__(self, slot, failure):
        self.slot, self.failure = slot, failure
        self.calls = self.closed = self.started = 0
    async def astart(self):
        self.started += 1
    async def __call__(self, row):
        self.calls += 1
        if self.failure == 'call':
            raise ValueError('original private call failed')
        return {**row,'slot':self.slot,'calls':self.calls}
    def snapshot_state(self):
        return {'calls':self.calls}
    def restore_state(self, image):
        self.calls=image['calls']
    async def aclose(self):
        self.closed += 1
        if self.failure == 'close' and self.closed == 1:
            raise DataflowError('UNKNOWN_EFFECT','private actor close unconfirmed')


@pytest.mark.parametrize('failure',[None,'call','close'])
def test_private_declarations_keep_original_slots_and_close_ownership(tmp_path,failure):
    _,bounds=resolve_runtime_policy({}, {},provider='local')
    loaded=[]
    def load_private():
        # Only06/09 authorizes this boundary;10 must never invoke it itself.
        assert len(loaded)<2
        declaration=CallableSpec.create(PrivateActor,fn_constructor_args=(len(loaded),failure))
        loaded.append(weakref.ref(declaration))
        return declaration
    program=LoadedProgram(kind='callable',value=CallableSpec.create(PrivateActor,
        fn_constructor_args=(-1,failure)),digest='a'*64,load_private=load_private)
    services=NS(bounds=bounds,programs={'fn':program},assignment=NS(model_bindings={}),check_stop=lambda:None)
    kernel=spec('MapOp',{'program':'fn'},state='adapter')
    adapters=[]; owners=[]; declarations=[]
    state=OperatorStateBinding(('run','action','work'),1,pytest.fail,None,None,None,None)
    try:
        for index in range(2):
            declaration=program.load_private()
            declarations.append(declaration)
            call=CacheFactory(declaration,tmp_path/str(index),'v1',{'max_input_bytes':65536},False)
            owner=call.fn
            owners.append(weakref.ref(owner))
            assert bind_work(call,kernel,occurrence='b'*64,services=services,
                state_binding=lambda:state,adapter=resolve_operator_adapter(kernel)) is call
            instance=AsyncInstance(call,services)
            adapters.append(instance)
            instance.start()
            assert owner.started==1 and owner.slot==index
            if failure=='call':
                with pytest.raises(ValueError,match='original private call failed'):
                    instance({'input':index})
            else:
                assert instance({'input':index})=={'input':index,'slot':index,'calls':1}
            assert len(loaded)==index+1
        assert owners[0]() is not owners[1]()
        assert all(ref().calls==1 for ref in owners)
        for instance in adapters:
            owner=instance.target.fn
            if failure=='close':
                with pytest.raises(DataflowError,match='close unconfirmed'):
                    instance.close()
                assert not instance._closed and instance.thread.is_alive()
                assert instance.target.fn is owner and owner.closed==1
            instance.close()
            assert not instance.thread.is_alive()
            assert owner.closed==(2 if failure=='close' else 1)
        assert len(loaded)==2
        # Binding/close did not acquire another program or keep a module-global
        # copy. The original slot retains its object until that owner is dropped.
        assert all(ref() is not None for ref in owners)
    finally:
        for instance in adapters:
            instance.close()
    del instance,call,owner,declaration
    adapters.clear();declarations.clear()
    gc.collect()
    assert all(ref() is None for ref in owners+loaded)
