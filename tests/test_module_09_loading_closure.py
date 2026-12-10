"""CLOSURE loading-proof: real09 ordering/deadline/slot lifetime, public port doubles.

06/08 fees and06 loading are explicit test-only frozen-contract substitutes;
16 binding validation is injected independently. No production fallback exists.
"""
from dataclasses import replace
from types import SimpleNamespace as NS
import time
import pytest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.program_loading import load_bound_programs
from test_runtime_v3_c import make
from test_runtime_v3_x import make_bounds


def loading_fixture(monkeypatch):
    from demiflow.execution.seal import plan
    from demiflow.execution.hosts import configuration
    from demiflow.execution.contracts import physical_composition
    from demiflow.execution.worker import runtime
    bounds=make_bounds();stage=make('StageSpec',stage_id='stage',occurrences=())
    graph=make('DataflowGraph',nodes=(),edges=(),jobs=())
    assignment=NS(bounds=bounds,action_id='action',stages=(stage,),
        sealed=NS(constants_ref=make('ArtifactRef')),physical_binding={'original':True})
    store,grant,physical=object(),object(),object();events=[]
    def binding(value,*,assignment,bounds):
        assert value is assignment.physical_binding;events.append('binding')
    def sealed(ref,*,action_id,store,bounds,deadline):
        events.append('sealed-metadata');return graph,physical,{}
    def loading(g,s,*,constants_ref,bounds):
        assert g is graph and s==(stage,);events.append('pure06');return {'loading_bytes':4096}
    def control(g,s,*,bounds):events.append('pure08');return {'control_bytes':8192}
    def composition(value,*,physical,grant,control_bytes,loading_bytes,bounds):
        assert value is assignment and control_bytes>8192 and loading_bytes>4096
        events.append('composition');return {'fixed_bytes':control_bytes+loading_bytes}
    def loader(value,*,store,bounds,loading_bytes,deadline,cache=None):
        assert value is assignment and loading_bytes==4096
        events.append(('load',deadline,cache))
        def private():
            assert time.monotonic()<deadline
            return (loading_bytes,deadline)
        return {'original':NS(load_private=private)}
    monkeypatch.setattr(physical_composition,'validate_assignment_physical_binding',binding)
    monkeypatch.setattr(physical_composition,'validate_physical_assignment',composition)
    monkeypatch.setattr(plan,'load_sealed_dataflow',sealed)
    monkeypatch.setattr(plan,'program_loading_bound',loading,raising=False)
    monkeypatch.setattr(configuration,'instance_control_requirements',control)
    monkeypatch.setattr(runtime,'load_worker_programs',loader)
    return NS(assignment=assignment,store=store,bounds=bounds,grant=grant,events=events)


def execute(f,deadline=None,check_stop=lambda:None):
    return load_bound_programs(f.assignment,store=f.store,bounds=f.bounds,grant=f.grant,
        deadline=time.monotonic()+10 if deadline is None else deadline,cache='original-cache',check_stop=check_stop)


def test_loader_receives_own_proved_window_and_exact_deadline_after_original_binding(monkeypatch):
    f=loading_fixture(monkeypatch);deadline=time.monotonic()+10
    result=execute(f,deadline)
    assert f.events==['binding','sealed-metadata','pure06','pure08','composition',('load',deadline,'original-cache')]
    assert result['original'].load_private()==(4096,deadline)


@pytest.mark.parametrize('failure',['missing','binding','proof','grant','expired','cancelled'])
def test_loading_guard_failures_never_call_program_constructor(monkeypatch,failure):
    from demiflow.execution.seal import plan
    from demiflow.execution.contracts import physical_composition
    f=loading_fixture(monkeypatch)
    def deny(*a,**kw):raise DataflowError('FENCED','original authorization rejected')
    if failure=='missing':f.assignment.physical_binding=None
    if failure=='binding':monkeypatch.setattr(physical_composition,'validate_assignment_physical_binding',deny)
    if failure=='proof':monkeypatch.setattr(plan,'program_loading_bound',lambda *a,**kw:None)
    if failure=='grant':monkeypatch.setattr(physical_composition,'validate_physical_assignment',deny)
    def stop():
        if failure=='cancelled':raise DataflowError('CANCELLED','original cancellation')
    with pytest.raises(DataflowError):execute(f,time.monotonic()-1 if failure=='expired' else None,stop)
    assert not any(type(value) is tuple and value[0]=='load' for value in f.events)


def test_loader_error_and_expired_return_are_not_cached_or_given_a_new_deadline(monkeypatch):
    from demiflow.execution.worker import runtime,program_loading
    f=loading_fixture(monkeypatch);times=iter((10,11,13));seen=[]
    monkeypatch.setattr(program_loading.time,'monotonic',lambda:next(times))
    def load(*a,**kw):seen.append(kw['deadline']);return {'late':object()}
    monkeypatch.setattr(runtime,'load_worker_programs',load)
    with pytest.raises(DataflowError,match='deadline'):execute(f,12)
    assert seen==[12]


def test_private_task_declaration_survives_unknown_close_and_releases_with_original_slot():
    from test_module_09_kernel_cleanup import kernel_for
    calls=[]
    class Actor:
        def __call__(self,row):return row
        async def aclose(self):
            calls.append('close')
            if calls.count('close')==1:raise DataflowError('UNKNOWN_EFFECT','private owner still live')
    kernel=kernel_for(Actor())
    original=kernel._services.programs['fn']
    def private():calls.append('decode');return Actor()
    kernel._services.programs['fn']=replace(original,load_private=private)
    kernel._task_rows=1
    try:
        kernel.start()
        declaration=kernel._private_declarations[0]
        kernel._create_instance(0)
        assert calls==['decode'] and kernel._private_declarations[0] is declaration
        with pytest.raises(DataflowError,match='original work slot'):kernel._create_instance(1)
        with pytest.raises(DataflowError,match='private owner still live'):kernel.close()
        assert kernel._private_declarations[0] is declaration and not kernel._closed
        kernel.close()
        assert not kernel._private_declarations and calls==['decode','close','close']
    finally:
        if not kernel._closed:kernel.close()


def test_physical_close_drops_program_roots_only_after_real_peer_exit():
    from test_module_09_physical_cleanup import executor,Peer
    from weakref import ref
    import gc
    class Program:pass
    worker,_=executor();program=Program();pin=ref(program)
    worker._instance_services.programs={'original':program}
    worker._instance_services.constants={'captured':program}
    worker._programs=worker._instance_services.programs
    peer=worker._peer=Peer(worker,fail_first=True)
    del program
    with pytest.raises(BaseExceptionGroup):worker.close()
    gc.collect();assert pin() is not None and not worker._closed
    worker.close();gc.collect()
    assert pin() is None and worker._closed and not worker._instance_services.programs
