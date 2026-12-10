"""Real06 proof/loader and16 grant validation consumed by09.

Only load_sealed_dataflow is an explicit metadata fixture: preparing a complete
physical plan belongs to04 integration. Program staging, authenticated artifacts,
fees, original grant digest, reconstruction and09 caller are production code.
"""
from dataclasses import asdict,replace
import hashlib
import time
import pytest
from test_module_06_unified_decisions import env
from demiflow.execution.contracts.dataflow_errors import DataflowError


def test_actual_loading_provider_consumes_09_original_window(env,monkeypatch):
    from test_runtime_v3_d import current_program_bounds
    from test_module_16_unified_decisions import physical_pair
    from demiflow.execution.seal import plan as seal
    from demiflow.execution.contracts import physical_composition as pc,dataflow_codec as wire
    from demiflow.execution.contracts.dataflow import ArtifactRef,thaw_json
    from demiflow.resources.contracts import document
    from demiflow.execution.worker.physical_composition import physical_instance_overhead
    from demiflow.execution.worker.program_loading import load_bound_programs, load_bound_programs_and_constants
    from demiflow.execution.worker import runtime
    bounds=current_program_bounds(env.action)
    import importlib.util,sys
    from demiflow import data
    from demiflow.data.plan import CallableSpec,MapOp,LogicalPlan
    from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileAction,CompileDefaults,CompileInputs
    from demiflow.planning.dataflow_compile import lower_action
    path=env.run_dir / 'original_entry.py'
    path.write_text("def rows():\n    yield {'x': 1}\ndef double(row):\n    return {'x': row['x'] * 2}\n")
    spec=importlib.util.spec_from_file_location('m09_original_entry',path)
    entry=importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules,spec.name,entry);spec.loader.exec_module(entry)
    compiled=lower_action(CompileAction(kind='take',source=data.from_iter(entry.rows)._source,
        plan=LogicalPlan((MapOp(CallableSpec.create(entry.double)),)),arguments={'limit':1},
        action_id=env.action.action_id),bounds=bounds,inputs=CompileInputs(defaults=CompileDefaults()))
    graph=seal.stage_dataflow_programs(compiled,action=env.action,store=env.store,bounds=bounds)
    constants=seal.resolve_execution_constants(graph,action=env.action,store=env.store,bounds=bounds)
    physical,assignment,_=physical_pair()
    stage=replace(assignment.stages[0],occurrences=tuple(n.occurrence_id for n in graph.nodes),output_distributions={n.occurrence_id:next(iter(assignment.stages[0].output_distributions.values())) for n in graph.nodes})
    fees=physical_instance_overhead(graph,(stage,),bounds=bounds,constants_ref=constants)
    assert fees is not None
    fixed=sum(fees.values())
    comp=dict(schema=pc.COMPOSITION_SCHEMA,required_profile={'requests':dict(cpu_millis=1000,memory_bytes=fixed+600)},
        stage_ids=[stage.stage_id],resident_groups=[dict(instance_id='original',stage_ids=[stage.stage_id],resident_bytes=100)],
        fixed_bytes=fixed,work_window_bytes={stage.stage_id:500})
    comp['composition_id']=pc.physical_composition_id(comp,bounds=bounds)
    comp=pc.freeze_physical_composition(comp,bounds=bounds)
    physical=replace(physical,stages=(stage,),bounds=bounds,physical_compositions={comp['composition_id']:comp},chunk_policies={})
    assignment=replace(assignment,action_id=env.action.action_id,run_id=env.run.ref.run_id,attempt=env.run.attempt,
        fence=env.run.fence,stages=(stage,),bounds=bounds,physical_binding=None,
        sealed=replace(assignment.sealed,constants_ref=constants))
    old=physical_pair()[1].physical_binding
    binding=thaw_json(old)
    binding.update({name:getattr(assignment,name) for name in ('run_id','action_id','attempt','fence','plan_id','plan_revision')})
    binding.update(controller_epoch=assignment.attempt,scope_id=wire.runtime_scope_id(assignment.plan_id,assignment.attempt),
        composition_id=comp['composition_id'],effective_resources=dict(comp['required_profile']['requests']))
    grant={k:binding[k] for k in ('run_id','action_id','attempt','fence','controller_epoch','scope_id',
        'allocation_id','boot_id','plan_id','plan_revision','composition_id')}
    grant.update(grant_id='original',physical_ref=asdict(assignment.sealed.physical_ref),resource_profile=thaw_json(comp['required_profile']))
    raw=document(grant)
    ref=ArtifactRef(hashlib.sha256(raw).hexdigest(),len(raw),'run','original-grant','application/json')
    binding['grant_ref']=asdict(ref)
    assignment=replace(assignment,lease=replace(assignment.lease,grant_ref=ref),physical_binding=binding)
    pins={node.occurrence_id:seal._read_json(env.store,node.program_ref,max_bytes=bounds.max_control_bytes,
        media_type=seal.PROGRAM_MEDIA)['code_identity'] for node in graph.nodes if node.program_ref is not None}
    monkeypatch.setattr(seal,'load_sealed_dataflow',lambda *a,**k:(graph,physical,{'programs':pins}))
    loaded=runtime.load_worker_programs;seen=[];deadline=time.monotonic()+30
    def observe(*a,**kw):
        seen.append((kw['loading_bytes'],kw['deadline']))
        return loaded(*a,**kw)
    monkeypatch.setattr(runtime,'load_worker_programs',observe)
    constant_loader = seal.read_execution_constants
    constant_windows = []
    def read_constants(*args, **kwargs):
        constant_windows.append((kwargs['loading_bytes'], kwargs['deadline']))
        return constant_loader(*args, **kwargs)
    monkeypatch.setattr(seal, 'read_execution_constants', read_constants)
    programs, actual_constants=load_bound_programs_and_constants(assignment,store=env.store,bounds=bounds,grant=grant,
        deadline=deadline,cache=str(env.run_dir / "code-cache"),check_stop=lambda:None)
    proof=seal.program_loading_bound(graph,(stage,),constants_ref=constants,bounds=bounds)
    assert seen==[(proof['loading_bytes'],deadline)]
    from demiflow.execution.seal.loading import program_retained_bound
    retained = sum(program_retained_bound(fact) for fact in graph.program_loads.values())
    assert constant_windows == [(proof['loading_bytes'] - retained, deadline)]
    assert actual_constants['dag_id'] == graph.dag_id
    assert actual_constants['action_id'] == assignment.action_id
    assert set(programs)==set(pins)
    assert {program.kind for program in programs.values()}=={'source','callable'}
    private=next(program for program in programs.values() if program.kind=='callable')
    assert private.load_private() is not private.value
    # A forged immutable original grant is rejected before any second loader.
    with pytest.raises(DataflowError,match='FENCED'):
        load_bound_programs(assignment,store=env.store,bounds=bounds,grant=dict(grant,grant_id='changed'),
            deadline=deadline,cache=str(env.run_dir / "code-cache"),check_stop=lambda:None)
    assert len(seen)==1

    # Actual08 process owner now receives the same already authenticated graph
    # after06 real reconstruction. This does not allocate or execute a child.
    import asyncio
    from types import SimpleNamespace as NS
    from demiflow.execution.hosts.managed_http_child import bind_instance_processes
    from demiflow.execution.worker.frame_workspace import FrameWorkspace
    frame=FrameWorkspace(bounds.max_resident_bytes,lambda _:None)
    args=dict(assignment=assignment,constants={},journal=NS(),check_stop=lambda:None,
        file_slots=env.store.file_slots,control_memory=frame.hold_child_control)
    before=frame.query()
    with pytest.raises(DataflowError,match='sealed graph'):bind_instance_processes(**args)
    owner=bind_instance_processes(graph=graph,**args)
    assert frame.query()<before and owner.assignment is assignment
    asyncio.run(owner.close(shutdown_timeout_s=1))
    assert frame.query()==before
