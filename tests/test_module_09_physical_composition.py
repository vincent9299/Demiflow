"""PHYSICAL-COMPOSITION:09 proof consumes06/08 contract ports without business IO.

06 loading and08 inventory are explicit test-only contract doubles here. Actual
16 value validation and09 subtraction/current-stage checks are exercised below.
"""
from dataclasses import replace
from types import SimpleNamespace as NS
import pytest
from demiflow.execution.contracts.dataflow import PartitionWork
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.physical_composition import (
    physical_instance_overhead, work_window, original_work_stage, compilation_inventory_proofs,
)
from test_runtime_v3_c import make
from test_runtime_v3_x import make_bounds


@compilation_inventory_proofs()
def test_original_provider_bounds_and_metadata_are_charged_once_before_business(monkeypatch):
    from demiflow.execution.seal import plan
    from demiflow.execution.hosts import configuration
    from test_runtime_v3_c import _graph
    b=make_bounds();graph=_graph()
    stages=(make('StageSpec',occurrences=tuple(node.occurrence_id for node in graph.nodes)),)
    ref=make('ArtifactRef');seen=[]
    def loading(g,s,*,constants_ref,bounds):
        assert (g,s,constants_ref,bounds)==(graph,stages,ref,b)
        seen.append('06');return {'loading_bytes':4096}
    def controls(g,s,*,bounds):
        assert (g,s,bounds)==(graph,stages,b)
        seen.append('08');return {'control_bytes':8192}
    monkeypatch.setattr(plan,'program_loading_bound',loading,raising=False)
    monkeypatch.setattr(configuration,'instance_control_requirements',controls)
    value=physical_instance_overhead(graph,stages,bounds=b,constants_ref=ref)
    assert seen==['06','08']
    assert physical_instance_overhead(graph,stages,bounds=b,constants_ref=ref)==value
    assert seen==['06','08']
    assert value['loading_bytes']>4096 and value['control_bytes']>8192
    with pytest.raises(TypeError):value['control_bytes']=0
    monkeypatch.setattr(plan,'program_loading_bound',lambda *a,**kw:None)
    assert physical_instance_overhead(graph,stages,bounds=b,constants_ref=ref) is None
    monkeypatch.setattr(plan,'program_loading_bound',lambda *a,**kw:{'loading_bytes':True})
    with pytest.raises(DataflowError):physical_instance_overhead(graph,stages,bounds=b,constants_ref=ref)


def test_sequential_work_uses_selected_window_and_all_fixed_resident_groups():
    b=make_bounds(max_resident_bytes=10000)
    first=NS(stage_id='a',partitions=('a0',));second=NS(stage_id='b',partitions=('b0',))
    a=NS(stages=(first,second),bounds=b,lease=NS(stage_id='a',partition_ids=('a0',)),
        physical_binding={'effective_resources':{'memory_bytes':10000}})
    composition=dict(resident_groups=[{'resident_bytes':1000},{'resident_bytes':2000}],fixed_bytes=1000,
        work_window_bytes={'a':6000,'b':3000})
    assert work_window(a,composition)==6000
    assert work_window(a,composition,stage_id='b')==3000
    work=PartitionWork('demiflow.partition_work.v1','a'*64,'b','b0',(),())
    assert original_work_stage(a,work) is second
    with pytest.raises(DataflowError):original_work_stage(a,replace(work,partition_id='a0'))
    a.physical_binding['effective_resources']['memory_bytes']=9999
    with pytest.raises(DataflowError,match='RESOURCE_INFEASIBLE'):work_window(a,composition)
    assert work_window(a,composition,stage_id='b')==3000
