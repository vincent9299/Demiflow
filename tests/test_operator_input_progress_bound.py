import json

import pytest

from demiflow.execution.contracts.control_memory import json_memory
from demiflow.execution.contracts.dataflow import _freeze_json
from demiflow.execution.contracts.operator_checkpoint import operator_input_progress_bound
from demiflow.execution.contracts.record_codec import metadata_bytes, raw_workspace
from test_runtime_v3_x import make_bounds


@pytest.mark.parametrize('revision', [0, 1, 2, 3, 4])
@pytest.mark.parametrize('streams', [0, 1, 2, 8])
@pytest.mark.parametrize('ranges', [0, 1, 23, 128])
@pytest.mark.parametrize('pending', [0, 1, 16])
def test_closed_progress_ceilings_cover_distinct_mutable_frozen_and_codec_owners(streams,ranges,pending,revision):
    if streams == 0 and (ranges or pending):
        pytest.skip('No legal input without an original stream')
    bounds = make_bounds(max_pending_events=4096, max_control_bytes=64<<20,
                         max_state_bytes=64<<20, max_resident_bytes=256<<20)
    proof = operator_input_progress_bound(streams=streams,ranges=ranges,pending=pending,bounds=bounds,revision=revision)
    maximum = 2**63-1
    # Max-width distinct scalars, independent descriptor copies. Cover the
    # entire declared grammar, including a completed-range split per token.
    value=[]
    for index in range(streams):
        value.append(dict(stream=dict(producer_unit_id=f'{index:064x}',edge_id='e'*128,
            output_port='o'*128,target_partition='p'*128,route_epoch=maximum),
            input_port='i'*128, represented=[],completed=[],pending=[]))
    if value:
        for key,count in [('represented',ranges),('completed',ranges+pending),('pending',pending)]:
            for index in range(count):
                value[index % streams][key].append([maximum-4*index-2,maximum-4*index-1])
    raw=json.dumps(value,sort_keys=True,separators=(',',':')).encode()
    value=json.loads(raw)  # No shared Python scalar roots implied by a template.
    frozen=_freeze_json(value,'probe')
    assert len(raw) <= proof.encoded_bytes
    assert max(metadata_bytes(value),metadata_bytes(frozen),
               json_memory(value,maximum=bounds.max_resident_bytes),
               json_memory(frozen,maximum=bounds.max_resident_bytes)) <= proof.decoded_resident_bytes
    assert 6*raw_workspace(raw,typed=False) <= proof.peak_bytes


def test_original_proof_arithmetic_is_unchanged_and_unknown_revisions_reject():
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.contracts.completion_bounds import control_value_format_bound
    bounds=make_bounds(max_resident_bytes=256<<20)
    streams,ranges,pending=2,50,8
    pairs=2*ranges+2*pending+1
    original=control_value_format_bound(encoded_bytes=4096*(streams+1)+64*pairs+128*pending,
        nodes=32*(streams+1)+3*pairs+3*pending)
    assert operator_input_progress_bound(streams=streams,ranges=ranges,pending=pending,bounds=bounds)==original
    for revision in (True, -1, 6, '1'):
        with pytest.raises(DataflowError,match='unknown input progress'):
            operator_input_progress_bound(streams=streams,ranges=ranges,pending=pending,
                                          bounds=bounds,revision=revision)


@pytest.mark.parametrize('revision', [0, 1, 2, 3, 4])
def test_old_sealed_progress_resumes_with_new_compiler_default(tmp_path,monkeypatch,operator_store_capability,revision):
    from demiflow.execution.compiler_support import capabilities
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    import test_operator_checkpoint_execution as fixture
    query=capabilities.operator_checkpoint_unit_limits
    def original_proof(*args,**kwargs):
        kwargs['progress_revision']=revision
        return query(*args,**kwargs)
    monkeypatch.setattr(capabilities,'operator_checkpoint_unit_limits',original_proof)
    resume=RunContext.resume
    selected=[]
    def new_resume(reference,**kwargs):
        physical=load_execution_plan(reference.directory,'action-1')['physical']
        assert all(unit['limits'].get('progress_revision',0)==revision
                   for unit in physical.operator_checkpoint['units'].values())
        selected.append(physical.plan_id)
        monkeypatch.setattr(capabilities,'operator_checkpoint_unit_limits',query)
        return resume(reference,**kwargs)
    monkeypatch.setattr(RunContext,'resume',staticmethod(new_resume))
    fixture.test_confirmed_nondeterministic_results_are_replayed_without_new_calls(
        tmp_path,monkeypatch,None,True)
    physical=load_execution_plan(tmp_path/'run','action-1')['physical']
    assert selected==[physical.plan_id]
    assert all(unit['limits'].get('progress_revision',0)==revision
               for unit in physical.operator_checkpoint['units'].values())


def test_new_sealed_proof_is_bound_to_its_exact_budget_revision(tmp_path,operator_store_capability):
    from dataclasses import replace
    from demiflow import data
    from demiflow.execution import ExecutionConfig
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.contracts.operator_checkpoint_spec import freeze_operator_checkpoint_spec
    from demiflow.planning.operator_checkpoints import validate_operator_checkpoint_resources
    with RunContext.start(tmp_path/'new',execution=ExecutionConfig(workers=1,partitions=1,worker_mode='thread')) as run:
        assert data.range(4).select_columns(['id']).take_all(max_rows=4,max_bytes=1<<20)==[{'id':i} for i in range(4)]
    sealed=load_execution_plan(run.directory,'action-1')
    physical,graph=sealed['physical'],sealed['graph']
    assert all(unit['limits']['progress_revision']==5
               for unit in physical.operator_checkpoint['units'].values())
    assert all(unit['limits']['input_ranges']==unit['limits']['input_streams']
               for unit in physical.operator_checkpoint['units'].values())
    validate_operator_checkpoint_resources(graph,physical)
    def freeze(spec):
        return freeze_operator_checkpoint_spec(spec,stages=physical.stages,bounds=physical.bounds)
    for revision in (0,6,True,'1'):
        value=thaw_json(physical.operator_checkpoint)
        for unit in value['units'].values():unit['limits']['progress_revision']=revision
        with pytest.raises(DataflowError,match='proof revision'):
            freeze(value)
    value=thaw_json(physical.operator_checkpoint)
    del next(iter(value['units'].values()))['limits']['progress_revision']
    with pytest.raises(DataflowError,match='mixes proof revisions'):
        freeze(value)
    # Removing every marker cannot disguise a new window as historical.
    value=thaw_json(physical.operator_checkpoint)
    for unit in value['units'].values():del unit['limits']['progress_revision']
    old=freeze(value)
    with pytest.raises(DataflowError,match='original owner proofs'):
        validate_operator_checkpoint_resources(graph,replace(physical,operator_checkpoint=old))
    value=thaw_json(physical.operator_checkpoint)
    for unit in value['units'].values():unit['limits']['progress_revision']=1
    with pytest.raises(DataflowError,match='original owner proofs'):
        validate_operator_checkpoint_resources(graph,replace(physical,operator_checkpoint=freeze(value)))


from test_operator_checkpoint_execution import operator_store_capability
