"""Explicit host output permissions bind ordinary compiled WriteOp occurrences."""
import json
from pathlib import Path

import lance
import pyarrow as pa
import pytest

from _forge_project_fixtures import declare_existing_flow
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.forge.runs import manager as runs
from demiflow.forge.schema import ForgeError
from demiflow.workbench.projects import workspace as ws
from test_forge_runs import execute


@pytest.fixture
def root(tmp_path,monkeypatch):
    from demiflow.forge.project import initialize_project
    monkeypatch.setenv('DEMIFLOW_FORGE_DOMAIN',str(tmp_path/'runtime-domain'))
    root=tmp_path/'workspace'
    initialize_project(root,name='explicit-write-permission')
    for name in ('flows','operators','tables','data'):
        (root/name).mkdir()
    ws.add_location(root,'local',root/'data',writable=True,write_modes=['create','overwrite'])
    return root


BODY='''from demiflow import data
import pyarrow as pa
from demiflow.lance.model import LanceWriteSpec
def run(*,destination,scope):
    target=LanceWriteSpec(destination['uri'],mode=destination['mode'],
        expected_version=destination['expected_version'],commit_scope=scope,schema=pa.schema([('id',pa.int64())]))
    return data.range(3).write(target,mode=destination['mode']).run()
'''


def output(*,mode='create',direct=False):
    location={'uri':'data/requested.lance'} if direct else {
        'location_id':'local','relative_uri':'requested.lance'}
    return dict(kind='output',**location,mode=mode,expected_version=1 if mode=='overwrite' else None)


def prepare(root,*,scope='whole',mode='create',direct=False,new_outputs=False,body=BODY,extra=None,metadata=None):
    (root/'flows/write.py').write_text(body)
    arguments={'destination':output(mode=mode,direct=direct),'scope':scope,**(extra or {})}
    (root/'flows/write.json').write_text(json.dumps({
        'format':'demiflow_forge_flow_parameters_v2','arguments':arguments}))
    declare_existing_flow(root,'flows/write.py:run',params='flows/write.json')
    return runs.prepare(root,'flows/write.py:run',params='flows/write.json',new_outputs=new_outputs,
        outputs=metadata,limits={'batch_rows':1,'max_row_bytes':262144,'max_batch_bytes':524288})


@pytest.mark.parametrize('mode,scope,direct,new_outputs',[
    ('create','whole',False,True),('create','batch',True,False),('overwrite','whole',False,False)])
def test_explicit_targets_execute_and_remain_original_fixed_results(root,mode,scope,direct,new_outputs):
    expected=[{'id':i} for i in range(3)]
    requested=root/'data/requested.lance'
    if mode=='overwrite':
        lance.write_dataset(pa.Table.from_pylist([{'id':99}]),str(requested),mode='create')
    metadata={'destination':{'dataset_id':'reviewed','schema_name':'ordinary','schema_version':'7'}}
    value=prepare(root,scope=scope,mode=mode,direct=direct,new_outputs=new_outputs,metadata=metadata)
    assert value['status']=='prepared' and value['report']['status']=='compiled'
    declared,=value['outputs']
    assert declared['name']=='destination' and declared['commit_scope']==scope
    assert declared['dataset_id']=='reviewed' and declared['schema_name']=='ordinary'
    assert declared['schema_version']=='7' and declared['publication']=='graph_write_v1'
    assert declared['location_id']==('data' if direct else 'local')
    target=Path(declared['uri'])
    if mode=='create':
        assert not target.exists()
        if new_outputs:
            assert target.name=='destination.lance' and target!=requested
    else:
        assert lance.dataset(str(target)).version==1
    result=execute(root,value)
    assert result['status']=='succeeded',(result['state'],runs.logs(root,value['run_id']))
    saved,=result['outputs']
    reference=saved['result']['ref']
    version=3 if scope=='batch' else 2 if mode=='overwrite' else 1
    assert reference['lance_version']==version and reference['row_count']==3
    assert reference['dataset_id']=='reviewed' and reference['schema_name']=='ordinary'
    journal=RunJournal(runs.directory(root,value['run_id']))
    fact=saved['result']['write_fact']
    ack=journal.execution_commit(fact['commit_id'])
    assert ack['status']=='acked' and ack['action_id']==fact['scope_id']
    grants=journal.source_binding(fact['parent_action_id']+'-write-target-grants')
    grant=grants[saved['occurrence_id']]
    assert grant['output']['uri']==str(target) and grant['output']['mode']==mode
    assert grant['baseline']==(1 if mode=='overwrite' else None)
    assert result['state']['cleanup']=='complete'
    # A later foreign version cannot replace this run's original confirmed output.
    lance.write_dataset(pa.Table.from_pylist([{'id':77}]),str(target),mode='append')
    _,ref,path=runs.result_table(root,value['run_id'],'destination',attempt=1)
    assert ref.lance_version==version and path==target
    assert lance.dataset(path,version=ref.lance_version).to_table().to_pylist()==expected


@pytest.mark.parametrize('difference',['uri','mode','cas','target_kind','unused'])
def test_explicit_permission_mismatch_refuses_before_output_creation(root,difference):
    body=BODY
    extra=None
    mode='overwrite' if difference=='cas' else 'create'
    if difference=='cas':
        lance.write_dataset(pa.Table.from_pylist([{'id':99}]),str(root/'data/requested.lance'),mode='create')
    if difference=='uri':
        body=body.replace("destination['uri']","destination['uri']+'.foreign.lance'")
    elif difference=='mode':
        body=body.replace("destination['mode']","'overwrite'")
    elif difference=='cas':
        body=body.replace("destination['expected_version']","2")
    elif difference=='target_kind':
        body=BODY[:BODY.index('    target=')]+"    data.range(3).write(data.FileWriteTarget('json',destination['uri']),mode='create').run()\n"
    else:
        body=body.replace('destination,scope','destination,scope,unused')
        extra={'unused':{**output(),'relative_uri':'unused.lance'}}
    with pytest.raises(ForgeError,match='compiled WriteOp|Compiled WriteOp'):
        prepare(root,body=body,extra=extra,mode=mode)
    if difference=='cas':
        assert lance.dataset(str(root/'data/requested.lance')).version==1
        assert lance.dataset(str(root/'data/requested.lance')).to_table().to_pylist()==[{'id':99}]
    else:
        assert not list((root/'data').glob('*.lance'))


def test_explicit_fixed_baseline_drift_refuses_start_and_keeps_foreign_bytes(root):
    target=root/'data/requested.lance'
    lance.write_dataset(pa.Table.from_pylist([{'id':99}]),str(target),mode='create')
    value=prepare(root,mode='overwrite')
    lance.write_dataset(pa.Table.from_pylist([{'id':77}]),str(target),mode='overwrite')
    with pytest.raises(ForgeError,match='changed|baseline|CAS'):
        runs.start(root,value['run_id'],expected=value['digest'])
    assert lance.dataset(str(target)).version==2
    assert lance.dataset(str(target)).to_table().to_pylist()==[{'id':77}]
    assert runs.show(root,value['run_id'])['status']=='prepared'


def test_explicit_output_reuses_original_prepared_publication_after_real_worker_exit(root,tmp_path,monkeypatch):
    # Reuse the established actual os._exit(77) seam and all original
    # prepared/unknown-inspection/ACK/recovery assertions with explicit v2 grants.
    import test_runtime_v3_save_product as scenario
    from demiflow.workbench import project_operations
    rows=[{'case_id':f'c{i:02d}'} for i in range(1,4)]
    lance.write_dataset(pa.Table.from_pylist(rows),str(root/'data/candidates.lance'),mode='create')
    project_operations.attach_table(root,'candidates',relative_uri='candidates.lance',version=1,
        dataset_id='candidates',schema_name='candidates',schema_version='1')
    def explicit_prepare(root):
        (root/'flows/saved.py').write_text(scenario.BODY)
        arguments={'source':{'kind':'table','alias':'candidates'}}
        arguments.update({name:{**output(),'relative_uri':name+'.lance'} for name in ('stage','target')})
        (root/'flows/saved.json').write_text(json.dumps({
            'format':'demiflow_forge_flow_parameters_v2','arguments':arguments}))
        declare_existing_flow(root,'flows/saved.py:run',params='flows/saved.json')
        return runs.prepare(root,'flows/saved.py:run',params='flows/saved.json',new_outputs=False,limits={'batch_rows':1})
    monkeypatch.setattr(scenario,'prepare',explicit_prepare)
    scenario.test_managed_published_before_receipt_admits_only_original_native_recovery(
        root,tmp_path,monkeypatch,False)


def test_fixed_input_row_admission_remains_before_worker_and_publication(root):
    from demiflow.workbench import project_operations
    target=root/'data/candidates.lance'
    lance.write_dataset(pa.Table.from_pylist([{'id':1},{'id':2}]),str(target),mode='create')
    project_operations.attach_table(root,'candidates',relative_uri='candidates.lance',version=1,
        dataset_id='candidates',schema_name='candidates',schema_version='1')
    body=BODY.replace('destination,scope','destination,scope,source').replace(
        'data.range(3)',"data.read_lance(source['uri'],version=source['version'])")
    (root/'flows/bounded.py').write_text(body)
    params={'format':'demiflow_forge_flow_parameters_v2','arguments':{
        'destination':output(),'scope':'whole','source':{'kind':'table','alias':'candidates'}}}
    (root/'flows/bounded.json').write_text(json.dumps(params))
    declare_existing_flow(root,'flows/bounded.py:run',params='flows/bounded.json')
    with pytest.raises(ForgeError,match='Input row admission budget exceeded'):
        runs.prepare(root,'flows/bounded.py:run',params='flows/bounded.json',new_outputs=False,
            limits={'max_input_rows':1})
    assert not (root/'data/requested.lance').exists()
    assert lance.dataset(str(target)).version==1
