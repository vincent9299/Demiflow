"""Real private Lance/Ingress/Case reader/native admission plus closed Runtime.

Test-only fixed mount/resource paths redirect into tmp_path. OCI and cgroups
are lifecycle doubles; no external isolation claim.
"""
import copy
import fcntl
import json
import os
from pathlib import Path

import pytest

from demiflow.workbench.analysis import contracts as c
from demiflow.workbench.analysis import case_worker
from demiflow.workbench.analysis import case_query
from demiflow.workbench.analysis import case_index
from demiflow.workbench.analysis import read_control
from demiflow.workbench.analysis.arrow_bridge import schema_description
from demiflow.workbench.analysis.arrow_bridge import schema_digest
from demiflow.workbench.analysis.object_files import Ingress
from demiflow.workbench.analysis.result_transfer import files_manifest
from demiflow.workbench.analysis.runtime import Runtime
from demiflow.forge.schema import ForgeError
from test_forge_analysis_read_retirement import harness,cleanup
from test_forge_analysis_case_read import finish


def sealed(tmp_path,*,v2):
    import lance
    import pyarrow as pa
    pa.set_cpu_count(1);pa.set_io_thread_count(1)
    producer=tmp_path/'producer/rows.lance';producer.parent.mkdir()
    table=pa.table(dict(input=['one','two','three'],score=pa.array([3.,1.,2.],type=pa.float64())))
    snapshot=lance.write_dataset(table,str(producer),enable_v2_manifest_paths=v2);case_index.build_index(snapshot,producer)
    description=dict(format='lance',version=1,rows=3,schema=schema_description(snapshot.schema),schema_sha256=schema_digest(snapshot.schema),logical_bytes=table.nbytes,complete=True)
    seed=dict(project='w'+'2'*32,object_id='o'+'f'*32,generation=1,retention='pinned',execution_id='private-fixture',parents=[],source_binding=None)
    receiver=Ingress(tmp_path/'state',publish_id='p'+'e'*32,seed=seed,description=description,files=files_manifest(producer))
    for name in receiver.manifest['files']:
        receiver.start_file(name)
        with (producer/name).open('rb') as source:
            for chunk in iter(lambda:source.read(1024**2),b''):receiver.write(chunk)
        receiver.finish_file()
    receiver.seal();receiver.rename(authorize=lambda *_:True)
    source=c.source_snapshot(dict(kind='pinned_object',binding=receiver.digest,rows=3,schema=description['schema'],case_key=dict(kind='row_id',field=None),retention='pinned'))
    return dict(version=1,operation='case-page',witness=dict(project=seed['project'],artifact=dict(id=seed['object_id'],generation=1,digest=receiver.digest),source=source),
        query=dict(kind='cases',columns=['input','score'],scope='full',sort=[dict(field='score',direction='asc')],offset=0,limit=2)),receiver.objects_root/seed['object_id']


@pytest.mark.parametrize('v2',[False,True])
def test_registered_case_configuration_to_native_reader_and_runtime_without_kernel(tmp_path,monkeypatch,v2):
    config,object_root=sealed(tmp_path,v2=v2);assert case_worker.configuration(config)==config
    # The reader is admitted by the analysis native slot itself (data queries are
    # independent of the engine); only its fixed slot mount is relocated here.
    from demiflow.workbench.analysis import query as native_query
    real_job_path=native_query.job_path;real_reader=case_query.read_private
    fixed=native_query.NATIVE_SESSION['resource_directory'];slots=tmp_path/'native-slots';requested=[]
    def job_path(path):
        if path!=fixed:return real_job_path(path)
        requested.append(path);return str(slots)
    def reader(source,path,query):
        assert path=='/objects/'+object_root.name
        return real_reader(source,object_root,query)
    monkeypatch.setattr(native_query,'job_path',job_path);monkeypatch.setattr(case_query,'read_private',reader)
    result=case_worker.execute(config)
    assert [row['input'] for row in result['rows']]==['two','three'] and result['next_offset']==2
    assert result['source_snapshot']==config['witness']['source']['digest'] and result['coverage']['complete']
    # The profile's single native slot: a reader cannot start while another holds it.
    assert fixed=='/var/lib/demiflow-analysis/native-slots' and requested==[fixed]
    assert sorted(p.name for p in slots.iterdir())==['capacity.json','capacity.lock','slot-0.lease','slot-0.lock']
    held=os.open(slots/'slot-0.lock',os.O_RDWR)
    try:
        fcntl.flock(held,fcntl.LOCK_EX|fcntl.LOCK_NB)
        with pytest.raises(ForgeError,match='admission timed out'):case_worker.execute(config)
    finally:os.close(held)
    control=tmp_path/'runtime';control.mkdir()
    runtime,make,service,a,old=harness(control,monkeypatch)
    try:
        service._read_owner_control(a.peer,'clear-read-owner',c.digest(old));(control/read_control.NAME).unlink()
        read_control.publish_case(control,a,'private-case',config);owner=read_control.load(control)
        service._read_owner_control(a.peer,'bind-read-owner',c.digest(owner),record=owner)
        service.owner=None;runtime._config=Runtime._config
        job=runtime.create(project=a.project,execution_id=owner['read_request_id'],role='native',config=config,web_parent=owner['web_parent'],
            owner_digest=c.digest(owner),read_owner=owner,authorize=lambda:True)['job_id']
        assert c.decode((control/job/'job/job.json').read_bytes())['config']==config
        runtime.start(job,authorize=lambda:True);runtime.stop(job);cleanup(runtime,job);runtime.retire_read(job)
        assert service.owner is None
    finally:finish(runtime,service)
    # A changed native Case index cannot retain the registered object binding.
    path=object_root/'data.lance'/case_index.NAME;path.chmod(0o600)
    raw=bytearray(path.read_bytes());raw[-1]^=1;path.write_bytes(raw);path.chmod(0o400)
    with pytest.raises(ForgeError):case_worker.execute(config)


def test_native_slot_admission_uses_profile_capacity_and_detected_cgroup(tmp_path,monkeypatch):
    """Engine-free native admission keeps the slot, CPU and cgroup-memory rules of main's session."""
    from demiflow.workbench.analysis import query as native_query
    session,options,mib=native_query.NATIVE_SESSION,native_query.NATIVE_OPTIONS,1024**2
    cgroup=tmp_path/'cgroup';cgroup.mkdir()
    def account(*,limit,charged):
        (cgroup/'memory.max').write_text(str(limit));(cgroup/'memory.current').write_text(str(charged))
        (cgroup/'memory.stat').write_text('inactive_file 0\nfile_dirty 0\nfile_writeback 0\n');(cgroup/'cpu.max').write_text('max 100000')
    target={'slots':tmp_path/'slots-one'};real_job_path=native_query.job_path
    monkeypatch.setattr(native_query,'job_path',lambda path:str(target['slots']) if path==session['resource_directory'] else real_job_path(path))
    monkeypatch.setattr(native_query,'_cgroup_levels',lambda:[cgroup])
    monkeypatch.setitem(options,'admission_timeout_s',.2)
    def refused(match):
        with pytest.raises(ForgeError,match=match):
            with native_query.native_slot():pytest.fail('admitted')
    account(limit=4096*mib,charged=0)
    with native_query.native_slot() as admitted:
        record=json.loads((target['slots']/'slot-0.json').read_text())
        assert admitted is options and record['max_rss_bytes']==options['max_rss_bytes'] and record['pid']==os.getpid()
    assert json.loads((target['slots']/'capacity.json').read_text())==dict(slots=session['max_concurrent'],**session['slot_capacity'])
    assert not (target['slots']/'slot-0.json').exists()
    # The detected cgroup must hold every slot reservation plus headroom, and current use must leave room.
    account(limit=session['slot_capacity']['max_rss_bytes_per_slot']*session['max_concurrent']+options['cgroup_headroom_bytes'],charged=0)
    refused('memory allowance')
    account(limit=4096*mib,charged=4096*mib-options['max_rss_bytes']);refused('admission timed out')
    # Every user of one slot directory must agree on its capacity.
    monkeypatch.setitem(session,'max_concurrent',2);account(limit=4096*mib,charged=0);refused('different slot capacity')
    # A busy slot reserves its live record; a record without a live lease reserves a full slot.
    target['slots']=tmp_path/'slots-two';target['slots'].mkdir();account(limit=2048*mib,charged=1000*mib)
    held,lease=(os.open(target['slots']/name,os.O_CREAT|os.O_RDWR,0o600) for name in ('slot-0.lock','slot-0.lease'))
    try:
        fcntl.flock(held,fcntl.LOCK_EX|fcntl.LOCK_NB);fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
        (target['slots']/'slot-0.json').write_text(json.dumps(dict(max_rss_bytes=64*mib,cgroup_headroom_bytes=options['cgroup_headroom_bytes'],pid=1,token='live')))
        with native_query.native_slot():assert (target['slots']/'slot-1.json').exists()
        os.close(lease);lease=None
        refused('admission timed out')
    finally:
        os.close(held)
        if lease is not None:os.close(lease)
    # The detected CPU allowance must cover every slot's threads.
    monkeypatch.setitem(session['slot_capacity'],'threads_per_slot',4096);refused('CPU allowance')
