"""Physical metadata loading owns one authenticated index, never business state."""
from dataclasses import asdict, replace
from types import SimpleNamespace as NS
import threading
import pytest
from demiflow.execution.contracts.dataflow import ArtifactRef, PartitionWork
from demiflow.execution.contracts.dataflow_codec import compute_participant_id, compute_whole_work_id, wire_digest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.restore_index import encode_restore_index, restore_index_binding, MEDIA
from demiflow.execution.worker.dataflow_execution import DataflowWorkerExecutor
from demiflow.execution.worker.frame_workspace import FrameWorkspace
from demiflow.execution.worker.restore_index import require_indexed_work, release_restore_index
from test_runtime_v3_artifact_accounting import store_fixture


def installed_fixture(store, *, version=3, phase="parked"):
    bounds = store._bounds
    work = PartitionWork('demiflow.partition_work.v1',
        compute_whole_work_id('action', 1, 'stage', 'p'), 'stage', 'p', (), ())
    state = ArtifactRef('a'*64, 10, store.store_id, 'a'*64, 'application/x-demiflow-cut-contribution-v4')
    image = ArtifactRef('b'*64, 10, store.store_id, 'b'*64, 'application/x-demiflow-recovery-image-v3')
    value = dict(schema=f'demiflow.participant_restore_index.v{version}', run_id='run', action_id='action',
        plan_id='c'*64, plan_revision=1, commit_id='d'*64, image_ref=asdict(image), members=[dict(
            participant_id=compute_participant_id('stage','p'), work_id=work.work_id, stage_id='stage', partition_id='p',
            work_digest=wire_digest(work,'PartitionWork',bounds), restore_ref=asdict(state),
            phase=phase,origin_commit_id=('e' if phase=='parked' else 'd')*64,
            origin_image_ref=asdict(replace(image,digest='f'*64,
                media_type='application/x-demiflow-recovery-member-origin-v1')
                if version==3 and phase=='parked' else image),prior_assignment_epoch=3)])
    raw = encode_restore_index(value,bounds=bounds)
    ref = store.put(iter((raw,)),max_bytes=len(raw),media_type=f'application/x-demiflow-participant-restore-index-v{version}')
    binding = restore_index_binding(value,index_ref=ref,bounds=bounds)
    executor = object.__new__(DataflowWorkerExecutor)
    executor.assignment = NS(run_id='run',action_id='action',plan_id='c'*64,plan_revision=1,
        restore_index=binding,bounds=bounds)
    calls=[]
    executor._instance_services=NS(store=store, bounds=bounds, check_stop=lambda:None,
        journal=NS(check_restore_index=lambda supplied:calls.append(supplied)))
    executor._control_lock=threading.RLock()
    executor._work_binding=None
    executor._state='loaded'
    executor._frame_workspace=FrameWorkspace(bounds.max_resident_bytes,lambda _:None)
    return executor,binding,work,state,calls


def test_exact_index_read_retry_and_later_work_mapping(tmp_path,monkeypatch):
    with store_fixture(tmp_path) as (_,store,_):
        e,binding,work,state,authorized=installed_fixture(store)
        read, actual = [], store.read_into
        def read_into(ref, destination):
            assert authorized==[binding]
            assert asdict(ref)==dict(binding['index_ref'])
            read.append(ref)
            actual(ref,destination)
        monkeypatch.setattr(store,'read_into',read_into)
        before=e._frame_workspace.query()
        result=e.restore(restore_index=binding)
        assert result==(binding['index_ref']['digest'],) and e._state=='restored'
        assert e.restore(restore_index=binding)==result and len(read)==1 and len(authorized)==1
        assert e._frame_workspace.query()==before-binding['decoded_upper_bytes']
        assert require_indexed_work(e,work,state)['work_id']==work.work_id
        for other in (replace(work,partition_id='foreign'),replace(work,input_refs=(state,))):
            with pytest.raises(DataflowError,match='absent or differs'):
                require_indexed_work(e,other,state)
        with pytest.raises(DataflowError):
            require_indexed_work(e,work,replace(state,digest='e'*64))
        assert len(read)==1  # A mapping query never opens its business state.
        release_restore_index(e)
        assert e._frame_workspace.query()==before


@pytest.mark.parametrize('fault',['room','authority','bytes','omitted','foreign'])
def test_index_failure_preserves_original_state_and_retry(tmp_path,monkeypatch,fault):
    with store_fixture(tmp_path) as (_,store,_):
        e,binding,work,state,authorized=installed_fixture(store)
        actual=store.read_into
        calls=[]
        def read_into(ref,destination):
            calls.append(ref)
            actual(ref,destination)
            if fault=='bytes':destination[0]^=1
        with monkeypatch.context() as patch:
            patch.setattr(store,'read_into',read_into)
            supplied=binding
            if fault=='room':e._frame_workspace.limit=binding['load_peak_bytes']-1
            if fault=='authority':
                def deny(_):raise DataflowError('FENCED','original index purpose denied')
                patch.setattr(e._instance_services.journal,'check_restore_index',deny)
            if fault=='omitted':supplied=None
            if fault=='foreign':supplied=dict(binding,commit_id='e'*64)
            with pytest.raises(DataflowError):e.restore(restore_index=supplied)
            assert e._state=='loaded' and getattr(e,'_installed_restore_index',None) is None
            assert not calls if fault!='bytes' else len(calls)==1
        e._frame_workspace.limit=store._bounds.max_resident_bytes
        assert e.restore(restore_index=binding)==(binding['index_ref']['digest'],)
        release_restore_index(e)


def test_work_restore_without_installed_index_never_reads_state():
    with pytest.raises(DataflowError,match='installed authenticated'):
        require_indexed_work(NS(),None,None)


def test_parked_member_keeps_prior_epoch_and_only_current_work_opens_business_state(tmp_path):
    from demiflow.execution.worker.restore_index import validate_indexed_contribution
    with store_fixture(tmp_path) as (_,store,_):
        e,binding,work,state,_=installed_fixture(store)
        e.restore(restore_index=binding)
        member=require_indexed_work(e,work,state)
        assert member['phase']=='parked' and member['prior_assignment_epoch']==3
        contribution=NS(assignment_epoch=3,work_id=work.work_id,participant_id=member['participant_id'])
        validate_indexed_contribution(member,contribution)
        contribution.assignment_epoch=4
        with pytest.raises(DataflowError,match='prior epoch'):
            validate_indexed_contribution(member,contribution)
        # Install/load permission authorizes index bytes only, not these refs.
        assert e._installed_restore_index['members'][0]['origin_commit_id']=='e'*64
        release_restore_index(e)


@pytest.mark.parametrize('version,phase', [(2,'parked'),(2,'resume'),(3,'parked'),(3,'resume')])
def test_actual_versioned_index_reads_only_index_and_keeps_origin_semantics(tmp_path,monkeypatch,version,phase):
    with store_fixture(tmp_path) as (_,store,_):
        e,binding,work,state,_=installed_fixture(store,version=version,phase=phase)
        read,original=[],store.read_into
        def index_only(ref,destination):
            assert asdict(ref)==dict(binding['index_ref'])
            read.append(ref);return original(ref,destination)
        monkeypatch.setattr(store,'read_into',index_only)
        e.restore(restore_index=binding)
        member=require_indexed_work(e,work,state)
        assert member['phase']==phase and member['prior_assignment_epoch']==3
        assert member['origin_image_ref']['media_type']==(
            'application/x-demiflow-recovery-member-origin-v1' if version==3 and phase=='parked'
            else 'application/x-demiflow-recovery-image-v3')
        assert len(read)==1 and binding['schema']==f'demiflow.participant_restore_binding.v{version}'
        # Neither the projection, current image nor business contribution was
        # read by installation/mapping. Only the current work port may load it.
        release_restore_index(e)
