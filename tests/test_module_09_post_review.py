"""Actual K3/child ports and Q3 complete-snapshot composition after review."""
from dataclasses import replace
from types import SimpleNamespace as NS, MappingProxyType
import pytest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.physical_binding import install_physical_binding
from demiflow.execution.worker.runtime import WorkerRuntime
from test_module_16_unified_decisions import physical_pair


def launched():
    _, bound, _ = physical_pair()
    runtime = WorkerRuntime.__new__(WorkerRuntime)
    runtime._v3_config = {'assignment':replace(bound, physical_binding=None)}
    runtime._v3_executor = runtime._v3_build_owner = None
    runtime.run_id, runtime.controller_epoch = bound.run_id, bound.attempt
    runtime.allocation_id, runtime.boot_id = bound.lease.allocation_id, bound.lease.boot_id
    runtime.scope_id = bound.physical_binding['scope_id']
    runtime.state = 'REGISTERED'
    runtime.capabilities = []
    return runtime, bound


def test_k3_installs_before_first_loader_and_keeps_original_assignment_on_retry():
    runtime, bound = launched()
    seen = []
    def verify(ref):
        seen.append(runtime._v3_config['assignment'])
        if len(seen) == 1:
            raise OSError('original loading failed')
    runtime._verify = verify
    payload = dict(physical_binding=bound.physical_binding, artifact_manifest_ref='original', required_capabilities=[])
    with pytest.raises(OSError): runtime._execute('VerifyArtifactAndCapabilities', payload, 1)
    runtime._execute('VerifyArtifactAndCapabilities', payload, 1)
    runtime._restore = lambda *args, **kwargs: []
    runtime._execute('Restore', dict(physical_binding=bound.physical_binding), 1)
    runtime._activate = lambda payload, now: seen.append(runtime._v3_config['assignment'])
    runtime._execute('Activate', dict(physical_binding=bound.physical_binding), 1)
    assert seen == [bound]*3
    assert all(value is seen[0] for value in seen)


@pytest.mark.parametrize('field,value', [('boot_id','other'),('controller_epoch',99),('allocation_id','other')])
def test_k3_refuses_foreign_binding_before_any_loader(field,value):
    runtime,bound = launched()
    with pytest.raises(DataflowError): install_physical_binding(runtime,dict(bound.physical_binding,**{field:value}),first=True)
    assert runtime._v3_config['assignment'].physical_binding is None


def test_k3_missing_wrong_grant_changed_value_and_late_install_are_fenced():
    runtime,bound = launched()
    with pytest.raises(DataflowError): install_physical_binding(runtime,None,first=True)
    with pytest.raises(DataflowError): install_physical_binding(runtime,bound.physical_binding,first=False)
    grant=dict(bound.physical_binding['grant_ref'],digest='e'*64)
    with pytest.raises(DataflowError): install_physical_binding(runtime,dict(bound.physical_binding,grant_ref=grant),first=True)
    install_physical_binding(runtime,bound.physical_binding,first=True)
    with pytest.raises(DataflowError): install_physical_binding(runtime,dict(bound.physical_binding,observation_revision=2),first=False)


def test_child_returns_original_frozen_intent_only_after_real_matching_ack():
    from test_module_09_child_journal import client
    root,view,work,events,failures=client()
    failures.append('child_process_intent')
    with pytest.raises(DataflowError,match='UNKNOWN_EFFECT'):
        view.child_process_intent(intent_id='child',occurrence_id='c'*64)
    assert root._child_controls['child']['intent_ack'] is False
    value=view.child_process_intent(intent_id='child',occurrence_id='c'*64)
    assert value == events[0].payload == events[1].payload
    assert events[0].operation_id == events[1].operation_id
    assert value['operation_id'] == events[0].payload['operation_id']
    assert value['schema']=='demiflow.child_process_control.v1'
    with pytest.raises(TypeError):value['intent_id']='other'
    assert view.child_process_intent(intent_id='child',occurrence_id='c'*64)==value


def test_complete_residual_revision_rejection_and_last_release():
    from test_module_09_physical_native_holdings import setup
    from demiflow.execution.contracts.buffer_layout import NativeHoldingSnapshot
    b,frame,_,_=setup()
    first=NativeHoldingSnapshot(1,(),non_native_retained_bytes=100)
    frame.update_native_holdings('source-work1',first)
    size=frame.native_bytes
    with pytest.raises(DataflowError,match='revision'):
        frame.update_native_holdings('source-work1',replace(first,non_native_retained_bytes=101))
    assert frame.native_bytes==size
    proposal=replace(first,revision=2,non_native_retained_bytes=200)
    needed=frame._used()+frame._native.prepare('source-work1',proposal)[-1]
    frame.limit=needed-1
    with pytest.raises(DataflowError,match='CAPACITY_PENDING'):frame.update_native_holdings('source-work1',proposal)
    assert frame.native_bytes==size
    frame.limit=needed
    frame.update_native_holdings('source-work1',proposal)
    assert frame.native_bytes==size+100
    with pytest.raises(DataflowError):frame.retire_native_owner('source-work1')
    frame.update_native_holdings('source-work1',replace(first,revision=3,non_native_retained_bytes=0))
    frame.retire_native_owner('source-work1')


def test_codec_basis_native_union_and_full_copy_peak_exact_boundary():
    from test_module_09_physical_native_holdings import setup
    from demiflow.execution.contracts.buffer_layout import NativeHoldingSnapshot,native_buffer_holding_facts
    b,frame,_,batch=setup()
    facts=native_buffer_holding_facts(batch,bounds=b)
    frame.update_native_holdings('source-work1',NativeHoldingSnapshot(1,(('held',facts),),non_native_retained_bytes=73))
    body=facts.body_charge+facts.layout_bytes
    basis=(MappingProxyType(dict(facts=facts,included_bytes=body)),)
    initial=frame._used()
    # One existing body plus two NEW copies in this real codec formula.
    required=initial+2*body+19
    frame.limit=required-1
    with pytest.raises(DataflowError,match='BUDGET_EXCEEDED'):
        frame.claim('business',3*body+19,0,None,native_basis=basis)
    assert frame._used()==initial
    frame.limit=required
    with frame.business_scope():
        frame.claim('business',3*body+19,0,None,native_basis=basis)
        assert frame.query()==0 and frame._native.body_bytes==facts.body_charge
    assert frame._used()==initial and not frame._codec_basis['business']


def test_unregistered_basis_keeps_actual_parent_through_failed_scope_until_exit():
    from test_module_09_physical_native_holdings import setup
    from demiflow.execution.contracts.buffer_layout import native_buffer_holding_facts
    b,frame,_,batch=setup()
    facts=native_buffer_holding_facts(batch,bounds=b);body=facts.body_charge+facts.layout_bytes
    initial=frame._used()
    with pytest.raises(OSError):
        with frame.business_scope():
            frame.claim('business',body+100,native_basis=(MappingProxyType(dict(facts=facts,included_bytes=body)),))
            assert frame._used()>=initial+body+100
            raise OSError('real original scope still owns failed result')
    assert frame._codec_basis['business'][facts.identity] is facts
    with frame.business_scope(): pass
    assert frame._used()>initial  # An unrelated successful scope proves no exit.
    frame.release_business_roots()
    assert frame._used()==initial


def test_actual_runtime_services_reuses_bound_instance_across_allowed_stages():
    from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
    from demiflow.execution.contracts.dataflow import PartitionWork
    from test_runtime_v3_c import make
    _,assignment,_=physical_pair()
    first=assignment.stages[0]
    second=replace(first,stage_id='second',partitions=('other-partition',),work_buffer_bytes=300,
        resident_bytes=first.instance_resident_bytes+300,
        output_distributions={key:replace(value,partitions=('other-partition',)) for key,value in first.output_distributions.items()})
    assignment=replace(assignment,stages=(first,second))
    services=make('RuntimeServices',assignment=assignment,bounds=assignment.bounds,
        request_bindings=assignment.request_bindings)
    for epoch,stage in enumerate((first,second),1):
        work=PartitionWork('demiflow.partition_work.v1',compute_whole_work_id(assignment.action_id,
            assignment.plan_revision,stage.stage_id,stage.partitions[0]),stage.stage_id,stage.partitions[0],(),())
        view=services.with_work(work,assignment_epoch=epoch,journal=services.journal,store=services.store)
        assert view.store is services.store and view.programs is services.programs
        assert view.bounds.max_resident_bytes==stage.work_buffer_bytes
        with pytest.raises(DataflowError):services.with_work(replace(work,partition_id='foreign'),assignment_epoch=epoch,journal=services.journal,store=services.store)
    legacy=replace(services,assignment=replace(assignment,physical_binding=None))
    with pytest.raises(DataflowError):legacy.with_work(work,assignment_epoch=2,journal=services.journal,store=services.store)
    with pytest.raises(DataflowError):
        forged=replace(services,assignment=replace(assignment,physical_binding=dict(assignment.physical_binding,boot_id='foreign')))
        forged.with_work(work,assignment_epoch=2,journal=services.journal,store=services.store)


def test_chunk_output_capture_keeps_own_native_pin_without_rebilling_body():
    from test_module_09_physical_native_holdings import setup, native_records
    from demiflow.execution.kernels.operator import _SpoolHolding
    from demiflow.execution.worker.chunk_snapshot import capture_output
    b,frame,_,batch=setup();rows=native_records(batch,b)
    live=_SpoolHolding(b,frame)
    for row in rows:
        _,update=live.prepare(row);live.commit(update)
    output=NS(_closed=False,_sealed=None,rows=len(rows),bytes=sum(r.encoded_bytes for r in rows),
        records=rows,_blocks=None,max_frame_bytes=b.max_batch_bytes,_held=live.size,
        runner=NS(bounds=b,e=NS(_frame_workspace=frame)))
    roots=[];capture=capture_output(output,capture_roots=roots)
    assert roots==[capture] and capture.retained_bytes<live.size
    assert frame._native.body_bytes==batch.get_total_buffer_size()
    live.clear()
    assert frame._native.body_bytes==batch.get_total_buffer_size()
    capture.close()
    assert capture.records==() and frame._native.body_bytes==0


def test_codec_failed_basis_is_released_only_by_actual_physical_close():
    from test_module_09_physical_native_holdings import setup
    from demiflow.execution.contracts.buffer_layout import native_buffer_holding_facts
    b,frame,_,batch=setup();facts=native_buffer_holding_facts(batch,bounds=b)
    body=facts.body_charge+facts.layout_bytes
    with pytest.raises(OSError):
        with frame.business_scope():
            frame.claim('business',body+100,native_basis=(MappingProxyType(dict(facts=facts,included_bytes=body)),))
            with pytest.raises(DataflowError):frame.release_business_roots()
            raise OSError('failed owner')
    assert frame._codec_basis['business']
    frame.release_business_roots()
    assert not frame._codec_basis['business']


def test_save_capture_credit_never_deducts_native_basis_twice():
    from test_module_09_physical_native_holdings import setup
    from demiflow.execution.contracts.buffer_layout import native_buffer_holding_facts
    b,frame,_,batch=setup();facts=native_buffer_holding_facts(batch,bounds=b)
    body=facts.body_charge+facts.layout_bytes
    basis=(MappingProxyType(dict(facts=facts,included_bytes=body)),)
    frame.hold_capture('original',100)
    initial=frame._used();needed=initial+frame._native_total({facts.identity:facts})-frame._native_total()+20
    with frame.save_scope():
        frame.limit=needed-1
        with pytest.raises(DataflowError,match='CAPACITY_PENDING'):
            frame.claim('save',body+120,100,native_basis=basis)
        assert not frame._codec_basis['save'] and frame._used()==initial
        frame.limit=needed
        frame.claim('save',body+120,100,native_basis=basis)
        assert frame.query()==0
    assert frame._used()==initial
    with pytest.raises(DataflowError,match='overlaps'):
        frame.claim('save',body+99,100,native_basis=basis)


def test_complete_source_test_provider_consumes_real_frame_growth_and_fences_inner_only(tmp_path):
    """Test-only05 complete owner, real09 runner/16 codec/14 terminal below it."""
    from test_runtime_v3_artifact_accounting import store_fixture
    from test_module_09_terminal_restore import terminal_owner
    from demiflow.execution.contracts.buffer_layout import NativeHoldingSnapshot
    from demiflow.execution.contracts.record_codec import admit_workspace
    with store_fixture(tmp_path) as (_,store,_):
        runner,_,_=terminal_owner(store);frame=runner.e._frame_workspace
        class CompleteSource:
            buffered_bytes=300
            def bind_native_accounting(self,account,*,bounds):
                account(self,NativeHoldingSnapshot(1,(),non_native_retained_bytes=451),bounds=bounds)
        source=CompleteSource();runner._source_readers={'original':source}
        source.bind_native_accounting(frame.account_native,bounds=runner.bounds)
        initial=frame._used()
        with frame.business_scope():
            runner._frame_call(admit_workspace,320,runner.bounds,_frame_source_reader_growth=source)
            assert frame._used()==initial+20
        assert frame._used()==initial
        class InnerOnly:
            buffered_bytes=300
        runner._source_readers={'original':InnerOnly()}
        with pytest.raises(DataflowError,match='complete holding snapshot'):
            runner._frame_call(admit_workspace,1,runner.bounds)
        runner._terminal_blocks.close()


def test_new_revision_slot_replacement_admits_both_real_parents_before_commit():
    import pyarrow as pa
    from test_module_09_physical_native_holdings import setup
    from demiflow.execution.contracts.buffer_layout import NativeHoldingSnapshot, native_buffer_holding_facts
    b,frame,_,batch=setup();old=native_buffer_holding_facts(batch,bounds=b)
    copied=native_buffer_holding_facts(pa.record_batch([pa.array(batch.column(0).to_pylist())],names=['x']),bounds=b)
    first=NativeHoldingSnapshot(1,(('original-slot',old),),non_native_retained_bytes=17)
    frame.update_native_holdings('source-work1',first)
    second=NativeHoldingSnapshot(2,(('original-slot',copied),),non_native_retained_bytes=18)
    update=frame._native.prepare('source-work1',second)
    needed=frame._used()-frame._native_total()+frame._native.admission_size(update,())
    assert needed>frame._used()+copied.body_charge
    frame.limit=needed-1
    with pytest.raises(DataflowError,match='CAPACITY_PENDING'):frame.update_native_holdings('source-work1',second)
    assert frame._native.owners['source-work1'][0]==1 and frame._native.body_bytes==old.body_charge
    frame.limit=needed;frame.update_native_holdings('source-work1',second)
    assert frame._native.owners['source-work1'][0]==2 and frame._native.body_bytes==copied.body_charge
    with pytest.raises(DataflowError,match='revision'):
        frame.update_native_holdings('source-work1',replace(first,revision=2))


@pytest.mark.parametrize('error_type',[OSError,StopIteration])
def test_handled_nested_codec_failure_releases_actual_parent_after_outer_exit(error_type):
    import gc,weakref
    import pyarrow as pa
    from demiflow.execution.contracts.buffer_layout import native_buffer_holding_facts
    from demiflow.execution.worker.frame_workspace import FrameWorkspace
    from test_runtime_v3_s import make_bounds
    bounds=make_bounds(max_resident_bytes=8*1024**2)
    wake,references,released=[],[],[]
    frame=FrameWorkspace(bounds.max_resident_bytes,wake.append)
    def original_probe():
        parent=pa.record_batch({'x':list(range(16))})
        references.append(weakref.ref(parent))
        weakref.finalize(parent,released.append,'actual parent exited')
        facts=native_buffer_holding_facts(parent,bounds=bounds)
        body=facts.body_charge+facts.layout_bytes
        with frame.business_scope():
            frame.claim('business',body+100,native_basis=(
                MappingProxyType(dict(facts=facts,included_bytes=body)),))
            raise error_type('handled probe; original outer operation continues')
    with frame.business_scope():
        try:
            original_probe()
        except error_type:
            pass
        gc.collect()
        # The real parent remains pinned until this outer operation completes.
        assert references[0]() is not None and not released
        assert frame._used()>0 and not wake
    gc.collect()
    assert references[0]() is None and released==['actual parent exited']
    assert frame._used()==0 and wake==['business']


def test_pending_material_capture_does_not_poison_later_business_lifetime(monkeypatch):
    import gc,time,weakref,threading
    import pyarrow as pa
    from demiflow.execution.worker.material_capture import MaterialCaptures
    from demiflow.execution.worker import snapshot
    from demiflow.execution.contracts.buffer_layout import native_buffer_holding_facts
    from test_module_09_physical_native_holdings import setup
    bounds,frame,_,_=setup()
    original_used=frame._used()
    runner=NS(_step_lock=threading.RLock())
    executor=NS(_frame_workspace=frame,_control_lock=threading.RLock(),_runner=runner,_storage_pause=None)
    owner=MaterialCaptures(executor)
    state=NS(saved=False,deadline=time.monotonic()+5,handle=None,command=object())
    owner.pending['original-selection']=state
    def awaiting_original_iterator(*args,**kwargs):
        raise DataflowError('CAPACITY_PENDING','Capture awaits original delivery row iterator')
    monkeypatch.setattr(snapshot,'capture_snapshot',awaiting_original_iterator)
    owner.install()
    assert state.handle is None and owner.pending['original-selection'] is state
    references=[]
    def consume_original_body():
        batch=pa.record_batch({'x':[1,2,3]})
        references.append(weakref.ref(batch))
        facts=native_buffer_holding_facts(batch,bounds=bounds)
        size=facts.body_charge+facts.layout_bytes
        with frame.business_scope():
            frame.claim('business',size+10,native_basis=(MappingProxyType(dict(facts=facts,included_bytes=size)),))
    consume_original_body()
    gc.collect()
    assert references[0]() is None and frame._used()==original_used
