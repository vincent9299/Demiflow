"""Actual04 candidates consume09 pure completion proof and16 v5 grammar."""
from dataclasses import replace
import pytest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.checkpoint_budget import chunk_completion_bound
from test_module_04_multidomain_delivery import original_domains


def candidate():
    graph,_,physical,*_=original_domains((8,),opaque_tail=False)
    stage=next(stage for stage in physical.stages if not set(stage.occurrences)&set(graph.sources))
    return graph,physical,stage


def test_actual_04_candidate_gets_complete_16_chunk_proof_without_io():
    from demiflow.execution.contracts.completion_bounds import CompletionFormatBound
    from demiflow.execution.compiler_support.capabilities import chunk_completion_bound as public
    from demiflow.planning.dataflow_place import completion_peak_bytes
    graph,physical,stage=candidate()
    proof=chunk_completion_bound(graph,physical,stage=stage)
    assert type(proof) is CompletionFormatBound
    assert proof.decoded_resident_bytes>0 and proof.encoded_bytes>0
    assert proof.encode_peak_bytes==proof.decode_peak_bytes==6*proof.decoded_resident_bytes+4*proof.encoded_bytes
    assert public(graph,physical,stage=stage)==proof
    # Actual04 calls09 for each independent chunk stage and whole-source owner.
    assert completion_peak_bytes(graph,physical)>=proof.peak_bytes
    stages=tuple(replace(value,work_buffer_bytes=proof.peak_bytes,
        resident_bytes=value.instance_resident_bytes+proof.peak_bytes) if value==stage else value for value in physical.stages)
    exact=replace(physical,stages=stages,physical_compositions=None,control_layout=None,schema='demiflow.physical_dataflow.v8')
    assert completion_peak_bytes(graph,exact)>=proof.peak_bytes
    short=replace(exact,stages=tuple(replace(value,work_buffer_bytes=proof.peak_bytes-1,
        resident_bytes=value.instance_resident_bytes+proof.peak_bytes-1) if value.stage_id==stage.stage_id else value for value in exact.stages))
    with pytest.raises(DataflowError,match='Chunk completion exceeds'):completion_peak_bytes(graph,short)


def test_chunk_proof_unknown_format_is_none_but_foreign_stage_is_fenced(monkeypatch):
    from demiflow.execution.sources import chunk_metadata
    graph,physical,stage=candidate()
    with pytest.raises(DataflowError):chunk_completion_bound(graph,physical,stage=replace(stage,stage_id='foreign'))
    with pytest.raises(DataflowError):chunk_completion_bound(replace(graph,dag_id='f'*64),physical,stage=stage)
    monkeypatch.setattr(chunk_metadata,'source_chunk_metadata_bounds',lambda *a,**k:None)
    assert chunk_completion_bound(graph,physical,stage=stage) is None


def test_worker_admits_the_public_bound_before_business_with_exact_window():
    from demiflow.execution.worker.checkpoint_budget import admit_chunk_completion
    graph,physical,stage=candidate()
    proof=chunk_completion_bound(graph,physical,stage=stage)
    assert admit_chunk_completion(graph,physical,stage=stage,memory_bytes=proof.peak_bytes)==proof
    with pytest.raises(DataflowError,match='RESOURCE_INFEASIBLE'):
        admit_chunk_completion(graph,physical,stage=stage,memory_bytes=proof.peak_bytes-1)


def test_real_sealed_whole_member_query_is_independent_of_journal_P_registration(monkeypatch):
    """Actual04/05/09/16 format owners, no startup or storage substitute."""
    from test_module_09_completion_budget import work_for
    from demiflow.execution.worker.completion_budget import admit_work_completion, work_completion_member_limits
    from demiflow.execution.contracts.completion_bounds import work_completion_format_bound
    graph,physical,_=candidate()
    for stage in physical.stages:
        work=work_for(graph,physical,stage)
        limits,proof=admit_work_completion(graph,physical,stage=stage,work=work,memory_bytes=physical.bounds.max_resident_bytes)
        assert proof==work_completion_format_bound(limits,schema='demiflow.work_completion.v5')
        assert limits['sources'].count==len(work.source_split_ids)
        with pytest.raises(DataflowError,match='RESOURCE_INFEASIBLE'):
            admit_work_completion(graph,physical,stage=stage,work=work,memory_bytes=proof.peak_bytes-1)
    stage=next(s for s in physical.stages if set(s.occurrences)&set(graph.sources))
    work=work_for(graph,physical,stage)
    monkeypatch.setattr('demiflow.execution.sources.chunk_metadata.source_chunk_metadata_bounds',lambda *a,**k:None)
    assert work_completion_member_limits(graph,physical,stage=stage,work=work) is None


def test_real_chunk_output_completion_v5_roundtrip_keeps_published_native_root():
    """Real04 candidate,09 output/completion,11 peer and16 codec; fixed input EOF fixture."""
    import threading
    from types import SimpleNamespace as NS
    from functools import partial
    from demiflow.execution.contracts.dataflow import SourceCursor, WorkChunk, PartitionWork, ArtifactRef, TransportEndpoint
    from demiflow.execution.contracts.dataflow_codec import compute_chunk_work_id, encode_wire, decode_wire
    from demiflow.execution.exchange.dataflow_transport import PeerBuffers
    from demiflow.execution.worker.chunk_output import ChunkOutput, capture_chunk_completion
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    from demiflow.execution.worker.frame_workspace import FrameWorkspace
    from demiflow.execution.worker.source_chunks import SourceWindowUse
    from demiflow.execution.worker.transport import WorkerTransport
    from test_chunk_source_runtime import Owner
    from test_module_09_record_fixture import record
    graph,physical,stage=candidate();cp=next(iter(physical.chunk_policies.values()))
    spec=next(spec for spec in physical.exchanges if spec.producer_partitions==stage.partitions)
    endpoint=TransportEndpoint('output',None,'boot','local','same','original-test-sharing',
        ('local_ref','local_channel','shm','tcp'),('records','buffer_views'))
    peer=PeerBuffers(bounds=physical.bounds,serve=True,endpoint=endpoint)
    frame=FrameWorkspace(physical.bounds.max_resident_bytes,lambda _:None)
    peer.bind_native_accounting(partial(frame.account_native,bounds=physical.bounds),bounds=physical.bounds)
    cursor=SourceCursor(cp.source_split_ids[0],{'next':0},0,False,None,())
    chunk=WorkChunk('demiflow.work_chunk.v1',cp.domain_id,0,0,
        ArtifactRef('f'*64,1,physical.policy.store_id,'f'*64,'application/octet-stream'),cursor,
        replace(cursor,offset={'next':1},next_sequence=1),1,1,False)
    work=PartitionWork('demiflow.partition_work.v1',compute_chunk_work_id(graph.action_id,physical.plan_revision,
        stage.stage_id,stage.partitions[0],cp.domain_id,0,0),stage.stage_id,stage.partitions[0],(),(chunk.input_ref,),chunk)
    e,r=Owner(),Owner();r.e=e;r._peer=peer;r.bounds=physical.bounds;r._work_binding=work,1
    e._physical,e._graph,e._output_specs=physical,graph,(spec,)
    e._frame_workspace=frame;e._instance_services=NS(bounds=physical.bounds)
    e._node_specs={node.occurrence_id:node for node in graph.nodes if node.occurrence_id in stage.occurrences}
    e._transport=WorkerTransport(e,peer);e._kernels={};e._effect_refs=();e._cancel_event=threading.Event()
    e.assignment=NS(run_id='run',action_id=graph.action_id,attempt=1,fence='fence',plan_id=physical.plan_id,
        plan_revision=physical.plan_revision,lease=NS(allocation_id='output',boot_id='boot'))
    e._completion_format=chunk_completion_bound(graph,physical,stage=stage)
    r.services=NS(work=work,assignment_epoch=1,check_stop=lambda:None)
    r._frame_call=lambda fn,*a,**kw:fn(*a,**kw)
    r._source_window=SourceWindowUse(bounds=r.bounds,admit=lambda _:None)
    r._finite_input=NS(chunk_eof=False);r._finished=set(e._node_specs)
    r._queue=r._cut_controls=r._cut_credit=r._active_finishes=r._credits=r._credit_payloads=()
    r._cut=r._read_batch=None;r._replaying_checkpoint=False;r._whole_drained=WorkerGraphRunner._whole_drained.__get__(r)
    r._thread=threading.current_thread();r._condition=threading.RLock();r._drained_reason='chunk_exhausted'
    r._terminal_spec=None;r._pending_completion_ref=None;r._inputs_sealed=False
    output=r._chunk_output=ChunkOutput(r)
    try:
        import pyarrow as pa
        from test_module_09_physical_native_holdings import native_records
        row,=native_records(pa.record_batch([pa.array([1])],names=['id']),r.bounds)
        output.append(row)
        with pytest.raises(DataflowError,match='still owns input'):capture_chunk_completion(r,reason='chunk_exhausted')
        r._finite_input.chunk_eof=True
        e._kernels={'paid':NS(checkpoint_ready=True,pending_calls=True)}
        with pytest.raises(DataflowError,match='still owns input'):capture_chunk_completion(r,reason='chunk_exhausted')
        e._kernels.clear()
        result=capture_chunk_completion(r,reason='chunk_exhausted')
        assert result.schema=='demiflow.work_completion.v5' and not result.work_satisfactions
        raw=encode_wire(result,type_name='WorkCompletion',bounds=r.bounds)
        assert len(raw)<=e._completion_format.encoded_bytes
        assert decode_wire(raw,type_name='WorkCompletion',bounds=r.bounds)==result
        assert capture_chunk_completion(r,reason='chunk_exhausted') is result
        published=result.channels[spec.channel_id]['root_ref'];assert published.peer['format']=='buffer_views'
        output.close();assert published.peer['key'] in peer._buffers
        peer.release(published.peer['key'])
    finally:
        output.close();peer.close(cancelled=True)
