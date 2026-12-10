"""Actual pinned source identities, bounded steps and ACK-after-handoff."""
from types import SimpleNamespace as NS
from threading import Condition
import time

import pytest

from demiflow.execution.contracts.dataflow import PartitionWork
from demiflow.execution.contracts.execution_shares import SourceWindowGrant
from demiflow.execution.contracts.record_codec import admit_workspace, retained_records_bytes
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.sources.snapshots import open_source_reader
from demiflow.execution.sources.source_readers import capture_source_state, persist_source_state
from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
from demiflow.execution.worker.source_chunks import SourceWindowUse
from demiflow.execution.worker.native_sources import advance_native_source
from test_module_05_native_batch_handoff import _lance
from test_module_05_native_followthrough import collect


def runner_for(reader, services, split):
    runner = WorkerGraphRunner.__new__(WorkerGraphRunner)
    work = PartitionWork('demiflow.partition_work.v1',identity('native-work'),'stage','p',
                         (split.split_id,),())
    runner.e = NS(_work_binding=(work,1),_source_run=None)
    runner._work_binding=(work,1)
    runner.bounds,runner.services=services.bounds,services
    runner._source_readers={split.split_id:reader}
    runner._source_window=SourceWindowUse(bounds=services.bounds,admit=lambda _:None)
    runner._source_window.install(SourceWindowGrant('1',32,32*services.bounds.max_row_bytes))
    runner._checkpoint_window=None
    runner._outgoing={}
    runner._closed_outputs=set()
    runner._source_quantum,runner._source_rows_since_cut=32,0
    runner._publication_overlap=runner._async_capture=False
    runner._active_graph=runner._active_input_handoff=None
    runner._condition=Condition()
    runner._peer=NS(pending_record_bytes=lambda values:retained_records_bytes(values,services.bounds))
    runner._enter_node=lambda _:None
    runner._leave_node=lambda _:None
    runner._frame_call=lambda fn,*a,**kw:fn(*a,**kw)
    runner.finished=[]
    runner._finish_source_split=lambda *args:runner.finished.append(args)
    return runner


@pytest.mark.parametrize('fail',[False,True])
def test_actual_native_slice_is_bounded_keeps_identity_and_captures_only_unacknowledged(tmp_path,fail):
    snapshot,split,services=_lance(tmp_path,rows=6,batch_size=6)
    openings=[]
    def open_reader(cursor=None):
        return open_source_reader(snapshot,split,cursor=cursor,services=services,
                                  register_opening=openings.append)
    ordinary=open_reader()
    expected=collect(ordinary)
    ordinary.close()
    reader=open_reader()
    # A real earlier row has established its original schema (e.g. replay).
    # Cold native-only schema admission is checked separately below.
    first=reader.next_record().record
    assert first.record_id==expected[0].record_id
    reader.acknowledge_output()
    expected=expected[1:]
    runner=runner_for(reader,services,split)
    entered,accepted=[],[]
    def output(source,record):
        entered.append(record)
        yield 1
        if fail:
            raise RuntimeError('original output did not transfer')
        accepted.append(record)
    runner._output_steps=output
    try:
        count=advance_native_source(runner,split.source_id,split.split_id,reader,
                                    max_records=2,deadline=time.monotonic()+2)
        assert count==2 and reader.read_sequence==3
        assert len(entered)==len(accepted)==1
    except RuntimeError:
        assert fail
    try:
        if fail:
            assert reader.pending_native.row_count==2 and not accepted
        else:
            assert reader.pending_native.row_count==1 and len(accepted)==1
            assert (accepted[0].record_id,accepted[0].source_position,accepted[0].sequence,
                    accepted[0].schema_ref,accepted[0].material_refs)==(
                    expected[0].record_id,expected[0].source_position,expected[0].sequence,
                    expected[0].schema_ref,expected[0].material_refs)
            assert dict(accepted[0].inline)==dict(expected[0].inline)
        capture=capture_source_state(reader,bounds=services.bounds)
        start=0 if fail else 1
        assert [r.record_id for r in capture.pending_records]==[r.record_id for r in expected[start:2]]
        cursor,_,_=persist_source_state(capture,store=services.store,bounds=services.bounds)
        owner=runner._active_input_handoff
        if owner is not None:owner.close()
        reader.close()
        replay=open_reader(cursor)
        result=collect(replay)
        assert [r.record_id for r in result]==[r.record_id for r in expected[start:]]
    finally:
        for opening in reversed(openings):opening.close()


def test_native_adaptation_preserves_full_parent_and_refuses_before_metadata_allocation(tmp_path):
    from demiflow.execution.worker.arrow_output import native_source_records
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    snapshot,split,services=_lance(tmp_path,rows=6,batch_size=6)
    owners=[]
    reader=open_source_reader(snapshot,split,cursor=None,services=services,register_opening=owners.append)
    try:
        assert reader.supports_native_batches()
        first=reader.next_record()
        assert first.status=='record'
        reader.acknowledge_output()
        reader.next_arrow_batch(1,services.bounds.max_batch_bytes)
        pending=reader.pending_native
        def deny(_):raise DataflowError('CAPACITY_PENDING','same original workspace occupied')
        with pytest.raises(DataflowError,match='original workspace'):
            native_source_records(pending,bounds=services.bounds,admit=deny)
        assert reader.pending_native is pending and reader.read_sequence==2
        records=native_source_records(pending,bounds=services.bounds,
            admit=lambda size:admit_workspace(size,services.bounds))
        assert records[0].inline.block.resident_bytes>=pending.rows.get_total_buffer_size()
        assert records[0].record_id==pending.identity_at(0).record_id
    finally:
        for owner in owners:owner.close()


def test_missing_source_schema_stops_before_any_handoff_without_fabricating_identity(tmp_path):
    from demiflow.execution.worker.arrow_output import native_source_records
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from dataclasses import replace
    snapshot,split,services=_lance(tmp_path,rows=2)
    owners=[]
    reader=open_source_reader(snapshot,split,cursor=None,services=services,register_opening=owners.append)
    try:
        assert reader.supports_native_batches()
        reader.next_arrow_batch(1,services.bounds.max_batch_bytes)
        original=reader.pending_native
        missing=replace(original,schema_ref=None)
        with pytest.raises(DataflowError,match='original ordinary Record schema'):
            native_source_records(missing,bounds=services.bounds,admit=lambda _:None)
        assert reader.pending_native is original and original.row_count==1
    finally:
        for owner in owners:owner.close()


@pytest.mark.parametrize('failure',[None,'accept','publish'])
def test_cold_source_real_leaf_acceptance_and_failure_tail(tmp_path,failure):
    """Real05 cold Lance,09 consumer,12 identity leaf,14 retained capture."""
    from demiflow.execution.worker.native_sources import _accept_source_leaf
    from demiflow.execution.worker.arrow_output import native_source_records
    from demiflow.execution.storage.segments import RecordBlocks
    from demiflow.execution.storage.block_capture import capture_record_blocks
    from demiflow.execution.contracts.source_native import source_rows_metadata
    snapshot,split,services=_lance(tmp_path,rows=3,batch_size=3)
    openings=[]
    def read(cursor=None):
        return open_source_reader(snapshot,split,cursor=cursor,services=services,register_opening=openings.append)
    ordinary=read(); expected=collect(ordinary);ordinary.close()
    reader=read();assert reader.supports_native_batches()
    reader.next_arrow_batch(2,services.bounds.max_batch_bytes)
    pending=reader.pending_native
    assert pending.schema_ref==expected[0].schema_ref
    records=native_source_records(pending,bounds=services.bounds,admit=lambda _:None)
    runner=runner_for(reader,services,split)
    runner._terminal_spec=NS(kind='take_all',configuration={'arguments':{'max_rows':3}})
    runner._terminal_rows=runner._terminal_bytes=0;runner._terminal_schema_ref=None
    runner._metrics={split.source_id:{'rows_output':0},'terminal':{'rows_output':0,'rows_input':0}}
    runner._dirty_metrics=set();runner._track_input_progress=False;runner._limit=None
    runner._set_terminal_columns=lambda value,**kw:None
    runner._note_input=lambda *a:None
    blocks=RecordBlocks(services.store,services.bounds,'p',check_stop=None)
    runner._terminal_blocks=blocks
    accepted=[];leaves=[]
    append=blocks.append_arrow_batch
    def append_leaf(batch,*,durable):
        assert durable is False
        leaves.append(batch)
        assert [v.record_id for v in source_rows_metadata(batch,bounds=services.bounds)]==[r.record_id for r in expected[:2]]
        if failure=='accept':raise OSError('leaf acceptance unknown')
        return append(batch,durable=durable)
    blocks.append_arrow_batch=append_leaf
    def publish(record):
        if failure=='publish' and accepted:raise OSError('second publication unknown')
        accepted.append(record)
    runner._publish=publish
    owner=NS(reader=reader,record=None,reservation=None,empty=False)
    frozen=None
    try:
        iterator=_accept_source_leaf(runner,owner,pending,records,source=split.source_id,
            terminal='terminal',remaining=[])
        if failure:
            with pytest.raises(OSError,match='unknown'):list(iterator)
        else:
            assert list(iterator)==[1,1]
        n=0 if failure=='accept' else 1 if failure=='publish' else 2
        assert [r.record_id for r in accepted]==[r.record_id for r in expected[:n]]
        captured=capture_source_state(reader,bounds=services.bounds)
        assert [r.record_id for r in captured.pending_records]==[r.record_id for r in expected[n:2]]
        cursor,_,_=persist_source_state(captured,store=services.store,bounds=services.bounds)
        if failure!='accept':
            frozen=capture_record_blocks(blocks,bounds=services.bounds)
            assert frozen.rows==2
        reader.close()
        assert [r.record_id for r in collect(read(cursor))]==[r.record_id for r in expected[n:]]
    finally:
        if frozen is not None:frozen.close()
        blocks.close()
        for opening in reversed(openings):opening.close()


def test_real_probe_quantum_counts_negative_rows_and_waits_for_positive_handoff(tmp_path):
    import pyarrow as pa
    lance=pytest.importorskip('lance')
    from demiflow.data.sources import LanceSource
    from demiflow.lance.model import LanceScanSpec
    from test_module_05_native_followthrough import fixture
    path=tmp_path/'probe.lance'
    lance.write_dataset(pa.table({'x':[0,1,2,3]}),str(path))
    snapshot,split,services=fixture(LanceSource(LanceScanSpec(uri=str(path),
        version=lance.dataset(str(path)).version,batch_size=4)))
    owners=[]
    reader=open_source_reader(snapshot,split,cursor=None,services=services,register_opening=owners.append)
    runner=runner_for(reader,services,split)
    scan=reader.pinned_keys('x',positions=True)
    assert scan.probe_payload_is_bounded()
    runner._join_probe=(split.split_id,'right','join',scan)
    runner._join_probe_values=pa.array([1,3],type=pa.int64())
    runner._track_input_progress=False
    runner._metrics={split.source_id:{'rows_output':0},'join':{'rows_output':0}}
    runner._dirty_metrics=set()
    entered,accepted=[],[]
    def output(source,record):
        entered.append(record.sequence)
        yield 1
        accepted.append(record.sequence)
        runner._metrics[source]['rows_output']+=1
    runner._output_steps=output
    try:
        assert runner._advance_join_probe(split.source_id,split.split_id,
            max_records=2,deadline=time.monotonic()+2)==2
        assert reader.read_sequence==2 and reader.pending_native.row_count==1
        assert entered==[1] and accepted==[] and runner._source_rows_since_cut==1
        assert runner._advance_input_handoff(max_records=1,deadline=time.monotonic()+2)==1
        assert accepted==[1] and reader.pending_native is None and runner._source_rows_since_cut==2
        assert runner._advance_input_handoff(max_records=1,deadline=time.monotonic()+2)==0
        assert reader.hydration_bytes==0 and runner._active_input_handoff is None
        assert runner._advance_join_probe(split.source_id,split.split_id,
            max_records=1,deadline=time.monotonic()+2)==1
        assert reader.read_sequence==3 and entered==[1]
    finally:
        if runner._active_input_handoff is not None:runner._active_input_handoff.close()
        scan.close()
        for owner in owners:owner.close()
