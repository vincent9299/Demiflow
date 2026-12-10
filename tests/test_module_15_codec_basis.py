"""Q3: full codec peaks stay on the original journal control hold.

The explicit public-scope double supplies the frozen new callback contract
while 16 is in flight. It is only used in named contract tests; the separate
real-provider case must pass without it before claiming actual integration.
"""
from contextlib import contextmanager, nullcontext
from dataclasses import asdict
from types import MappingProxyType, SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts import record_codec as codec
from demiflow.execution.journal.control_decode import ControlDecode
from demiflow.execution.scheduler.control_budget import ControlBudget


@contextmanager
def contract_scope(monkeypatch):
    """Only the public16 scope seam is doubled; all15/07/14 code is real.

    JSON has no native basis. Old codec JSON admission is forwarded with the
    required empty tuple; a real new codec's projection is forwarded unchanged.
    Native cases below supply closed facts from16's real public Arrow query.
    """
    original=codec.codec_workspace_scope
    active=[];calls=[]
    @contextmanager
    def scope(callback):
        active.append(callback)
        def forward(peak,retained,maximum,**projection):
            basis=projection.get('native_basis',())
            calls.append((peak,retained,maximum,basis))
            callback(peak,retained,maximum,native_basis=basis)
        try:
            with original(forward):yield
        finally:active.pop()
    def emit(size,*,native_basis,resident_bytes,retained):
        peak=size+retained
        assert type(native_basis) is tuple
        assert sum(item['included_bytes'] for item in native_basis)<=peak
        active[-1](peak,retained,resident_bytes,native_basis=native_basis)
        return peak
    with monkeypatch.context() as patch:
        patch.setattr(codec,'codec_workspace_scope',scope)
        yield NS(emit=emit,calls=calls,active=active)


def account(room):
    budget=ControlBudget(capacity_bytes=room+1024,completion_bytes=1024)
    hold=budget.acquire(('original-dispatch',),4096)
    assert hold is not None
    return budget,hold,ControlDecode(hold)


def native_basis():
    import pyarrow as pa
    from demiflow.execution.contracts.buffer_layout import native_buffer_holding_facts
    from demiflow.execution.contracts.bounded_values import limits
    body=pa.array(range(32),type=pa.int64())
    facts=native_buffer_holding_facts(body,bounds=limits())
    return (MappingProxyType(dict(facts=facts,included_bytes=facts.backing_bytes+facts.layout_bytes)),)


@pytest.mark.parametrize('native',[False,True])
@pytest.mark.parametrize('short_by',[0,1])
def test_full_peak_exact_room_and_one_byte_short(monkeypatch,native,short_by):
    basis=native_basis() if native else ()
    peak=16384+256+512
    budget,hold,port=account(4096+peak-short_by)
    allocated=[]
    with contract_scope(monkeypatch) as provider:
        def operation(*,resident_bytes,retained):
            assert retained==768 and resident_bytes==budget.capacities['control']
            provider.emit(16384,native_basis=basis,resident_bytes=resident_bytes,retained=retained)
            allocated.append(True)
        try:
            if short_by:
                with pytest.raises(DataflowError,match='BUDGET_EXCEEDED'):
                    port.frame_call(operation,retained=256,_frame_retained=512)
                assert not allocated and hold.size==4096
            else:
                port.frame_call(operation,retained=256,_frame_retained=512)
                assert allocated==[True] and hold.size==4096+peak
                # Basis identifies an already present part of peak, not a
                # deduction or an additional bill in this non-union consumer.
                port.frame_call(operation,retained=256,_frame_retained=512)
                assert hold.size==4096+peak
            assert not provider.active
        finally:hold.release()
    assert not any(budget.usage().values())


def test_concurrent_pressure_failure_retry_and_sequential_peak(monkeypatch):
    budget,hold,port=account(4096+16384)
    other=budget.acquire(('another-response',),1)
    with contract_scope(monkeypatch) as provider:
        try:
            with pytest.raises(DataflowError,match='Concurrent original'):
                port.frame_call(provider.emit,16384,native_basis=native_basis())
            assert hold.size==4096 and other.size==1
            other.release()
            high_water=0
            for size in (8192,4096,8192,16384,4096):
                port.frame_call(provider.emit,size,native_basis=())
                high_water=max(high_water,size)
                assert hold.size==4096+high_water
            assert hold.size==20480  # Actual retained response still owns the high water.
        finally:
            hold.release();other.release()
    assert not any(budget.usage().values())


@pytest.mark.parametrize('failure',[TimeoutError,KeyboardInterrupt])
def test_failure_unwinds_scope_but_retains_original_hold_until_owner_release(monkeypatch,failure):
    budget,hold,port=account(65536)
    outer=[]
    with codec.codec_workspace_scope(lambda *a,**kw:outer.append((a,kw))):
        with contract_scope(monkeypatch) as provider:
            def failing(*,resident_bytes,retained):
                provider.emit(8192,native_basis=native_basis(),resident_bytes=resident_bytes,retained=retained)
                raise failure('original decode interrupted')
            with pytest.raises(failure,match='original decode interrupted'):port.frame_call(failing)
            assert not provider.active and hold.size==12288 and not outer
        from demiflow.execution.contracts.bounded_values import limits
        codec.admit_workspace(1,limits())
        assert len(outer)==1  # Failed inner call restored the original outer scope.
    assert budget.usage()['control']==12288
    hold.release()
    assert not any(budget.usage().values())


@pytest.mark.parametrize('provider',['contract','real'])
def test_actual_control_fact_and_material_decode(tmp_path,monkeypatch,provider):
    """Real SQL page + physical14 JSON reader. Real mode has no scope double."""
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.contracts.recovery_contract import document
    from demiflow.execution.storage.reading import read_json_artifact
    from test_module_15_typed_closures import stored
    with stored(tmp_path) as (journal,store,bounds):
        expected=dict(schema='original-control-page',rows=[dict(ordinal=i,value='值') for i in range(32)])
        raw=document(expected)
        ref=store.put(iter((raw,)),max_bytes=len(raw),media_type='application/json')
        journal.bind_source('fence','original-page',dict(ref=asdict(ref)))
        budget,hold,port=account(1<<20)
        try:
            page=journal.source_binding('original-page',memory_admission=port)
            before=hold.size
            with (contract_scope(monkeypatch) if provider=='contract' else nullcontext()) as trace:
                for _ in range(2):
                    assert port.frame_call(read_json_artifact,store,ArtifactRef(**page['ref']),
                        max_bytes=ref.size_bytes,bounds=bounds,retained=256,_frame_retained=512)==expected
                    first=hold.size if _==0 else first
                    assert hold.size==first
                assert hold.size>before
                if trace is not None:
                    assert trace.calls and all(call[3]==() for call in trace.calls)
                    assert hold.size==before+max(call[0] for call in trace.calls)
        finally:hold.release()
        assert not any(budget.usage().values())


@pytest.mark.parametrize('failure',[TimeoutError,KeyboardInterrupt])
def test_material_io_failure_keeps_charge_and_closes_reader(tmp_path,monkeypatch,failure):
    from demiflow.execution.storage.reading import read_json_artifact
    from test_module_15_typed_closures import stored
    with stored(tmp_path) as (_,store,bounds):
        ref=store.put(iter((b'{"value":1}',)),max_bytes=11,media_type='application/json')
        budget,hold,port=account(65536);closed=[]
        read=store.read
        def interrupted(actual,**kwargs):
            try:
                yield from read(actual,**kwargs)
                raise failure('original material IO')
            finally:closed.append(True)
        monkeypatch.setattr(store,'read',interrupted)
        with contract_scope(monkeypatch):
            try:
                with pytest.raises(failure,match='original material IO'):
                    port.frame_call(read_json_artifact,store,ref,max_bytes=ref.size_bytes,bounds=bounds)
                assert closed==[True] and hold.size>4096
                assert budget.usage()['control']==hold.size
            finally:hold.release()
        assert not any(budget.usage().values())
