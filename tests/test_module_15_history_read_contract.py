"""Actual 14 JSON reader and read-only store at M15's report call site."""
from dataclasses import asdict, replace
from types import SimpleNamespace as NS
import hashlib
import pytest
from demiflow.execution.contracts.dataflow import SealedExecution
from demiflow.execution.contracts.recovery_contract import document, RecoveryContractError
from demiflow.execution.journal.dataflow_stage_facts import stage_binding
from demiflow.execution.journal.run_reader import _ReadonlyJournal
from test_module_15_typed_closures import stored, put


def test_stage_report_uses_explicit_bounds_retained_and_closes_readonly_store(tmp_path,monkeypatch):
    from demiflow.execution.seal import plan
    from demiflow.execution.storage import objects, reading
    with stored(tmp_path) as (journal,store,bounds):
        bridge=dict(schema='demiflow.identity_bridge.v1',action_id='action',dag_id='dag',report_digest='r'*64,
                    entries=[dict(occurrence_id='node',report_node_id='report-node',report_occurrence=0)])
        raw=document(bridge);path=tmp_path/'bridge.json';path.write_bytes(raw)
        journal.bind_source('fence','action-identity-bridge',dict(path='bridge.json',bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest()))
        ref=put(store,raw,'application/json')
        sealed=SealedExecution(ref,ref,(),ref,ref,(),ref)
        journal.bind_source('fence','action-dataflow-sealed',dict(schema='demiflow.dataflow_seal.v3',run_id='run',
            action_id='action',plan_id='p'*64,dag_id='dag',physical_ref=asdict(ref)))
        # Plan authentication has its own 06 tests; keep that provider explicit.
        monkeypatch.setattr(plan,'read_sealed_projection',lambda *a,**kw:dict(sealed=sealed))
        original_open=objects.readonly_run_store;original_read=reading.read_json_artifact
        closes=[];reads=[]
        def open_store(*a,**kw):
            current=original_open(*a,**kw)
            def close():closes.append(True);current.close()
            return NS(read=current.read,close=close,native_owner_lease=current.native_owner_lease)
        def read(*a,**kw):
            assert kw['bounds'] is not None and kw['retained']>0
            reads.append(kw)
            return original_read(*a,**kw)
        monkeypatch.setattr(objects,'readonly_run_store',open_store)
        monkeypatch.setattr(reading,'read_json_artifact',read)
        reader=_ReadonlyJournal(tmp_path)
        before=journal.path.read_bytes()
        assert stage_binding(reader,tmp_path,'action','node','r'*64)[1]==bridge['entries'][0]
        assert journal.path.read_bytes()==before and len(closes)==len(reads)==1
        wrong=put(store,document({**bridge,'report_digest':'different'}),'application/json')
        sealed=replace(sealed,identity_bridge_ref=wrong)
        before=journal.path.read_bytes()
        with pytest.raises(RecoveryContractError,match='differs from its original sealed carrier'):
            stage_binding(reader,tmp_path,'action','node','r'*64)
        assert journal.path.read_bytes()==before and len(closes)==len(reads)==2
