"""09 input spools and real10 sort share real14 files/15 SQL/kernel scope.

06's sealed loader and the RPC transport are explicit test doubles inherited
from15's fixture. This is a09/10/14/15 component integration, not a full run.
"""
from dataclasses import replace
from types import SimpleNamespace as NS
import time
from demiflow.execution.contracts.dataflow import PartitionWork, thaw_json
from demiflow.execution.contracts.kernel_spill import make_kernel_spill_scope
from demiflow.execution.kernels.operator import OperatorKernel
from test_module_15_kernel_spill import original, actual_view, usage
from test_runtime_v3_k import spec, InputPort, rec


def test_original_kernel_sorts_input_larger_than_ram_on_one_real_scope(original,monkeypatch):
    f=original
    declaration=spec('SortOp',{'keys':['k'],'occurrence_id':f.scope['occurrence_id']},
        inputs=(InputPort('main','finite_complete'),))
    maximum=128<<20
    stage=replace(f.physical.stages[0],occurrences=(f.scope['occurrence_id'],),
        kernel_spill_bytes={f.scope['occurrence_id']:maximum})
    f.physical=replace(f.physical,stages=(stage,))
    raw=thaw_json(f.scope);raw.pop('scope_id');raw['kernel_spill_bytes']=maximum
    f.scope=make_kernel_spill_scope(raw,bounds=f.bounds)
    from demiflow.execution.seal import sealed_plans
    monkeypatch.setattr(sealed_plans,'load_execution_plan',lambda *a,**kw:
        dict(physical=f.physical,facts=dict(schema='demiflow.dataflow_seal.v4',run_id='run',action_id='action',plan_id=f.scope['plan_id'])))
    assignment=NS(run_id='run',action_id='action',plan_id=f.scope['plan_id'],plan_revision=1,
        lease=NS(allocation_id='allocation',boot_id='boot'),stages=(stage,))
    work=PartitionWork('demiflow.partition_work.v1',f.scope['work_id'],'stage','p',(),())
    with actual_view(f) as store:
        services=NS(store=store,bounds=f.bounds,assignment=assignment,work=work,assignment_epoch=1,
            check_stop=lambda:None,programs={},constants={},journal=object(),
            clock_ms=lambda:int(time.monotonic()*1000))
        kernel=OperatorKernel(declaration,services=services,partition_id='p')
        kernel.start()
        total=retained=0
        try:
            for n in range(511,-1,-1):
                row=rec({'k':n,'payload':'x'*16000},sequence=n)
                from demiflow.execution.contracts.record_codec import retained_record_bytes
                retained+=retained_record_bytes(row,f.bounds)
                total+=row.encoded_bytes
                assert list(kernel.push('main',row))==[]
            # The original scalar body plus retained Record/layout metadata
            # exceeds the8MiB sealed kernel; P is a strict subwindow of it.
            assert total>kernel._finite_windows['port_bytes']
            assert retained>declaration.profile.requests['memory_bytes']
            assert any(not isinstance(ref,tuple) for ref in kernel._ports['main']._refs)
            before=usage(f)
            assert before['charged_bytes']>0
            assert [row.inline['k'] for row in kernel.finish(port='main')]==list(range(512))
            with f.journal._connection() as db:
                scopes=db.execute('SELECT DISTINCT kernel_scope_id FROM runtime_dataflow_staging WHERE kernel_scope_id IS NOT NULL').fetchall()
            assert scopes==[(f.scope['scope_id'],)]
        finally:
            kernel.close()
        assert kernel._closed and usage(f)['unknown_bytes']==0
