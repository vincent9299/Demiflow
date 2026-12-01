from contextlib import nullcontext
"""Real finite/timed grouping and prefix inputs through checked Dataset plans."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import importlib.util
import lance
import pytest
from demiflow import data
from _native_execution_fixtures import native_context, write_receipt
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.forge.runs.manager import DEFAULT_LIMITS
from test_forge_native_values import catalog,fixture


@pytest.mark.parametrize('expression,expected',[
    ("rows.group_batches('x', max_rows=2)",[
        {'x':1,'items':[{'x':1}],'group_index':0,'group_last':True},
        {'x':2,'items':[{'x':2}],'group_index':0,'group_last':True}]),
    ("rows.group_batches('x', max_rows=2, flush_interval=.04)",[
        {'x':1,'items':[{'x':1}]},{'x':2,'items':[{'x':2}]}]),
    ("rows.limit(1).union(rows, ordered=True)",[{'x':1},{'x':1},{'x':2}]),
])
def test_group_and_prefix_checked_actual_receipt(tmp_path,catalog,expression,expected):
    path,report,args=fixture(tmp_path,catalog,body=
        f'    return {expression}.write(LanceWriteSpec(target, mode="create"), mode="create").run()\n')
    assert report['status']=='checked',report['diagnostics']
    spec=importlib.util.spec_from_file_location('flows.values',path)
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    observations=[]
    checked=native_context(module.run, args, report=report, source_root=tmp_path, limits=DEFAULT_LIMITS, record=lambda *args:None, observe=lambda *args,**kwargs:observations.append((args,kwargs)), check_stop=lambda:None, report_digest=report['digest'])
    with RunContext.start(tmp_path/'run', limits=DEFAULT_LIMITS) as run,_local_execution(workers=8,batch_rows=DEFAULT_LIMITS['batch_rows'],block_size=DEFAULT_LIMITS['batch_rows']),checked.bind_context():
        receipt=module.run(**args)
        assert run.journal.execution_commits('action-1')[-1]['status']=='acked'
    assert lance.dataset(args['target']).to_table().to_pylist()==expected
    assert observations


@pytest.mark.parametrize('expression',[
    "rows.group_batches('missing')", "rows.group_batches('x', output='x')",
    "rows.group_batches('x', flush_interval=0)","rows.group_batches('x',max_rows=0)",
    "rows.limit(1).union(rows, ordered=1)",
    "rows.rename_columns({'x':'different'}).union(rows, ordered=True)",
])
def test_invalid_group_and_prefix_are_rejected_without_execution(tmp_path,catalog,expression):
    _,report,_=fixture(tmp_path,catalog,body=
        f'    return {expression}.write(LanceWriteSpec(target, mode="create"), mode="create").run()\n')
    assert report['status']!='checked'
    assert not (tmp_path/'output.lance').exists()


def test_prepend_actual_prefix_is_recursively_checked(tmp_path,catalog,monkeypatch):
    path,report,args=fixture(tmp_path,catalog,body=
        '    return rows.limit(1).union(rows, ordered=True).write(LanceWriteSpec(target, mode="create"), mode="create").run()\n')
    assert report['status']=='checked',report['diagnostics']
    # Runtime wiring changes the prefix only; main, declared bounds and sink
    # remain identical. This must fail before publishing the target.
    spec=importlib.util.spec_from_file_location('flows.values',path)
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    checked=native_context(module.run, args, report=report, source_root=tmp_path, limits=DEFAULT_LIMITS, record=lambda *args:None, check_stop=lambda:None)
    original = data.Dataset.limit
    monkeypatch.setattr(data.Dataset, 'limit', lambda self, limit: original(self, 2))
    from demiflow.data.runtime_contract import RuntimeContractError
    with pytest.raises(RuntimeContractError,match='compiled submission'), RunContext.start(tmp_path/'run', limits=DEFAULT_LIMITS),_local_execution(workers=8,batch_rows=DEFAULT_LIMITS['batch_rows'],block_size=DEFAULT_LIMITS['batch_rows']):
        with checked.bind_context():module.run(**args)
    assert not (tmp_path/'output.lance').exists()
