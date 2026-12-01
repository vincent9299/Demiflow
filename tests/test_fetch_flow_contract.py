"""Same native facts in read-only Forge inspection and actual raw acquisition."""
from pathlib import Path
import pytest
from demiflow import data
from demiflow.forge.platform import inspect_modules,LIMITS
from demiflow.forge.flow_check import FlowChecker
from demiflow.forge.project_bindings import resolve_flow_resources
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.forge.pipeline_policy import DEFAULT_LIMITS
from test_collect_flow_contract import base,root
from test_operator_foundation_models import load
from test_raw_fetch import origin_server,BODY


@pytest.mark.parametrize('mutate_policy', [False, True])
def test_forge_inspection_and_actual_fetch_share_native_contract(root,monkeypatch,mutate_policy):
    with origin_server() as (url,calls):
        source=root/'flows/acquire.py'
        source.write_text('from demiflow import data\n'
            'from demiflow.collect.raw_contract import FetchPolicy,HttpSource\n'
            'def run():\n'
            f"    result = (data.from_items([{{'request':{{'uri':{(url+'/file')!r}}}}}])\n"
            f"        .map_fetch(policy=FetchPolicy(max_object_bytes=131072,http=HttpSource(headers={{}},allow_private=True)),concurrency=2)\n"
            '        .materialize())\n    return result.take_all(max_rows=1, max_bytes=65536)\n')
        catalog=inspect_modules(['demiflow.data','demiflow.collect.raw_contract'],Path(data.__file__).resolve().parents[1],LIMITS)
        assert catalog['inspection_complete'],catalog['diagnostics']
        report=FlowChecker(root,catalog,{},[],resource_resolver=lambda tree,refs,bindings:
            resolve_flow_resources(root,tree,refs,bindings)).inspect('flows/acquire.py:run',{})
        assert report['status']=='checked',report['diagnostics']
        assert not calls and not list((root/'data').iterdir())
        fetched=[n for n in report['nodes'] if n['kind']=='map_fetch']
        assert len(fetched)==1 and fetched[0]['analysis']['native']['contract']=='demiflow.collect.ordinary_fetch.v2'
        flow=load(monkeypatch,'flows.acquire',source)
        from _native_execution_fixtures import native_context
        from demiflow.execution.host.control import local_execution
        from demiflow.collect.raw_contract import FetchPolicy, HttpSource
        from demiflow.data.runtime_contract import RuntimeContractError
        from contextlib import nullcontext
        context = native_context(flow.run, {}, source_root=root, report=report)
        if mutate_policy:
            original = data.Dataset.map_fetch
            def changed(self, **kwargs):
                return original(self, **{**kwargs, 'policy': FetchPolicy(max_object_bytes=131072,
                    http=HttpSource(allow_private=False))})
            monkeypatch.setattr(data.Dataset, 'map_fetch', changed)
        with (pytest.raises(RuntimeContractError, match='native') if mutate_policy else nullcontext()), RunContext.start(
                root/'native-run', limits=DEFAULT_LIMITS), local_execution(worker_mode='thread',
                batch_rows=DEFAULT_LIMITS['batch_rows'], block_size=DEFAULT_LIMITS['batch_rows']), context.bind_context():
            row, = flow.run()
            assert row['result']['status']=='ok' and row['result']['size_bytes']==len(BODY)
        assert (calls.get('/file', 0) == 0) if mutate_policy else calls['/file'] == 1
