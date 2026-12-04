"""D11 placement components, preserving original data and small budgets.

The closure ruling's control-floor section permits these pure candidate tests
at the real selector/progress/validation boundary. Returned v8 candidates have
no control layout or physical compositions and cannot execute. Pass
complete=True to exercise the unchanged full public compilation gate; actual
runtime/recovery tests must always use that gate with their original budgets.
Source/host/operator facts remain real, except the explicitly documented
unparkable range-source bound in compile_range_unparkable.
"""
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileInputs
from dataclasses import replace
from types import SimpleNamespace as NS
from demiflow import data
from demiflow.data.sources import FileSource
from demiflow.execution.sources import snapshots
from demiflow.planning import dataflow_place as place
from test_whole_replica_targets import _host, _constants, lower_action, resolve_runtime_policy


def request(dataset, inflight_rows):
    """The original take_all request with a declared delivery ceiling (as dataset_runtime binds)."""
    from test_runtime_v3_codec_profile_groups import request as original
    from demiflow.execution.contracts.dataflow import EXECUTION_LIMITS
    value = original(dataset)
    return replace(value, arguments={**value.arguments, EXECUTION_LIMITS: {'inflight_rows': inflight_rows}})


def compile_limit(tmp_path, memory, *, shared, consumer='limit', size=4096, pending=2,
                  batch=8192, row=4096, complete=False):
    path = tmp_path / 'payload.bin'
    path.write_bytes(bytes(range(256)) * (size // 256) if size else b'')
    policy, bounds = resolve_runtime_policy({'max_active_workers': 8, 'max_replicas': 1, 'fusion': False},
        {'memory_bytes': memory, 'max_row_bytes': row, 'max_batch_bytes': batch}, provider='local')
    dataset = data.read_binary_files(str(path))
    dataset = dataset.limit(1) if consumer == 'limit' else dataset.select_columns(['bytes'])
    graph = lower_action(request(dataset, pending), bounds=bounds, inputs=CompileInputs()).graph
    plan = FileSource('binary_files', (str(path),), {})
    snapshot = snapshots.snapshot_source(plan, action=NS(action_id='action'), store=_Store(),
                                         bounds=bounds, source_id=graph.sources[0], policy=policy)
    from test_runtime_v3_s import first_split
    splits = (first_split(snapshot, plan, bounds=bounds),)
    host = replace(_host(), source_domains=(splits[0].required_domain,), shared_memory=shared)
    physical = _compile_scenario(graph, (snapshot,), splits, policy=policy, bounds=bounds,
        hosts=(host,), constants_ref=_constants(), source_domains={graph.sources[0]: splits[0].required_domain}, complete=complete)
    return graph, physical


def _Store():
    from test_runtime_v3_s import FakeStore
    return FakeStore()


def compile_range_unparkable(memory, *, shared, monkeypatch, bound, pending=2, batch=8192, row=4096,
                             consumer='limit', complete=False):
    from demiflow.execution.contracts.dataflow import SourceSnapshot, SourceSplit
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.sources import native_output
    # The only stand-in: 05 certifies seek file sources, never this unparkable source.
    monkeypatch.setattr(native_output, 'source_native_output_bound', lambda snapshot, splits, *, bounds: bound)
    policy, bounds = resolve_runtime_policy({'max_active_workers': 8, 'max_replicas': 1, 'fusion': False},
        {'memory_bytes': memory, 'max_row_bytes': row, 'max_batch_bytes': batch}, provider='local')
    dataset = data.range(8)
    dataset = dataset.limit(4) if consumer == 'limit' else dataset.select_columns(['id'])
    graph = lower_action(request(dataset, pending), bounds=bounds, inputs=CompileInputs()).graph
    snapshot = SourceSnapshot(graph.sources[0], 'range', {}, True, 'attempt_only', None)
    locator = {'start': 0, 'end': 8}
    splits = (SourceSplit(identity([graph.sources[0], locator]), graph.sources[0], locator, {'next': 0}, None, 'range'),)
    host = replace(_host(), source_domains=('range',), shared_memory=shared)
    physical = _compile_scenario(graph, (snapshot,), splits, policy=policy, bounds=bounds,
        hosts=(host,), constants_ref=_constants(), source_domains={graph.sources[0]: 'range'}, complete=complete)
    return graph, physical


def compile_limit_private_prompt(tmp_path, memory, *, shared, pending=2, row=1 << 20, batch=2 << 20, complete=False):
    """Fully real shared-only case: file -> LimitOp -> private-journal prompt -> take_all.

    The legal SDK declaration map_prompt(options={'sqlite_journal': ...}) seals a
    nonrecoverable prompt, so the original parking candidate is ineligible and the
    universal memory plan is the only any plan. Every D11 fact is real.
    """
    from demiflow.operator_llm.parser import parse_prompt_pack
    # Identical passive prompt fixture, independent of the retired runtime harness.
    PACK = '''
schema_version: demiflow_prompt_pack_v2
prompts:
  enrich:
    version: v1
    model:
      name: local-fixture
      transport: openai_compatible
      base_url_env: DF_V3_NATIVE_TEST_URL
      api_key_env: DF_V3_NATIVE_TEST_KEY
    schema_retries: 0
    response_schema:
      type: object
      additionalProperties: false
      required: [result]
      properties:
        result: {type: string}
    template: '{{ payload | json }}'
'''
    from test_runtime_v3_s import first_split
    path = tmp_path / 'payload.bin'
    path.write_bytes(bytes(range(256)) * (row // 256))
    policy, bounds = resolve_runtime_policy({'max_active_workers': 8, 'max_replicas': 1, 'fusion': False},
        {'memory_bytes': memory, 'max_row_bytes': row, 'max_batch_bytes': batch}, provider='local')
    dataset = data.read_binary_files(str(path)).limit(1).map_prompt(
        'enrich', config=parse_prompt_pack(PACK), inputs={'payload': 'path'}, output='answer',
        options={'sqlite_journal': {'path': str(tmp_path / 'private.sqlite')}}, concurrency=1)
    graph = lower_action(request(dataset, pending), bounds=bounds, inputs=CompileInputs()).graph
    plan = FileSource('binary_files', (str(path),), {})
    snapshot = snapshots.snapshot_source(plan, action=NS(action_id='action'), store=_Store(),
                                         bounds=bounds, source_id=graph.sources[0], policy=policy)
    splits = (first_split(snapshot, plan, bounds=bounds),)
    host = replace(_host(), source_domains=(splits[0].required_domain,), shared_memory=shared)
    physical = _compile_scenario(graph, (snapshot,), splits, policy=policy, bounds=bounds,
        hosts=(host,), constants_ref=_constants(), source_domains={graph.sources[0]: splits[0].required_domain}, complete=complete)
    return graph, physical


def validate_candidate(graph, physical, *, progress_bound=True):
    """Check every original placement/progress invariant, without execution authority."""
    assert physical.schema == 'demiflow.physical_dataflow.v8'
    assert physical.control_layout is None and not physical.physical_compositions
    place.validate_physical_dataflow(graph, physical, completion_bound=False, progress_bound=progress_bound)


def _compile_scenario(graph, snapshots, splits, *, complete, **kwargs):
    if complete:
        return place.compile_physical_dataflow(graph, snapshots, splits, **kwargs,
            execution=ExecutionConfig(worker_mode=kwargs['policy'].worker_mode))
    # No patch/stub of the compiler or its mandatory proof. This is its real
    # tentative selector, including universal precedence and restricted proof.
    try:
        physical = place._select_physical_dataflow(graph, snapshots, splits, **kwargs)
    except place.DataflowError as error:
        if error.code not in ('RESOURCE_INFEASIBLE', 'BUDGET_EXCEEDED'):
            raise
        physical = place._restricted_transport_selection(graph, snapshots, splits,
            **kwargs, finite_spool_bound=None, error=error)
    physical = place._bind_execution_progress(graph, physical, node_groups={}, completion_bound=False)
    validate_candidate(graph, physical)
    return physical
