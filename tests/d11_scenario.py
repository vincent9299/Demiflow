"""D11 graphs across an original stage boundary (fusion=False).

compile_limit and compile_limit_private_prompt are fully real: binary-file
source with the 05 native bound (36e2f539), 16 HostDescriptor.shared_memory,
10 LimitOp preserve_backing (0e84485c), 11 buffer_transport_residency (117fda04).

A real native file snapshot is always seek-replayable and Bounds keeps at least
one spill byte, so the original durable parking plan stays a legal any plan:
the shared candidate must never displace it. Parking is ineligible only with a
nonrecoverable stage: compile_limit_private_prompt adds a legal private-journal
prompt downstream. compile_range_unparkable is a component case whose
non-replayable source bound is a stand-in (05 certifies only seek file sources).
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
                  batch=8192, row=4096):
    path = tmp_path / 'payload.bin'
    path.write_bytes(bytes(range(256)) * (size // 256) if size else b'')
    policy, bounds = resolve_runtime_policy({'max_active_workers': 8, 'max_replicas': 1, 'fusion': False},
        {'memory_bytes': memory, 'max_row_bytes': row, 'max_batch_bytes': batch}, provider='local')
    dataset = data.read_binary_files(str(path))
    dataset = dataset.limit(1) if consumer == 'limit' else dataset.select_columns(['bytes'])
    graph = lower_action(request(dataset, pending), bounds=bounds, inputs=CompileInputs()).graph
    plan = FileSource('binary_files', (str(path),), {})
    snapshot = snapshots.snapshot_source(plan, action=NS(action_id='action'), store=_Store(),
                                         bounds=bounds, source_id=graph.sources[0])
    from test_runtime_v3_s import first_split
    splits = (first_split(snapshot, plan, bounds=bounds),)
    host = replace(_host(), source_domains=(splits[0].required_domain,), shared_memory=shared)
    physical = place.compile_physical_dataflow(graph, (snapshot,), splits, policy=policy, bounds=bounds,
        hosts=(host,), constants_ref=_constants(), source_domains={graph.sources[0]: splits[0].required_domain}, execution=ExecutionConfig(worker_mode=(policy).worker_mode))
    return graph, physical


def _Store():
    from test_runtime_v3_s import FakeStore
    return FakeStore()


def compile_range_unparkable(memory, *, shared, monkeypatch, bound, pending=2, batch=8192, row=4096,
                             consumer='limit'):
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
    physical = place.compile_physical_dataflow(graph, (snapshot,), splits, policy=policy, bounds=bounds,
        hosts=(host,), constants_ref=_constants(), source_domains={graph.sources[0]: 'range'}, execution=ExecutionConfig(worker_mode=(policy).worker_mode))
    return graph, physical


def compile_limit_private_prompt(tmp_path, memory, *, shared, pending=2, row=1 << 20, batch=2 << 20):
    """Fully real shared-only case: file -> LimitOp -> private-journal prompt -> take_all.

    The legal SDK declaration map_prompt(options={'sqlite_journal': ...}) seals a
    nonrecoverable prompt, so the original parking candidate is ineligible and the
    universal memory plan is the only any plan. Every D11 fact is real.
    """
    from demiflow.operator_llm.parser import parse_prompt_pack
    from test_runtime_v3_native_execution import PACK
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
                                         bounds=bounds, source_id=graph.sources[0])
    splits = (first_split(snapshot, plan, bounds=bounds),)
    host = replace(_host(), source_domains=(splits[0].required_domain,), shared_memory=shared)
    physical = place.compile_physical_dataflow(graph, (snapshot,), splits, policy=policy, bounds=bounds,
        hosts=(host,), constants_ref=_constants(), source_domains={graph.sources[0]: splits[0].required_domain}, execution=ExecutionConfig(worker_mode=(policy).worker_mode))
    return graph, physical
