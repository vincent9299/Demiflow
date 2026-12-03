"""Full input is held while original partition clones and codecs run."""
from dataclasses import replace
from types import SimpleNamespace
import hashlib

import pytest

from demiflow.data.plan import RepartitionOp, SortOp
from demiflow.execution.contracts.dataflow import Record
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow_codec import _thaw_json
from demiflow.execution.contracts.record_codec import _encode_payload
from demiflow.execution.contracts.state_codec import record_fragment
from demiflow.execution.kernels.operator import (
    _SpoolPort, finite_spool_record_bound, finite_spool_windows,
)
from demiflow.execution.kernels.block_partition import partition_records
from demiflow.execution.operator_bindings.operator_residency import finite_input_residency
from demiflow.execution.worker.checkpoint_budget import _closed_row_sizes
from demiflow.operators.ordering import sort_windows, sort_workspace_floor
from demiflow.planning.dataflow_compile import compile_kernel_spec
from demiflow.planning.dataflow_policy import resolve_runtime_policy


def setup(rows=3):
    policy, bounds = resolve_runtime_policy({}, {}, provider='local')
    spec = compile_kernel_spec(RepartitionOp(num_blocks=2), program_ref=None, bounds=bounds)
    spec = replace(spec, configuration={**_thaw_json(spec.configuration), 'occurrence_id': 'a' * 64})
    payload = len(_encode_payload({'id': 2**63 - 1}, max_bytes=bounds.max_row_bytes))
    _, body, codec, _ = _closed_row_sizes(bounds=replace(bounds, max_row_bytes=payload), policy=policy)
    facts = dict(main=dict(rows=rows, payload_bytes=payload, material_bytes=body + codec,
        record_bytes=finite_spool_record_bound(bounds=bounds, policy=policy, payload_bytes=payload)))
    return spec, facts, bounds, policy


@pytest.mark.parametrize('count', [0, 1, 3])
def test_proved_full_input_and_real_clone_codec_fit_together_without_spill(count):
    spec, facts, bounds, policy = setup(count)
    grant = 8 * 1024**2
    result = finite_input_residency(spec, input_bounds=facts, bounds=bounds,
                                    memory_bytes=grant, policy=policy)
    windows = finite_spool_windows(spec, bounds=bounds, memory_bytes=grant)
    assert result == {'resident_bytes': sum(windows.values()), 'storage_bytes': 0}
    assert result['resident_bytes'] <= grant
    with pytest.raises(TypeError):
        result['resident_bytes'] = 1

    class NoWrites:
        def put(self, *args, **kwargs):
            raise AssertionError('A proved memory candidate cannot acquire storage')

    services = SimpleNamespace(bounds=replace(bounds, max_resident_bytes=
        windows['port_bytes'] + windows['codec_bytes']), store=NoWrites(), check_stop=lambda: None)
    port = _SpoolPort('main', services, 1, memory_bytes=windows['port_bytes'], allow_spill=False)
    original = []
    for i in range(count):
        value = {'id': i}
        record = Record(hashlib.sha256(str(i).encode()).hexdigest(),
            {'index': i, 'dataflow_task': {'group': 'a' * 64, 'ordinal': 0}}, None,
            value, len(_encode_payload(value, max_bytes=bounds.max_row_bytes)), i)
        original.append(record)
        port.push(record)
    assert port.retained_resident_bytes <= windows['port_bytes']
    port.finish()
    emitted = partition_records(port.records(), spec=spec, rows=count,
        services=SimpleNamespace(bounds=replace(bounds, max_resident_bytes=windows['execution_bytes']),
                                 check_stop=lambda: None))
    seen = []
    for output in emitted:
        raw = record_fragment(output, max_bytes=bounds.max_batch_bytes,
                              bounds=bounds, resident_bytes=windows['codec_bytes'])
        assert len(raw) <= finite_spool_record_bound(bounds=bounds, policy=policy,
            payload_bytes=facts['main']['payload_bytes'], block_partition=True)
        assert output.inline is original[len(seen)].inline
        seen.append(output.inline['id'])
        assert port.retained_resident_bytes <= windows['port_bytes']
    assert seen == list(range(count))


def test_complete_membership_and_original_format_proof_are_required():
    spec, facts, bounds, policy = setup()
    query = lambda value, grant=8 * 1024**2: finite_input_residency(spec,
        input_bounds=value, bounds=bounds, memory_bytes=grant, policy=policy)
    assert query(facts, 65536) is None
    assert query({'main': {**facts['main'], 'rows': 2**62}}) is None
    assert query({'main': {**facts['main'], 'record_bytes': facts['main']['payload_bytes']}}) is None
    assert query({'main': {**facts['main'], 'material_bytes': facts['main']['payload_bytes']}}) is None
    assert query({**facts, 'unproved': facts['main']}) is None
    assert query({'main': {**facts['main'], 'rows': True}}) is None


def test_algorithm_or_unknown_source_never_inherits_plain_repartition_proof():
    _, facts, bounds, policy = setup()
    for operation in (SortOp(('id',)), RepartitionOp(2, shuffle=True),
                      RepartitionOp(2, shuffle=True, keys=('id',))):
        spec = compile_kernel_spec(operation, program_ref=None, bounds=bounds)
        assert finite_input_residency(spec, input_bounds=facts, bounds=bounds,
                                      memory_bytes=8 * 1024**2, policy=policy) is None


def test_sort_floor_is_for_execution_window_not_original_total_grant():
    spec, _, bounds, _ = setup()
    floor = sort_workspace_floor(bounds)
    assert sort_windows(bounds, floor)[2].run_metadata_bytes == 4096
    with pytest.raises(DataflowError, match='run metadata'):
        sort_windows(bounds, floor - 1)
    windows = finite_spool_windows(spec, bounds=bounds, memory_bytes=2 * floor)
    assert windows['execution_bytes'] < floor
    with pytest.raises(DataflowError, match='run metadata'):
        sort_windows(bounds, windows['execution_bytes'])
