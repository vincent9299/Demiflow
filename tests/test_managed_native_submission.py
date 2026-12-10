"""Native host admission exercises the real compiler, commit and SDK metadata."""
import pytest
import pyarrow as pa
from demiflow import data
from demiflow.lance.model import LanceWriteSpec
from demiflow.execution.host.control import NativeExecution, RunContext, DEFAULT_LIMITS
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.host.inspection import capture_managed_pipeline, native_submission_view


def flow(*, target, stage):
    if not (target != stage):
        raise ValueError('Targets must differ')
    schema = pa.schema([('x', pa.int64())])
    result = data.from_items([{'x': 1}, {'x': 2}]).write(
        LanceWriteSpec(stage, schema=schema, mode='create', commit_scope='batch'), mode='create').write(LanceWriteSpec(target, schema=schema, mode='create'), mode='create').run()
    if not (result.committed_output_rows == 2):
        raise ValueError('Keep all rows')
    return result


def execute_capture(tmp_path, capture, flow, args, *, targets=None):
    events = []
    view = native_submission_view(capture)
    execution = ExecutionConfig(workers=4, worker_mode='thread', partitions=1,
        batch_rows=DEFAULT_LIMITS['batch_rows'], block_size=DEFAULT_LIMITS['batch_rows'],
        memory_bytes=DEFAULT_LIMITS['memory_bytes'])
    with RunContext.start(tmp_path / 'run', limits=DEFAULT_LIMITS, execution=execution) as session:
        context = NativeExecution(contract=capture.submission,
            **{k: view[k] for k in ('nodes', 'edges', 'actions', 'operators')},
            source_root=tmp_path, resource_root=tmp_path, limits=DEFAULT_LIMITS,
            record=lambda *v: events.append(v), check_stop=lambda: None, targets=targets,
            report_digest='a' * 64)
        with context.bind_context():
            result = flow(**args)
        metadata = session.default_executor._last_metadata
    return result, events, metadata


def test_native_capture_and_execute_same_contract(tmp_path):
    import lance
    args = dict(target=str(tmp_path / 'out.lance'), stage=str(tmp_path / 'stage.lance'))
    capture = capture_managed_pipeline(flow, args, limits=DEFAULT_LIMITS)
    assert not (tmp_path / 'out.lance').exists()
    assert len(capture.submission['outputs']) == 2
    result, events, metadata = execute_capture(tmp_path, capture, flow, args)
    assert result.completion == 'source_exhausted' and result.committed_output_rows == 2
    assert set(result.write_receipts) == {output['occurrence_id'] for output in capture.submission['outputs']}
    assert any(v[1] == 'consumed' for v in events)
    assert metadata.diagnostics['dag_id'] and metadata.diagnostics['engine'] == 'dataflow_v3'
    assert lance.dataset(args['stage']).version == 1
    assert lance.dataset(args['target']).version == 1


@pytest.mark.parametrize('rows', [0, 3])
def test_native_capture_no_output_keeps_one_sdk_metadata_delivery(tmp_path, monkeypatch, rows):
    from demiflow.execution.executors import dataflow_api
    from demiflow.data.stats import ExecutionMetadata
    delivered = []
    retain = dataflow_api._retain_observation
    def observed(executor, metadata):
        delivered.append(metadata)
        return retain(executor, metadata)
    monkeypatch.setattr(dataflow_api, '_retain_observation', observed)
    def flow():
        return data.range(rows).run()
    capture = capture_managed_pipeline(flow, {}, limits=DEFAULT_LIMITS)
    assert capture.submission['outputs'] == []
    result, events, metadata = execute_capture(tmp_path, capture, flow, {})
    assert result.completion == 'source_exhausted' and result.committed_output_rows == rows
    assert len(delivered) == 1 and type(delivered[0]) is ExecutionMetadata
    assert delivered[0].rows_output == rows
    assert metadata.diagnostics['dag_id'] and metadata.rows_output == rows
    assert any(event[1:] == ('consumed', {'rows': rows, 'completion': 'source_exhausted'})
               for event in events)


@pytest.mark.parametrize('kind', ['file', 'lance'])
def test_prepared_host_baseline_cannot_be_replaced_before_business(tmp_path, kind):
    import lance
    from demiflow.execution.host.inspection import prepare_write_target
    uri = str(tmp_path / 'output')
    if kind == 'file':
        (tmp_path / 'output').write_text('{"x":9}\n')
        target = data.FileWriteTarget('json', uri)
    else:
        lance.write_dataset(pa.table({'x': [9]}), uri)
        target = LanceWriteSpec(uri, mode='overwrite')
    calls = []
    def business(row):
        calls.append(row)
        return row
    def flow():
        return data.range(2).map(business).write(target, mode='overwrite').run()
    capture = capture_managed_pipeline(flow, {}, limits=DEFAULT_LIMITS)
    output, = capture.submission['outputs']
    targets = {uri: prepare_write_target(output)}
    if kind == 'file':
        (tmp_path / 'output').write_text('{"x":99}\n')
    else:
        lance.write_dataset(pa.table({'x': [99]}), uri, mode='overwrite')
    with pytest.raises(Exception, match='changed since host preparation'):
        execute_capture(tmp_path, capture, flow, {}, targets=targets)
    assert calls == []


@pytest.mark.parametrize('inherited', [True, False])
def test_native_forwarding_preserves_actual_sdk_declarations(monkeypatch, inherited):
    from demiflow.execution.executors import dataflow_api
    from demiflow.execution.scheduler import native_limits as action_limits
    from demiflow.execution.host.inspection import capture_pipeline
    calls = []
    original = action_limits.resolve_runtime_policy

    def observe(options, limits, *, provider, explicit_limits=()):
        calls.append(set(explicit_limits))
        return original(options, limits, provider=provider, explicit_limits=explicit_limits)

    monkeypatch.setattr(action_limits, 'resolve_runtime_policy', observe)
    native = {'max_row_bytes': DEFAULT_LIMITS['max_row_bytes'], 'batch_rows': 8}

    def construct():
        return data.range(1).take_all(max_rows=1_000_000, max_bytes=1024**3)

    if inherited:
        captured = capture_managed_pipeline(construct, {}, limits=DEFAULT_LIMITS,
            explicit_limits=[], inherited_native_resources=native)
    else:
        captured = capture_pipeline(construct, {}, limits=DEFAULT_LIMITS, explicit_limits=[],
            execution=ExecutionConfig(worker_mode='thread', native_resources=native))
    assert calls == [set() if inherited else set(native)]
    assert captured.policy.native_limits['batch_rows'] == 8
    assert captured.bounds.max_row_bytes <= native['max_row_bytes']
