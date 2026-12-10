"""Unified writes preserve original rows and publish only selected target members."""
from demiflow.execution import ExecutionConfig
from pathlib import Path

import lance
import pyarrow as pa
import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.lance.model import LanceWriteSpec
from test_graph_custom_write import Callback


SCHEMA = pa.schema([('id', pa.int64())])


def even(row):
    return row['id'] % 2 == 0


def never(row):
    return False


class Alternating:
    def __init__(self):
        self.calls = 0

    def __call__(self, row):
        self.calls += 1
        return self.calls % 2 == 1


@pytest.mark.parametrize('scope', ['batch', 'whole'])
@pytest.mark.parametrize('worker_mode', ['thread', 'process'])
def test_selected_rows_write_but_all_original_rows_continue(tmp_path, scope, worker_mode):
    path = str(tmp_path / 'target.lance')
    rows = [{'id': i, 'keep': i % 2 == 0} for i in range(4)]
    target = LanceWriteSpec(path, mode='create', schema=SCHEMA, commit_scope=scope)
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(workers=2, worker_mode=worker_mode, batch_rows=1)):
        result = data.from_items(rows).write(target, mode='create',
            when=even, output_ref='snapshot').take_all(max_rows=4, max_bytes=65536)
    assert [{k: v for k, v in row.items() if k != 'snapshot'} for row in result] == rows
    assert all(('snapshot' in row) is even(row) for row in result)
    assert [result[index]['snapshot']['version'] for index in (0, 2)] == ([1, 2] if scope == 'batch' else [1, 1])
    assert lance.dataset(path).to_table().to_pylist() == [{'id': 0}, {'id': 2}]
    assert lance.dataset(path).version == (2 if scope == 'batch' else 1)


@pytest.mark.parametrize('scope', ['batch', 'whole'])
def test_zero_selection_keeps_rows_but_true_eoi_creates_required_empty_target(tmp_path, scope, monkeypatch):
    target = LanceWriteSpec(str(tmp_path / 'absent.lance'), mode='create', schema=SCHEMA, commit_scope=scope)
    from demiflow.execution.outputs.write_batches import GraphWriteBatches
    original_request = GraphWriteBatches.request
    zero_batches = []
    def request(writer, command, body, manifest):
        result = original_request(writer, command, body, manifest)
        batch = writer._input(body, manifest)
        if not batch['finish']:
            assert not Path(target.uri).exists()
            zero_batches.append(batch['selected'])
        return result
    monkeypatch.setattr(GraphWriteBatches, 'request', request)
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(workers=2, worker_mode='thread', batch_rows=1)) as run:
        rows = data.range(3).write(target, mode='create',
            when=never, output_ref='snapshot').take_all(max_rows=3, max_bytes=65536)
        assert rows == [{'id': i} for i in range(3)]
        assert lance.dataset(target.uri).count_rows() == 0
        assert lance.dataset(target.uri).version == 1
        with run.journal._connection() as db:
            scopes = [row[0] for row in db.execute('SELECT scope_id FROM runtime_commit_scopes')]
        facts = [run.journal.latest_execution_commit(scope) for scope in scopes]
        assert all(fact['status'] == 'acked' for fact in facts)
        if scope == 'batch':
            assert zero_batches == [[], [], []]
            assert sum(receipt['data']['native'] is not None for fact in facts
                       for receipt in fact['receipts'].values()) == 1


@pytest.mark.parametrize('scope', ['batch', 'whole'])
@pytest.mark.parametrize('worker_mode', ['thread', 'process'])
def test_mutable_predicate_confirmed_recovery_keeps_exact_selection(tmp_path, scope, worker_mode, *, execution=None):
    path = str(tmp_path / 'selected.lance')
    target = LanceWriteSpec(path, mode='create', schema=SCHEMA, commit_scope=scope)
    config = execution or ExecutionConfig(workers=2, worker_mode=worker_mode, batch_rows=1)
    def execute():
        return data.range(5).write(target, mode='create',
            when=Alternating(), output_ref='snapshot').take_all(max_rows=5, max_bytes=65536)
    with pytest.raises(RuntimeError, match='later'):
        with RunContext.start(tmp_path / 'run', execution=config) as run:
            reference = run.ref
            before = execute()
            raise RuntimeError('later')
    with RunContext.resume(reference, execution=config):
        after = execute()
    assert before == after
    assert lance.dataset(path).to_table().to_pylist() == [{'id': 0}, {'id': 2}, {'id': 4}]
    assert lance.dataset(path).version == (3 if scope == 'batch' else 1)


def test_mutable_whole_image_keeps_complete_borrowed_metadata_floor(tmp_path):
    from demiflow.execution.pipeline.managed_native import capture_pipeline
    from demiflow.execution.kernels.operator_image_budget import finite_operator_image_memory
    target = LanceWriteSpec(str(tmp_path / 'untouched.lance'), mode='create', schema=SCHEMA)
    captured = capture_pipeline(lambda: data.range(5).write(target, mode='create',
        when=Alternating()).run(), {})
    node, = [node for node in captured.compiled.graph.nodes if node.kernel.kind == 'WriteOp']
    proof = finite_operator_image_memory(node.kernel, occurrence_id=node.occurrence_id,
        partition_id='part-0', bounds=captured.bounds, record_bytes=1024,
        record_memory_bytes=4096, input_rows=0, borrowed_ports={'main': 32},
        format_capacity_bytes=4096, borrowed_metadata_proof=True)
    assert proof is not None
    # Thirty-two original finite descriptors cannot be reduced to the tiny
    # predicate codec trial. The actual bounded image owns both components.
    assert 4096 < proof.image_bytes <= captured.bounds.max_state_bytes
    assert 4096 < proof.workspace_bytes <= captured.bounds.max_resident_bytes
    assert not Path(target.uri).exists()


def test_custom_callback_selection_uses_same_whole_barrier(tmp_path):
    path = tmp_path / 'callback.jsonl'
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(workers=2, worker_mode='thread')):
        assert data.range(4).write(Callback(path), mode='append', when=even).take_all(max_rows=4, max_bytes=65536) == [
            {'id': i} for i in range(4)]
    import json
    assert [json.loads(line) for line in path.read_text().splitlines()] == [{'id': 0}, {'id': 2}]


@pytest.mark.parametrize('scope', ['batch', 'whole'])
def test_reference_collision_refuses_before_publication(tmp_path, scope):
    target = LanceWriteSpec(str(tmp_path / 'untouched.lance'), mode='create', schema=SCHEMA, commit_scope=scope)
    with pytest.raises(DataflowError, match='overwrite'), RunContext.start(tmp_path / 'run', execution=ExecutionConfig(workers=2, worker_mode='thread')):
        data.from_items([{'id': 1, 'snapshot': None}]).write(target, mode='create',
            output_ref='snapshot').run()
    assert not Path(target.uri).exists()


class CountedSelection:
    def __init__(self, trace):
        self.trace, self.calls = str(trace), 0

    def __call__(self, row):
        self.calls += 1
        with open(self.trace, 'a') as stream:
            stream.write('selected\n')
        return self.calls <= 20


@pytest.mark.parametrize('corrupt_bits', [False, True])
def test_whole_partial_output_cut_retains_selection_and_does_not_reinvoke_when(tmp_path, monkeypatch, corrupt_bits):
    from _checkpoint_protocol_fixtures import select_legacy_checkpoint
    select_legacy_checkpoint(monkeypatch)
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.contracts import state_codec
    from demiflow.execution.outputs.write_projection import read_selection
    from demiflow.execution.storage.gc import material_closure_members
    from demiflow.execution.worker.dataflow_graph_runner import WorkerGraphRunner
    original_event = DataflowExecution._handle_event
    original_commit = DataflowCheckpointCoordinator.commit
    original_advance = WorkerGraphRunner._advance_input_completions
    released = set()
    trace = tmp_path / 'when.calls'
    target = LanceWriteSpec(str(tmp_path / 'whole.lance'), mode='create', schema=SCHEMA)
    seen, boundary = [], {}
    count = 128

    class Interrupted(Exception):
        pass

    def execute():
        return data.range(count).write(target, mode='create', when=CountedSelection(trace),
            output_ref='snapshot').take_all(max_rows=count, max_bytes=1 << 20)

    def event(execution, event):
        result = original_event(execution, event)
        if event.kind == 'terminal' and execution._terminal_seen >= 5 and not seen:
            seen.append(execution._terminal_seen)
            execution.request_checkpoint()
        return result

    def partial_output(runner, **kwargs):
        # Hold the actual writer at a safe point until the asynchronous
        # checkpoint captures it. The control thread remains free to capture;
        # every record, saved material and ACK still uses the real runtime.
        cursors = [kernel._finish_cursor for kernel in runner.e._kernels.values()
                   if kernel.spec.kind == 'WriteOp' and kernel._finish_cursor is not None]
        if cursors and 16 <= cursors[0].get('emitted', 0) < count and id(runner) not in released:
            if runner.e._checkpoint_handle is not None:
                released.add(id(runner))
            else:
                runner._flush_delivery_blocks(reason='pause')
                return 0
        return original_advance(runner, **kwargs)

    def committed(coordinator, *args, **kwargs):
        image = original_commit(coordinator, *args, **kwargs)
        for contribution in image.contributions:
            for ref in contribution.operator_states.values():
                if ref.media_type != 'application/x-demiflow-kernel-image-v3':
                    continue
                state = state_codec.loads(b''.join(coordinator._store.read(ref, max_bytes=ref.size_bytes)),
                    max_bytes=coordinator._physical.bounds.max_state_bytes)
                cursor = state.get('finish_cursor')
                if state.get('kind') != 'WriteOp' or not cursor or not cursor['emitted']:
                    continue
                selection = cursor['selection']
                value, source, bits = read_selection(selection, store=coordinator._store,
                    bounds=coordinator._physical.bounds)
                closure = material_closure_members(coordinator._action.context,
                    coordinator._physical.bounds, (selection,))
                assert all(item in closure for item in (selection, source, bits))
                assert value['rows'] == count and value['selected'] == 20
                assert not image.cut.final and 0 < cursor['emitted'] < count
                boundary.update(emitted=cursor['emitted'], bits=bits,
                    path=coordinator._store._object_path(bits), commit=image.commit_id)
                raise Interrupted('write output cut confirmed')
        return image

    with monkeypatch.context() as patch:
        patch.setattr(DataflowExecution, '_handle_event', event)
        patch.setattr(DataflowCheckpointCoordinator, 'commit', committed)
        patch.setattr(WorkerGraphRunner, '_advance_input_completions', partial_output)
        with pytest.raises(Interrupted, match='write output cut confirmed'):
            with RunContext.start(tmp_path / 'run', limits={'checkpoint_rows': 64,
                    'checkpoint_interval_ms': 60000, 'timeout_s': 90,
                    'max_row_bytes': 64 * 1024, 'max_batch_bytes': 256 * 1024}, execution=ExecutionConfig(workers=4, worker_mode='thread', batch_rows=1)) as run:
                reference = run.ref
                execute()
    assert trace.read_text().count('\n') == count
    if corrupt_bits:
        boundary['path'].unlink()
        with pytest.raises(Exception, match='ARTIFACT|artifact|material|missing|absent'):
            with RunContext.resume(reference, execution=ExecutionConfig(workers=4, worker_mode='thread', batch_rows=1)):
                execute()
    else:
        with RunContext.resume(reference, execution=ExecutionConfig(workers=4, worker_mode='thread', batch_rows=1)):
            rows = execute()
        assert [row['id'] for row in rows] == list(range(count))
        assert sum('snapshot' in row for row in rows) == 20
    assert trace.read_text().count('\n') == count
    assert lance.dataset(target.uri).version == 1


def test_whole_first_publication_rejects_incomplete_or_unconfirmed_producer_image(tmp_path, monkeypatch):
    from _checkpoint_protocol_fixtures import select_legacy_checkpoint
    select_legacy_checkpoint(monkeypatch)
    from types import SimpleNamespace
    from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
    from demiflow.execution.outputs.write_operator import GraphWriteService
    original = GraphWriteService.request
    checked = []
    target = LanceWriteSpec(str(tmp_path / 'all-producers.lance'), mode='create', schema=SCHEMA)

    def request(service, command, record, **kwargs):
        node, stage, spec, producer_stage = service._targets[command.node_id]
        checkpoint = service.execution._checkpoint
        image = checkpoint._last_image
        assert image is not None and spec.producer_partitions
        corruptions = []
        for producer in spec.producer_partitions:
            work = compute_whole_work_id(service.action.action_id,
                service.execution._physical.plan_revision, producer_stage, producer)
            assert work in image.completed_work
            incomplete = {key: value for key, value in image.completed_work.items() if key != work}
            corruptions.append(SimpleNamespace(commit_id=image.commit_id, cut=image.cut,
                                               completed_work=incomplete))
        corruptions.extend((
            SimpleNamespace(commit_id='f' * 64, cut=image.cut, completed_work=image.completed_work),
            SimpleNamespace(commit_id=image.commit_id, cut=SimpleNamespace(plan_revision=image.cut.plan_revision + 1),
                            completed_work=image.completed_work),
        ))
        prior_residency = checkpoint.residency
        checkpoint.residency = {}
        try:
            for invalid in corruptions:
                checkpoint._last_image = invalid
                with pytest.raises(DataflowError, match='ACKed complete finite handoff'):
                    original(service, command, record, **kwargs)
                assert not Path(target.uri).exists()
                checked.append(invalid)
        finally:
            checkpoint._last_image, checkpoint.residency = image, prior_residency
        return original(service, command, record, **kwargs)

    monkeypatch.setattr(GraphWriteService, 'request', request)
    with RunContext.start(tmp_path / 'run', limits={'max_row_bytes': 64 * 1024,
            'max_batch_bytes': 256 * 1024}, execution=ExecutionConfig(workers=4, worker_mode='thread')):
        rows = data.range(4).repartition(2).write(target, mode='create').take_all(max_rows=4, max_bytes=65536)
    assert checked and sorted(row['id'] for row in rows) == list(range(4))
    assert lance.dataset(target.uri).count_rows() == 4
