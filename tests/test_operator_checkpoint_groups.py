"""Online groups retain original semantic rows, materials and relative timers."""
from dataclasses import asdict, replace
import json

import pytest

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.contracts import state_codec
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.kernels.operator import IMAGE_MEDIA_TYPE, OperatorKernel
from demiflow.execution.kernels.operator_image_budget import operator_image_memory
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
from test_module_09_kernel_work_binding import bound_services
from test_operator_checkpoint_execution import operator_store_capability
from test_operator_checkpoint_kernel import stream
from test_operator_checkpoint_state import hold_source_after
from test_runtime_v3_k import InputPort, rec, spec


@pytest.mark.parametrize('key', ['\x01' * 1024, '\U0010ffff' * 1024])
def test_dense_group_output_proof_covers_maximum_original_descriptors(key):
    from demiflow.execution.contracts.operator_checkpoint import (
        INLINE_DESCRIPTOR_SCHEMA, decode_operator_outputs, dense_operator_output_bound,
    )
    from demiflow.execution.contracts.control_memory import json_memory
    from demiflow.execution.contracts.record_codec import raw_workspace
    from demiflow.execution.contracts.recovery_contract import document
    from test_runtime_v3_x import make_bounds
    bounds = replace(make_bounds(), max_control_bytes=16 << 20, max_state_bytes=16 << 20)
    maximum = 2**63 - 1
    route = dict(producer_unit_id='f' * 64, edge_id='e' * 128, output_port='o' * 128,
                 target_partition='p' * 128, route_epoch=maximum)
    descriptors = []
    for i in range(36):
        descriptors.append(dict(schema=INLINE_DESCRIPTOR_SCHEMA, segment_id=f'{i:064x}',
            coverage=[[maximum - 72 + 2 * i, maximum - 70 + 2 * i]], selection=[[0, 1], [2, 3]],
            route_start=maximum - 72 + 2 * i, position_range=[maximum - 3, maximum],
            material=dict(digest='d' * 64, store_id='s' * 128, key=key, size_bytes=maximum,
                          media_type='application/x-demiflow-record-frames.v1')))
    # Use the actual current frame media type, including its full literal.
    from demiflow.execution.contracts.record_codec import RECORD_FRAMES_MEDIA_TYPE
    for descriptor in descriptors:
        descriptor['material']['media_type'] = RECORD_FRAMES_MEDIA_TYPE
    value = [dict(stream=route, coverage=[[0, maximum]], segments=descriptors)]
    checked = decode_operator_outputs(value, unit_id=route['producer_unit_id'], bounds=bounds)
    proof = dense_operator_output_bound(streams=1, segments=36, ranges=72)
    raw = document(value)
    assert len(raw) <= proof.encoded_bytes
    assert json_memory(checked, maximum=bounds.max_resident_bytes) <= proof.decoded_resident_bytes
    assert 6 * raw_workspace(raw, typed=False) <= (
        6 * proof.decoded_resident_bytes + 30 * proof.encoded_bytes + 4096)


def test_group_image_restores_relative_timer_and_absorbed_inputs_without_callbacks():
    from demiflow.execution.contracts.operator_checkpoint import (
        UNIT_SCHEMA, CANDIDATE_SCHEMA, MANIFEST_SCHEMA, operator_stream_id,
    )
    svc = bound_services()
    svc.bounds = replace(svc.bounds, max_resident_bytes=128 << 20,
                         max_state_bytes=1 << 20, max_row_bytes=8192, max_batch_bytes=65536)
    clock = [100]
    svc.clock_ms = lambda: clock[0]
    declaration = spec('StreamGroupBatchesOp', dict(on=['key'], max_batch=4,
        output='items', flush_interval=1, chunk_bytes=8192, buffer_bytes=16384, max_groups=2),
        inputs=[InputPort('input', 'incremental')], state='auto_json')
    source, target = (OperatorKernel(declaration, services=svc, partition_id='p0') for _ in range(2))
    memory = operator_image_memory(declaration, occurrence_id=source._occurrence,
        partition_id='p0', bounds=svc.bounds, record_bytes=16384,
        record_memory_bytes=65536, format_capacity_bytes=1 << 20)
    assert memory is not None and memory.pending_inputs == 0
    for kernel in (source, target):
        kernel.bind_operator_inputs(state_workspace_bytes=memory.workspace_bytes)
    source.start()
    try:
        from demiflow.execution.contracts.dataflow import clone_record
        material = svc.store.put([b'original material'], max_bytes=17, media_type='application/octet-stream')
        svc.store.objects[material.digest] = svc.store.objects.pop(material.key)
        material = replace(material, key=material.digest)
        key = operator_stream_id(stream())
        rows = [{'key': 'a', 'value': (b'one', -0.0)}, {'key': 'a', 'value': (b'two', 2.0)}]
        for position, row in enumerate(rows):
            record = clone_record(rec(row, sequence=position), material_refs=(material,))
            assert list(source.push('input', record, input_token=(key, position))) == []
        assert source.pending_input_tokens() == ()
        clock[0] = 400
        raw = source.snapshot(capture_bytes=memory.image_bytes, capture_workspace=memory.workspace_bytes)
        image = state_codec.loads(raw, max_bytes=svc.bounds.max_state_bytes)
        assert image['group_remaining_ms'] == 700 and image['timer_deadline'] is None
        assert sum(map(len, image['groups'].values())) == 2
        ref = svc.store.put([raw], max_bytes=len(raw), media_type=IMAGE_MEDIA_TYPE)
        unit = dict(schema=UNIT_SCHEMA, run_id='run', action_id='action', plan_revision=1,
            occurrence_id=source._occurrence, partition_id='p0', scope_kind='partition', scope_id='p0')
        candidate = dict(schema=CANDIDATE_SCHEMA, unit=unit, version=1, expected_version=0,
            origin=dict(attempt=1, fence='fence', work_id=svc.work.work_id,
                allocation_id='worker', boot_id='boot', assignment_epoch=1))
        head = dict(schema=MANIFEST_SCHEMA, candidate=candidate,
            inputs=[dict(stream=stream(), input_port='input', represented=[[0, 2]], completed=[[0, 2]], pending=[])],
            outputs=[], state_refs={'kernel': asdict(ref)}, source_cursor=None, completion=None)
        clock[0] = 5000
        target._bind_operator_restore(ref, unit=unit, manifest=head)
        target.restore(ref)
        target.start()
        clock[0] = 5699
        assert list(target.poll()) == []
        clock[0] = 5700
        result = list(target.poll())
        assert len(result) == 1 and list(result[0].inline['items']) == rows
        assert result[0].material_refs == (material,)
        assert b''.join(svc.store.read(material, max_bytes=17)) == b'original material'
        assert target.pending_input_tokens() == () and not target.poll_ready()
        assert list(target.finish('input')) == []
    finally:
        source.close()
        target.close()


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_confirmed_pending_groups_resume_original_members_and_consumed_prefix(
        tmp_path, monkeypatch, operator_store_capability, mode, execution=None,
        default_limits=False, group_count=2, row_count=8, payload_bytes=5):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.storage.streams import read_kernel_image
    from test_operator_checkpoint_finite_kernels import forbid_cuts
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    forbidden = forbid_cuts(monkeypatch)
    pump, selected = dataflow.DataflowExecution._pump_once, []
    def interrupt(owner, **kwargs):
        result = pump(owner, **kwargs)
        node, = [node for node in owner._graph.nodes if node.kernel.kind == 'StreamGroupBatchesOp']
        assert node.program_ref is None and 'program' not in node.kernel.configuration
        occurrence = node.occurrence_id
        with owner._action.context.journal._connection() as db:
            found = db.execute("SELECT head FROM runtime_operator_checkpoints WHERE "
                "json_extract(head,'$.candidate.unit.occurrence_id')=? AND "
                "json_extract(head,'$.inputs[0].completed[0][1]')>0 AND "
                "json_extract(head,'$.completion') IS NULL", (occurrence,)).fetchone()
        if found:
            head = json.loads(found[0])
            raw = read_kernel_image(owner._store, ArtifactRef(**head['state_refs']['kernel']),
                owner._bounds, occurrence=occurrence, partition=head['candidate']['unit']['partition_id'])
            image = state_codec.loads(raw, max_bytes=owner._bounds.max_state_bytes)
            assert image['groups'] and image['group_remaining_ms'] > 0
            assert not head['inputs'][0]['pending']
            selected.append((head, image))
            raise RuntimeError('interrupt confirmed pending groups')
        return result
    release = hold_source_after(monkeypatch, group_count, max_grant_rows=group_count)
    rows = [{'key': str(i % group_count), 'id': i, 'typed': (b'x' * payload_bytes, -0.0)} for i in range(row_count)]
    def pipeline():
        return data.from_items(rows).group_batches('key', max_rows=8, flush_interval=60,
            chunk_bytes=8192, buffer_bytes=65536 if payload_bytes > 5 else 16384,
            max_groups=2 if group_count == 2 else 64).take_all(
                max_rows=row_count, max_bytes=1 << 20)
    execution = execution or ExecutionConfig(workers=1, partitions=1, worker_mode=mode)
    with pytest.raises(RuntimeError, match='interrupt confirmed pending groups'):
        with RunContext.start(tmp_path / 'run', execution=execution, limits={} if default_limits else {
                'memory_bytes': 768 << 20, 'max_scratch_bytes': 512 << 20,
                'max_state_bytes': 1 << 20, 'max_control_bytes': 24 << 20,
                'max_row_bytes': 8192, 'max_batch_bytes': 65536, 'timeout_s': 90}) as run:
            reference = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
                pipeline()
    assert selected
    release()
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    with RunContext.resume(reference, execution=execution) as resumed:
        groups = pipeline()
        assert sorted([row for group in groups for row in group['items']], key=lambda row: row['id']) == rows
        assert sorted(group['key'] for group in groups) == sorted(map(str, range(group_count)))
        with resumed.journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_commits').fetchone() == (1,)


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_default_many_group_pending_state_cold_resume(tmp_path, monkeypatch, operator_store_capability, mode):
    test_confirmed_pending_groups_resume_original_members_and_consumed_prefix(
        tmp_path, monkeypatch, operator_store_capability, mode=mode,
        default_limits=True, group_count=12, row_count=36)


def test_group_image_is_not_limited_to_one_record_codec_window(tmp_path, monkeypatch, operator_store_capability):
    test_confirmed_pending_groups_resume_original_members_and_consumed_prefix(
        tmp_path, monkeypatch, operator_store_capability, mode='process',
        group_count=12, row_count=36, payload_bytes=512)


@pytest.mark.parametrize('collection_bytes', [4096, 1 << 20])
@pytest.mark.parametrize('protocol', ['old', 'independent'])
def test_default_group_execution_preserves_pressure_eviction_and_typed_rows(
        tmp_path, monkeypatch, operator_store_capability, collection_bytes, protocol):
    from demiflow.execution.action_driver import dataflow
    from test_operator_checkpoint_finite_kernels import forbid_cuts
    if protocol == 'independent':
        monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
        forbid_cuts(monkeypatch)
    else:
        from _checkpoint_protocol_fixtures import select_legacy_checkpoint
        select_legacy_checkpoint(monkeypatch)
    rows = [{'key': str(i % 4), 'id': i, 'value': b'x' * 600} for i in range(20)]
    def execute():
        return data.from_items(rows).group_batches('key', max_rows=8, flush_interval=30,
            chunk_bytes=2048, buffer_bytes=4096, max_groups=2).take_all(max_rows=20, max_bytes=collection_bytes)
    run = RunContext.start(tmp_path / 'run', execution=ExecutionConfig(workers=1, partitions=1))
    if collection_bytes == 4096:
        with pytest.raises(DataflowError, match='collected bytes exceed'):
            with run:
                execute()
        assert run._lease is None  # No traceback-owned native view may obstruct actual close.
        return
    with run:
        groups = execute()
    assert sorted([row for group in groups for row in group['items']], key=lambda row: row['id']) == rows


def test_default_many_group_eof_drains_through_one_row_output_windows(
        tmp_path, monkeypatch, operator_store_capability):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.worker import operator_plan
    from test_operator_checkpoint_finite_kernels import forbid_cuts
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    forbid_cuts(monkeypatch)
    query = operator_plan.operator_checkpoint_limits
    monkeypatch.setattr(operator_plan, 'operator_checkpoint_limits',
        lambda *args, **kwargs: query(*args, **{**kwargs, 'output_rows': 1}))
    rows = [{'key': str(i % 12), 'id': i} for i in range(36)]
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(workers=1, partitions=1)):
        groups = data.from_items(rows).group_batches('key', flush_interval=30).take_all(
            max_rows=36, max_bytes=1 << 20)
    assert len(groups) == 12
    assert sorted([row for group in groups for row in group['items']], key=lambda row: row['id']) == rows


def test_pending_group_keeps_download_material_reachable_and_resumes_without_refetch(
        tmp_path, monkeypatch, operator_store_capability):
    import hashlib
    import threading
    import uuid
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from demiflow.collect import FetchPolicy, HttpSource
    from demiflow.objects import ObjectRef
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.storage.gc import _Trace
    from demiflow.execution.storage.streams import read_kernel_image
    from test_operator_checkpoint_finite_kernels import forbid_cuts

    calls = {}
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            body = uuid.uuid4().bytes
            calls.setdefault(self.path, []).append(body)
            self.send_response(200)
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        def log_message(self, *args):
            pass
    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    forbidden = forbid_cuts(monkeypatch)
    release = hold_source_after(monkeypatch, 2, max_grant_rows=2)
    pump, selected = dataflow.DataflowExecution._pump_once, []
    def interrupt(owner, **kwargs):
        result = pump(owner, **kwargs)
        node, = [node for node in owner._graph.nodes if node.kernel.kind == 'StreamGroupBatchesOp']
        with owner._action.context.journal._connection() as db:
            found = db.execute("SELECT head FROM runtime_operator_checkpoints WHERE "
                "json_extract(head,'$.candidate.unit.occurrence_id')=? AND "
                "json_extract(head,'$.inputs[0].completed[0][1]')>0 AND "
                "json_extract(head,'$.completion') IS NULL", (node.occurrence_id,)).fetchone()
        if found:
            head = json.loads(found[0])
            raw = read_kernel_image(owner._store, ArtifactRef(**head['state_refs']['kernel']),
                owner._bounds, occurrence=node.occurrence_id, partition=head['candidate']['unit']['partition_id'])
            image = state_codec.loads(raw, max_bytes=owner._bounds.max_state_bytes)
            materials = [ref for members in image['group_materials'].values() for refs in members for ref in refs]
            assert image['groups'] and materials
            reachable = _Trace(owner._action.context.journal, owner._bounds).walk()
            assert all((ref.store_id, ref.digest) in reachable for ref in materials)
            selected.append(head)
            raise RuntimeError('interrupt confirmed grouped materials')
        return result
    policy = FetchPolicy(max_object_bytes=1024, max_receipt_bytes=4096, http=HttpSource(allow_private=True))
    def pipeline():
        return data.from_items([dict(key='a', id=i, request=f'http://127.0.0.1:{server.server_port}/{i}')
            for i in range(3)]).map_fetch(policy=policy, layout='reference', max_bytes=1024,
                concurrency=1).group_batches('key', max_rows=8, flush_interval=60,
                    chunk_bytes=65536, buffer_bytes=131072, max_groups=2).take_all(max_rows=3, max_bytes=1 << 20)
    execution = ExecutionConfig(workers=1, partitions=1, worker_mode='process')
    try:
        with pytest.raises(RuntimeError, match='interrupt confirmed grouped materials'):
            with RunContext.start(tmp_path / 'run', execution=execution, limits={
                    'memory_bytes':1536 << 20, 'max_scratch_bytes':512 << 20, 'max_state_bytes':1 << 20,
                    'max_control_bytes':16 << 20, 'max_row_bytes':65536, 'max_batch_bytes':131072,
                    'max_requests':4, 'timeout_s':90}) as run:
                reference = run.ref
                with monkeypatch.context() as patch:
                    patch.setattr(dataflow.DataflowExecution, '_pump_once', interrupt)
                    pipeline()
        assert selected and run._lease is None
        release()
        monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
        with RunContext.resume(reference, execution=execution) as resumed:
            groups = pipeline()
            rows = [row for group in groups for row in group['items']]
            assert sorted(row['id'] for row in rows) == [0, 1, 2]
            for row in rows:
                expected, = calls['/' + str(row['id'])]
                ref = ObjectRef(**row['result']['raw_ref'])
                assert ref.read(max_bytes=1024) == expected
                assert ref.sha256 == hashlib.sha256(expected).hexdigest()
            assert resumed.journal.budget_consumed('requests') == 3
        assert len(calls) == 3 and all(len(values) == 1 for values in calls.values())
    finally:
        release()
        server.shutdown()
        server.server_close()
        thread.join()
