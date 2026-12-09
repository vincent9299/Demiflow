"""Local heads on real sealed plans, original SQLite, typed files and pins."""
from copy import deepcopy
from dataclasses import asdict
import time

import pytest

from demiflow import data
from demiflow.execution.checkpoint.operator_validation import validate_saved_operator_manifest
from demiflow.execution.contracts.dataflow import ArtifactRef, PartitionWork, WorkerLease, thaw_json
from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.operator_checkpoint import (
    UNIT_SCHEMA, CANDIDATE_SCHEMA, MANIFEST_SCHEMA, MANIFEST_MEDIA, SEGMENT_SCHEMA, SEGMENT_MEDIA,
    encode_operator_manifest, operator_unit_id, operator_candidate_id, operator_segment_id,
    operator_manifest_roots, operator_segment_roots,
)
from demiflow.execution.contracts.record_codec import encode_frame, RECORD_FRAMES_MEDIA_TYPE
from demiflow.execution.contracts.recovery_contract import document, identity
from demiflow.execution.journal.operator_checkpoints import OperatorCheckpointJournal, roots
from demiflow.execution.storage.gc import journal_material_closure_members
from demiflow.execution.storage.segments import SegmentForest
from test_checkpoint_plan_storage import pure, root_for
from _operator_ledger_fixture import prepared
from test_runtime_v3_d import make_record


def participants(execution, *, declare_only=False, occurrence_keys=False):
    """Register actual driver work authority without launching business code."""
    ledger = OperatorCheckpointJournal(execution._action.context.journal,
        execution._action.context.fence, execution._action.action_id)
    ledger.activate()
    service = execution._services.journal_service
    physical = execution._physical
    result, bindings = {}, {}
    for node in execution._graph.nodes:
        stage = ledger.stages[node.occurrence_id]
        if stage.stage_id not in bindings:
            partition = stage.partitions[0]
            split_ids = tuple(split.split_id for source in stage.occurrences
                for index, split in enumerate(s for s in physical.splits if s.source_id == source)
                if stage.partitions[index % len(stage.partitions)] == partition)
            work = PartitionWork('demiflow.partition_work.v1',
                compute_whole_work_id(ledger.action_id, physical.plan_revision, stage.stage_id, partition),
                stage.stage_id, partition, split_ids, ())
            allocation = 'worker-' + str(len(bindings))
            grant = ArtifactRef('a'*64, 1, execution._store.store_id, 'a'*64, 'application/octet-stream')
            lease = WorkerLease(allocation, 'boot', stage.stage_id, stage.partitions, 'host', 'endpoint', grant,
                                int(time.time()*1000) + 60000)
            service.register_worker(lease, stage.occurrences, work=work, assignment_epoch=1)
            bindings[stage.stage_id] = (work, lease)
        work, lease = bindings[stage.stage_id]
        unit = dict(schema=UNIT_SCHEMA, run_id=ledger.run['run_id'], action_id=ledger.action_id,
            plan_revision=physical.plan_revision, occurrence_id=node.occurrence_id,
            partition_id=work.partition_id, scope_kind='source' if node.kind == 'source' else 'partition',
            scope_id=next(split.split_id for split in physical.splits if split.source_id == node.occurrence_id)
                if node.kind == 'source' else work.partition_id)
        candidate = dict(schema=CANDIDATE_SCHEMA, unit=unit, version=1, expected_version=0,
            origin=dict(attempt=execution._action.context.attempt, fence=ledger.fence,
                work_id=work.work_id, allocation_id=lease.allocation_id, boot_id=lease.boot_id, assignment_epoch=1))
        if declare_only:
            ledger.declare(unit, origin=candidate['origin'], work=work)
        else:
            ledger.register(candidate, work=work)
        result[node.occurrence_id if occurrence_keys else node.kind] = (candidate, work)
    return ledger, result


def saved_value(candidate, *, inputs=(), outputs=(), cursor=None, states=None):
    return dict(schema=MANIFEST_SCHEMA, candidate=deepcopy(candidate), inputs=list(inputs), outputs=list(outputs),
        state_refs={} if states is None else states, source_cursor=cursor, completion=None)


def output(execution, candidate, positions, *, payload=lambda position: {'original': position}):
    ledger_unit = candidate['unit']
    edge = next(edge for edge in execution._graph.edges if edge.producer == ledger_unit['occurrence_id'])
    target = next(s for s in execution._physical.stages if edge.consumer in s.occurrences).partitions[0]
    exchange = next((e for e in execution._physical.exchanges if e.edge_id == edge.edge_id), None)
    bounds, store = execution._bounds, execution._store
    unit_id = operator_unit_id(ledger_unit, bounds=bounds)
    forest = SegmentForest(store, bounds)
    raw = b''.join(encode_frame(make_record(position, payload(position), bounds), bounds) for position in positions)
    leaf = store.put(iter((raw,)), max_bytes=len(raw), media_type=RECORD_FRAMES_MEDIA_TYPE)
    forest.append(leaf, rows=len(positions))
    record_ref = forest.seal()
    body = dict(schema=SEGMENT_SCHEMA, producer_unit_id=unit_id, output_port=edge.output_port,
                positions=list(positions), records_ref=asdict(record_ref))
    raw = document(body)
    segment = store.put(iter((raw,)), max_bytes=len(raw), media_type=SEGMENT_MEDIA)
    stream = dict(producer_unit_id=unit_id, edge_id=edge.edge_id, output_port=edge.output_port,
                  target_partition=target, route_epoch=0 if exchange is None else exchange.route_epoch)
    from demiflow.execution.contracts.operator_checkpoint import merge_operator_ranges
    coverage = thaw_json(merge_operator_ranges([[p, p+1] for p in positions], bounds=bounds))
    descriptor = dict(segment_id=operator_segment_id(body, bounds=bounds), coverage=coverage,
                      selection=[[0, len(positions)]], material=asdict(segment))
    return dict(stream=stream, coverage=coverage, segments=[descriptor]), edge.input_port, body, leaf


def persist(execution, ledger, value):
    from demiflow.execution.contracts.operator_checkpoint import operator_manifest_media
    bounds, store = execution._bounds, execution._store
    raw = encode_operator_manifest(value, bounds=bounds)
    ref = store.put(iter((raw,)), max_bytes=len(raw), media_type=operator_manifest_media(value))
    verified = validate_saved_operator_manifest(ref, store=store, bounds=bounds)
    candidate_id = operator_candidate_id(value['candidate'], bounds=bounds)
    references = {document(asdict(ref)).decode(): ref}
    for output in value['outputs']:
        for part in output['segments']:
            reference = ArtifactRef(**part['material'])
            references[document(asdict(reference)).decode()] = reference
    closures = {}
    for raw, reference in references.items():
        operation = identity(['test-original-save', candidate_id, raw])
        ledger.journal.retain_artifact_closure(ledger.fence, reference, owner=candidate_id,
                                             operation_id=operation, bounds=bounds)
        closures[raw] = operation
    ledger.saved(verified, reference=ref, closures=closures)
    return candidate_id, ref, closures


def cursor(candidate, end):
    return dict(split_id=candidate['unit']['scope_id'], offset={'position': end}, next_sequence=end,
                end_of_input=False, lease_ref=None, pending_refs=[])


def test_original_storage_view_reuses_seal_but_checks_live_ownership(tmp_path, monkeypatch):
    from demiflow.execution.seal import sealed_plans
    from demiflow.errors import ExecutionConflict
    with prepared(tmp_path, data.range(3)) as (execution, _):
        journal = execution._action.context.journal
        ledger = OperatorCheckpointJournal(journal, execution._fence(), execution._action.action_id)
        def forbidden(*args, **kwargs):
            raise AssertionError('Storage refill reloaded the complete immutable plan')
        with monkeypatch.context() as patch:
            patch.setattr(sealed_plans, 'load_execution_plan', forbidden)
            key = ledger.reserve_storage()
            assert ledger.reserve_storage() == key
            assert ledger.ensure_storage_capacity()
            fence = ledger.fence
            ledger.fence = 'wrong-owner'
            try:
                with pytest.raises(ExecutionConflict):
                    ledger.ensure_storage_capacity()
            finally:
                ledger.fence = fence
            marker = ledger.action_id + '-dataflow-sealed'
            with journal.execution_guard(ledger.fence) as db:
                original = db.execute('SELECT document FROM runtime_sources WHERE action_id=?', (marker,)).fetchone()[0]
                db.execute('UPDATE runtime_sources SET document=? WHERE action_id=?', ('{}', marker))
            try:
                with pytest.raises(DataflowError, match='sealed facts'):
                    ledger.ensure_storage_capacity()
            finally:
                with journal.execution_guard(ledger.fence) as db:
                    db.execute('UPDATE runtime_sources SET document=? WHERE action_id=?', (original, marker))


def test_local_heads_wait_only_for_actual_inputs_and_keep_original_material(tmp_path):
    with prepared(tmp_path, data.range(8).map(pure, concurrency=1, node_concurrency=1)) as (execution, _):
        ledger, members = participants(execution)
        a, _ = members['source']; b, _ = members['transform']; independent, _ = members['terminal']
        emitted, port, body, leaf = output(execution, a, [0, 1])
        incoming = dict(stream=emitted['stream'], input_port=port, represented=[[0, 2]],
                        completed=[[0, 1]], pending=[[1, 2]])
        # Saved pending input also depends on the original upstream answer.
        bid, _, _ = persist(execution, ledger, saved_value(b, inputs=[incoming]))
        assert not ledger.confirm(bid)
        iid, _, _ = persist(execution, ledger, saved_value(independent))
        assert ledger.confirm(iid)
        aid, aref, _ = persist(execution, ledger, saved_value(a, outputs=[emitted], cursor=cursor(a, 2)))
        assert not ledger.publication_input_ready(emitted['stream'], start=0, end=2)
        assert ledger.confirm(aid) and ledger.confirm(aid)
        assert ledger.publication_input_ready(emitted['stream'], start=0, end=2)
        assert not ledger.publication_input_ready(emitted['stream'], start=1, end=3)
        assert not ledger.publication_input_ready(emitted['stream'], finished=True)
        assert not ledger.publication_input_ready({**emitted['stream'], 'route_epoch': 1}, start=0, end=2)
        assert ledger.confirm(bid)
        before = ledger.journal.execution_commits(ledger.action_id)
        assert not before  # Local heads do not consume the action commit sequence.
        assert len(list(roots(ledger.journal, max_document_bytes=execution._bounds.max_control_bytes))) == 4
        ledger.finish(aid); ledger.finish(bid); ledger.finish(iid)
        assert ledger.confirm(aid) and ledger.confirm(bid)  # Replies may be retried after cleanup.
        assert ledger.head(operator_unit_id(b['unit'], bounds=execution._bounds))['inputs'][0]['pending'] == ((1, 2),)
        # The manifest itself strongly owns only its state. The output index
        # independently holds originals until consumers can retire them.
        assert operator_manifest_roots(saved_value(a, outputs=[emitted], cursor=cursor(a, 2)), bounds=execution._bounds) == ()
        assert operator_segment_roots(body, bounds=execution._bounds) == (ArtifactRef(**body['records_ref']),)
        closure = journal_material_closure_members(ledger.journal, execution._bounds, [aref],
                                                  deadline=time.monotonic()+20)
        assert leaf not in closure
        with ledger.journal._connection() as db:
            assert db.execute('SELECT 1 FROM artifact_owner WHERE digest=?', (leaf.digest,)).fetchone()


def test_wrong_origin_conflicting_candidate_and_unretained_bytes_cannot_confirm(tmp_path):
    with prepared(tmp_path, data.range(3).map(pure, concurrency=1, node_concurrency=1)) as (execution, _):
        ledger, members = participants(execution)
        candidate, work = members['transform']
        for key, value in [('boot_id', 'foreign'), ('assignment_epoch', 2), ('attempt', 2)]:
            forged = deepcopy(candidate); forged['origin'][key] = value
            with pytest.raises(DataflowError, match='FENCED'):
                ledger.register(forged, work=work)
        conflicting = deepcopy(candidate); conflicting['version'] = 2
        with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
            ledger.register(conflicting, work=work)
        value = saved_value(candidate)
        raw = encode_operator_manifest(value, bounds=execution._bounds)
        ref = execution._store.put(iter((raw,)), max_bytes=len(raw), media_type=MANIFEST_MEDIA)
        with pytest.raises(DataflowError, match='retain exactly'):
            ledger.saved(value, reference=ref, closures={})
        with pytest.raises(DataflowError, match='physically finished'):
            ledger.confirm(operator_candidate_id(candidate, bounds=execution._bounds))
        with pytest.raises(DataflowError, match='cannot join a global cut'):
            ledger.journal.register_checkpoint_storage(ledger.fence, binding=root_for(execution, 'forbidden'), bounds=execution._bounds)


def test_consumer_can_save_before_producer_registers_its_first_candidate(tmp_path):
    with prepared(tmp_path, data.range(3).map(pure, concurrency=1, node_concurrency=1)) as (execution, _):
        ledger, members = participants(execution, declare_only=True)
        a, awork = members['source']
        b, bwork = members['transform']
        bounds = execution._bounds
        aid = operator_unit_id(a['unit'], bounds=bounds)
        assert ledger.head(aid) is None
        ledger.declare(a['unit'], origin=a['origin'], work=awork)
        bad = dict(a['origin'], boot_id='another-physical-worker')
        with pytest.raises(DataflowError, match='authorization'):
            ledger.declare(a['unit'], origin=bad, work=awork)
        emitted, port, _, _ = output(execution, a, [0, 1])
        ledger.register(b, work=bwork)
        incoming = dict(stream=emitted['stream'], input_port=port, represented=[[0, 2]],
            completed=[[0, 2]], pending=[])
        bid, _, _ = persist(execution, ledger, saved_value(b, inputs=[incoming]))
        assert not ledger.confirm(bid)
        assert ledger.head(aid) is None  # Declaration cannot confirm even an empty prefix.
        ledger.register(a, work=awork)
        saved, _, _ = persist(execution, ledger, saved_value(a, outputs=[emitted], cursor=cursor(a, 2)))
        assert ledger.confirm(saved)
        ledger.finish(saved)
        ledger.declare(a['unit'], origin=a['origin'], work=awork)
        assert ledger.head(aid)['candidate']['version'] == 1
        assert ledger.confirm(bid)
        ledger.finish(bid)


def test_replaced_head_and_cleanup_retry_keep_new_state_pinned(tmp_path, monkeypatch):
    with prepared(tmp_path, data.range(2).map(pure, concurrency=1, node_concurrency=1)) as (execution, _):
        ledger, members = participants(execution)
        candidate, work = members['transform']
        state1 = execution._store.put(iter((b'old-state',)), max_bytes=9, media_type='application/octet-stream')
        first, _, closures1 = persist(execution, ledger, saved_value(candidate, states={'state': asdict(state1)}))
        assert ledger.confirm(first)
        ledger.finish(first)
        candidate = deepcopy(candidate); candidate.update(version=2, expected_version=1)
        ledger.register(candidate, work=work)
        state2 = execution._store.put(iter((b'new-state',)), max_bytes=9, media_type='application/octet-stream')
        second, _, closures2 = persist(execution, ledger, saved_value(candidate, states={'state': asdict(state2)}))
        assert ledger.confirm(second)
        from demiflow.execution.journal import artifact_closures
        original = artifact_closures.drain
        def lost(*args, **kwargs):
            original(*args, **kwargs)
            raise ConnectionError('cleanup reply lost')
        with monkeypatch.context() as patch:
            patch.setattr(artifact_closures, 'drain', lost)
            with pytest.raises(ConnectionError):
                ledger.finish(second)
        ledger.finish(second)
        ledger.finish(second)
        with ledger.journal._connection() as db:
            assert not db.execute('SELECT 1 FROM artifact_owner WHERE digest=?', (state1.digest,)).fetchone()
            assert db.execute('SELECT 1 FROM artifact_owner WHERE digest=?', (state2.digest,)).fetchone()
            assert db.execute('SELECT status FROM runtime_artifact_closures WHERE operation_id=?',
                              (next(iter(closures1.values())),)).fetchone() == ('released',)
            assert db.execute('SELECT status FROM runtime_artifact_closures WHERE operation_id=?',
                              (next(iter(closures2.values())),)).fetchone() == ('complete',)
        assert ledger.head(operator_unit_id(candidate['unit'], bounds=execution._bounds))['candidate']['version'] == 2


def test_saved_segment_cannot_substitute_other_original_ordinals(tmp_path):
    with prepared(tmp_path, data.range(4).map(pure, concurrency=1, node_concurrency=1)) as (execution, _):
        ledger, members = participants(execution)
        candidate, _ = members['source']
        emitted, _, _, _ = output(execution, candidate, [0, 2])
        emitted['coverage'] = [[0, 2]]
        emitted['segments'][0]['coverage'] = [[0, 2]]
        value = saved_value(candidate, outputs=[emitted], cursor=cursor(candidate, 3))
        with pytest.raises(DataflowError, match='original producer ordinals'):
            persist(execution, ledger, value)


def test_replay_uses_original_records_and_skips_saved_pending_calls(tmp_path):
    from demiflow.execution.exchange.operator_replay import OperatorReplay
    from demiflow.execution.contracts.operator_checkpoint import operator_stream_id
    with prepared(tmp_path, data.range(6).map(pure, concurrency=1, node_concurrency=1)) as (execution, _):
        ledger, members = participants(execution)
        candidate, _ = members['source']; consumer, _ = members['transform']
        emitted, port, _, _ = output(execution, candidate, [0, 1, 2, 3, 4, 5])
        cid, _, _ = persist(execution, ledger, saved_value(candidate, outputs=[emitted], cursor=cursor(candidate, 6)))
        assert ledger.confirm(cid)
        ledger.finish(cid)
        descriptor = emitted['segments'][0]
        replay = OperatorReplay(descriptor, stream=emitted['stream'], represented=[[0, 3]],
            store=execution._store, bounds=execution._bounds)
        rows = list(replay)
        assert [position for _, position in rows] == [3, 4, 5]
        assert [record.sequence for record, _ in rows] == [3, 4, 5]
        assert [thaw_json(record.inline)['original'] for record, _ in rows] == [3, 4, 5]
        assert replay.retained_bytes == 0
        stream_id = operator_stream_id(emitted['stream'])
        assert not ledger.retire_output(stream_id, descriptor['segment_id'])
        incoming = dict(stream=emitted['stream'], input_port=port, represented=[[0, 6]], completed=[[0, 6]], pending=[])
        bid, _, _ = persist(execution, ledger, saved_value(consumer, inputs=[incoming]))
        ledger.begin_recovery_selection('original-selection')
        with pytest.raises(DataflowError, match='CAPACITY_PENDING'):
            ledger.confirm(bid)
        ledger.end_recovery_selection('original-selection')
        assert ledger.confirm(bid)
        ledger.finish(bid)
        ledger.begin_recovery_selection('original-selection')
        assert not ledger.retire_output(stream_id, descriptor['segment_id'])
        ledger.end_recovery_selection('original-selection')
        assert ledger.retire_output(stream_id, descriptor['segment_id'])
        ledger.drain_retirements()
        assert not ledger.retire_output(stream_id, descriptor['segment_id'])
        with ledger.journal._connection() as db:
            import json
            fact = json.loads(db.execute('SELECT document FROM runtime_operator_outputs WHERE stream_id=?', (stream_id,)).fetchone()[0])
            assert fact['retired'] == [[0, 6]]
            assert not db.execute('SELECT 1 FROM runtime_operator_retirements').fetchone()
            assert not db.execute('SELECT 1 FROM artifact_owner WHERE digest=?', (descriptor['material']['digest'],)).fetchone()


def test_replay_rejects_forged_route_selection_before_exposing_a_record(tmp_path):
    from demiflow.execution.exchange.operator_replay import OperatorReplay
    with prepared(tmp_path, data.range(3).map(pure, concurrency=1, node_concurrency=1)) as (execution, _):
        _, members = participants(execution)
        candidate, _ = members['source']
        emitted, _, _, _ = output(execution, candidate, [0, 2])
        descriptor = deepcopy(emitted['segments'][0]); descriptor['coverage'] = [[0, 2]]
        replay = OperatorReplay(descriptor, stream=emitted['stream'], represented=[],
            store=execution._store, bounds=execution._bounds)
        with pytest.raises(DataflowError, match='original producer ordinals'):
            next(replay)
        assert replay.retained_bytes == 0
