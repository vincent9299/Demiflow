"""Retired W joins a later cut without recapturing compute or inventing ACKs."""
from contextlib import contextmanager, nullcontext
from dataclasses import replace
from types import SimpleNamespace as NS
import threading

import pytest

from demiflow.execution.checkpoint import memory_retirement as retirement, drained
from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator, _PendingCut
from demiflow.execution.checkpoint.chunk_projection import ChunkProjection
from demiflow.execution.contracts.dataflow import PartitionWork, CutRequest, CutContribution, ChunkFrontier
from demiflow.execution.contracts.dataflow_codec import compute_chunk_work_id, compute_whole_work_id, compute_participant_id
from demiflow.execution.contracts.memory_retirement import MemoryRetirementFact, SCHEMA
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.contracts.dataflow_errors import DataflowError
from test_module_13_terminal_prefix import setup


@contextmanager
def original_custody(tmp_path, monkeypatch, *, rows=2, count=2, raw_custody=False):
    """Actual 12 accepted output + 14/15 original P; source-capture seam explicit."""
    from demiflow.execution.outputs.terminals import TerminalSubscription
    from demiflow.execution.contracts.dataflow_codec import _project_payload
    from demiflow.execution.storage.reading import read_json_artifact
    from test_module_13_native_fixture import _bound_worker
    from test_checkpoint_capture_registration import _root
    from output_v4_fixtures import write_rows
    with _bound_worker(tmp_path) as (store, service, _, original_work, _, _):
        source, previous_cut, completions, _ = setup()
        graph = source._boundary_graph()
        graph = replace(graph, nodes=(replace(graph.nodes[0], kind='source'), *graph.nodes[1:]))
        physical = source._physical
        policy = next(iter(physical.chunk_policies.values()))
        policy = replace(policy, handoff_mode='memory_incremental', max_pending_chunks=1, max_chunk_spill_bytes=0)
        physical = replace(physical, chunk_policies={policy.domain_id: policy},
            exchanges=tuple(replace(e, mode='memory_incremental') for e in physical.exchanges),
            sources=tuple(replace(s, immutable_identity={'count':count * 2}) for s in physical.sources))
        action = service._action.action_id
        base = next(iter(previous_cut.work_specs.values()))
        source_work = PartitionWork('demiflow.partition_work.v1',
            compute_whole_work_id(action, physical.plan_revision, 'stage-p', 'p'),
            'stage-p', 'p', policy.source_split_ids, ())
        sub = TerminalSubscription(physical.bounds, None, batch_commands=nullcontext, store=store)
        facts = []
        for ordinal in range(count):
            start = replace(base.chunk.start_cursor, offset={'index':ordinal*2}, next_sequence=ordinal*2)
            end = replace(start, offset={'index':ordinal*2+2}, next_sequence=ordinal*2+2)
            chunk = replace(base.chunk, chunk_ordinal=ordinal, start_cursor=start, end_cursor=end)
            work = replace(base, work_id=compute_chunk_work_id(action, physical.plan_revision,
                base.stage_id, base.partition_id, policy.domain_id, 0, ordinal), chunk=chunk)
            ref = write_rows([{'x':ordinal*10+i} for i in range(rows)], action_id=action,
                sink_id='sink', work=work, store=store, bounds=physical.bounds)
            manifest = read_json_artifact(store, ref, max_bytes=physical.bounds.max_control_bytes, bounds=physical.bounds)
            sub.append_publication(dict(work_id=work.work_id,
                chunk=_project_payload(chunk, 'WorkChunk', bounds=physical.bounds), manifest=manifest),
                work=work, action_id=action, sink_id='sink')
            sub.read_admitted(max_records=max(1, rows), deadline_ms=1000)
            sub.mark_consumed(rows)
            sub.read_admitted(max_records=1, deadline_ms=1000)
            assert sub.poll_drained_work() == work.work_id
            custody = sub.output_custody(work.work_id)
            if not raw_custody and type(custody['source']) is dict:
                # Component boundary only: the real 12 port still returns the
                # original projected chunk, whereas 16 currently requires the
                # DTO. Keep a separate unsubstituted integration test below.
                assert custody['source'] == _project_payload(chunk, 'WorkChunk', bounds=physical.bounds)
                custody = dict(custody, source=chunk)
            facts.append(MemoryRetirementFact(SCHEMA, action, physical.plan_id, physical.plan_revision,
                policy.domain_id, chunk, work.work_id, source_work.work_id, 'source-allocation', 'source-boot',
                1, 'original-source-owner', chunk.input_ref, custody, bounds=physical.bounds))
        frontier = ChunkFrontier('demiflow.chunk_frontier.v1', policy.domain_id, 0, count,
            (facts[-1].chunk.end_cursor,), (), {}, False, (), 0, (0, count), {})
        cut = CutRequest(identity('memory-cut'), 1, physical.plan_revision, 1,
            (compute_participant_id('stage-p','p'),), False, schema='demiflow.dataflow_cut_request.v5',
            work_specs={source_work.work_id: source_work},
            work_assignments={source_work.work_id:('source-allocation','source-boot',1)},
            chunk_frontiers={policy.domain_id:frontier}, handoff_completions={})
        root = _root(service, original_work, size=1<<20, suffix='memory-retirement')
        root['cut_id'] = cut.cut_id
        key = service._journal.register_checkpoint_storage(service._fence, binding=root, bounds=store._bounds)
        pending = _PendingCut(cut)
        pending.storage_key = key
        pending.publication_store = store.for_checkpoint(key)
        from demiflow.execution.contracts.local_boundary import encode_local_boundary, decode_local_boundary, LOCAL_BOUNDARY_MEDIA_V3
        from demiflow.execution.contracts.chunk_boundary import work_identity
        boundary = dict(schema='demiflow.local_boundary.v3', cut_id=cut.cut_id,
            work_id=source_work.work_id, plan_revision=cut.plan_revision, inputs=[], outputs=[],
            pending_inputs=[], gaps=[], state_ids=[], prefix=dict(inputs=[], outputs=[], output_positions=[]),
            chunk_state=dict(completed_digest=None, work_identity=work_identity(source_work), input_cursor=None,
                input_origins=[], processed_input=None, output=None, building_chunks=[], ready_chunks=[], retained_chunks=[]))
        from demiflow.execution.contracts.local_boundary import checkpoint_input_id, checkpoint_source_version
        from demiflow.execution.contracts.checkpoint import cursor_json
        port = dict(occurrence_id=physical.sources[0].source_id, input_port=None)
        stream = dict(kind='source', source_id=physical.sources[0].source_id,
            split_id=frontier.source_cursors[0].split_id, source_version=checkpoint_source_version(physical.sources[0]))
        boundary['inputs'] = [dict(input_id=checkpoint_input_id(source_work.work_id, port, stream),
            port=port, stream=stream, coverage=dict(kind='source', through=0, complete=[]),
            cursor=cursor_json(frontier.source_cursors[0]), state_ids=[])]
        raw = encode_local_boundary(boundary, bounds=physical.bounds)
        boundary_ref = pending.publication_store.put(iter((raw,)), max_bytes=len(raw), media_type=LOCAL_BOUNDARY_MEDIA_V3)
        boundary = decode_local_boundary(raw, bounds=physical.bounds)
        value = CutContribution(cut.cut_id, cut.participants[0], 'source-boot', frontier.source_cursors,
            {}, {}, (), (), {}, False, schema='demiflow.dataflow_cut_contribution.v6',
            work_id=source_work.work_id, allocation_id='source-allocation', assignment_epoch=1, local_boundary_ref=boundary_ref)
        pending.contributions[value.participant_id] = value
        pending.local_boundaries[source_work.work_id] = boundary
        pending.chunk_projection = ChunkProjection(cut, (value,), {}, {source_work.work_id:boundary}, cut, (value,))
        owner = object.__new__(DataflowCheckpointCoordinator)
        owner._action, owner._physical, owner._store = service._action, physical, store
        owner._commit = NS(journal=service._journal)
        owner._last_image, owner._pending, owner._lock = None, {}, threading.RLock()
        monkeypatch.setattr(DataflowCheckpointCoordinator, '_boundary_graph', lambda self, **kw:graph)
        pending.memory_retirements = retirement.register(owner, cut, tuple(facts))
        owner._pending[cut.cut_id] = pending
        try:
            yield owner, pending, sub, tuple(facts)
        finally:
            sub.close()
            for ref in tuple(pending.owned_refs):
                pending.publication_store.release_closure(ref, owner=cut.cut_id)
            pending.publication_store.close()
            service._journal.close_checkpoint_storage(service._fence, cut_key=key, bounds=store._bounds)


@pytest.mark.parametrize('rows', [0, 2])
def test_retired_prefix_uses_actual_held_output_and_survives_cold_dto(tmp_path, monkeypatch, rows):
    from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire
    with original_custody(tmp_path, monkeypatch, rows=rows) as (owner, pending, sub, facts):
        assert len(facts) > next(iter(owner._physical.chunk_policies.values())).max_pending_chunks
        assert not {f.terminal_work_id for f in facts} & pending.request.work_specs.keys()
        plan, = retirement.plans(owner, pending)
        output = sub.prepare_drained_output(**plan)
        assert sub.prepare_drained_output(**plan) is output
        assert drained.validate(owner, output, pending.request, {}, store=pending.publication_store) == {
            f.terminal_work_id for f in facts}
        assert output.row_count == rows * len(facts)
        assert all(sub.output_custody(f.terminal_work_id) is not None for f in facts)
        cold = decode_wire(encode_wire(output, type_name='DrainedDomainOutput', bounds=owner._physical.bounds),
            type_name='DrainedDomainOutput', bounds=owner._physical.bounds)
        assert drained.validate(owner, cold, pending.request, {}, store=pending.publication_store, confirmed=True) == frozenset()
        # Only an actual caller ACK may retire the original terminal custody.
        assert pending.memory_retirements == facts
        pending.publication_store.release_closure(output.data_ref, owner=pending.request.cut_id)


def test_actual_output_custody_is_accepted_by_the_declared_retirement_fact(tmp_path, monkeypatch):
    with original_custody(tmp_path, monkeypatch, raw_custody=True) as (owner, pending, sub, facts):
        assert facts and all(sub.output_custody(f.terminal_work_id) is not None for f in facts)


def test_retired_prefix_preserves_same_cut_active_work_and_source_cursor(tmp_path, monkeypatch):
    with original_custody(tmp_path, monkeypatch) as (owner, pending, sub, facts):
        original = pending.chunk_projection
        previous = facts[-1].chunk
        active = replace(previous, chunk_ordinal=2, start_cursor=previous.end_cursor,
            end_cursor=replace(previous.end_cursor, offset={'index':6}, next_sequence=6))
        work, _ = retirement._work(owner, facts[-1])
        work = replace(work, chunk=active, work_id=compute_chunk_work_id(owner._action.action_id,
            pending.request.plan_revision, work.stage_id, work.partition_id, active.domain_id, 0, 2))
        frontier = replace(pending.request.chunk_frontiers[active.domain_id], next_chunk_ordinal=3,
            source_cursors=(active.end_cursor,))
        request = replace(pending.request,
            participants=(*pending.request.participants, compute_participant_id(work.stage_id, work.partition_id, work_id=work.work_id)),
            work_specs={**pending.request.work_specs,work.work_id:work},
            work_assignments={**pending.request.work_assignments,work.work_id:('active-owner','active-boot',1)},
            chunk_frontiers={active.domain_id:frontier})
        source, = original.contributions
        source = replace(source, sources=(active.end_cursor,))
        pending.request = request
        pending.chunk_projection = replace(original, request=request, contributions=(source,))
        plan, = retirement.plans(owner, pending)
        assert plan['end_cursors'][previous.end_cursor.split_id] == previous.end_cursor
        output = sub.prepare_drained_output(**plan)
        owner._retain_pending_root(pending, output.data_ref, store=pending.publication_store)
        pending.drained_outputs = (output,)
        projected = retirement.compact(owner, pending, pending.chunk_projection)
        assert projected.request.work_specs[work.work_id] == work
        assert projected.contributions[0].sources == (active.end_cursor,)
        assert output.row_count == 4
        assert drained.validate(owner, output, request, {}, store=pending.publication_store, confirmed=True) == frozenset()


def test_candidate_cannot_omit_unconfirmed_retired_output(tmp_path, monkeypatch):
    with original_custody(tmp_path, monkeypatch) as (owner, pending, sub, facts):
        with pytest.raises(DataflowError, match='cannot omit'):
            retirement.compact(owner, pending, pending.chunk_projection)
        assert all(sub.output_custody(f.terminal_work_id) is not None for f in facts)


def test_compaction_removes_only_original_retired_source_metadata(tmp_path, monkeypatch):
    import json
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    with original_custody(tmp_path, monkeypatch) as (owner, pending, sub, facts):
        projection = pending.chunk_projection
        source, = projection.contributions
        boundary = thaw_json(projection.boundaries[source.work_id])
        # Source capture is the explicit trust seam of this component fixture.
        # Encoding and verification of the replacement use real 16/11/14/15.
        boundary['chunk_state']['retained_chunks'] = [
            json.loads(encode_wire(f.chunk, type_name='WorkChunk', bounds=owner._physical.bounds)) for f in facts]
        pending.chunk_projection = replace(projection, boundaries={source.work_id:boundary})
        plan, = retirement.plans(owner, pending)
        output = sub.prepare_drained_output(**plan)
        owner._retain_pending_root(pending, output.data_ref, store=pending.publication_store)
        pending.drained_outputs = (output,)
        result = retirement.compact(owner, pending, pending.chunk_projection)
        assert not result.boundaries[source.work_id]['chunk_state']['retained_chunks']
        assert len(boundary['chunk_state']['retained_chunks']) == len(facts)
        assert result.contributions[0].sources == source.sources
        assert all(sub.output_custody(f.terminal_work_id) is not None for f in facts)
        from demiflow.execution.checkpoint.chunk_projection import make_image, verify_ranges
        from demiflow.execution.contracts.dataflow_codec import decode_wire
        image = make_image(result, commit_id=identity('candidate-memory-image'),
            source_vector=source.sources, confirmed={}, model_bindings=None,
            bounds=owner._physical.bounds, drained_outputs=(output,))
        cold = decode_wire(encode_wire(image, type_name='RecoveryImage', bounds=owner._physical.bounds),
            type_name='RecoveryImage', bounds=owner._physical.bounds)
        verify_ranges(cold, boundaries=result.boundaries, completions={}, physical=owner._physical,
            store=pending.publication_store, bounds=owner._physical.bounds)
        assert output.data_ref in cold.material_roots
        assert all(f.chunk.input_ref not in cold.material_roots for f in facts)


def test_cut_retired_prefix_excludes_output_created_after_the_source_capture(tmp_path, monkeypatch):
    from output_v4_fixtures import write_rows
    from demiflow.execution.storage.reading import read_json_artifact
    from demiflow.execution.contracts.dataflow_codec import _project_payload
    with original_custody(tmp_path, monkeypatch) as (owner, pending, sub, facts):
        plan, = retirement.plans(owner, pending)
        previous = facts[-1].chunk
        start = previous.end_cursor
        chunk = replace(previous, chunk_ordinal=2, start_cursor=start,
            end_cursor=replace(start, offset={'index':6}, next_sequence=6))
        work, _ = retirement._work(owner, facts[-1])
        work = replace(work, chunk=chunk, work_id=compute_chunk_work_id(owner._action.action_id,
            pending.request.plan_revision, work.stage_id, work.partition_id, chunk.domain_id, 0, 2))
        bounds = owner._physical.bounds
        ref = write_rows([{'later':1}], action_id=owner._action.action_id, sink_id='sink',
            work=work, store=owner._store, bounds=bounds)
        manifest = read_json_artifact(owner._store, ref, max_bytes=bounds.max_control_bytes, bounds=bounds)
        sub.append_publication(dict(work_id=work.work_id, chunk=_project_payload(chunk,'WorkChunk',bounds=bounds),
            manifest=manifest), work=work, action_id=owner._action.action_id, sink_id='sink')
        output = sub.prepare_drained_output(**plan)
        owner._retain_pending_root(pending, output.data_ref, store=pending.publication_store)
        assert output.row_count == 4
        assert drained.validate(owner, output, pending.request, {}, store=pending.publication_store) == {
            f.terminal_work_id for f in facts}
        assert sub.output_custody(work.work_id)['consumed_range'] == (0, 0)


@pytest.mark.parametrize('fault', ['owner', 'missing_source', 'hole', 'stale_plan', 'active', 'budget'])
def test_retirement_registration_rejects_unproven_source_or_window(tmp_path, monkeypatch, fault):
    with original_custody(tmp_path, monkeypatch) as (owner, pending, sub, facts):
        cut = pending.request
        if fault == 'owner':
            facts = (replace(facts[0], boot_id='other'), *facts[1:])
        elif fault == 'missing_source':
            cut = replace(cut, participants=(), work_specs={}, work_assignments={})
        elif fault == 'hole':
            facts = facts[1:]
        elif fault == 'stale_plan':
            facts = tuple(replace(f, plan_revision=f.plan_revision+1) for f in facts)
        elif fault == 'active':
            fact = facts[0]; work, _ = retirement._work(owner, fact)
            cut = replace(cut, participants=(*cut.participants, compute_participant_id(work.stage_id,work.partition_id,work_id=work.work_id)),
                work_specs={**cut.work_specs, work.work_id:work},
                work_assignments={**cut.work_assignments, work.work_id:('worker','boot',1)})
        else:
            owner._physical = replace(owner._physical, bounds=replace(owner._physical.bounds, max_resident_bytes=1024))
        with pytest.raises(DataflowError):
            retirement.register(owner, cut, facts)
        assert pending.memory_retirements and all(sub.output_custody(f.terminal_work_id) is not None for f in pending.memory_retirements)


def test_retirement_does_not_bridge_an_unsaved_source_gap(tmp_path, monkeypatch):
    with original_custody(tmp_path, monkeypatch) as (owner, pending, sub, facts):
        value, = pending.chunk_projection.contributions
        cursor, = value.sources
        value = replace(value, sources=(replace(cursor, next_sequence=cursor.next_sequence+1, offset={'index':5}),))
        pending.chunk_projection = replace(pending.chunk_projection, contributions=(value,))
        with pytest.raises(DataflowError, match='not adjacent'):
            retirement.plans(owner, pending)
        assert all(sub.output_custody(f.terminal_work_id) is not None for f in facts)
