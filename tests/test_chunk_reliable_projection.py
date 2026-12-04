"""The sole coordinator projects real saved owners; no peer becomes recovery."""
from dataclasses import replace
import time

import pytest
from demiflow import data
from demiflow.execution.contracts.dataflow import ArtifactRef, TransferBlock, ChunkFrontier
from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire
from demiflow.execution.contracts.checkpoint_control import checkpoint_capture_command, decode_checkpoint_saved
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.checkpoint.chunk_projection import project_candidate
from test_checkpoint_work_window import prepared
from test_chunk_physical_candidate import LIMITS
from test_chunk_driver_handoff import candidate_compile


def save_real_window(ex, monkeypatch):
    """Original source plus two real completed compute/terminal chunks under P."""
    cp, = ex._physical.chunk_policies.values()
    ex.start()
    state = ex._chunk_domains[cp.domain_id]
    deadline = time.monotonic() + 12
    while (len(state['completed']) < cp.max_pending_chunks or
            not all(item['released'] for item in ex._pending_completions.values())) and time.monotonic() < deadline:
        ex.pump(deadline_ms=10)
    assert len(state['completed']) == cp.max_pending_chunks
    assert all(item['released'] for item in ex._pending_completions.values())
    works = {key: ex._works[key] for key in ex._phase_work_assignments}
    owners = dict(ex._phase_work_assignments)
    completed = {key: item['completion'] for key, item in ex._pending_completions.items() if key in works}
    terminal = {entry['completion'].work_id: entry['completion'] for entry in state['completed'].values()}
    frontier = ChunkFrontier('demiflow.chunk_frontier.v1', cp.domain_id,
        *state['next_delivery'], tuple(state['source_cursors'].values()), (), terminal,
        False, (), state['head_output_rows'], state['released_position'], {})
    units = {(work.stage_id, work.partition_id) for work in works.values()}
    request = ex._checkpoint.begin(final=False, work_specs=works, work_assignments=owners,
        completed_work={}, chunk_frontiers={cp.domain_id: frontier}, handoff_completions=completed,
        logical_units=tuple(units), checkpoint_storage_bytes=ex._physical.checkpoint_storage_bytes)
    registrations = {}
    for unit in units:
        members = {key: work for key, work in works.items() if (work.stage_id, work.partition_id) == unit}
        reg = ex._checkpoint.register_capture(request.cut_id, logical_unit=unit, works=members,
            assignments={key: owners[key] for key in members},
            completed={key: completed[key] for key in members if key in completed})
        registrations.update({key: reg for key in members})
    original, events = ex._handle_event, []
    def observe(event):
        if event.kind.startswith('checkpoint_') and event.work_id in works:
            events.append(event)
            if event.kind == 'checkpoint_captured':
                ex._checkpoint.observe_captured(event)
            elif event.kind == 'checkpoint_saved':
                value = decode_checkpoint_saved(event, bounds=ex._bounds)
                ex._checkpoint.contribute_saved(registrations[event.work_id].capture_id, value, event=event)
            return
        return original(event)
    monkeypatch.setattr(ex, '_handle_event', observe)
    for unit in units:
        anchor = next(key for key, work in works.items() if (work.stage_id, work.partition_id) == unit)
        allocation, _, epoch = owners[anchor]
        ex._endpoints[allocation].request_capture(checkpoint_capture_command(request,
            capture_id=registrations[anchor].capture_id, role='business', work_id=anchor,
            assignment_epoch=epoch, deadline_ms=8000, gap_binding=None, bounds=ex._bounds))
    deadline = time.monotonic() + 12
    while sum(event.kind == 'checkpoint_saved' for event in events) < len(works) and time.monotonic() < deadline:
        ex.pump(deadline_ms=10)
    assert {event.work_id for event in events if event.kind == 'checkpoint_saved'} == set(works)
    return cp, state, ex._checkpoint._pending[request.cut_id]


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_real_source_and_completed_window_projects_reliable_roots_without_changing_identity(tmp_path, monkeypatch, mode):
    candidate_compile(monkeypatch)
    with prepared(tmp_path, data.range(256).select_columns(['id']),
            limits={**LIMITS, 'checkpoint_rows': 1000, 'checkpoint_interval_ms': 60000},
            options={'max_active_workers': 3, 'default_partitions': 1, 'worker_mode': mode}) as ex:
        cp, state, pending = save_real_window(ex, monkeypatch)
        original = pending.request
        pending.publication_store = ex._store.for_checkpoint(pending.storage_key)
        value = project_candidate(ex._checkpoint, pending, store=pending.publication_store)
        assert pending.request is original and value.original_request is original
        assert value.request.work_specs.keys() == original.work_specs.keys()
        for key, work in value.request.work_specs.items():
            if work.chunk is not None:
                assert work.work_id == original.work_specs[key].work_id
                assert type(original.work_specs[key].chunk.input_ref) is TransferBlock
                assert type(work.chunk.input_ref) is ArtifactRef
                assert all(type(ref) is ArtifactRef for ref in work.input_refs)
        assert all(type(ref) is ArtifactRef for ref in value.request.handoff_completions.values())
        for item in value.contributions:
            if item.work_id in value.completions:
                assert item.completion_ref is not None and item.local_boundary_ref is not None
                assert item.operator_states == {}
                saved = decode_wire(b''.join(ex._store.read(item.completion_ref, max_bytes=ex._bounds.max_control_bytes)),
                                    type_name='WorkCompletion', bounds=ex._bounds)
                assert saved == value.completions[item.work_id]
        from demiflow.execution.contracts.transport import reject_runtime_transport
        import json
        reject_runtime_transport(json.loads(encode_wire(value.request, type_name='CutRequest', bounds=ex._bounds)))
        assert state['released_position'] == (0, 0)
        assert not ex._exchange.can_cut(domain_id=cp.domain_id, position=(0, 0))
        ex._checkpoint.abort_pending(original, reason='reliable same-cut projection component, not yet ACKed')


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_real_chunk_capture_commits_one_original_ack_and_only_that_image_can_restore(tmp_path, monkeypatch, mode):
    from demiflow.execution.checkpoint.chunk_projection import make_image, verify_confirmed_image
    candidate_compile(monkeypatch)
    with prepared(tmp_path, data.range(256).select_columns(['id']),
            limits={**LIMITS, 'checkpoint_rows': 1000, 'checkpoint_interval_ms': 60000},
            options={'max_active_workers': 3, 'default_partitions': 1, 'worker_mode': mode}) as ex:
        cp, state, pending = save_real_window(ex, monkeypatch)
        pending.publication_store = ex._store.for_checkpoint(pending.storage_key)
        projected = project_candidate(ex._checkpoint, pending, store=pending.publication_store)
        pending.chunk_projection = projected
        preview = make_image(projected, commit_id='0' * 64,
            source_vector=ex._checkpoint._merge_source_vector(projected.contributions),
            confirmed={}, model_bindings=None, bounds=ex._bounds)
        with pytest.raises(DataflowError, match='original journal ACK'):
            verify_confirmed_image(ex._checkpoint, preview)
        image = ex._checkpoint.commit(pending.request.cut_id, sinks=ex._sinks)
        assert image.cut == projected.request and image.completed_work == {}
        assert ex._action.context.journal.execution_commit(image.commit_id)['status'] == 'acked'
        proof = verify_confirmed_image(ex._checkpoint, image)
        assert proof.cut_id == image.cut.cut_id
        assert state['released_position'] == (0, 0)
        assert not ex._exchange.can_cut(domain_id=cp.domain_id, position=(0, 0))
        # A valid replacement image still has no authority under this ACK.
        with pytest.raises(DataflowError, match='entire original ACK carrier'):
            verify_confirmed_image(ex._checkpoint, replace(image, model_bindings={'foreign': '0' * 64}))
        assert ex._checkpoint.recover(sinks=ex._sinks) == image
        chunk_works = [work for work in image.cut.work_specs.values() if work.chunk is not None]
        first = chunk_works[0]
        foreign = next(work for work in chunk_works if work.chunk.chunk_ordinal != first.chunk.chunk_ordinal)
        altered_work = replace(first, input_refs=foreign.input_refs)
        altered_cut = replace(image.cut, work_specs={**image.cut.work_specs, first.work_id: altered_work})
        with pytest.raises(DataflowError, match='entire original ACK carrier'):
            verify_confirmed_image(ex._checkpoint, replace(image, cut=altered_cut))
        # A different valid completion/body cannot acquire authority from its neighbour's ACK.
        key, other = first.work_id, foreign.work_id
        ref = image.cut.handoff_completions[other]
        frontiers = {domain: replace(frontier,
            completed={k: ref if k == key else v for k, v in frontier.completed.items()},
            retained_deliveries={k: ref if k == key else v for k, v in frontier.retained_deliveries.items()})
            for domain, frontier in image.chunk_frontiers.items()}
        altered_cut = replace(image.cut, chunk_frontiers=frontiers,
            handoff_completions={**image.cut.handoff_completions, key: ref})
        altered_values = tuple(replace(item, completion_ref=ref) if item.work_id == key else item
                               for item in image.contributions)
        with pytest.raises(DataflowError, match='entire original ACK carrier'):
            verify_confirmed_image(ex._checkpoint, replace(image, cut=altered_cut,
                contributions=altered_values, chunk_frontiers=frontiers))
        # The saved original live identity remains strict on the candidate path.
        from demiflow.execution.exchange.local_capture import read_saved_boundary
        original_value = next(value for value in projected.original_contributions if value.work_id == key)
        original_work = projected.original_request.work_specs[key]
        original_completion = projected.original_request.handoff_completions[key]
        wrong = replace(original_completion, completion_reason='terminal_satisfied')
        with pytest.raises(DataflowError, match='registered completion digest'):
            read_saved_boundary(original_value, work=original_work, graph=ex._graph,
                physical=ex._physical, store=ex._store, bounds=ex._bounds, completion=wrong)
        with pytest.raises(DataflowError, match='original logical work'):
            read_saved_boundary(replace(original_value, cut_id='a' * 64), work=original_work,
                graph=ex._graph, physical=ex._physical, store=ex._store, bounds=ex._bounds,
                completion=original_completion)
        from demiflow.execution.contracts.local_boundary import decode_local_boundary, encode_local_boundary
        from demiflow.execution.contracts.dataflow import thaw_json
        saved_value = next(value for value in image.contributions if value.work_id == key)
        old_ref = saved_value.local_boundary_ref
        boundary = thaw_json(decode_local_boundary(b''.join(ex._store.read(old_ref,
            max_bytes=ex._bounds.max_control_bytes)), bounds=ex._bounds))
        boundary['chunk_state']['completed_digest'] = '1' * 64
        raw = encode_local_boundary(boundary, bounds=ex._bounds)
        forged_ref = ex._store.put(iter((raw,)), max_bytes=len(raw), media_type=old_ref.media_type)
        with pytest.raises(DataflowError, match='registered completion digest'):
            read_saved_boundary(replace(original_value, local_boundary_ref=forged_ref),
                work=original_work, graph=ex._graph, physical=ex._physical, store=ex._store,
                bounds=ex._bounds, completion=original_completion)
        values = tuple(replace(item, local_boundary_ref=forged_ref) if item.work_id == key else item
                       for item in image.contributions)
        with pytest.raises(DataflowError, match='entire original ACK carrier'):
            verify_confirmed_image(ex._checkpoint, replace(image, contributions=values,
                material_roots=(*image.material_roots, forged_ref)))
        # Journal generation adoption independently refuses whole/foreign-domain v6 images.
        from types import SimpleNamespace
        import demiflow.execution.seal.sealed_plans as sealed
        from demiflow.execution.journal.recovery_generations import _read_image
        from demiflow.execution.contracts.recovery_contract import RecoveryContractError
        fact = ex._action.context.journal.execution_commit(image.commit_id)
        for policies in ({}, {'foreign-domain': cp}):
            with monkeypatch.context() as patch:
                patch.setattr(sealed, 'load_execution_plan', lambda *a, **k: {'physical':
                    SimpleNamespace(bounds=ex._bounds, chunk_policies=policies)})
                with pytest.raises(RecoveryContractError, match='original sealed domains'):
                    _read_image(ex._action.context.journal, ex._action.action_id, image.commit_id, fact['prepared'])


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_original_driver_captures_one_bundle_per_unit_and_receipts_every_real_member(tmp_path, monkeypatch, mode):
    candidate_compile(monkeypatch)
    with prepared(tmp_path, data.range(256).select_columns(['id']),
            limits={**LIMITS, 'checkpoint_rows': 1000, 'checkpoint_interval_ms': 60000},
            options={'max_active_workers': 3, 'default_partitions': 1, 'worker_mode': mode}) as ex:
        cp, = ex._physical.chunk_policies.values()
        ex.start()
        state = ex._chunk_domains[cp.domain_id]
        deadline = time.monotonic() + 12
        while (len(state['completed']) < cp.max_pending_chunks or
                not all(item['released'] for item in ex._pending_completions.values())) and time.monotonic() < deadline:
            ex.pump(deadline_ms=10)
        assert len(state['completed']) == cp.max_pending_chunks
        originals = set(ex._phase_work_assignments)
        commands, released = [], set()
        for endpoint in ex._endpoints.values():
            original = endpoint.request_capture
            def capture(command, original=original):
                commands.append(command)
                return original(command)
            monkeypatch.setattr(endpoint, 'request_capture', capture)
        handle = ex._handle_event
        def observed(event):
            if event.kind == 'checkpoint_released':
                released.add(event.work_id)
            return handle(event)
        monkeypatch.setattr(ex, '_handle_event', observed)
        assert not ex._exchange.can_cut(domain_id=cp.domain_id, position=(0, 0))
        ex.request_checkpoint()
        deadline = time.monotonic() + 12
        while (ex._restore_image is None or ex._capture_round is not None) and time.monotonic() < deadline:
            ex.pump(deadline_ms=10)
        image = ex._restore_image
        assert image is not None and ex._capture_round is None
        assert len(commands) == len({(work.stage_id, work.partition_id) for work in image.cut.work_specs.values()}) == 3
        assert released == originals == set(image.cut.work_specs)
        assert ex._checkpoint.recover(sinks=ex._sinks) == image
        assert state['released_position'] == (0, 0)
        assert not ex._exchange.can_cut(domain_id=cp.domain_id, position=(0, 0))


def test_source_ready_after_begin_is_saved_before_its_real_read_cursor_can_commit(tmp_path, monkeypatch):
    from threading import Event
    from demiflow.execution.sources.chunk_reader import SourceChunkReader
    allow_read = Event()
    next_chunk = SourceChunkReader.next_chunk
    def held_source(reader, *args, **kwargs):
        if not allow_read.is_set():
            return 'pending', None, 0
        return next_chunk(reader, *args, **kwargs)
    monkeypatch.setattr(SourceChunkReader, 'next_chunk', held_source)
    candidate_compile(monkeypatch)
    with prepared(tmp_path, data.range(256).select_columns(['id']),
            limits={**LIMITS, 'checkpoint_rows': 1000, 'checkpoint_interval_ms': 60000},
            options={'max_active_workers': 3, 'default_partitions': 1, 'worker_mode': 'thread'}) as ex:
        cp, = ex._physical.chunk_policies.values()
        ex.start()
        source = next(work for work in ex._works.values() if work.source_split_ids)
        endpoint = ex._endpoints[ex._phase_work_assignments[source.work_id][0]]
        send = endpoint.request_capture
        waiting, observed = [], []
        def delayed_capture(command):
            waiting.append(command)
            allow_read.set()  # Only after 13 froze the original logical cut.
        monkeypatch.setattr(endpoint, 'request_capture', delayed_capture)
        handle = ex._handle_event
        def ready(event):
            result = handle(event)
            if event.kind == 'chunk_ready':
                observed.append(event)
                state = ex._chunk_domains[cp.domain_id]
                assert not any(entry['source_accepted'] for entry in state['ready'].values())
                if len(observed) == cp.max_pending_chunks:
                    send(waiting.pop())
            return result
        monkeypatch.setattr(ex, '_handle_event', ready)
        ex.request_checkpoint()
        deadline = time.monotonic() + 12
        while (ex._restore_image is None or ex._capture_round is not None) and time.monotonic() < deadline:
            ex.pump(deadline_ms=10)
        image = ex._restore_image
        assert image is not None and ex._capture_round is None and len(observed) == cp.max_pending_chunks
        assert set(image.cut.work_specs) == {source.work_id} and not image.confirmed_sinks
        frontier = image.chunk_frontiers[cp.domain_id]
        assert len(frontier.ready_work) == cp.max_pending_chunks
        assert image.source_vector[0].next_sequence == sum(work.chunk.row_count for work in frontier.ready_work)
        assert all(type(work.chunk.input_ref) is ArtifactRef and work.input_refs == (work.chunk.input_ref,)
                   for work in frontier.ready_work)
        assert ex._checkpoint.recover(sinks=ex._sinks) == image
        assert set(ex._started_works) == {source.work_id}


def test_partial_source_tail_gets_a_real_saved_root_before_cursor_publication(tmp_path, monkeypatch):
    from threading import Event
    from demiflow.execution.sources.chunk_reader import SourceChunkReader
    allow, read_one = Event(), Event()
    original = SourceChunkReader.next_chunk
    def paced(reader, *args, **kwargs):
        if not allow.is_set() or read_one.is_set():
            return 'pending', None, 0
        result = original(reader, *args, **dict(kwargs, max_records=1))
        if reader.reader._next_sequence:
            read_one.set()
        return result
    monkeypatch.setattr(SourceChunkReader, 'next_chunk', paced)
    candidate_compile(monkeypatch)
    with prepared(tmp_path, data.range(256).select_columns(['id']),
            limits={**LIMITS, 'checkpoint_rows': 1000, 'checkpoint_interval_ms': 60000},
            options={'max_active_workers': 3, 'default_partitions': 1, 'worker_mode': 'thread'}) as ex:
        cp, = ex._physical.chunk_policies.values()
        ex.start()
        source = next(work for work in ex._works.values() if work.source_split_ids)
        endpoint = ex._endpoints[ex._phase_work_assignments[source.work_id][0]]
        send, waiting = endpoint.request_capture, []
        def delayed(command):
            waiting.append(command)
            allow.set()
        monkeypatch.setattr(endpoint, 'request_capture', delayed)
        ex.request_checkpoint()
        deadline = time.monotonic() + 12
        while (ex._restore_image is None or ex._capture_round is not None) and time.monotonic() < deadline:
            ex.pump(deadline_ms=10)
            if waiting and read_one.is_set():
                send(waiting.pop())
        image = ex._restore_image
        assert image is not None and read_one.is_set()
        frontier = image.chunk_frontiers[cp.domain_id]
        building, = frontier.building_chunks
        assert building.row_count == image.source_vector[0].next_sequence == 1
        assert building.row_count < cp.max_rows and not building.last_in_split
        assert type(building.input_ref) is ArtifactRef and not frontier.ready_work
        assert not image.confirmed_sinks and set(image.resume_work_ids) == {source.work_id}
        assert ex._checkpoint.recover(sinks=ex._sinks) == image
        # Actual saved bytes cannot be dropped while keeping their read cursor.
        from demiflow.execution.contracts.local_boundary import decode_local_boundary
        from demiflow.execution.checkpoint.chunk_projection import verify_ranges
        value, = image.contributions
        boundary = decode_local_boundary(b''.join(ex._store.read(value.local_boundary_ref,
            max_bytes=ex._bounds.max_control_bytes)), bounds=ex._bounds)
        changed = {cp.domain_id: replace(frontier, building_chunks=())}
        bad = replace(image, cut=replace(image.cut, chunk_frontiers=changed), chunk_frontiers=changed)
        with pytest.raises(DataflowError, match='no active, ready, completed or building role'):
            verify_ranges(bad, boundaries={source.work_id: boundary}, completions={},
                physical=ex._physical, store=ex._store, bounds=ex._bounds)
