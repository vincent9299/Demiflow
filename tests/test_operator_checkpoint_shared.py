"""Shared semantic state has one local capture/commit boundary, never a graph cut."""
import json
import threading
from types import SimpleNamespace

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.planning.operator_checkpoints import compile_operator_checkpoint_dataflow
from test_operator_checkpoint_execution import operator_store_capability
from test_operator_checkpoint_worker import controller, slot, receive
from operator_checkpoint_shared_fixture import Counter, HistoryCounter, identity


def test_shared_commit_rolls_back_every_member_when_a_later_external_input_waits(tmp_path, monkeypatch):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.contracts.operator_checkpoint import operator_unit_id
    from test_checkpoint_plan_storage import prepared
    from test_operator_checkpoint_journal import participants, output, persist, saved_value, cursor
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    actor = Counter(tmp_path / 'unused.jsonl')
    left = data.range(2).map(actor, concurrency=1, node_concurrency=1)
    right = data.range(3).map(actor, concurrency=1, node_concurrency=1)
    with prepared(tmp_path, left.union(right), scratch_bytes=512 << 20, memory_bytes=512 << 20) as (execution, _):
        ledger, entries = participants(execution, declare_only=True, occurrence_keys=True)
        group, = ledger.physical.operator_checkpoint['groups']
        assert len(group) == 2
        candidates = {occ: entry[0] for occ, entry in entries.items()}
        source_ids, group_ids = [], []
        for occurrence in group:
            edge, = [edge for edge in execution._graph.edges if edge.consumer == occurrence]
            source, member = candidates[edge.producer], candidates[occurrence]
            ledger.register(source, work=entries[edge.producer][1])
            ledger.register(member, work=entries[occurrence][1])
            emitted, port, _, _ = output(execution, source, [0])
            source_id, _, _ = persist(execution, ledger,
                saved_value(source, outputs=[emitted], cursor=cursor(source, 1)))
            source_ids.append(source_id)
            incoming = dict(stream=emitted['stream'], input_port=port,
                represented=[[0, 1]], completed=[[0, 1]], pending=[])
            emitted, _, _, _ = output(execution, member, [0])
            member_id, _, _ = persist(execution, ledger,
                saved_value(member, inputs=[incoming], outputs=[emitted]))
            group_ids.append(member_id)
        assert ledger.confirm(source_ids[0])
        unit_ids = tuple(operator_unit_id(candidates[occ]['unit'], bounds=ledger.bounds) for occ in group)
        def state():
            with ledger.journal._connection() as db:
                heads = db.execute('SELECT unit_id,head_version FROM runtime_operator_checkpoints').fetchall()
                outputs = db.execute('SELECT unit_id FROM runtime_operator_outputs').fetchall()
                accounting = db.execute('SELECT metadata_bytes,segment_count FROM runtime_operator_checkpoint_plans').fetchall()
            return ([row for row in heads if row[0] in unit_ids],
                [row for row in outputs if row[0] in unit_ids], accounting)
        before = state()
        assert not ledger.confirm(group_ids[0])
        assert state() == before  # Includes the earlier member's tentative output and charge.
        assert ledger.confirm(source_ids[1]) and ledger.confirm(group_ids[0])
        heads, outputs, _ = state()
        assert {version for _, version in heads} == {1} and len(outputs) == 2
        assert ledger.confirm(group_ids[1])  # The peer receipt adopts the same transaction.
        assert not (tmp_path / 'unused.jsonl').exists()  # No user hook ran during this protocol check.
        for candidate_id in (*source_ids, *group_ids):
            ledger.finish(candidate_id)


@pytest.mark.parametrize('changed', ['missing', 'version', 'expected_version', 'origin'])
def test_shared_restore_refuses_mixed_state_before_user_hooks(changed):
    from copy import deepcopy
    from demiflow.execution.contracts.shared_actor_groups import validate_shared_heads
    first = dict(candidate=dict(version=3, expected_version=1, origin={'attempt': 1}))
    heads = {'a': first, 'b': deepcopy(first)}
    validate_shared_heads({}, groups=(('a', 'b'),))
    validate_shared_heads(heads, groups=(('a', 'b'),))
    if changed == 'missing':
        del heads['b']
    else:
        heads['b']['candidate'][changed] = {'attempt': 2} if changed == 'origin' else 2
    with pytest.raises(DataflowError, match='Shared restore'):
        validate_shared_heads(heads, groups=(('a', 'b'),))


def test_shared_capture_keeps_one_version_while_serial_io_and_unrelated_work_continue():
    entered, release = threading.Event(), threading.Event()
    state, snapshots = [0], []
    def capture(candidate):
        snapshots.append((candidate['unit']['occurrence_id'], state[0]))
        return SimpleNamespace(value=state[0])
    def persist(handle, **kwargs):
        entered.set()
        assert release.wait(3)
        return handle.value
    owner, workspace, wake, saved = controller()
    a, b, other = slot('a', capture=capture, persist=persist, issued_version=3), slot('b', capture=capture), slot('c')
    for member in (a, b, other):
        owner.add(member)
    owner.add_group((a.unit_id, b.unit_id))
    try:
        assert a.lock is b.lock and other.lock is not a.lock
        with a.mutation():
            state[0] = 1
        assert owner.schedule() and entered.wait(2)
        assert len(snapshots) == 2 and {value for _, value in snapshots} == {1}
        assert a.current.candidate['version'] == b.current.candidate['version'] == 4
        assert workspace.query() <= workspace.limit - a.capture_bytes - b.capture_bytes
        with b.mutation():
            state[0] = 2  # Immutable old group remains unchanged during I/O.
        with other.mutation():
            pass
        release.set()
        receive(owner, wake)
        assert owner.schedule()  # Other unit or remaining group member can use the one Saver.
        receive(owner, wake)
        while b.current.state != 'saved':
            assert owner.schedule()
            receive(owner, wake)
        assert [(candidate['version'], result) for candidate, result in saved
                if candidate['unit']['occurrence_id'] in ('a', 'b')] == [(4, 1), (4, 1)]
        owner.confirm(a.current.candidate)
        assert owner.schedule()  # Unrelated work need not wait for b's receipt.
        receive(owner, wake)
        owner.confirm(other.current.candidate)
        assert len(snapshots) == 2
        assert not owner.schedule()  # Cannot mix the next capture with b's old receipt.
        owner.confirm(b.current.candidate)
        assert owner.schedule()
        assert snapshots[-2:] == [('a', 2), ('b', 2)]
    finally:
        release.set()
        owner.stop(deadline=owner.deadline)


def test_failed_second_shared_capture_closes_both_original_handles_before_refunding():
    closed = []
    owner, workspace, wake, saved = controller()
    a = slot('a', close=lambda handle: closed.append('a'))
    b = slot('b', capture=lambda candidate: SimpleNamespace(value='b', retained_bytes=1025),
             close=lambda handle: closed.append('b'))
    for member in (a, b):
        owner.add(member)
    owner.add_group((a.unit_id, b.unit_id))
    try:
        with a.mutation():
            pass
        with pytest.raises(DataflowError, match='Shared capture exceeds'):
            owner.schedule()
        assert closed == ['a', 'b'] and not saved and not owner.saver.busy
        assert a.failed and b.failed and workspace.query() == workspace.limit
    finally:
        owner.stop(deadline=owner.deadline)


@pytest.mark.parametrize('shape', ['path', 'crossed', 'disjoint'])
def test_shared_placement_and_checkpoint_use_the_same_minimum_acyclic_closure(shape):
    from demiflow.execution.contracts.shared_actor_groups import shared_actor_groups
    from demiflow.execution.contracts.dataflow import StageSpec
    from demiflow.resources.contracts import ResourceProfile
    from demiflow.planning.dataflow_shared import colocate_shared_actors
    groups = [['a', 'c'], ['b', 'd']] if shape != 'path' else [['a', 'c']]
    edges = [('a', 'b'), ('b', 'c')] if shape == 'path' else (
        [('a', 'd'), ('b', 'c')] if shape == 'crossed' else [('a', 'c'), ('b', 'd')])
    names = ['a', 'b', 'c', 'd', 'unrelated']
    bindings = {occ: {'shared_actor': dict(owner=group[0], members=group, state_owner=group[-1])}
                for group in groups for occ in group}
    graph = SimpleNamespace(nodes=tuple(SimpleNamespace(occurrence_id=occ,
        kernel=SimpleNamespace(configuration=bindings.get(occ, {}))) for occ in names),
        edges=tuple(SimpleNamespace(producer=a, consumer=b) for a, b in edges))
    expected = [{'a', 'b', 'c'}] if shape == 'path' else (
        [{'a', 'b', 'c', 'd'}] if shape == 'crossed' else [{'a', 'c'}, {'b', 'd'}])
    actual = shared_actor_groups(graph)
    assert {frozenset(group) for group in actual} == {frozenset(group) for group in expected}
    assert all(group.index(a) < group.index(b) for group in actual for a, b in edges if a in group and b in group)
    stages = tuple(StageSpec(stage_id=occ, occurrences=(occ,), partitions=('p-' + occ,),
        profile=ResourceProfile(requests={'cpu_millis': 1000, 'memory_bytes': 100}),
        replica_min=1, replica_target=1, replica_max=1, resident_bytes=80,
        output_bytes=10, state_bytes=20, kernel_refs=()) for occ in names)
    placed = colocate_shared_actors(graph, stages,
        bounds=SimpleNamespace(max_resident_bytes=10000, max_control_bytes=1000),
        hosts=(SimpleNamespace(logical_resources={'cpu_millis': 8000, 'memory_bytes': 10000}, source_domains=()),))
    assert {frozenset(stage.occurrences) for stage in placed if len(stage.occurrences) > 1} == {
        frozenset(group) for group in expected}
    assert sum(stage.profile.requests['memory_bytes'] for stage in placed) == 500
    assert sum(stage.profile.requests['cpu_millis'] for stage in placed) == 5000


@pytest.mark.parametrize('protocol', ['old', 'independent'])
def test_shared_owner_early_stop_keeps_original_demand_and_lifecycle(
        tmp_path, monkeypatch, operator_store_capability, protocol):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    if protocol == 'independent':
        monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
        def forbidden(*args, **kwargs):
            raise AssertionError('Shared early stop requested a global cut')
        monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    else:
        from _checkpoint_protocol_fixtures import select_legacy_checkpoint
        select_legacy_checkpoint(monkeypatch)
    log = tmp_path / 'early.jsonl'
    actor = Counter(log)
    with RunContext.start(tmp_path / 'run',
            execution=ExecutionConfig(workers=1, partitions=1, worker_mode='thread'), limits={
                'memory_bytes': 1 << 30, 'max_scratch_bytes': 512 << 20,
                'max_state_bytes': 1 << 20, 'max_control_bytes': 16 << 20,
                'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 90,
                'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192}) as run:
        rows = data.range(24).map(actor, concurrency=2, node_concurrency=2).map(
            identity, concurrency=2, node_concurrency=2).map(actor, concurrency=2, node_concurrency=2).take(3)
        assert sorted(rows, key=lambda row: row['id']) == [{'id': i} for i in range(3)]
    events = [json.loads(line) for line in log.read_text().splitlines()]
    assert sum(event['event'] == 'start' for event in events) == 1
    assert sum(event['event'] == 'close' for event in events) == 1
    assert 6 <= events[-1]['count'] < 48


@pytest.mark.parametrize(('mode', 'fault', 'default_resources'), [
    ('thread', 'saved', False), ('process', 'saved', False),
    ('thread', 'confirmed', False), ('process', 'confirmed', False),
    ('thread', 'saved', True), ('process', 'saved', True),
    ('thread', 'confirmed', True), ('process', 'confirmed', True),
])
def test_shared_original_and_intermediate_node_restore_one_atomic_version(
        tmp_path, monkeypatch, operator_store_capability, mode, fault, default_resources, execution=None,
        control_bytes=16 << 20):
    from demiflow.execution.action_driver import dataflow
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.journal.operator_checkpoints import OperatorCheckpointJournal
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', compile_operator_checkpoint_dataflow)
    def forbidden(*args, **kwargs):
        raise AssertionError('Shared local checkpoint requested a global cut or recompiled history')
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    original = getattr(OperatorCheckpointJournal, fault if fault == 'saved' else 'confirm')
    stopped, observed = [], []
    def interrupt(ledger, *args, **kwargs):
        result = original(ledger, *args, **kwargs)
        groups = ledger.physical.operator_checkpoint.get('groups', ())
        if not groups:
            return result
        group = groups[0]
        assert len(group) == 3  # Shared endpoints and their intervening original node.
        with ledger.journal._connection() as db:
            rows = db.execute('SELECT unit,head,head_version,status FROM runtime_operator_checkpoints').fetchall()
        members = [row for row in rows if json.loads(row[0])['occurrence_id'] in group]
        if len(members) != len(group):
            return result
        versions = {row[2] for row in members}
        assert len(versions) == 1, 'A shared owner exposed partially confirmed heads'
        heads = [json.loads(row[1]) for row in members if row[1]]
        if heads and any(head['inputs'] and head['inputs'][0]['completed'] for head in heads):
            observed.append(heads)
            if not stopped and all(head['completion'] is None for head in heads):
                # On saved: a newer member exists while all previous heads stay
                # atomic. On confirm: all new heads became visible together.
                if fault == 'confirmed' and result or fault == 'saved' and any(row[3] == 'saved' for row in members):
                    stopped.append(heads)
                    raise DataflowError('CANCELLED', 'interrupt shared local version')
        return result
    method = 'saved' if fault == 'saved' else 'confirm'
    monkeypatch.setattr(OperatorCheckpointJournal, method, interrupt)
    # Seal actual output pressure instead of assuming the compiler's current
    # optional window is smaller than this test. Default placement can stage
    # the source first, so holding source grants could prevent group startup.
    from demiflow.execution.worker import operator_plan
    original_limits = operator_plan.operator_checkpoint_limits
    def bounded_output(*args, **kwargs):
        return original_limits(*args, **{**kwargs, 'output_rows': 8})
    monkeypatch.setattr(operator_plan, 'operator_checkpoint_limits', bounded_output)
    log = tmp_path / 'actor.jsonl'
    def pipeline():
        actor = (HistoryCounter if default_resources else Counter)(log)
        return data.range(24).map(actor, concurrency=2, node_concurrency=2).map(
            identity, concurrency=2, node_concurrency=2).map(actor, concurrency=2, node_concurrency=2)
    config = execution or ExecutionConfig(workers=1, partitions=1, worker_mode=mode)
    with pytest.raises(DataflowError, match='CANCELLED'):
        with RunContext.start(tmp_path / 'run', execution=config, limits={} if default_resources else {
                'memory_bytes': 1 << 30, 'max_scratch_bytes': 512 << 20,
                'max_state_bytes': 1 << 20, 'max_control_bytes': control_bytes,
                'max_row_bytes': 4096, 'max_batch_bytes': 8192, 'timeout_s': 90,
                'checkpoint_unconfirmed_rows': 2, 'checkpoint_unconfirmed_bytes': 8192}) as run:
            reference = run.ref
            pipeline().take_all(max_rows=100, max_bytes=1 << 20)
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(timeout=10)
        assert not finalizer.is_alive()
    assert observed and stopped
    if default_resources:
        from demiflow.execution.seal.sealed_plans import load_execution_plan
        sealed = load_execution_plan(run.directory, 'action-1', purpose='confirmed_results')
        physical = sealed['physical']
        assert run.limits['memory_bytes'] == 256 << 20
        group, = physical.operator_checkpoint['groups']
        units = physical.operator_checkpoint['units']
        # Credit follows actual sealed handoffs. A one-worker plan can also
        # colocate the source; the Actor group alone does not fix their count.
        for occ in group:
            parents = [edge.producer for edge in sealed['graph'].edges if edge.consumer == occ]
            local = bool(parents) and all(units[parent]['stage_id'] == units[occ]['stage_id']
                                          for parent in parents)
            assert (units[occ]['limits']['input_resident_bytes'] > 0) == local
        for occ in group:
            limits = units[occ]['limits']
            assert limits['format_capacity_bytes'] < limits['image_workspace_bytes']
            assert limits['image_workspace_bytes'] <= min(limits['save_bytes'], limits['restore_workspace_bytes'])
    monkeypatch.setattr(OperatorCheckpointJournal, method, original)
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    with RunContext.resume(reference, execution=config) as resumed:
        assert sorted(pipeline().take_all(max_rows=100, max_bytes=1 << 20), key=lambda row: row['id']) == [
            {'id': i} for i in range(24)]
        with resumed.journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_commits').fetchone() == (1,)
    events = [json.loads(line) for line in log.read_text().splitlines()]
    assert sum(event['event'] == 'restore' for event in events) == 1
    if default_resources:
        assert events[-1]['event'] == 'close' and events[-1]['count'] == 48
        assert sorted(events[-1]['visits']) == sorted(list(range(24)) * 2)
    else:
        assert events[-1] == {'event': 'close', 'count': 48}
