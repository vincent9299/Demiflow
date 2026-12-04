"""D14 purposes and P use real original SQLite transactions and physical staging."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, replace
from threading import Barrier, Event
import json
import sqlite3

import pytest

from demiflow.execution.contracts.dataflow import ArtifactCommand
from demiflow.execution.contracts.dataflow_codec import encode_wire, wire_digest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.local_boundary import (
    checkpoint_capture_key, checkpoint_logical_unit_id, checkpoint_storage_key)
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.storage.staging import StagingLease, staging_paths
from test_module_13_native_fixture import _bound_worker, _completion_ref, _close_business, _release


def _root(service, work, *, size=1024, suffix='first', extra_units=()):
    run = service._action.context
    units = [dict(stage_id=work.stage_id, partition_id=work.partition_id), *extra_units]
    for unit in units:
        unit['unit_id'] = checkpoint_logical_unit_id(plan_revision=0, **unit)
    return dict(schema='demiflow.checkpoint_storage.v1', run_id=run.ref.run_id,
        action_id=service._action.action_id, attempt=run.attempt, fence=run.fence,
        cut_id=identity(['cut', run.attempt, run.fence, suffix]), plan_id=identity('plan'), plan_revision=0,
        physical_digest=identity('physical'), reserved_bytes=size,
        logical_units=sorted(units, key=lambda v: v['unit_id']))


def _capture(root, service, lease, work):
    key = checkpoint_storage_key(root['action_id'], root['cut_id'])
    unit = checkpoint_logical_unit_id(plan_revision=0, stage_id=work.stage_id, partition_id=work.partition_id)
    return dict(schema='demiflow.checkpoint_capture.v1', cut_key=key, cut_id=root['cut_id'], unit_id=unit,
        plan_revision=0, role='business', request_digest=identity(['request', work.work_id]),
        works=[dict(work_id=work.work_id, work_digest=wire_digest(work, 'PartitionWork', service._bounds),
                    allocation_id=lease.allocation_id, boot_id=lease.boot_id, assignment_epoch=3,
                    allocation_scope_id=None)], completed=[], gap=None)


def _register(service, lease, work, *, size=1024):
    journal, fence, bounds = service._journal, service._fence, service._bounds
    root = _root(service, work, size=size)
    cut_key = journal.register_checkpoint_storage(fence, binding=root, bounds=bounds)
    capture = _capture(root, service, lease, work)
    capture_id = checkpoint_capture_key(cut_key, plan_revision=0, stage_id=work.stage_id, partition_id=work.partition_id)
    journal.register_checkpoint_capture(fence, cut_key=cut_key, capture_key=capture_id, binding=capture, bounds=bounds)
    return root, cut_key, capture_id, capture


def _amounts(journal):
    with journal._connection() as db:
        budget = db.execute("SELECT consumed FROM runtime_budgets WHERE name='artifact_staging_bytes'").fetchone()
        reservations = dict(db.execute("SELECT reservation_id,amount FROM runtime_reservations WHERE name='artifact_staging_bytes'"))
    return budget[0] if budget else 0, reservations


def _scoped(store, root, capture_id):
    return store.scoped(None, bounds=store._bounds, checkpoint_id=root['cut_id'], checkpoint_capture_id=capture_id)


def test_immutable_registration_and_actual_single_p_transfer(tmp_path):
    with _bound_worker(tmp_path) as (parent, service, lease, work, _, store):
        journal, fence, bounds = service._journal, service._fence, service._bounds
        root, cut_key, capture_id, capture = _register(service, lease, work)
        assert _amounts(journal) == (1024, {cut_key: 1024})
        assert journal.register_checkpoint_storage(fence, binding=root, bounds=bounds) == cut_key
        journal.register_checkpoint_capture(fence, cut_key=cut_key, capture_key=capture_id, binding=capture, bounds=bounds)
        with pytest.raises(DataflowError, match='Immutable checkpoint capture'):
            journal.register_checkpoint_capture(fence, cut_key=cut_key, capture_key=capture_id,
                binding={**capture, 'request_digest': identity('changed')}, bounds=bounds)
        with pytest.raises(DataflowError, match='Immutable checkpoint root'):
            journal.register_checkpoint_storage(fence, binding={**root, 'reserved_bytes': 2048}, bounds=bounds)
        view = _scoped(store, root, capture_id)
        first = view.put(iter((b'saved boundary',)), max_bytes=128, media_type='application/octet-stream')
        total, reservations = _amounts(journal)
        assert total == 1024 and reservations[cut_key] == 1024 - first.size_bytes
        assert first == view.put(iter((b'saved boundary',)), max_bytes=128, media_type='application/octet-stream')
        assert _amounts(journal)[0] == 1024 and _amounts(journal)[1][cut_key] == 1024 - first.size_bytes
        journal.close_checkpoint_storage(fence, cut_key=cut_key, bounds=bounds)
        assert _amounts(journal)[0] == first.size_bytes
        assert not journal.retire_checkpoint_storage(fence, cut_key=cut_key, bounds=bounds)
        assert journal.source_binding(capture_id) == capture  # Saved bytes alone are not a save-ended ACK.
        with pytest.raises(DataflowError, match='closed'):
            view.put(iter((b'late',)), max_bytes=128, media_type='application/octet-stream')
        assert parent.inspect(first)
        view.close()


def test_close_keeps_accepted_unknown_staging_and_allows_its_real_settlement(tmp_path):
    with _bound_worker(tmp_path) as (_, service, lease, work, client, store):
        root, cut_key, capture_id, _ = _register(service, lease, work)
        command_id = identity('original writer')
        owner_path, pending_path = staging_paths(store.root, store.store_id, command_id)
        held = StagingLease.create(owner_path)
        command = ArtifactCommand(command_id, 'begin_staging', None, store.store_id, 256,
                                  checkpoint_id=root['cut_id'], checkpoint_capture_id=capture_id)
        try:
            assert client.artifact(command).charged_bytes == 256
            assert client.artifact(command).charged_bytes == 256
            assert _amounts(service._journal) == (1024, {cut_key: 768, command_id: 256})
            service._journal.close_checkpoint_storage(service._fence, cut_key=cut_key, bounds=service._bounds)
            assert _amounts(service._journal)[0] == 256
            assert not service._journal.retire_checkpoint_storage(service._fence, cut_key=cut_key, bounds=service._bounds)
            with pytest.raises(DataflowError, match='closed'):
                client.artifact(replace(command, operation_id=identity('grow'), kind='grow_staging', owner=command_id, size_bytes=512))
            assert _amounts(service._journal)[0] == 256
            reply = client.artifact(replace(command, operation_id=identity('release'), kind='release_staging', owner=command_id, size_bytes=0))
            assert reply.charged_bytes == 0
            assert _amounts(service._journal)[0] == 0
            assert not service._journal.retire_checkpoint_storage(service._fence, cut_key=cut_key, bounds=service._bounds)
        finally:
            pending_path.unlink(missing_ok=True)
            held.remove()
            held.close()


def test_capture_registration_and_close_race_share_the_original_transaction(tmp_path):
    with _bound_worker(tmp_path) as (_, service, lease, work, _, _):
        journal, fence, bounds = service._journal, service._fence, service._bounds
        root = _root(service, work)
        cut_key = journal.register_checkpoint_storage(fence, binding=root, bounds=bounds)
        capture = _capture(root, service, lease, work)
        capture_id = checkpoint_capture_key(cut_key, plan_revision=0, stage_id=work.stage_id, partition_id=work.partition_id)
        barrier = Barrier(2)
        def register():
            barrier.wait(3)
            try:
                journal.register_checkpoint_capture(fence, cut_key=cut_key, capture_key=capture_id, binding=capture, bounds=bounds)
                return 'registered'
            except DataflowError as error:
                assert error.code == 'FENCED'
                return 'closed'
        def close():
            barrier.wait(3)
            journal.close_checkpoint_storage(fence, cut_key=cut_key, bounds=bounds)
        with ThreadPoolExecutor(2) as pool:
            registered, closed = pool.submit(register), pool.submit(close)
            outcome = registered.result(5)
            closed.result(5)
        assert (journal.source_binding(capture_id) is not None) == (outcome == 'registered')
        with pytest.raises(DataflowError, match='closed'):
            journal.register_checkpoint_capture(fence, cut_key=cut_key, capture_key=capture_id, binding=capture, bounds=bounds)
        assert _amounts(journal)[0] == 0
        assert journal.retire_checkpoint_storage(fence, cut_key=cut_key, bounds=bounds) == (outcome == 'closed')


def test_capture_view_survives_actual_work_release_but_no_general_old_work_authority(tmp_path):
    with _bound_worker(tmp_path) as (parent, service, lease, work, client, store):
        root, cut_key, capture_id, _ = _register(service, lease, work, size=2048)
        capture_view = _scoped(store, root, capture_id)
        ref, owner = _completion_ref(store, service, lease, work, 3)
        _close_business(service, lease, work, 3)
        parent.retain_closure(ref, owner='driver-handoff')
        store.release_closure(ref, owner=owner)
        _release(service, lease, work, ref)
        client.close_work()
        store.close()
        saved = capture_view.put(iter((b'after real work release',)), max_bytes=256, media_type='application/octet-stream')
        assert parent.inspect(saved)
        with pytest.raises(DataflowError, match='closed'):
            client.artifact(ArtifactCommand(identity('ordinary'), 'begin_staging', None, parent.store_id, 1))
        for kind in ('native_request', 'effect'):
            with pytest.raises(DataflowError, match='closed'):
                client._request(kind, identity(kind), {})
        wrong = parent.with_journal(client).scoped(None, bounds=parent._bounds,
            checkpoint_id=root['cut_id'], checkpoint_capture_id=identity('wrong capture'))
        with pytest.raises(DataflowError, match='capture registration'):
            wrong.put(iter((b'bad',)), max_bytes=32, media_type='application/octet-stream')
        service._journal.close_checkpoint_storage(service._fence, cut_key=cut_key, bounds=service._bounds)
        capture_view.close()
        wrong.close()


def test_original_source_schema_migration_keeps_legacy_bindings(tmp_path):
    path = tmp_path / 'legacy'
    path.mkdir()
    journal = RunJournal(path)
    with journal._connection(write=True) as db:
        db.execute('DROP INDEX checkpoint_purpose_cut')
        db.execute('DROP INDEX checkpoint_purpose_action')
        db.execute('ALTER TABLE runtime_sources DROP COLUMN checkpoint_cut_key')
        db.execute('DROP INDEX checkpoint_plan_purpose')
        db.execute('ALTER TABLE runtime_sources DROP COLUMN checkpoint_plan_key')
        db.execute('DROP INDEX checkpoint_pause_active')
        db.execute('ALTER TABLE runtime_sources DROP COLUMN checkpoint_pause_action')
        db.execute('INSERT INTO runtime_sources VALUES (?,?)', ('old-source', '{"stable":true}'))
        db.commit()
    reopened = RunJournal(path)
    with reopened._connection(write=True) as db:
        assert 'checkpoint_cut_key' in {row[1] for row in db.execute('PRAGMA table_info(runtime_sources)')}
    assert reopened.source_binding('old-source') == {'stable': True}


def test_driver_and_worker_publication_borrow_the_same_p(tmp_path):
    with _bound_worker(tmp_path) as (parent, service, lease, work, client, store):
        from demiflow.execution.storage.staging import DriverArtifactPort
        from demiflow.errors import ExecutionConflict
        root, cut_key, capture_id, _ = _register(service, lease, work)
        port = DriverArtifactPort(service._action, bounds=service._bounds).for_checkpoint(cut_key)
        driver = parent.with_journal(port)
        reservation = identity('worker still writing')
        owner, _ = staging_paths(store.root, store.store_id, reservation)
        held = StagingLease.create(owner)
        command = ArtifactCommand(reservation, 'begin_staging', None, store.store_id, 768,
            checkpoint_id=root['cut_id'], checkpoint_capture_id=capture_id)
        try:
            client.artifact(command)
            value = driver.put(iter((b'driver carrier',)), max_bytes=128, media_type='application/octet-stream')
            assert _amounts(service._journal)[0] == 1024
            assert _amounts(service._journal)[1][cut_key] == 256 - value.size_bytes
            with pytest.raises(ExecutionConflict):
                service._journal.close_checkpoint_storage('old-fence', cut_key=cut_key, bounds=service._bounds)
            service._journal.close_checkpoint_storage(service._fence, cut_key=cut_key, bounds=service._bounds)
            assert _amounts(service._journal)[0] == 768 + value.size_bytes
            with pytest.raises(DataflowError, match='closed'):
                driver.put(iter((b'late driver',)), max_bytes=32, media_type='application/octet-stream')
            client.artifact(replace(command, operation_id=identity('release'), kind='release_staging', owner=reservation, size_bytes=0))
            assert _amounts(service._journal)[0] == value.size_bytes
        finally:
            held.remove()
            held.close()
            driver.close()


def test_two_captures_cannot_borrow_the_same_remaining_p(tmp_path):
    with _bound_worker(tmp_path) as (parent, service, lease, work, client, _):
        from demiflow.execution.contracts.dataflow import PartitionWork
        from demiflow.execution.worker.runtime import WorkerJournalClient
        from test_module_13_native_fixture import _Loopback
        journal, fence, bounds = service._journal, service._fence, service._bounds
        other_work = PartitionWork('demiflow.partition_work.v1', identity('other work'), work.stage_id, 'p2', (), ())
        other_lease = replace(lease, allocation_id='allocation-2', boot_id='boot-2', partition_ids=('p2',))
        service.register_worker(other_lease, ('occurrence',), work=other_work, assignment_epoch=3)
        assignment = replace(client._root._grant_assignment, lease=other_lease,
            stages=tuple(replace(s,partitions=('p2',)) for s in client._root._grant_assignment.stages))
        second = WorkerJournalClient(transport=_Loopback(parent, service), lease=other_lease, bounds=bounds,
            action_id=service._action.action_id,assignment=assignment)
        second._grant_doc = dict(client._root._grant_doc)
        second = second.bind_work(other_work, assignment_epoch=3)
        root = _root(service, work, extra_units=({'stage_id': work.stage_id, 'partition_id': 'p2'},))
        cut_key = journal.register_checkpoint_storage(fence, binding=root, bounds=bounds)
        captures = []
        for current_lease, current_work in ((lease, work), (other_lease, other_work)):
            capture_id = checkpoint_capture_key(cut_key, plan_revision=0, stage_id=current_work.stage_id, partition_id=current_work.partition_id)
            journal.register_checkpoint_capture(fence, cut_key=cut_key, capture_key=capture_id,
                binding=_capture(root, service, current_lease, current_work), bounds=bounds)
            captures.append(capture_id)
        barrier, held, commands = Barrier(2), [], []
        for index, capture_id in enumerate(captures):
            reservation = identity(['competing writer', index])
            owner, _ = staging_paths(parent.root, parent.store_id, reservation)
            held.append(StagingLease.create(owner))
            commands.append(ArtifactCommand(reservation, 'begin_staging', None, parent.store_id, 768,
                checkpoint_id=root['cut_id'], checkpoint_capture_id=capture_id))
        def begin(args):
            worker, command = args
            barrier.wait(3)
            try:
                worker.artifact(command)
                return True
            except Exception as error:
                assert 'Checkpoint P' in str(error)
                return False
        try:
            with ThreadPoolExecutor(2) as pool:
                won = list(pool.map(begin, zip((client, second), commands)))
            assert sorted(won) == [False, True]
            assert _amounts(journal)[0] == 1024 and _amounts(journal)[1][cut_key] == 256
            journal.close_checkpoint_storage(fence, cut_key=cut_key, bounds=bounds)
            for winner, worker, command in zip(won, (client, second), commands):
                if winner:
                    worker.artifact(replace(command, operation_id=identity(['release', command.operation_id]),
                        kind='release_staging', owner=command.operation_id, size_bytes=0))
            assert _amounts(journal)[0] == 0
        finally:
            for handle in held:
                handle.remove()
                handle.close()


def test_work_epoch_birth_and_scope_are_rechecked_by_original_transaction(tmp_path):
    with _bound_worker(tmp_path) as (_, service, lease, work, _, _):
        root, cut_key, capture_id, _ = _register(service, lease, work)
        original = (lease.allocation_id, lease.boot_id, work.work_id, 3, 1)
        for binding, scope in ((original[:3] + (4, 1), None),
                ((lease.allocation_id, 'wrong-boot', work.work_id, 3, 1), None),
                ((lease.allocation_id, lease.boot_id, identity('wrong-work'), 3, 1), None),
                (original, identity('wrong-scope'))):
            with pytest.raises(DataflowError, match='FENCED'), service._journal.execution_guard(service._fence) as db:
                service._journal.checkpoint_capture_in_transaction(db, service._fence,
                    action_id=service._action.action_id, checkpoint_id=root['cut_id'], checkpoint_capture_id=capture_id,
                    binding=binding, allocation_scope_id=scope, bounds=service._bounds)
        assert _amounts(service._journal)[0] == 1024


def _contribution(root, lease, work, *, buffers=()):
    from demiflow.execution.contracts.dataflow import CutContribution
    from demiflow.execution.contracts.dataflow_codec import compute_participant_id
    return CutContribution(root['cut_id'], compute_participant_id(work.stage_id, work.partition_id),
        lease.boot_id, (), {}, {}, buffers, (), {}, False,
        schema='demiflow.dataflow_cut_contribution.v4', work_id=work.work_id,
        allocation_id=lease.allocation_id, assignment_epoch=3)


def test_retirement_requires_saver_ended_original_contribution_and_cleared_holds(tmp_path):
    with _bound_worker(tmp_path) as (parent, service, lease, work, _, store):
        root, cut_key, capture_id, _ = _register(service, lease, work)
        view = _scoped(store, root, capture_id)
        ref = view.put(iter((b'state bytes',)), max_bytes=128, media_type='application/octet-stream')
        parent.retain_closure(ref, owner=root['cut_id'])
        journal, fence, bounds = service._journal, service._fence, service._bounds
        saved = _contribution(root, lease, work, buffers=(ref,))
        journal.close_checkpoint_storage(fence, cut_key=cut_key, bounds=bounds)
        with pytest.raises(DataflowError, match='birth and epoch'):
            journal.retire_checkpoint_storage(fence, cut_key=cut_key, bounds=bounds,
                contributions={capture_id: (replace(saved, assignment_epoch=4),)})
        assert not journal.retire_checkpoint_storage(fence, cut_key=cut_key, bounds=bounds,
                                                     contributions={capture_id: (saved,)})
        parent.release_closure(ref, owner=root['cut_id'])
        assert not journal.retire_checkpoint_storage(fence, cut_key=cut_key, bounds=bounds)
        assert journal.retire_checkpoint_storage(fence, cut_key=cut_key, bounds=bounds,
                                                contributions={capture_id: (saved,)})
        assert journal.source_binding(capture_id) is None and journal.source_binding(cut_key) is None
        assert parent.inspect(ref) and _amounts(journal)[0] == ref.size_bytes
        view.close()


def test_native_state_atomic_double_hold_transfers_p_without_double_charge(tmp_path):
    from demiflow.execution.storage.state_artifacts import StateArtifacts
    from demiflow.execution.storage.staging import DriverArtifactPort
    from demiflow.execution.contracts.recovery_contract import document
    with _bound_worker(tmp_path) as (_, service, lease, work, _, _):
        root, cut_key, _, _ = _register(service, lease, work, size=4096)
        run, journal = service._action.context, service._journal
        purpose = DriverArtifactPort(service._action, bounds=service._bounds).for_checkpoint(cut_key).checkpoint_context()
        value = {'original': 'x' * 500}
        raw = document(value)
        assert journal.storage_usage() == 0
        assert journal.storage_admission_usage() == 4096
        saved = StateArtifacts(run, checkpoint=purpose).put('state', value)
        assert journal.storage_usage() == len(raw)
        assert journal.storage_admission_usage() == 4096
        assert _amounts(journal)[1][cut_key] == 4096 - len(raw)
        with journal._connection() as db:
            assert db.execute('SELECT bytes,checkpoint_cut_key FROM runtime_artifacts WHERE path=?', (saved['path'],)).fetchone() == (len(raw), cut_key)
            assert db.execute("SELECT 1 FROM runtime_artifacts WHERE path LIKE '%.staging'").fetchone() is None
        assert StateArtifacts(run, checkpoint=purpose).put('state', value) == saved
        assert journal.storage_usage() == len(raw)
        assert journal.storage_admission_usage() == 4096
        journal.close_checkpoint_storage(service._fence, cut_key=cut_key, bounds=service._bounds)
        assert journal.storage_usage() == len(raw)
        assert StateArtifacts(run).read(saved) == value
        from demiflow.execution.contracts.recovery_contract import RecoveryContractError
        with pytest.raises(RecoveryContractError, match='immutable artifact'):
            journal.resize_artifact(run.fence, saved['path'], len(raw) + 1)
        with pytest.raises(RecoveryContractError, match='immutable artifact'):
            journal.allocate_artifact(run.fence, saved['path'], size=len(raw) + 1)
        assert journal.storage_usage() == len(raw)


def test_native_state_never_writes_when_p_cannot_cover_atomic_double_hold(tmp_path):
    from demiflow.execution.storage.state_artifacts import StateArtifacts
    from demiflow.execution.storage.staging import DriverArtifactPort
    from demiflow.execution.contracts.errors import ExecutionBudgetExceeded
    with _bound_worker(tmp_path) as (_, service, lease, work, _, _):
        _, cut_key, _, _ = _register(service, lease, work, size=600)
        run, journal = service._action.context, service._journal
        purpose = DriverArtifactPort(service._action, bounds=service._bounds).for_checkpoint(cut_key).checkpoint_context()
        with pytest.raises(ExecutionBudgetExceeded, match='atomic state'):
            StateArtifacts(run, checkpoint=purpose).put('state', {'value': 'x' * 400})
        assert journal.storage_usage() == 0
        assert journal.storage_admission_usage() == 600 and _amounts(journal)[1][cut_key] == 600
        assert not list((run.directory / 'state').glob('*.json'))
        with journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_artifacts').fetchone() == (0,)


def _coordinator(parent, service, work, *, partitions=None, checkpoint_storage_bytes=None,
                 transaction=True, proved_p=False):
    """Small-P calls are transaction components; no-P always uses real seal checks."""
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.contracts.dataflow_codec import compute_physical_digest, compute_graph_digest
    from demiflow.execution.seal.plan import seal_dataflow
    from test_runtime_v3_d import make_physical, make_graph
    # This fixture drives an empty platform terminal. Generation adoption now
    # requires its actual original seal instead of an unregistered plan object.
    graph = make_graph(service._action.action_id, kinds=('source','terminal'))
    from demiflow.execution.contracts.dataflow import InputPort, SourceSnapshot, ExchangeSpec
    graph = replace(graph, nodes=(replace(graph.nodes[0], kernel=replace(
        graph.nodes[0].kernel, kind='items', configuration={'count':0})),
        replace(graph.nodes[1], kernel=replace(graph.nodes[1].kernel,
            kind='take_all', inputs=(InputPort('in','incremental','none',None),)))))
    graph = replace(graph, dag_id=compute_graph_digest(graph))
    from demiflow.data.sources import ItemsSource
    from demiflow.execution.contracts.dataflow import CompiledDataflow, ProgramDeclaration
    from demiflow.execution.seal.plan import stage_dataflow_programs
    graph = stage_dataflow_programs(CompiledDataflow(graph,(ProgramDeclaration(graph.sources[0],
        None,ItemsSource(()),None,{}),)),action=service._action,store=parent,bounds=service._bounds)
    physical = make_physical(service._action.action_id, graph, parent,
                             partitions=(work.partition_id,) if partitions is None else partitions, plan_revision=0)
    physical = replace(physical,
        schema='demiflow.physical_dataflow.v5' if checkpoint_storage_bytes is None else 'demiflow.physical_dataflow.v6',
        checkpoint_storage_bytes=checkpoint_storage_bytes, stages=(replace(physical.stages[0], stage_id=work.stage_id),),
        sources=(SourceSnapshot(graph.sources[0],'items',{'count':0},True,'seek',None),),
        residency=replace(physical.residency,simultaneous_groups=((work.stage_id,),)), bounds=service._bounds,
        exchanges=tuple(ExchangeSpec(identity(['fixture-channel',e.edge_id]),e.edge_id,
            physical.stages[0].partitions,physical.stages[0].partitions,'memory_incremental','forward',(),None,0,
            1,1024,0,physical.policy.store_id,'original empty structural graph') for e in graph.edges))
    if proved_p:
        from demiflow.execution.compiler_support.capabilities import (
            checkpoint_storage_requirement, checkpoint_capture_memory)
        assert checkpoint_storage_bytes is None and not transaction
        amount = checkpoint_storage_requirement(graph, physical.stages, bounds=physical.bounds,
            exchanges=physical.exchanges, residency=physical.residency, policy=physical.policy,
            splits=physical.splits, sources=physical.sources)
        memory = checkpoint_capture_memory(graph, physical.stages[0], bounds=physical.bounds,
            splits=physical.splits, sources=physical.sources, stages=physical.stages,
            exchanges=physical.exchanges, policy=physical.policy)
        assert amount is not None and memory is not None
        business = sum(n.kernel.profile.requests['memory_bytes'] for n in graph.nodes)
        physical = replace(physical, schema='demiflow.physical_dataflow.v6',
            checkpoint_storage_bytes=amount,
            stages=(replace(physical.stages[0], resident_bytes=business+memory.additional_bytes,
                profile=replace(physical.stages[0].profile, requests={
                    **physical.stages[0].profile.requests, 'memory_bytes':business+memory.additional_bytes})),),
            residency=replace(physical.residency, required_spill_bytes=amount))
        checkpoint_storage_bytes = amount
    physical = replace(physical, plan_id=compute_physical_digest(physical))
    if checkpoint_storage_bytes is not None and transaction:
        from test_module_13_p_fixture_support import register_transaction_seal
        register_transaction_seal(graph, physical)
    seal_dataflow(service._action, graph, physical, store=parent)
    if checkpoint_storage_bytes is not None:
        run = service._action.context
        run.journal.reserve_checkpoint_plan(run.fence, service._action.action_id, physical_digest=physical.plan_id)
    return DataflowCheckpointCoordinator(service._action, physical, store=parent, driver_service=service)


def _membership(work, lease):
    """Use the fixture's original logical work and physical owner."""
    return dict(work_specs={work.work_id: work},
        work_assignments={work.work_id: (lease.allocation_id, lease.boot_id, 3)},
        completed_work={}, chunk_frontiers={}, handoff_completions={})


def test_transaction_registered_already_completed_work_retires_without_a_synthetic_saver(tmp_path):
    from demiflow.execution.contracts.dataflow import WORK_COMPLETION_MEDIA
    from demiflow.execution.contracts.dataflow_codec import compute_participant_id
    from test_work_completion_contract import completion
    with _bound_worker(tmp_path) as (parent, service, lease, work, _, _):
        coordinator = _coordinator(parent, service, work, checkpoint_storage_bytes=65536)
        context, bounds = service._action.context, coordinator._physical.bounds
        cut = coordinator.begin(final=False, checkpoint_storage_bytes=65536, **_membership(work, lease))
        done = completion(run_id=context.ref.run_id, action_id=service._action.action_id,
            attempt=context.attempt, fence=context.fence, plan_id=coordinator._physical.plan_id,
            stage_id=work.stage_id, partition_id=work.partition_id, work_id=work.work_id,
            participant_id=compute_participant_id(work.stage_id, work.partition_id),
            allocation_id=lease.allocation_id, boot_id=lease.boot_id, assignment_epoch=3)
        raw = encode_wire(done, type_name='WorkCompletion', bounds=bounds)
        ref = parent.put(iter((raw,)), max_bytes=len(raw), media_type=WORK_COMPLETION_MEDIA)
        registration = coordinator.register_capture(cut.cut_id,
            logical_unit=(work.stage_id, work.partition_id), works={work.work_id: work},
            assignments={}, completed={work.work_id: ref})
        binding = service._journal.source_binding(registration.capture_id)
        assert binding['works'] == [] and len(binding['completed']) == 1
        contribution, = coordinator._pending[cut.cut_id].saved_captures[registration.capture_id]
        assert contribution.completion_ref == ref and contribution.local_boundary_ref is None
        assert not coordinator._pending[cut.cut_id].captured_events
        coordinator.abort(cut.cut_id, reason='finish real completed registration test')
        assert service._journal.source_binding(registration.capture_id) is None
        coordinator.close()


def test_transaction_coordinator_registers_before_returning_request_and_old_contribution_is_not_saver_ack(tmp_path):
    with _bound_worker(tmp_path) as (parent, service, lease, work, _, _):
        coordinator = _coordinator(parent, service, work, checkpoint_storage_bytes=1024)
        cut = coordinator.begin(final=False, checkpoint_storage_bytes=1024, **_membership(work, lease))
        with pytest.raises(DataflowError, match='sealed edge'):
            coordinator.register_capture(cut.cut_id, logical_unit=(work.stage_id, work.partition_id),
                works={work.work_id: work}, assignments={work.work_id: (lease.allocation_id, lease.boot_id, 3)},
                completed={}, material_only=True,
                gap_binding={'target_partition': work.partition_id, 'edge_id': 'undeclared', 'route_epoch': 0})
        registration = coordinator.register_capture(cut.cut_id, logical_unit=(work.stage_id, work.partition_id),
            works={work.work_id: work}, assignments={work.work_id: (lease.allocation_id, lease.boot_id, 3)}, completed={})
        binding = service._journal.source_binding(registration.capture_id)
        assert binding['request_digest'] == wire_digest(registration.request, 'CutRequest', service._bounds)
        assert registration == coordinator.register_capture(cut.cut_id, logical_unit=(work.stage_id, work.partition_id),
            works={work.work_id: work}, assignments={work.work_id: (lease.allocation_id, lease.boot_id, 3)}, completed={})
        value = _contribution({'cut_id': cut.cut_id}, lease, work)
        coordinator.contribute(value)
        coordinator.abort_pending(cut, reason='caller stop')
        assert service._journal.source_binding(registration.capture_id) is not None
        assert not coordinator.close()


def test_transaction_coordinator_new_saved_path_retires_after_original_candidate_cleanup(tmp_path):
    with _bound_worker(tmp_path) as (parent, service, lease, work, _, _):
        coordinator = _coordinator(parent, service, work, checkpoint_storage_bytes=1024)
        cut = coordinator.begin(final=False, checkpoint_storage_bytes=1024, **_membership(work, lease))
        registration = coordinator.register_capture(cut.cut_id, logical_unit=(work.stage_id, work.partition_id),
            works={work.work_id: work}, assignments={work.work_id: (lease.allocation_id, lease.boot_id, 3)}, completed={})
        value = _contribution({'cut_id': cut.cut_id}, lease, work)
        coordinator.contribute_saved(registration.capture_id, value)
        coordinator.abort_pending(cut, reason='saved candidate intentionally discarded')
        assert service._journal.source_binding(registration.capture_id) is None
        assert coordinator.close()


def test_transaction_actual_coordinator_sink_state_and_ack_share_p_without_polluting_original_sink(tmp_path):
    from demiflow.execution.storage.state_artifacts import StateArtifacts
    from test_runtime_v3_d import make_adapter, make_kernel, runtime_services, SINK_ID
    from demiflow.execution.outputs.terminal_blocks import TerminalBlocks
    with _bound_worker(tmp_path) as (parent, service, lease, work, _, _):
        coordinator = _coordinator(parent, service, work, checkpoint_storage_bytes=1 << 20)
        physical = coordinator._physical
        sink = make_adapter(service._action, physical, parent)
        services = runtime_services(service._action, physical, parent)
        services = replace(services, assignment=replace(services.assignment,
            lease=replace(services.assignment.lease, partition_ids=(work.partition_id,))))
        from demiflow.execution.outputs.manifests import build_work_manifest, MANIFEST_MEDIA
        from demiflow.execution.contracts.recovery_contract import document
        blocks = TerminalBlocks(services, work.partition_id, reconcile_tail=True)
        try:
            raw = document(build_work_manifest(action_id=service._action.action_id, sink_id=SINK_ID,
                work=work, partitions=blocks.manifest_partitions(), columns=None, schema_ref=None,
                non_mapping_values=False, bounds=physical.bounds))
        finally:
            blocks.close()
        partition = parent.put(iter((raw,)), max_bytes=len(raw), media_type=MANIFEST_MEDIA)
        original_store = sink._store
        original_cache = sink._verified_leaves
        cut = coordinator.begin(final=False, checkpoint_storage_bytes=1 << 20, **_membership(work, lease))
        registration = coordinator.register_capture(cut.cut_id, logical_unit=(work.stage_id, work.partition_id),
            works={work.work_id: work}, assignments={work.work_id: (lease.allocation_id, lease.boot_id, 3)}, completed={})
        value = replace(_contribution({'cut_id': cut.cut_id}, lease, work), sinks={SINK_ID: partition})
        coordinator.contribute_saved(registration.capture_id, value)
        image = coordinator.commit(cut.cut_id, sinks={SINK_ID: sink})
        fact = service._journal.execution_commit(image.commit_id)
        assert fact['status'] == 'acked'
        carrier = StateArtifacts(service._action.context).read(fact['prepared']['state']['dataflow-cut-v3'])
        assert carrier['image']['payload']['cut']['cut_id'] == cut.cut_id
        assert sink._store is original_store and sink._verified_leaves is original_cache
        assert not hasattr(sink, '_checkpoint')
        assert service._journal.source_binding(registration.capture_id) is None
        assert coordinator.close()
        with service._journal._connection() as db:
            assert db.execute("SELECT 1 FROM runtime_artifacts WHERE path LIKE '%.staging'").fetchone() is None
            assert db.execute('SELECT 1 FROM runtime_sources WHERE checkpoint_cut_key IS NOT NULL').fetchone() is None
        # The parent is still a normal live action writer, not a closed cut port.
        independent = parent.put(iter((b'next independent operation',)), max_bytes=64, media_type='application/octet-stream')
        assert parent.inspect(independent)


def test_capture_identity_is_closed_and_paired_on_the_real_command_wire():
    from demiflow.execution.contracts.dataflow_codec import decode_wire, decode_artifact_command
    from test_runtime_v3_x import make_bounds
    command = ArtifactCommand(identity('wire'), 'begin_staging', None, 'store', 16,
        checkpoint_id=identity('cut'), checkpoint_capture_id=identity('capture'))
    assert decode_wire(encode_wire(command, type_name='ArtifactCommand', bounds=make_bounds()),
                       type_name='ArtifactCommand', bounds=make_bounds()) == command
    for changes in ({'checkpoint_capture_id': None}, {'checkpoint_id': None},
                    {'checkpoint_capture_id': 'not-a-digest'}, {'kind': 'pin'}):
        with pytest.raises(DataflowError):
            replace(command, **changes)
    payload = asdict(command)
    payload.pop('checkpoint_capture_id')
    with pytest.raises(DataflowError, match='closed'):
        decode_artifact_command(payload, work_wire=True)


def test_transaction_memory_completed_capture_uses_inline_original_proof_without_creating_completion_artifact(tmp_path):
    from test_work_completion_contract import completion
    with _bound_worker(tmp_path) as (parent, service, lease, work, _, _):
        coordinator = _coordinator(parent, service, work, checkpoint_storage_bytes=1024)
        run, journal = service._action.context, service._journal
        value = completion(run_id=run.ref.run_id, action_id=service._action.action_id,
            attempt=run.attempt, fence=run.fence, plan_id=coordinator._physical.plan_id,
            stage_id=work.stage_id, partition_id=work.partition_id, work_id=work.work_id,
            allocation_id=lease.allocation_id, boot_id=lease.boot_id)
        with journal._connection() as db:
            before = db.execute('SELECT count(*) FROM runtime_dataflow_objects').fetchone()
        cut = coordinator.begin(final=False, checkpoint_storage_bytes=1024, **_membership(work, lease))
        registered = coordinator.register_capture(cut.cut_id, logical_unit=(work.stage_id, work.partition_id),
            works={work.work_id: work}, assignments={}, completed={work.work_id: value})
        original = journal.source_binding(registered.capture_id)
        assert original['works'] == [] and original['completed'][0]['completion']['kind'] == 'inline'
        with journal._connection() as db:
            assert db.execute('SELECT count(*) FROM runtime_dataflow_objects').fetchone() == before
        coordinator.contribute_saved(registered.capture_id, _contribution({'cut_id': cut.cut_id}, lease, work))
        coordinator.abort_pending(cut, reason='original memory result captured and discarded')
        assert journal.source_binding(registered.capture_id) is None
        assert coordinator.close()


def test_plain_driver_growth_cannot_top_up_or_reopen_a_cut_owned_reservation(tmp_path):
    with _bound_worker(tmp_path) as (_, service, lease, work, client, store):
        from demiflow.execution.contracts.recovery_contract import RecoveryContractError
        root, cut_key, capture_id, _ = _register(service, lease, work)
        reservation = identity('cannot change purpose')
        owner, _ = staging_paths(store.root, store.store_id, reservation)
        held = StagingLease.create(owner)
        command = ArtifactCommand(reservation, 'begin_staging', None, store.store_id, 64,
            checkpoint_id=root['cut_id'], checkpoint_capture_id=capture_id)
        try:
            client.artifact(command)
            with pytest.raises(DataflowError, match='different checkpoint'):
                service._journal.grow_dataflow_staging(service._fence, reservation, 512,
                                                       ceiling=service._bounds.max_spill_bytes)
            assert _amounts(service._journal)[0] == 1024
            service._journal.close_checkpoint_storage(service._fence, cut_key=cut_key, bounds=service._bounds)
            with pytest.raises(DataflowError, match='different checkpoint'):
                service._journal.grow_dataflow_staging(service._fence, reservation, 512,
                                                       ceiling=service._bounds.max_spill_bytes)
            assert _amounts(service._journal)[0] == 64
            client.artifact(replace(command, operation_id=identity('release'), kind='release_staging', owner=reservation, size_bytes=0))
        finally:
            held.remove()
            held.close()


def test_additive_cut_index_preserves_native_batch_membership_writer(tmp_path):
    import hashlib
    from types import SimpleNamespace
    from demiflow.execution.contracts.record_codec import encode_document
    from demiflow.execution.kernels.batch_membership import NativeBatchMembership
    from test_runtime_v3_d import make_record
    def configure(service):
        service._batch_nodes = {identity('occurrence'): {'max_batch': 2, 'partitions': ('partition-1',)}}
    with _bound_worker(tmp_path, configure=configure, occurrence=identity('occurrence')) as (parent, service, _, work, client, store):
        membership = NativeBatchMembership(SimpleNamespace(journal=client, store=store, bounds=parent._bounds,
            assignment=SimpleNamespace(action_id=service._action.action_id), work=work, assignment_epoch=3), identity('occurrence'), work.partition_id)
        record = make_record(0, {'original': 1}, parent._bounds)
        membership.bind(0, (record,))
        assert membership.expected(0) == [[record.record_id, hashlib.sha256(encode_document(record, parent._bounds)).hexdigest()]]


def test_transaction_global_material_context_does_not_authorize_another_unit_capture(tmp_path):
    """Real local P registration sees a closed global context but owns one unit."""
    from demiflow.execution.contracts.dataflow import PartitionWork, WorkerEvent
    from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id, compute_participant_id
    from demiflow.execution.contracts.chunk_checkpoint import CUT_SCHEMA
    with _bound_worker(tmp_path) as (parent, service, lease, work, _, _):
        coordinator = _coordinator(parent, service, work, partitions=(work.partition_id, 'second'), checkpoint_storage_bytes=4096)
        foreign = PartitionWork('demiflow.partition_work.v1', compute_whole_work_id(
            service._action.action_id, 0, work.stage_id, 'second'), work.stage_id, 'second', (), (), None)
        works = {item.work_id: item for item in (work, foreign)}
        owners = {work.work_id: (lease.allocation_id, lease.boot_id, 3),
                  foreign.work_id: ('foreign-allocation', 'foreign-boot', 9)}
        original = coordinator.begin(final=False, work_specs=works, work_assignments=owners,
            completed_work={}, chunk_frontiers={}, handoff_completions={}, checkpoint_storage_bytes=4096)
        # This component isolates event authorization after native registration.
        # Dynamic chunk admission is tested with actual sealed domain members;
        # a whole plan cannot acquire it just by changing its request schema.
        request = replace(original, schema=CUT_SCHEMA)
        pending = coordinator._pending[request.cut_id]
        pending.request = pending.initial_request = request
        from demiflow.execution.checkpoint.coordinator import CaptureRegistration
        from demiflow.execution.contracts.local_boundary import checkpoint_capture_key, checkpoint_logical_unit_id
        coordinates = dict(plan_revision=0, stage_id=work.stage_id, partition_id=work.partition_id)
        capture_id = checkpoint_capture_key(pending.storage_key, **coordinates)
        service._journal.register_checkpoint_capture(service._fence, cut_key=pending.storage_key,
            capture_key=capture_id, bounds=service._bounds, binding=dict(
                schema='demiflow.checkpoint_capture.v1', cut_key=pending.storage_key, cut_id=request.cut_id,
                unit_id=checkpoint_logical_unit_id(**coordinates), plan_revision=0, role='business',
                request_digest=wire_digest(request, 'CutRequest', service._bounds), completed=[], gap=None,
                works=[dict(work_id=work.work_id, work_digest=wire_digest(work, 'PartitionWork', service._bounds),
                    allocation_id=lease.allocation_id, boot_id=lease.boot_id, assignment_epoch=3,
                    allocation_scope_id=None)]))
        registration = CaptureRegistration(capture_id, 'business', request,
            (work.stage_id, work.partition_id), frozenset((work.work_id,)))
        pending.captures[capture_id] = registration
        assert registration.request is request and pending.request is request
        assert registration.work_ids == frozenset((work.work_id,))
        binding = service._journal.source_binding(registration.capture_id)
        assert [item['work_id'] for item in binding['works']] == [work.work_id]
        assert binding['request_digest'] == wire_digest(request, 'CutRequest', service._bounds)
        def event(item):
            allocation, boot, epoch = owners[item.work_id]
            return WorkerEvent('demiflow.dataflow_event.v4', 'checkpoint_released', identity(item.work_id),
                service._action.context.ref.run_id, service._action.context.attempt, service._fence,
                allocation, boot, 0, 'scope', 1, None,
                {'cut_id': request.cut_id, 'capture_id': registration.capture_id}, item.work_id, epoch)
        assert coordinator._capture_event(event(work)) == (pending, registration)
        with pytest.raises(DataflowError, match='registered original owner'):
            coordinator._capture_event(event(foreign))
        value = _contribution({'cut_id': request.cut_id}, lease, work)
        foreign_value = replace(value, work_id=foreign.work_id,
            participant_id=compute_participant_id(foreign.stage_id, foreign.partition_id),
            allocation_id='foreign-allocation', boot_id='foreign-boot', assignment_epoch=9)
        with pytest.raises(DataflowError, match='original business capture'):
            coordinator.contribute_saved(registration.capture_id, foreign_value)
        assert not pending.saved_captures and not pending.contributions
        coordinator.abort_pending(request, reason='scope rejection proof')


def test_registering_downstream_keeps_original_uncaptured_work_and_completion_authority(tmp_path):
    from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id, compute_participant_id
    from test_work_completion_contract import completion
    with _bound_worker(tmp_path, partitions=('p1', 'p2')) as (store, service, lease, first, _, _):
        second = replace(first, work_id=compute_whole_work_id(service._action.action_id, 0, first.stage_id, 'p2'),
                         partition_id='p2')
        other = replace(lease, allocation_id='second-allocation', boot_id='second-boot', partition_ids=('p2',))
        service.register_worker(other, ('occurrence',), work=second, assignment_epoch=4)
        c = _coordinator(store, service, first, partitions=('p1', 'p2'))
        try:
            works = {work.work_id: work for work in (first, second)}
            owners = {first.work_id: (lease.allocation_id, lease.boot_id, 3),
                      second.work_id: (other.allocation_id, other.boot_id, 4)}
            request = c.begin(final=False, participants=tuple(compute_participant_id(w.stage_id, w.partition_id)
                for w in works.values()), work_specs=works, work_assignments=owners, completed_work={},
                chunk_frontiers={}, handoff_completions={}, checkpoint_storage_bytes=None)
            registered = c.register_capture(request.cut_id, logical_unit=(first.stage_id, first.partition_id),
                works={first.work_id: first}, assignments={first.work_id: owners[first.work_id]}, completed={})
            assert set(registered.request.work_specs) == {first.work_id}
            pending = c._pending[request.cut_id]
            assert dict(pending.request.work_specs) == works
            run = service._action.context
            done = completion(run_id=run.ref.run_id, action_id=service._action.action_id, attempt=run.attempt,
                fence=run.fence, plan_id=c._physical.plan_id, stage_id=second.stage_id,
                partition_id=second.partition_id, work_id=second.work_id,
                participant_id=compute_participant_id(second.stage_id, second.partition_id),
                allocation_id=other.allocation_id, boot_id=other.boot_id, assignment_epoch=4)
            assert c._validate_completion_owner(pending.request, done) is done
            with pytest.raises(DataflowError, match='original run authority'):
                c._validate_completion_owner(pending.request, replace(done, assignment_epoch=5))
            with pytest.raises(DataflowError, match='capture'):
                c._require_capture_scope(pending)
            c.register_capture(request.cut_id, logical_unit=(second.stage_id, second.partition_id),
                works={second.work_id: second}, assignments={second.work_id: owners[second.work_id]}, completed={})
            assert dict(pending.request.work_specs) == works
            assert dict(pending.request.work_assignments) == owners
        finally:
            c.close()
