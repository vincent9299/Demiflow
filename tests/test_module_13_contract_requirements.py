"""M13 consumer contracts: complete graph budgets, publication order and held reads."""
from contextlib import nullcontext
from dataclasses import replace
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.checkpoint import coordinator, history, chunk_inheritance
from demiflow.execution.checkpoint.commit import CommitCoordinator
from demiflow.execution.contracts.dataflow import ArtifactRef, Bounds, ChunkPolicy, HistoricalBinding, WORK_COMPLETION_MEDIA
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity, RecoveryContractError
from test_runtime_v3_d import env


def bounds():
    return Bounds(max_nodes=64, max_edges=64, max_partitions=16, max_depth=32,
        max_control_bytes=1 << 20, max_row_bytes=65536, max_batch_bytes=1 << 20,
        max_resident_bytes=1 << 26, max_spill_bytes=1 << 28, max_state_bytes=1 << 20,
        max_pending_events=1024, max_open_files=64, max_output_rows=10000, timeout_ms=60000)


def policy(letter='a', *, memory=False):
    return ChunkPolicy('demiflow.chunk-policy.v1', letter * 64, (letter * 64,),
        ('c' * 64,), 2, 1024, 2, 'memory_incremental' if memory else 'durable_incremental',
        8192, 0 if memory else 8192, 1024, 128, 256)


@pytest.mark.parametrize('one_stage', [False, True])
def test_one_cut_budget_passes_original_full_graph_and_sources(monkeypatch, one_stage):
    from demiflow.execution.worker import checkpoint_budget as worker
    from demiflow.execution.outputs import sinks
    graph, sources, sealed_policy = object(), (object(), object()), object()
    stages = (NS(stage_id='s1', occurrences=('a' * 64,), partitions=('p1', 'p2')),)
    if not one_stage:
        stages += (NS(stage_id='s2', occurrences=('b' * 64,), partitions=('p3',)),)
    policies = {value.domain_id: value for value in (policy(), policy('b', memory=True))}
    calls = []
    def work(g, ss, **kw):
        assert g is graph and ss is stages and kw['sources'] is sources
        assert kw['chunk_policies'] is policies
        calls.append('work')
        return {s.stage_id: NS(state_bytes=10, local_bytes=20, channel_bytes=30,
            gap_bytes=40, memory=NS(additional_bytes=100)) for s in stages}
    def chunks(g, ss, **kw):
        assert g is graph and ss is stages and kw['sources'] is sources
        assert kw['chunk_policies'] is policies
        calls.append('chunk')
        return NS(material_bytes=60, frontier_bytes=70, local_bytes=80, memory=NS(additional_bytes=100))
    def windows(g, ss, **kw):
        assert g is graph and ss is stages and kw['sources'] is sources
        assert kw['chunk_policies'] is policies
        return {s.stage_id: NS(admission_units=2, entries={'original': NS(terminal_rows=3)}) for s in stages}
    def row_format(g, **kw):
        assert g is graph and kw['sources'] is sources and kw['policy'] is sealed_policy
        return (100, 200, 300, None)
    def publication(g, ss, *, bounds, terminal_tail_bytes):
        assert g is graph and ss is stages
        assert terminal_tail_bytes == {s.stage_id: 600 for s in stages}
        calls.append('publication')
        return 500
    monkeypatch.setattr(worker, 'work_snapshot_bounds', work)
    monkeypatch.setattr(worker, 'checkpoint_work_windows', windows)
    monkeypatch.setattr(worker, 'checkpoint_row_format_bound', row_format)
    monkeypatch.setattr(worker, 'chunk_snapshot_overhead', chunks)
    monkeypatch.setattr(sinks, 'publication_storage_bound', publication)
    monkeypatch.setattr(sinks, 'completion_business_minimum', lambda **kw: 1)
    from demiflow.execution.storage import staging
    monkeypatch.setattr(staging, 'staging_growth_step', lambda limit: 100)
    b = bounds()
    result = coordinator.checkpoint_storage_bound(graph, stages, bounds=b,
        policy=sealed_policy, sources=sources, chunk_policies=policies)
    # Every original logical writer, one shared carrier pair, one domain
    # overhead, and the two real phases of the full-graph publication writer.
    writers = sum(len(s.partitions) for s in stages)
    assert result == writers * (10 + 20 + 68 + 30 + 40 + 100) + 2 + 2 * b.max_state_bytes + 1000 + 60 + 300
    assert calls == ['chunk', 'work', 'publication']
    assert coordinator.checkpoint_storage_bound(graph, stages, bounds=replace(b, max_spill_bytes=result),
        policy=sealed_policy, sources=sources, chunk_policies=policies) is None


@pytest.mark.parametrize('changes', [dict(chunk_policy=policy(), chunk_policies={}),
    dict(chunk_policy=object()), dict(chunk_policies={'wrong': policy()}), dict(chunk_policies={'a': object()})])
def test_invalid_domain_forms_fail_before_provider_queries(changes, monkeypatch):
    from demiflow.execution.worker import checkpoint_budget
    monkeypatch.setattr(checkpoint_budget, 'chunk_snapshot_overhead', lambda *a, **k: pytest.fail('provider called'))
    with pytest.raises(DataflowError, match='INVALID_CONTRACT'):
        coordinator.checkpoint_storage_bound(object(), (), bounds=bounds(), **changes)


def test_no_chunk_sources_still_reach_original_worker_query(monkeypatch):
    from demiflow.execution.worker import checkpoint_budget
    from demiflow.execution.outputs import sinks
    sources = (object(),)
    def unproved(graph, stages, **kw):
        assert kw['sources'] is sources and 'chunk_policies' not in kw
        return None
    monkeypatch.setattr(checkpoint_budget, 'work_snapshot_bounds', unproved)
    monkeypatch.setattr(sinks, 'publication_storage_bound', lambda *a, **k: 1)
    assert coordinator.checkpoint_storage_bound(object(), (object(), object()),
        bounds=bounds(), policy=object(), sources=sources) is None


def publication_fixture(monkeypatch, *, reused=False, damaged=False):
    from demiflow.execution.outputs import sinks as output
    log = []
    commit_id = identity(['run', 'action', 1])
    fact = dict(action_id='action', sequence=1, commit_id=commit_id, status='prepared',
        intent=dict(sinks=['first', 'second'], states=[], requires_ack=False),
        prepared=dict(sinks={'first': {'original': 1}, 'second': {'original': 2}}, state={}), receipts={})
    class Sink:
        def __init__(self, key):
            self.key = key
            self.receipt = self.result() if reused else None
        def result(self):
            return dict(commit_id=commit_id, sink_id=self.key, status='committed', data={})
        def inspect(self, prepared, context):
            log.append(('inspect', self.key))
            return self.receipt
        def commit(self, prepared, context):
            log.append(('commit', self.key))
            self.receipt = self.result()
            if damaged and self.key == 'second':
                self.receipt['commit_id'] = 'wrong'
            return self.receipt
    sinks = {key: Sink(key) for key in fact['intent']['sinks']}
    def publish(db, cid, key, receipt):
        assert cid == commit_id
        log.append(('receipt', key))
        fact['receipts'][key] = receipt
    def confirm(fence, cid, *, expected, status):
        log.append(('confirm', status))
        fact['status'] = status
    journal = NS(execution_guard=lambda *a: nullcontext(None),
        claim_publication_dispatch=lambda *a: True, publish_receipt=publish,
        confirm_commit=confirm, execution_commit=lambda cid: fact)
    run = NS(ref=NS(run_id='run'), attempt=1, fence='fence', journal=journal, check_stop=lambda: None)
    c = CommitCoordinator(NS(action_id='action', context=run))
    c._artifacts = NS(read=lambda ref: pytest.fail('unexpected state read'))
    monkeypatch.setattr(output, 'publication_has_no_lookup', lambda *a: False)
    def settle(sink, prepared, receipt, context):
        assert prepared is fact['prepared']['sinks'][sink.key]
        assert receipt is sink.receipt and context.commit_id == commit_id
        assert sink.key in fact['receipts']
        assert fact['status'] == 'prepared'
        log.append(('settle', sink.key))
    monkeypatch.setattr(output, 'settle_publication_staging', settle, raising=False)
    return c, fact, sinks, log, settle


@pytest.mark.parametrize('reused', [False, True])
def test_each_original_atomic_settles_before_next_sink_and_final_commit(monkeypatch, reused):
    c, fact, sinks, log, _ = publication_fixture(monkeypatch, reused=reused)
    assert c._finish(fact, sinks, None)['status'] == 'acked'
    assert log.index(('receipt', 'first')) < log.index(('settle', 'first')) < log.index(('receipt', 'second'))
    assert log.index(('confirm', 'data_committed')) > log.index(('settle', 'second'))
    assert sum(x[0] == 'commit' for x in log) == (0 if reused else 2)


def test_settlement_failure_keeps_prepared_and_reuses_receipts_on_retry(monkeypatch):
    from demiflow.execution.outputs import sinks as output
    c, fact, sinks, log, settle = publication_fixture(monkeypatch)
    def fail(*args):
        raise OSError('original settlement unavailable')
    monkeypatch.setattr(output, 'settle_publication_staging', fail)
    with pytest.raises(OSError, match='settlement unavailable'):
        c._finish(fact, sinks, None)
    assert fact['status'] == 'prepared' and set(fact['receipts']) == {'first'}
    assert ('commit', 'second') not in log
    assert not any(x[0] == 'confirm' for x in log)
    monkeypatch.setattr(output, 'settle_publication_staging', settle)
    assert c._finish(fact, sinks, None)['status'] == 'acked'
    assert sum(x[0] == 'commit' for x in log) == 2


def test_bad_receipt_never_settles_that_sink_or_confirms(monkeypatch):
    c, fact, sinks, log, _ = publication_fixture(monkeypatch, damaged=True)
    with pytest.raises(RecoveryContractError, match='another commit'):
        c._finish(fact, sinks, None)
    assert fact['status'] == 'prepared'
    assert ('settle', 'first') in log and ('settle', 'second') not in log
    assert not any(x[0] == 'confirm' for x in log)


@pytest.mark.parametrize('direct_verifier', [False, True], ids=['actual_run_port', 'actual_14_component'])
def test_native_publication_staging_unknown_keeps_receipt_for_retry(env, monkeypatch, direct_verifier):
    """Real 12 cleanup must block ACK until its own original temporary settles."""
    from pathlib import Path
    from demiflow.execution.checkpoint import commit as native
    from demiflow.execution.outputs.block_sink import BlockSink
    from demiflow.execution.storage.artifact_proof import ArtifactProofs
    from demiflow.execution.contracts.recovery_contract import SourcePosition
    sink, calls, staging = BlockSink(env.action, 'sink'), [], []
    verifier = ArtifactProofs()
    if direct_verifier:
        # Exercise actual 12 cleanup independently of the still migrating 01
        # verifier wrapper. The other parameter uses that unmodified run port.
        monkeypatch.setattr(env.run, 'artifact_proof_verifier', lambda: verifier)
    original = sink.commit
    def publish(prepared, context):
        calls.append(context.commit_id)
        return original(prepared, context)
    monkeypatch.setattr(sink, 'commit', publish)
    def after_receipt(point, commit_id):
        if point == 'after_sink_receipt':
            marker = sink.root / (commit_id + '.json')
            path = marker.with_name(marker.name + '.staging')
            path.write_bytes(marker.read_bytes())
            staging.append(path)
    unlink = Path.unlink
    def unavailable(path, *args, **kw):
        if path in staging:
            raise OSError('original publication staging still owned')
        return unlink(path, *args, **kw)
    owner = CommitCoordinator(env.action)
    try:
        with monkeypatch.context() as failure:
            failure.setattr(native, 'fault_point', after_receipt)
            failure.setattr(Path, 'unlink', unavailable)
            with pytest.raises((OSError, DataflowError, RecoveryContractError)):
                owner.commit(1, outputs={'sink':(sink, ({'x':1},))}, position=SourcePosition('input', 1))
        fact = env.run.journal.execution_commit(calls[0])
        assert fact['status'] == 'prepared' and set(fact['receipts']) == {'sink'}
        result, = owner.recover({'sink':sink})
        assert result['status'] == 'acked' and len(calls) == 1
        assert all(not path.exists() for path in staging)
        with env.run.journal._connection() as db:
            assert db.execute("SELECT 1 FROM runtime_artifacts WHERE path LIKE '%.staging'").fetchone() is None
    finally:
        for path in staging:
            unlink(path, missing_ok=True)
            env.run.release_temporaries([path])
        with monkeypatch.context() as cleanup:
            cleanup.setattr(env.run, 'artifact_proof_verifier', lambda: verifier)
            owner.recover({'sink':sink})


def test_inheritance_keeps_exact_public_admission_threshold():
    from demiflow.execution.contracts.control_memory import owned_control_memory
    ref = ArtifactRef('e' * 64, 128, 'run', 'e' * 64, WORK_COMPLETION_MEDIA)
    last_image, retained = b'x' * 64, {'original': b'y' * 64}
    held = owned_control_memory((last_image, retained), maximum=bounds().max_resident_bytes)
    reads = []
    def read(*a, **k):
        reads.append(True)
        raise OSError('admitted read')
    b = replace(bounds(), max_resident_bytes=held + 2 * ref.size_bytes + 255)
    c = NS(_last_image=last_image, _store=NS(read=read), _physical=NS(bounds=b))
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        chunk_inheritance.read(c, 'work', ref, maximum=ref.size_bytes, retained=retained)
    assert not reads
    c._physical.bounds = replace(b, max_resident_bytes=b.max_resident_bytes + 1)
    with pytest.raises(OSError, match='admitted read'):
        chunk_inheritance.read(c, 'work', ref, maximum=ref.size_bytes, retained=retained)
    assert reads == [True]


def test_history_second_read_keeps_live_plan_raw_and_outer_charge(monkeypatch):
    ref = ArtifactRef('f' * 64, 10, 'run', 'f' * 64, 'application/json')
    binding = HistoricalBinding(history.DATAFLOW_SEALED_SCHEMA, ref, ref, True, None, None)
    plan, calls, b = {'padding': 'x' * 5000}, [], bounds()
    def read(store, ref, **kw):
        calls.append(kw)
        return plan if len(calls) == 1 else {}
    monkeypatch.setattr(history, '_store_read_json', read)
    result = history.validate_resume_compatibility(binding, store=NS(inspect=lambda ref: True),
        bounds=b, retained=4096)
    assert not result.supported  # Malformed historical bytes grant no execution.
    assert len(calls) == 2 and all(c['bounds'] is b for c in calls)
    assert calls[0]['retained'] > 4096
    assert calls[1]['retained'] > calls[0]['retained'] + 10000






def test_fused_budget_uses_real_public_pack_bound_per_member(monkeypatch):
    from demiflow.execution.contracts import state_codec
    from demiflow.execution.kernels import operator
    from demiflow.execution.worker import checkpoint_budget
    from demiflow.execution.outputs import sinks
    graph = NS(jobs=(), nodes=(NS(kind='transform', occurrence_id='a', kernel=12),
                               NS(kind='transform', occurrence_id='b', kernel=24)))
    stages = (NS(partitions=('p',), occurrences=('a', 'b')),)
    monkeypatch.setattr(operator, 'kernel_image_bound', lambda value, **kw: value)
    monkeypatch.setattr(checkpoint_budget, 'fused_state_storage_bound', lambda *a, **k: 100)
    monkeypatch.setattr(sinks, 'publication_storage_bound', lambda *a, **k: 500)
    original, calls = state_codec.packed_member_storage_bound, []
    def packed(value):
        calls.append(value)
        return original(value)
    monkeypatch.setattr(state_codec, 'packed_member_storage_bound', packed)
    assert coordinator.checkpoint_storage_bound(graph, stages, bounds=bounds()) > original(12) + original(24)
    assert calls == [12, 24]


def test_shared_runtime_fixture_carries_explicit_host_domains(env):
    from test_runtime_v3_d import make_graph, make_physical, runtime_services
    physical = make_physical(env.action.action_id, make_graph(), env.store)
    services = runtime_services(env.action, physical, env.store)
    assert services.host_store_domains == ('host',)
    assert services.host_source_domains == ('host',)


def test_frontier_read_uses_public_store_and_refuses_before_io_when_live_set_is_full(env):
    from test_runtime_v3_d import make_graph, make_physical
    from demiflow.execution.contracts.dataflow import CutContribution, PartitionWork, SourceCursor
    from demiflow.execution.contracts.dataflow_codec import compute_participant_id, compute_whole_work_id
    from demiflow.execution.contracts.recovery_contract import document
    physical = make_physical(env.action.action_id, make_graph(), env.store,
        partitions=('p0',), with_sources=True)
    split, = physical.splits
    work = PartitionWork('demiflow.partition_work.v1', compute_whole_work_id(
        env.action.action_id, physical.plan_revision, 'stage-0', 'p0'), 'stage-0', 'p0', (split.split_id,), ())
    value = dict(schema='demiflow.worker-frontier.v7', nodes=['node'], splits=[], inputs=[],
        finished_ports=[], closed_inputs=[], closed_outputs=[], durable_deliveries={}, emitted_eoi=[],
        metrics={'node': {'rows_output': 1}}, event_sequence=0, consumed_deliveries={},
        memory_frontiers={}, transport_tails={}, finite_reads={}, source_window_usage=[])
    raw = document(value)
    ref = env.store.put(iter((raw,)), max_bytes=len(raw), media_type='application/json')
    from demiflow.execution.contracts.local_boundary import LOCAL_BOUNDARY_MEDIA
    # Boundary authentication belongs to contribute_saved; this direct reader
    # test covers only the already-selected worker frontier and its read budget.
    local_ref = env.store.put(iter((b'{}',)), max_bytes=2, media_type=LOCAL_BOUNDARY_MEDIA)
    contribution = CutContribution(cut_id='d' * 64, participant_id=compute_participant_id('stage-0', 'p0'),
        boot_id='boot', sources=(SourceCursor(split.split_id, {'next': 1}, 1, False, None, ()),),
        operator_states={identity(['worker-frontier', 'p0']): ref}, channels={}, buffers=(), effects=(),
        sinks={}, final=False, schema='demiflow.dataflow_cut_contribution.v5', work_id=work.work_id,
        allocation_id='allocation', assignment_epoch=1, local_boundary_ref=local_ref)
    calls = []
    class PublicStore:
        def read(self, *a, **kw):
            calls.append(kw)
            return env.store.read(*a, **kw)
    c = object.__new__(coordinator.DataflowCheckpointCoordinator)
    c._physical, c._last_image, c._pending, c._store = physical, None, {}, PublicStore()
    assert c._material_source_window_usage(work, contribution, ('run', 1, 'fence')) == ()
    assert len(calls) == 1
    with pytest.raises(DataflowError, match='BUDGET_EXCEEDED'):
        c._material_source_window_usage(work, contribution, ('run', 1, 'fence'),
            retained=b'x' * physical.bounds.max_resident_bytes)
    assert len(calls) == 1
