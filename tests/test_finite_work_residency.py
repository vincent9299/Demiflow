"""Actual started work and original ACKs decide whether a cohort can stay."""
from types import SimpleNamespace

import pytest

from demiflow.execution.action_driver.durable_residency import DurableResidency
from demiflow.execution.scheduler.residency import choose_durable_phase


def residency():
    incoming = SimpleNamespace(mode='finite_sealed', channel_id='input', edge_id='input',
                               producer_partitions=('source',), consumer_partitions=('active',))
    outgoing = SimpleNamespace(mode='finite_sealed', channel_id='output', edge_id='output',
                               producer_partitions=('active',), consumer_partitions=('next',))
    state = object.__new__(DurableResidency)
    state._physical = SimpleNamespace(exchanges=(incoming, outgoing), chunk_policies={},
        stages=tuple(SimpleNamespace(stage_id=p, partitions=(p,), occurrences=(p,))
                     for p in ('source', 'active', 'next')))
    state.groups = state.partition_groups = (('source',), ('active',), ('next',))
    state.all_partitions = {'source', 'active', 'next'}
    state.active_index, state.epoch = 1, 0
    state.completed, state.visited = {'source'}, set()
    state._whole_members = {p + '-work': (p, p) for p in state.all_partitions}
    state._confirmed_work_ids = frozenset({'source-work'})
    state._value_inputs, state._sources = {}, set()
    state._exchange = SimpleNamespace(finite_seals={'input': object()}, edge_eoi={},
        committed_parked=lambda image: None, parked_work_ready=lambda *args: False)
    return state


def assignments(partition):
    work = SimpleNamespace(work_id=partition + '-work', stage_id=partition, partition_id=partition)
    return {work.work_id: (work, ('original-allocation', 'original-boot', 3))}


def partial_image(active):
    return SimpleNamespace(cut=SimpleNamespace(sequence=4,
        work_specs={key: work for key, (work, _) in active.items()}),
        completed_work={}, contributions=(), chunk_frontiers={})


def test_partial_ack_keeps_unfinished_owner_until_original_chooser_selects_ready_downstream():
    state = residency()
    active = assignments('active')
    assert not state.can_drain_in_place(active_work_assignments=active,
        completed_work_ids=state._confirmed_work_ids)  # The unstarted next work is not confirmed.
    image = partial_image(active)
    state.committed(image, False, residency={'deliveries': []},
        active_work_assignments=active, keep_current=True)
    assert state.active_index == 1 and state.completed == {'source'} and state.epoch == 4
    state._exchange.finite_seals['output'] = object()
    assert choose_durable_phase(state._physical, state.groups, state.partition_groups,
        completed=state.completed, value_inputs={}, sources=set(), finite_seals=state._exchange.finite_seals,
        edge_eoi={}, waiting_for=lambda parts: False) == 2
    assert not state.can_continue_after_cut(image, active_work_assignments=active)
    # Only the existing retirement path may select the next ready cohort.
    state.committed(image, False, residency={'deliveries': []}, active_work_assignments=active)
    assert state.active_index == 2


@pytest.mark.parametrize('missing', ['seal', 'durable_peer', 'memory_peer', 'value'])
def test_finite_drain_requires_original_input_and_no_absent_incremental_peer(missing):
    state = residency()
    complete = state._confirmed_work_ids | {'next-work'}
    assert state.can_drain_in_place(active_work_assignments=assignments('active'), completed_work_ids=complete)
    if missing == 'seal':
        state._exchange.finite_seals.clear()
    elif missing == 'value':
        state._value_inputs = {'active': {'model-input'}}
    else:
        state._physical.exchanges[1].mode = ('durable_incremental' if missing == 'durable_peer'
                                           else 'memory_incremental')
        complete -= {'next-work'}
    assert not state.can_drain_in_place(active_work_assignments=assignments('active'), completed_work_ids=complete)


def test_finite_launch_keeps_idle_shell_out_of_original_exchange_controls():
    state = residency()
    messages, assigned = [], []
    active = SimpleNamespace(logical_worker_identity=(('original-allocation', 'original-boot'), ('active-work', 3)),
        worker_identity=('original-allocation', 'original-boot'),
        binding_snapshot=lambda: SimpleNamespace(work_started=True), send_business=messages.append)
    spare = SimpleNamespace(logical_worker_identity=(('spare', 'boot'), None),
        send_business=lambda command: pytest.fail('idle business control'))

    def launch(assignments, by_partition, edges):
        assigned.extend(assignments)
        return iter(())

    state._exchange.launch_parked = launch
    work = SimpleNamespace(work_id='active-work', stage_id='active', partition_id='active')
    list(state.launched({'active': active, 'spare': spare}, {'active': active},
        active_work_assignments={work.work_id: (work, ('original-allocation', 'original-boot', 3))}))
    assert assigned == [(active, {'active'})]
    assert messages == [{'kind': 'park', 'work_id': work.work_id, 'assignment_epoch': 3}]


@pytest.mark.parametrize('direct', [True, False])
def test_only_bound_live_component_can_drain_sealed_input_without_initial_park(direct):
    state = residency()
    state._physical.operator_checkpoint = {}
    state._exchange.direct_partitions = lambda: {'active', 'next'} if direct else set()
    state._exchange.close_satisfied_outputs = lambda *args: ()
    state._exchange.replay_stopped_outputs = lambda *args: ()
    messages = []
    owner = ('original-allocation', 'original-boot')
    endpoint = SimpleNamespace(logical_worker_identity=(owner, ('active-work', 3)),
        worker_identity=owner, binding_snapshot=lambda: SimpleNamespace(work_started=True),
        send_business=messages.append)

    list(state.launched({'active': endpoint}, {'active': endpoint},
                        active_work_assignments=assignments('active')))
    assert messages == ([] if direct else [dict(kind='park', work_id='active-work', assignment_epoch=3)])


def test_unsealed_finite_prerequisite_runs_before_independent_live_input():
    def edge(name, producer, consumer, mode):
        return SimpleNamespace(edge_id=name, channel_id=name, mode=mode,
            producer_partitions=(producer,), consumer_partitions=(consumer,))
    physical = SimpleNamespace(stages=tuple(SimpleNamespace(stage_id=p,
        occurrences=(p,)) for p in ('main', 'callback', 'prefix', 'merge')),
        exchanges=(edge('main', 'main', 'callback', 'durable_incremental'),
                   edge('prefix', 'prefix', 'merge', 'finite_sealed'),
                   edge('callback', 'callback', 'merge', 'durable_incremental')))
    groups = tuple((s.stage_id,) for s in physical.stages)
    common = dict(value_inputs={}, sources={'main', 'prefix'}, edge_eoi=set())
    assert choose_durable_phase(physical, groups, groups, completed=set(),
        finite_seals={}, waiting_for=lambda parts: 'callback' in parts, **common) == 2
    # Once the original seal exists, its receiver may consume the prefix even
    # before the main input has data or EOI. Downstream readiness still wins.
    assert choose_durable_phase(physical, groups, groups, completed={'prefix'},
        finite_seals={'prefix': object()}, waiting_for=lambda parts: 'merge' in parts, **common) == 3


def test_sealed_finite_input_ready_until_original_consumer_finishes_port(tmp_path):
    from dataclasses import replace
    from demiflow.execution.contracts.dataflow import ProducerCompletion
    from demiflow.execution.contracts.dataflow_codec import compute_physical_digest, compute_whole_work_id
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.exchange.deliveries import DeliveryExchange
    from test_runtime_v3_d import FakeStore
    from test_runtime_v3_x import make_bounds
    from test_whole_channel_completion import _channel, _physical

    store = FakeStore(tmp_path / 'store')
    store._bounds, store.store_id = make_bounds(), 'test'
    spec = replace(_channel('prefix-channel', 'source', 'left', mode='finite_sealed'),
                   consumer_partitions=('left', 'right'))
    physical = _physical(store, (), spec)
    physical = replace(physical, policy=replace(physical.policy, store_id=store.store_id))
    physical = replace(physical, plan_id=compute_physical_digest(physical))
    exchange = DeliveryExchange(bounds=physical.bounds, physical=physical, store=store)
    owner = dict(work_id=compute_whole_work_id('action-1', physical.plan_revision, 'stage-left', 'left'),
                 assignment_epoch=3)
    assert not exchange.parked_work_ready({'left'}, (spec,))
    manifest = store.put(iter((b'{"rows":1}',)), max_bytes=10, media_type='application/json')
    exchange.record_finite_completion(spec, ProducerCompletion(partition_id='source',
        generation=spec.route_epoch, status='succeeded', last_sequence=0,
        manifest_ref=manifest), store=store)
    assert exchange.parked_work_ready({'left'}, (spec,))
    # Merely adopting a manifest, or consuming a prefix, is not port EOI.
    exchange.prove_frontier(identity('cut1'), 'left',
        {'finite_reads': {spec.edge_id: {'positions': {'source': 1}}}}, **owner)
    assert exchange.parked_work_ready({'left'}, (spec,))
    exchange.prove_frontier(identity('cut2'), 'left', {'finished_ports': [spec.edge_id]}, **owner)
    assert not exchange.parked_work_ready({'left'}, (spec,))
    assert exchange.parked_work_ready({'right'}, (spec,))
    recovered = DeliveryExchange(bounds=physical.bounds, physical=physical, store=store)
    recovered.finite_seals.update(exchange.finite_seals)
    recovered.observe_finished_ports('left', {'finished_ports': [spec.edge_id]})
    assert not recovered.parked_work_ready({'left'}, (spec,))
    assert recovered.parked_work_ready({'right'}, (spec,))


def source_residency(*, waiting):
    state = residency()
    state._physical = SimpleNamespace(
        chunk_policies={},
        stages=tuple(SimpleNamespace(stage_id=p, partitions=(p,), occurrences=(p,))
                     for p in ('source', 'consumer')),
        exchanges=(SimpleNamespace(edge_id='edge', channel_id='channel',
            mode='durable_incremental', producer_partitions=('source',),
            consumer_partitions=('consumer',)),))
    state.groups = state.partition_groups = (('source',), ('consumer',))
    state.all_partitions = {'source', 'consumer'}
    state._whole_members = {p + '-work': (p, p) for p in state.all_partitions}
    state._confirmed_work_ids = frozenset()
    state.active_index, state.completed, state._sources = 0, set(), {'source'}
    state._exchange.parked_work_ready = lambda partitions, edges: waiting and 'consumer' in partitions
    return state


@pytest.mark.parametrize('waiting', [False, True])
def test_ack_without_source_eof_keeps_owner_only_when_original_chooser_selects_it(waiting):
    """A timer can win before the next source read; it cannot invent EOF."""
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    state = source_residency(waiting=waiting)
    active = assignments('source')
    image = partial_image(active)
    assert not state.can_drain_in_place(active_work_assignments=active,
        completed_work_ids=state._confirmed_work_ids)  # Consumer still needs the real source EOF.
    execution = DataflowExecution.__new__(DataflowExecution)
    execution._chunk_domains = {}
    execution._durable_residency = state
    execution._current_work_endpoints = lambda: {}
    execution._active_work_assignments = lambda: active
    execution._phase_drained = lambda workers: False
    execution._publication_stopping = execution._stopping = False
    execution._cut = SimpleNamespace(final=False)
    execution._checkpoint = SimpleNamespace(residency={'deliveries': []}, inputs_complete=lambda: False)
    continued, retired = [], []
    execution._continue_after_cut = lambda: continued.append(True)
    execution._retire_phase = retired.append
    execution._advance_after_publication(image)
    assert continued == ([] if waiting else [True])
    assert retired == ([image] if waiting else [])
    assert state.completed == set() and not execution._cut.final
    if not waiting:
        assert state.epoch == 4 and state.active_index == 0
    else:
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        with pytest.raises(DataflowError, match='unfinished runnable'):
            state.committed(image, False, residency={'deliveries': []},
                active_work_assignments=active, keep_current=True)


def test_confirmed_source_completion_never_becomes_permission_to_restart_it():
    from demiflow.execution.contracts.dataflow_codec import compute_participant_id
    state = source_residency(waiting=False)
    ref = object()
    image = SimpleNamespace(completed_work={'work': ref}, contributions=(SimpleNamespace(
        participant_id=compute_participant_id('source', 'source'), work_id='work', completion_ref=ref),))
    assert not state.can_continue_after_cut(image, active_work_assignments={})


def test_drain_does_not_count_unstarted_allowed_partition_or_wait_release():
    state = residency()
    state._whole_members['active-tail'] = ('active', 'unstarted')
    state.partition_groups = (('source',), ('active', 'unstarted'), ('next',))
    complete = state._confirmed_work_ids | {'next-work'}
    assert not state.can_drain_in_place(active_work_assignments=assignments('active'), completed_work_ids=complete)
    complete |= {'active-tail'}
    assert state.can_drain_in_place(active_work_assignments=assignments('active'), completed_work_ids=complete)
    # WAIT_RELEASE has left the actual computation map but has no ACK yet.
    assert not state.can_drain_in_place(active_work_assignments={}, completed_work_ids=complete)


def test_final_requires_exact_other_work_completion_and_all_domain_consumption():
    state = residency()
    assert not state.final(True, completed_work_ids={'source-work'}, chunk_frontiers={})
    complete = frozenset({'source-work', 'next-work'})
    assert state.final(True, completed_work_ids=complete, chunk_frontiers={})
    assert not state.final(False, completed_work_ids=complete, chunk_frontiers={})
    state._physical.chunk_policies = {'domain': SimpleNamespace(source_split_ids=('split',))}
    frontier = SimpleNamespace(finished=True, next_split_ordinal=1, next_chunk_ordinal=0,
        head_output_rows=0, building_chunks=(), ready_work=(), completed={},
        source_cursors=(SimpleNamespace(split_id='split', end_of_input=True),))
    assert not state.final(True, completed_work_ids=complete, chunk_frontiers={})
    assert state.final(True, completed_work_ids=complete, chunk_frontiers={'domain': frontier})
    frontier.source_cursors[0].end_of_input = False
    assert not state.final(True, completed_work_ids=complete, chunk_frontiers={'domain': frontier})
