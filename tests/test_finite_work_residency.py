"""A finite current Work cannot become another cohort after a partial ACK."""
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
    state._physical = SimpleNamespace(exchanges=(incoming, outgoing), stages=())
    state.groups = state.partition_groups = (('source',), ('active',), ('next',))
    state.all_partitions = {'source', 'active', 'next'}
    state.active_index, state.epoch = 1, 0
    state.completed, state.visited = {'source'}, set()
    state._value_inputs, state._sources = {}, set()
    state._exchange = SimpleNamespace(finite_seals={'input': object()}, edge_eoi={},
        committed_parked=lambda **kwargs: None, parked_work_ready=lambda *args: False)
    return state


def test_partial_ack_preserves_current_finite_work_even_when_another_cohort_becomes_ready():
    state = residency()
    assert state.can_drain_in_place()  # output's total seal need not exist yet
    state._exchange.finite_seals['output'] = object()
    assert choose_durable_phase(state._physical, state.groups, state.partition_groups,
        completed=state.completed, value_inputs={}, sources=set(), finite_seals=state._exchange.finite_seals,
        edge_eoi={}, waiting_for=lambda parts: False) == 2
    image = SimpleNamespace(cut=SimpleNamespace(sequence=4), completed_work={})
    state.committed(image, False, residency={'deliveries': []}, keep_current=True)
    assert state.active_index == 1 and state.completed == {'source'} and state.epoch == 4
    # Only the existing retirement path may select the next ready cohort.
    state.committed(image, False, residency={'deliveries': []})
    assert state.active_index == 2


@pytest.mark.parametrize('missing', ['seal', 'durable_peer', 'memory_peer', 'value'])
def test_finite_drain_requires_original_input_and_no_absent_incremental_peer(missing):
    state = residency()
    if missing == 'seal':
        state._exchange.finite_seals.clear()
    elif missing == 'value':
        state._value_inputs = {'active': {'model-input'}}
    else:
        state._physical.exchanges[1].mode = ('durable_incremental' if missing == 'durable_peer'
                                           else 'memory_incremental')
    assert not state.can_drain_in_place()


def test_finite_launch_keeps_idle_shell_out_of_original_exchange_controls():
    state = residency()
    messages, assigned = [], []
    active = SimpleNamespace(_work_binding=('active-work', 3), send_business=messages.append)
    spare = SimpleNamespace(_work_binding=None, send_business=lambda command: pytest.fail('idle business control'))

    def launch(assignments, by_partition, edges):
        assigned.extend(assignments)
        return iter(())

    state._exchange.launch_parked = launch
    list(state.launched({'active': active, 'spare': spare}, {'active': active}))
    assert assigned == [(active, {'active'})] and messages == []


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


def test_sealed_finite_input_ready_until_original_consumer_finishes_port():
    from demiflow.execution.exchange.deliveries import DeliveryExchange
    exchange = DeliveryExchange()
    spec = SimpleNamespace(edge_id='prefix', channel_id='prefix-channel', mode='finite_sealed',
        producer_partitions=('source',), consumer_partitions=('left', 'right'))
    assert not exchange.parked_work_ready({'left'}, (spec,))
    exchange.finite_seals[spec.channel_id] = object()
    assert exchange.parked_work_ready({'left'}, (spec,))
    # Merely adopting a manifest, or consuming a prefix, is not port EOI.
    exchange.prove_frontier('cut1', 'left', {'finite_reads': {'prefix': {'positions': {'source': 1}}}})
    assert exchange.parked_work_ready({'left'}, (spec,))
    exchange.prove_frontier('cut2', 'left', {'finished_ports': ['prefix']})
    assert not exchange.parked_work_ready({'left'}, (spec,))
    assert exchange.parked_work_ready({'right'}, (spec,))
    recovered = DeliveryExchange()
    recovered.finite_seals.update(exchange.finite_seals)
    recovered.observe_finished_ports('left', {'finished_ports': ['prefix']})
    assert not recovered.parked_work_ready({'left'}, (spec,))
    assert recovered.parked_work_ready({'right'}, (spec,))
