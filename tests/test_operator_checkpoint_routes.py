"""Sealed foreign-producer custody, route identity and independent prefixes."""
from copy import deepcopy
from types import SimpleNamespace as NS

import pytest

from demiflow.execution.contracts.dataflow import PartitionWork, thaw_json
from demiflow.execution.contracts.dataflow_codec import wire_digest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.operator_restore import (
    ROUTED_SCHEMA, ROUTED_MEDIA, validate_operator_restore, operator_restore_roots, work_units,
)
from demiflow.execution.contracts.operator_routes import incoming_units, input_stream, require_operator_incremental
from test_runtime_v3_x import make_bounds


def fixture():
    bounds = make_bounds()
    edge = NS(edge_id='e'*64, producer='producer', consumer='consumer', output_port='out', input_port='main')
    exchange = NS(edge_id=edge.edge_id, mode='memory_incremental', routing='forward',
        producer_partitions=('pA',), consumer_partitions=('pB',), route_epoch=3, chunk_domain_id=None)
    physical = NS(plan_id='d'*64, plan_revision=0,
        stages=(NS(stage_id='A', partitions=('pA',), occurrences=('producer',)),
                NS(stage_id='B', partitions=('pB',), occurrences=('consumer',))),
        splits=(NS(source_id='producer', split_id='split'),), exchanges=(exchange,),
        operator_checkpoint={'units':{
            'producer':dict(stage_id='A', scope_kind='source', inputs=[], outputs=[edge.edge_id], limits={}),
            'consumer':dict(stage_id='B', scope_kind='partition', inputs=[edge.edge_id], outputs=[], limits={})}})
    assignment = NS(run_id='run', action_id='action', attempt=2, fence='fence-2', plan_id=physical.plan_id, plan_revision=0)
    work = PartitionWork('demiflow.partition_work.v1', 'f'*64, 'B', 'pB', (), ())
    kwargs = dict(run_id='run', action_id='action', bounds=bounds)
    def descriptions(units):
        return {key:dict(unit=thaw_json(unit), version=0, issued_version=0, reference=None) for key, unit in units.items()}
    carrier = dict(schema=ROUTED_SCHEMA, **vars(assignment), work_id=work.work_id,
        work_digest=wire_digest(work, 'PartitionWork', bounds),
        units=descriptions(work_units(physical,work,**kwargs)),
        upstream=descriptions(incoming_units(physical,work,**kwargs)),
        replay=[dict(stream=input_stream(physical,edge,exchange,partition='pB',**kwargs),roots=[])])
    return carrier, dict(assignment=assignment, physical=physical, graph=NS(edges=(edge,)), work=work, bounds=bounds)


def test_replay_forest_obeys_producer_extent_even_when_consumer_has_a_smaller_limit():
    from demiflow.execution.contracts.operator_replay_index import MEDIA
    carrier, kwargs = fixture()
    units = kwargs['physical'].operator_checkpoint['units']
    units['producer']['limits']['replay_root_count'] = 2
    units['consumer']['limits']['replay_root_count'] = 1
    carrier['replay'][0]['roots'] = [dict(
        reference=dict(digest=digit * 64, size_bytes=100, store_id='store', key=digit * 64, media_type=MEDIA),
        start=start, end=end, count=end-start, height=height)
        for digit, start, end, height in (('a', 0, 2, 1), ('b', 2, 3, 0))]
    assert validate_operator_restore(carrier, **kwargs)
    units['producer']['limits']['replay_root_count'] = 1
    with pytest.raises(DataflowError, match='proved original output extent'):
        validate_operator_restore(carrier, **kwargs)


@pytest.mark.parametrize('change', ['target', 'epoch', 'port', 'edge', 'foreign_as_own', 'missing_foreign'])
def test_foreign_replay_cannot_change_its_sealed_work_or_stream(change):
    carrier, kwargs = fixture()
    assert validate_operator_restore(carrier, **kwargs)
    wrong = deepcopy(carrier)
    if change in ('target', 'epoch', 'port', 'edge'):
        key, value = {'target':('target_partition','pA'), 'epoch':('route_epoch',4),
            'port':('output_port','other'), 'edge':('edge_id','b'*64)}[change]
        wrong['replay'][0]['stream'][key] = value
    elif change == 'foreign_as_own':
        wrong['units'].update(wrong.pop('upstream'))
        wrong['upstream'] = {}
    else:
        wrong['upstream'] = {}
    with pytest.raises(DataflowError, match='FENCED'):
        validate_operator_restore(wrong, **kwargs)


def test_foreign_selected_head_remains_a_typed_gc_root():
    carrier, kwargs = fixture()
    selected = next(iter(carrier['upstream'].values()))
    selected.update(version=1, issued_version=1, reference=dict(store_id='store',key='a'*64,
        digest='a'*64,size_bytes=100,media_type='application/vnd.demiflow.operator_checkpoint.v1'))
    from demiflow.execution.contracts.operator_checkpoint import MANIFEST_MEDIA
    selected['reference']['media_type'] = MANIFEST_MEDIA
    root, = operator_restore_roots(carrier,bounds=kwargs['bounds'],media_type=ROUTED_MEDIA)
    assert root.digest == 'a'*64
    with pytest.raises(DataflowError, match='format version'):
        operator_restore_roots(carrier,bounds=kwargs['bounds'],media_type='application/vnd.demiflow.operator_work_restore.v2')


@pytest.mark.parametrize('changed', ['allocation_id', 'boot_id'])
def test_phase_dispatch_carrier_cannot_be_reused_by_another_physical_birth(changed):
    from demiflow.execution.contracts.operator_restore import BIRTH_SCHEMA, operator_restore_owner
    carrier, kwargs = fixture()
    birth = dict(allocation_id='worker-1', boot_id='boot-1')
    carrier.update(schema=BIRTH_SCHEMA, dispatch_birth=dict(birth))
    kwargs['assignment'].lease = NS(**birth)
    assert validate_operator_restore(carrier, **kwargs)
    old_owner = operator_restore_owner(carrier)
    carrier['dispatch_birth'][changed] = 'another-birth'
    assert operator_restore_owner(carrier) != old_owner
    with pytest.raises(DataflowError, match='another physical birth'):
        validate_operator_restore(carrier, **kwargs)


@pytest.mark.parametrize('mode', ['memory_incremental', 'durable_incremental', 'finite_sealed'])
def test_whole_route_rejects_incompatible_members_and_chunk_scope(mode):
    _, kwargs = fixture()
    original = NS(**{**vars(kwargs['physical'].exchanges[0]), 'mode': mode})
    require_operator_incremental(original)
    for change in (dict(consumer_partitions=('pB','pC')),
                   dict(producer_partitions=('pA','pD')), dict(mode='unknown'),
                   dict(chunk_domain_id='other-owner')):
        with pytest.raises(DataflowError, match='original whole-work adapter'):
            require_operator_incremental(NS(**{**vars(original), **change}))


@pytest.mark.parametrize('routing', ['hash', 'rebalance', 'broadcast', 'target'])
def test_dense_target_counts_cannot_hide_missing_or_repeated_output(routing):
    from demiflow.execution.contracts.operator_routes import validate_operator_output_counts
    _, kwargs = fixture()
    edge, = kwargs['graph'].edges
    spec, = kwargs['physical'].exchanges
    spec.routing, spec.consumer_partitions = routing, ('pB', 'pC')
    runtime = dict(output_positions={'out': 7}, closed_outputs=[])
    sizes = (7, 7) if routing == 'broadcast' else (2, 5)
    outputs = tuple(dict(stream=dict(edge_id=edge.edge_id, output_port='out', target_partition=target),
        coverage=((0, count),)) for target, count in zip(spec.consumer_partitions, sizes))
    validate = lambda values: validate_operator_output_counts(values, runtime, edge=edge, spec=spec,
        partition='pA', bounds=kwargs['bounds'])
    assert validate(outputs) == 7
    for changed in (sizes[1] - 1, sizes[1] + 1):
        wrong = (*outputs[:1], dict(outputs[1], coverage=((0, changed),)))
        with pytest.raises(DataflowError, match='original producer output count'):
            validate(wrong)
    with pytest.raises(DataflowError, match='exact dense original prefix'):
        validate((dict(outputs[0], coverage=((0, 1), (2, 3))), outputs[1]))
    runtime.update(output_positions={'out': 9}, closed_outputs=[edge.edge_id])
    assert validate(outputs) == 7  # A closed edge does not borrow its live sibling's later counter.


@pytest.mark.parametrize('gather', [False, True])
def test_partition_pairing_never_substitutes_another_producers_saved_head(gather):
    from demiflow.execution.contracts.operator_routes import operator_route_targets
    carrier, kwargs = fixture()
    physical, work, bounds = kwargs['physical'], kwargs['work'], kwargs['bounds']
    edge, = kwargs['graph'].edges
    spec, = physical.exchanges
    physical.stages[0].partitions = spec.producer_partitions = ('pA', 'pD')
    physical.splits = (*physical.splits, NS(source_id='producer', split_id='split-2'))
    if gather:
        spec.routing = 'rebalance'
    else:
        physical.stages[1].partitions = spec.consumer_partitions = ('pB', 'pC')
    query = dict(run_id='run', action_id='action', bounds=bounds)
    assert operator_route_targets(spec, 'pD') == (('pB',) if gather else ('pC',))
    producers = incoming_units(physical, work, **query)
    assert {unit['partition_id'] for unit in producers.values()} == ({'pA', 'pD'} if gather else {'pA'})
    carrier['upstream'] = {key: dict(unit=thaw_json(unit), version=0, issued_version=0, reference=None)
                           for key, unit in producers.items()}
    carrier['replay'] = [dict(stream=input_stream(physical, edge, spec, partition='pB',
        producer_partition=unit['partition_id'], **query), roots=[]) for unit in producers.values()]
    assert validate_operator_restore(carrier, **kwargs)
    if gather:
        assert len({entry['stream']['producer_unit_id'] for entry in carrier['replay']}) == 2
        with pytest.raises(DataflowError, match='exact original producer'):
            input_stream(physical, edge, spec, partition='pB', **query)
    else:
        with pytest.raises(DataflowError, match='exact original producer'):
            input_stream(physical, edge, spec, partition='pB', producer_partition='pD', **query)


@pytest.mark.parametrize('direction', ['inputs', 'outputs'])
def test_journal_rejects_cross_partition_progress_even_between_sealed_members(direction):
    import json, sqlite3
    from demiflow.execution.journal.operator_checkpoints import OperatorCheckpointJournal, migrate
    carrier, kwargs = fixture()
    physical, edge = kwargs['physical'], kwargs['graph'].edges[0]
    spec, = physical.exchanges
    physical.stages[0].partitions = spec.producer_partitions = ('pA', 'pD')
    physical.stages[1].partitions = spec.consumer_partitions = ('pB', 'pC')
    producer_id, selected = next(iter(carrier['upstream'].items()))
    producer = selected['unit']
    consumer = next(iter(carrier['units'].values()))['unit']
    ledger = NS(edges={edge.edge_id: edge}, action_id='action',
        stages={'consumer': physical.stages[1]}, exchanges={edge.edge_id: spec})
    value = dict(candidate={'unit': producer if direction == 'outputs' else consumer}, inputs=[], outputs=[])
    value[direction] = [dict(stream=dict(carrier['replay'][0]['stream']), input_port='main')]
    with sqlite3.connect(':memory:') as db:
        migrate(db)
        db.execute('INSERT INTO runtime_operator_checkpoints '
            '(unit_id,action_id,unit,stage_id,issued_version,status,metadata_bytes) VALUES (?,?,?,?,?,?,?)',
            (producer_id, 'action', json.dumps(producer), 'A', 1, 'idle', 0))
        OperatorCheckpointJournal._streams(ledger, db, value)
        if direction == 'outputs':
            value['outputs'][0]['stream']['target_partition'] = 'pC'
        else:
            value['candidate']['unit'] = {**consumer, 'partition_id': 'pC', 'scope_id': 'pC'}
        with pytest.raises(DataflowError, match='forward partition pair' if direction == 'outputs' else 'another sealed consumer'):
            OperatorCheckpointJournal._streams(ledger, db, value)


@pytest.mark.parametrize('pending', [False, True])
def test_natural_completion_cannot_claim_sparse_or_pending_inputs(pending):
    from demiflow.execution.contracts.operator_routes import operator_work_prefix
    carrier, kwargs = fixture()
    unit = next(iter(carrier['units'].values()))['unit']
    stream = carrier['replay'][0]['stream']
    completed = ((0, 1),) if pending else ((0, 1), (2, 3))
    facts = {'consumer':dict(unit=unit, outputs=[], inputs=[dict(stream=stream,
        represented=((0, 2),) if pending else completed, completed=completed,
        pending=((1, 2),) if pending else ())])}
    with pytest.raises(DataflowError, match='pending input' if pending else 'incomplete original prefix'):
        operator_work_prefix(facts, physical=kwargs['physical'], graph=kwargs['graph'],
            work=kwargs['work'], bounds=kwargs['bounds'])
