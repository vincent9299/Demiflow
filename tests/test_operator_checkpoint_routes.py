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
from demiflow.execution.contracts.operator_routes import incoming_units, input_stream, require_operator_forward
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
            'producer':dict(stage_id='A', scope_kind='source', inputs=[], outputs=[edge.edge_id]),
            'consumer':dict(stage_id='B', scope_kind='partition', inputs=[edge.edge_id], outputs=[])}})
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


def test_forward_proof_never_compresses_sparse_or_multiple_target_routing():
    _, kwargs = fixture()
    original = kwargs['physical'].exchanges[0]
    for change in (dict(routing='hash'), dict(consumer_partitions=('pB','pC')),
                   dict(producer_partitions=('pA','pD')), dict(mode='finite_sealed')):
        with pytest.raises(DataflowError, match='forward whole-work adapter'):
            require_operator_forward(NS(**{**vars(original), **change}))


@pytest.mark.parametrize('pending', [False, True])
def test_natural_completion_cannot_claim_sparse_or_pending_inputs(pending):
    from demiflow.execution.contracts.operator_routes import forward_work_prefix
    carrier, kwargs = fixture()
    unit = next(iter(carrier['units'].values()))['unit']
    stream = carrier['replay'][0]['stream']
    completed = ((0, 1),) if pending else ((0, 1), (2, 3))
    facts = {'consumer':dict(unit=unit, outputs=[], inputs=[dict(stream=stream,
        represented=((0, 2),) if pending else completed, completed=completed,
        pending=((1, 2),) if pending else ())])}
    with pytest.raises(DataflowError, match='pending input' if pending else 'incomplete original prefix'):
        forward_work_prefix(facts, physical=kwargs['physical'], graph=kwargs['graph'],
            work=kwargs['work'], bounds=kwargs['bounds'])
