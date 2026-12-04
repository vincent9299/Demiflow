"""Heterogeneous writes share one grant; null casts reserve complete payloads."""
from dataclasses import replace
from types import SimpleNamespace
import pyarrow as pa
import pytest
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.record_codec import cast_allocation
from demiflow.execution.scheduler.dataflow_publication_budget import (
    PublicationReservation, with_publication_workspace, workspace_bytes, SCHEMA,
)


def test_distinct_publication_ranges_share_one_original_reservation():
    from demiflow.execution.contracts.dataflow import KernelSpec, ResourceProfile
    from demiflow.planning.dataflow_policy import PREFLIGHT_BOUNDS
    def node(name, minimum, maximum):
        kernel=KernelSpec('WriteOp',None,{'publication_min_bytes':minimum,
            'publication_workspace':{'schema':SCHEMA,'resident_bytes':maximum}}, (),
            'none','pure','cpu',ResourceProfile({'cpu_millis':1000,'memory_bytes':1}),1,False)
        return SimpleNamespace(kind='transform',occurrence_id=name,kernel=kernel)
    big, small = node('big',60_000,100_000), node('small',10_000,20_000)
    graph=SimpleNamespace(nodes=(big,small))
    stages=(SimpleNamespace(stage_id='s',occurrences=('big','small')),)
    original=PublicationReservation(graph,stages,PREFLIGHT_BOUNDS)
    selected=PublicationReservation(graph,stages,PREFLIGHT_BOUNDS,declared=original.base+80_000)
    assert selected.bytes == 80_000 and selected.maximum == original.base+80_000
    assert workspace_bytes(with_publication_workspace(big.kernel,selected.bytes).configuration)==80_000
    assert workspace_bytes(with_publication_workspace(small.kernel,selected.bytes).configuration)==20_000
    for grant in (59_999,100_001):
        with pytest.raises(DataflowError):
            PublicationReservation(graph,stages,PREFLIGHT_BOUNDS,declared=original.base+grant)


@pytest.mark.parametrize('custom', [False, True])
def test_target_lifetime_is_sealed_before_worker_placement(tmp_path, custom):
    from demiflow import data
    from demiflow.execution.pipeline.managed_native import capture_pipeline
    from demiflow.lance import LanceWriteSpec
    from demiflow.planning.dataflow_place import partition_stages
    from test_graph_custom_write import FourMethod
    target = FourMethod(tmp_path / 'published.json') if custom else LanceWriteSpec(
        str(tmp_path / 'published.lance'), mode='create')
    captured = capture_pipeline(lambda: data.from_items([{'x': 1}]).write(
        target, mode='write' if custom else 'create').run(), {})
    graph = captured.compiled.graph
    stages = partition_stages(graph, policy=captured.policy, bounds=captured.bounds)
    reservation = PublicationReservation(graph, stages, captured.bounds)
    assert reservation.scoped is not custom
    assert reservation.reserved(()) == (reservation.maximum if custom else reservation.base)
    assert reservation.reserved(reservation.stages) == reservation.maximum
    assert not list(tmp_path.iterdir())  # planning never constructs a live writer


@pytest.mark.parametrize('target',[pa.string(),pa.large_binary(),pa.list_(pa.string()),
    pa.list_(pa.binary(31),3),pa.struct([('label',pa.string()),('items',pa.list_(pa.struct([('x',pa.int32()),('v',pa.large_binary())])))])])
@pytest.mark.parametrize('rows',[0,17])
def test_null_cast_proof_covers_actual_nested_allocations(target,rows):
    table=pa.table({'value':pa.nulls(rows)})
    schema=pa.schema([('value',target)])
    maximum=cast_allocation(table,schema)
    original=pa.default_memory_pool();pool=pa.proxy_memory_pool(original)
    actual=None
    pa.set_memory_pool(pool)
    try:
        actual=table.cast(schema)
        assert actual.to_pylist()==[{'value':None}]*rows
        assert pool.max_memory()<=maximum
        del actual
        actual=None
        assert pool.bytes_allocated()==0
    finally:
        actual=None
        pa.set_memory_pool(original)


@pytest.mark.parametrize('target',[pa.map_(pa.string(),pa.string()),pa.dictionary(pa.int8(),pa.string())])
def test_unknown_null_cast_shape_remains_refused(target):
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    with pytest.raises(RecoveryContractError,match='null cast needs'):
        cast_allocation(pa.table({'value':pa.nulls(1)}),pa.schema([('value',target)]))


def test_null_nested_cast_refuses_before_any_arrow_payload_allocation(tmp_path, monkeypatch):
    from demiflow.execution.outputs.batch_conversion import _cast_sink_batch
    from demiflow.execution.contracts.record_schema import encode
    from demiflow.planning.dataflow_policy import PREFLIGHT_BOUNDS
    from demiflow.resources.capacity import allocation_envelope
    table=pa.table({'value':pa.nulls(8)})
    schema=pa.schema([('value',pa.struct([('text',pa.string()),('wide',pa.list_(pa.binary(1024),4))]))])
    maximum=cast_allocation(table,schema)
    encoded=encode(schema,bounds=PREFLIGHT_BOUNDS)
    original=pa.default_memory_pool();pool=pa.proxy_memory_pool(original)
    pa.set_memory_pool(pool)
    try:
        with allocation_envelope({'allocation_id':'null-cast','spec_hash':'0'*64,
                'resource_directory':str(tmp_path/'capacity'),'cpu_millis':1000,'memory_bytes':maximum-1,
                'schema':'demiflow.allocation_envelope.v2','scratch_bytes':0,'control_reserved':None}):
            with pytest.raises(DataflowError,match='input and cast output'):
                _cast_sink_batch(table,schema_bytes=encoded,max_bytes=maximum-1)
        assert pool.max_memory()==0
    finally:
        pa.set_memory_pool(original)


def test_struct_cast_accounts_missing_nullable_children_and_original_names():
    table=pa.table({'value':[{'known':'text'},{'known':'other'}]})
    schema=pa.schema([('value',pa.struct([('missing',pa.list_(pa.struct([('size',pa.int64()),('name',pa.string())]))),('known',pa.string())]))])
    maximum=cast_allocation(table,schema)
    original=pa.default_memory_pool();pool=pa.proxy_memory_pool(original)
    actual=None
    pa.set_memory_pool(pool)
    try:
        actual=table.cast(schema)
        assert actual.to_pylist()==[{'value':{'missing':None,'known':v}} for v in ('text','other')]
        assert pool.max_memory()<=maximum
    finally:
        actual=None
        pa.set_memory_pool(original)
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    duplicate=pa.schema([('value',pa.struct([('known',pa.string()),('known',pa.string())]))])
    with pytest.raises(RecoveryContractError,match='field mapping'):
        cast_allocation(table,duplicate)


@pytest.mark.parametrize('source',[pa.nulls(2),pa.array([b'x',b'y'])])
@pytest.mark.parametrize('width',[2**28,2**29,2**31-1])
def test_extremely_wide_binary_bound_never_uses_overflowed_c_bit_width(source,width):
    from demiflow.execution.contracts.record_codec import admit_workspace
    from demiflow.planning.dataflow_policy import PREFLIGHT_BOUNDS
    table=pa.table({'value':source});schema=pa.schema([('value',pa.binary(width))])
    maximum=cast_allocation(table,schema)
    assert maximum >= 2*width and maximum > 8*1024**2
    # This is intentionally only a type/count proof: no giant null array or
    # IPC decoding (which independently rejects an over-wide type) is needed.
    original=pa.default_memory_pool();pool=pa.proxy_memory_pool(original)
    pa.set_memory_pool(pool)
    try:
        with pytest.raises(DataflowError,match='workspace'):
            admit_workspace(maximum,replace(PREFLIGHT_BOUNDS,max_resident_bytes=8*1024**2))
        assert pool.max_memory()==0
    finally:
        pa.set_memory_pool(original)
