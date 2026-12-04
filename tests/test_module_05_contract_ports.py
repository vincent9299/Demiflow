"""M05-K1-4, K2-2, K13-6, K14-2: consumed provider ports (16/14/12, 09 K2-1)."""
from dataclasses import replace
from types import SimpleNamespace as NS

import pytest

from demiflow.data.sources import RangeSource
from demiflow.execution.contracts.dataflow import ArtifactRef, ChunkPolicy, SourceCursor, SourceSnapshot, SourceSplit
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.sources import snapshots as source
from demiflow.execution.sources import chunk_reader as cr
from demiflow.execution.sources.chunk_metadata import source_chunk_metadata_bounds
from test_runtime_v3_s import FakeStore, make_snapshot, make_services, first_split

_SOURCE_OPENINGS = []


def register_opening(opening):
    _SOURCE_OPENINGS.append(opening)


@pytest.fixture(autouse=True)
def _close_source_openings():
    start = len(_SOURCE_OPENINGS)
    yield
    owners = _SOURCE_OPENINGS[start:]
    del _SOURCE_OPENINGS[start:]
    for owner in reversed(owners):
        owner.close()


def _range(count=3):
    plan = RangeSource(count)
    store = FakeStore()
    snapshot = make_snapshot(plan, store)
    return plan, snapshot, first_split(snapshot, plan), make_services(store, plan, snapshot.source_id)


class NoAccessStore:
    """Has only its store identity; any other access is a premature I/O."""
    def __init__(self, store_id):
        self.store_id = store_id
        self.allocation_scope_id = None

    def __getattr__(self, name):
        raise AssertionError('store accessed before the store-domain proof: ' + name)


# -- M05-K1-4 ---------------------------------------------------------------------

@pytest.mark.parametrize('domains', [(), ('another-store',)])
def test_current_store_outside_host_store_domains_is_fenced_before_io(domains, monkeypatch):
    plan, snapshot, split, services = _range()
    touched = []
    monkeypatch.setattr(source, 'verify_source_snapshot', lambda *a, **k: touched.append('verify'))
    services = replace(services, store=NoAccessStore('test-store'), host_store_domains=domains)
    with pytest.raises(DataflowError) as caught:
        source.open_source_reader(snapshot, split, cursor=None, services=services,
                                  register_opening=register_opening)
    assert caught.value.code == 'FENCED' and touched == []


def test_material_ref_from_another_store_is_fenced_before_io(monkeypatch):
    plan, snapshot, split, services = _range()
    touched = []
    monkeypatch.setattr(source, 'verify_source_snapshot', lambda *a, **k: touched.append('verify'))
    foreign = ArtifactRef('b' * 64, 4, 'other-store', 'b' * 64, 'application/vnd.demiflow.source-pending.v3')
    cursor = SourceCursor(split.split_id, {'next': 1}, 1, False, None, (foreign,))
    services = replace(services, store=NoAccessStore('test-store'))
    with pytest.raises(DataflowError) as caught:
        source.open_source_reader(snapshot, split, cursor=cursor, services=services,
                                  register_opening=register_opening)
    assert caught.value.code == 'FENCED' and 'another artifact store' in str(caught.value)
    assert touched == []
    other = replace(snapshot, manifest_ref=replace(foreign, media_type='application/json'))
    with pytest.raises(DataflowError, match='another artifact store'):
        source.open_source_reader(other, split, cursor=None, services=services,
                                  register_opening=register_opening)


def test_same_store_material_opens_normally():
    plan, snapshot, split, services = _range(2)
    reader = source.open_source_reader(snapshot, split, cursor=None, services=services,
                                       register_opening=register_opening)
    assert reader.next_record().status == 'record'
    reader.close()


# -- M05-K2-2 ---------------------------------------------------------------------

def _chunk_policy(mode, max_input_bytes, bounds, snapshot, split):
    cb, rb = source_chunk_metadata_bounds(snapshot, split, bounds=bounds)
    return ChunkPolicy('demiflow.chunk-policy.v1', 'b' * 64, (snapshot.source_id,), (split.split_id,),
        2, max_input_bytes, 2, mode, bounds.max_resident_bytes,
        0 if mode == 'memory_incremental' else bounds.max_resident_bytes,
        bounds.max_control_bytes, cb, rb)


def _peer(bounds):
    from demiflow.execution.contracts.dataflow import TransportEndpoint
    from demiflow.execution.exchange.dataflow_transport import PeerBuffers
    peer = PeerBuffers(bounds=bounds, serve=False, endpoint=TransportEndpoint(
        'source', None, 'source-boot', 'local', 'test-source-process', None, ('local_ref',), ('records',)))
    def put(data, **kwargs):
        return peer.put(data, carriers=('local_ref',), deadline_ms=1000, **kwargs)
    return peer, put


def _memory_fixture(count=3):
    from test_runtime_v3_x import make_bounds
    bounds = make_bounds(max_row_bytes=128)
    sid = 'a' * 64
    snapshot = SourceSnapshot(sid, 'range', {'count': count}, True, 'seek', None)
    locator = dict(start=0, end=count)
    split = SourceSplit(identity([sid, locator]), sid, locator, {'next': 0}, None, 'local')
    services = NS(store=NS(store_id='local-store'), bounds=bounds, assignment=None, work=None,
        assignment_epoch=1, check_stop=lambda: None, clock_ms=lambda: 0,
        programs={sid: NS(value=RangeSource(count))}, host_source_domains=('local',),
        host_store_domains=('local-store',))
    return bounds, snapshot, split, services


def test_memory_chunk_reserves_logical_row_bound_not_f0():
    bounds, snapshot, split, services = _memory_fixture()
    proof = source_chunk_metadata_bounds(snapshot, split, bounds=bounds)
    durable_frame = cr._row_reservation(_chunk_policy('durable_incremental', 2**20, bounds, snapshot, split),
                                        bounds, proof)
    assert durable_frame > bounds.max_row_bytes  # F0 is strictly larger than one logical row
    # Exactly one logical row of input is a legal memory chunk under 09 K2-1.
    policy = _chunk_policy('memory_incremental', bounds.max_row_bytes, bounds, snapshot, split)
    cr.validate_chunk_source_open(snapshot, split, policy, bounds=bounds, next_chunk_ordinal=0,
                                  consumed_through=-1, put_peer=lambda *a, **k: None)
    peer, put = _peer(bounds)
    try:
        wrapper = source.open_source_reader(snapshot, split, cursor=None, services=services, chunk_policy=policy,
            put_peer=put, register_opening=register_opening)
        status, chunk, _ = wrapper.next_chunk(max_records=10, deadline_ms=10)
        assert status == 'chunk' and chunk.row_count == 1 and chunk.encoded_bytes <= bounds.max_row_bytes
        wrapper.close()
    finally:
        peer.close(cancelled=True)
    # One byte less cannot hold any original row.
    small = _chunk_policy('memory_incremental', bounds.max_row_bytes - 1, bounds, snapshot, split)
    with pytest.raises(DataflowError) as caught:
        cr.validate_chunk_source_open(snapshot, split, small, bounds=bounds, next_chunk_ordinal=0,
                                      consumed_through=-1, put_peer=lambda *a, **k: None)
    assert caught.value.code == 'RESOURCE_INFEASIBLE'


def test_memory_chunk_seals_on_actual_encoded_bytes():
    bounds, snapshot, split, services = _memory_fixture(5)
    policy = _chunk_policy('memory_incremental', 3 * bounds.max_row_bytes, bounds, snapshot, split)
    policy = replace(policy, max_rows=5)
    peer, put = _peer(bounds)
    try:
        wrapper = source.open_source_reader(snapshot, split, cursor=None, services=services, chunk_policy=policy,
            put_peer=put, register_opening=register_opening)
        status, chunk, _ = wrapper.next_chunk(max_records=10, deadline_ms=10)
        # Small actual range rows: several rows fit where rows x F0 admitted none.
        assert status == 'chunk' and chunk.row_count >= 2
        assert chunk.encoded_bytes + bounds.max_row_bytes > policy.max_input_bytes or chunk.row_count == 5
        wrapper.close()
    finally:
        peer.close(cancelled=True)


def test_durable_chunk_keeps_full_frame_gate():
    bounds, snapshot, split, services = _memory_fixture()
    proof = source_chunk_metadata_bounds(snapshot, split, bounds=bounds)
    frame = cr._row_reservation(_chunk_policy('durable_incremental', 2**20, bounds, snapshot, split), bounds, proof)
    policy = _chunk_policy('durable_incremental', frame - 1, bounds, snapshot, split)
    with pytest.raises(DataflowError) as caught:
        cr.validate_chunk_source_open(snapshot, split, policy, bounds=bounds, next_chunk_ordinal=0,
                                      consumed_through=-1, put_peer=None)
    assert caught.value.code == 'RESOURCE_INFEASIBLE'


# -- M05-K13-6 / M05-K14-2 ----------------------------------------------------------

def test_sources_no_longer_reach_provider_private_state():
    import pathlib, re
    import demiflow.execution.sources as package
    root = pathlib.Path(package.__file__).parent
    text = {p.name: p.read_text() for p in root.glob('*.py')}
    forbidden = [r'_schemas\._(input|output)', r'store\._allocation_scope_id', r'_allocation_scope_id\'',
                 r'_blocks\._(frame_call|metadata_accounted)', r'blocks\._tail\b', r'forest\._sealed',
                 r'forest\.roots\s*=', r'\._ds\.count_fragments']
    hits = [(name, pattern) for name, body in text.items() for pattern in forbidden if re.search(pattern, body)]
    assert hits == []


def test_lance_access_counts_fragments_through_the_connector_port(tmp_path, monkeypatch):
    lance = pytest.importorskip('lance')
    import pyarrow as pa
    import demiflow.lance.read as lance_read
    from demiflow.execution.sources.access import probe_source_access
    from demiflow.data.sources import LanceSource
    from demiflow.lance.model import LanceScanSpec
    from test_runtime_v3_s import make_bounds, source_policy
    path = tmp_path / 'access.lance'
    lance.write_dataset(pa.table({'x': [1, 2, 3]}), str(path))
    from contextlib import nullcontext
    class SlotStore(FakeStore):
        def file_slots(self, count):
            return nullcontext()
    store = SlotStore()
    plan = LanceSource(LanceScanSpec(uri=str(path)))
    snapshot = source.snapshot_source(plan, action=NS(action_id='act'), store=store, bounds=make_bounds(),
                                      policy=source_policy())
    calls = []
    def counted(dataset, *, bounds):
        calls.append(bounds)
        raise DataflowError('BUDGET_EXCEEDED', 'connector port refused')
    monkeypatch.setattr(lance_read, 'lance_fragment_count', counted)
    from demiflow.execution.sources import access
    monkeypatch.setattr(access, 'source_access_scope', lambda *a, **k: None)
    with pytest.raises(DataflowError, match='connector port refused'):
        import time
        probe_source_access(snapshot, store=store, bounds=make_bounds(), deadline=time.monotonic() + 60)
    assert len(calls) == 1


def test_durable_f0_is_the_same_sealed_formula_as_09_frame_proof():
    # R1 ruling: one complete F0 from the sealed source_record_metadata_bytes;
    # 09's chunk proof and 05's execution gate must compute the same value.
    from demiflow.execution.worker.checkpoint_budget import source_frame_storage_bound
    from test_runtime_v3_s import make_bounds
    for bounds in (make_bounds(), make_bounds(max_row_bytes=128),
                   make_bounds(max_row_bytes=8192, max_control_bytes=65536)):
        for metadata in (64, 1024, 15999, bounds.max_control_bytes // 2):
            policy = NS(handoff_mode='durable_incremental', source_record_metadata_bytes=metadata)
            assert cr._row_reservation(policy, bounds, None) == source_frame_storage_bound(
                source_record_metadata_bytes=metadata, bounds=bounds)
    memory = NS(handoff_mode='memory_incremental', source_record_metadata_bytes=15999)
    assert cr._row_reservation(memory, make_bounds(max_row_bytes=128), None) == 128
