"""Real M14 callers consume M16 formats, including full proof and failed tails."""
from dataclasses import replace
import hashlib

import pytest

from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts import record_codec, state_codec
from test_runtime_v3_c import bounds
from test_module_16_contract_delivery_20261204 import pack, arrow_fixture


class AuthenticatedStore:
    def __init__(self):
        self.values, self.closed = {}, 0
    def put(self, chunks, *, max_bytes, media_type):
        raw = b''.join(chunks)
        assert len(raw) <= max_bytes
        digest = hashlib.sha256(raw).hexdigest()
        ref = ArtifactRef(digest,len(raw),'run',digest,media_type)
        self.values[ref.key] = raw
        return ref
    def read(self, ref, *, max_bytes):
        assert ref.size_bytes <= max_bytes
        raw = self.values[ref.key]
        try:
            for offset in range(0,len(raw),31): yield raw[offset:offset+31]
            if len(raw) != ref.size_bytes or hashlib.sha256(raw).hexdigest() != ref.digest:
                raise DataflowError('CORRUPT_ARTIFACT','Original store authentication failed at EOF')
        finally:
            self.closed += 1


def test_original_storage_pack_reader_authenticates_tail_after_selected_member():
    from demiflow.execution.storage.streams import iter_kernel_images
    store = AuthenticatedStore()
    raw = pack([('one','p',b'first'),('two','p',b'last')])
    ref = store.put(iter((raw,)),max_bytes=len(raw),media_type=state_codec.PACK_MEDIA)
    assert list(iter_kernel_images(store,ref,bounds())) == [(('one','p'),b'first'),(('two','p'),b'last')]
    assert store.closed == 1
    iterator = iter_kernel_images(store,ref,bounds())
    assert next(iterator)[1] == b'first'
    iterator.close(); assert store.closed == 2
    # Both member hashes remain valid, but the immutable object's original SHA
    # is false. A selected first member cannot escape as an authenticated pack.
    bad = replace(ref,digest='f'*64)
    with pytest.raises(DataflowError): list(iter_kernel_images(store,bad,bounds()))
    assert store.closed == 3


def test_original_arrow_store_cache_authenticates_before_retaining_batch():
    from demiflow.execution.storage.streams import put_arrow_batch
    from demiflow.execution.storage.arrow_payload import ArrowBatchCache
    store = AuthenticatedStore(); batch,header,raw_header = arrow_fixture()
    ref = put_arrow_batch(batch,raw_header,4096,record_codec.MAPPED_ARROW_MEDIA,store)
    cache = ArrowBatchCache(store,bounds())
    actual,frozen = cache.load(ref)
    assert actual.equals(batch) and tuple(frozen['members']) == tuple(header['members'])
    assert store.closed == 1
    cache.close(); assert cache.batch is None
    with pytest.raises(DataflowError): cache.load(replace(ref,digest='f'*64))
    assert cache.batch is None and store.closed == 2


@pytest.mark.parametrize('kind',['two_batches','compressed','tail'])
def test_arrow_real_ipc_rejects_unsupported_frames(kind):
    import pyarrow as pa
    batch,_,raw_header = arrow_fixture()
    sink = pa.BufferOutputStream()
    options = pa.ipc.IpcWriteOptions(compression='zstd' if kind == 'compressed' else None)
    with pa.ipc.new_stream(sink,batch.schema,options=options) as writer:
        writer.write_batch(batch)
        if kind == 'two_batches': writer.write_batch(batch)
    buffer = sink.getvalue()
    raw = record_codec._MAGIC + record_codec._HEADER.pack(len(raw_header)) + raw_header + buffer.to_pybytes()
    if kind == 'tail': raw += b'not-an-IPC-frame'
    with pytest.raises(DataflowError):
        record_codec.decode_arrow_payload(raw,media_type=record_codec.MAPPED_ARROW_MEDIA,bounds=bounds())
    from demiflow.execution.storage.arrow_payload import ArrowBatchCache
    store = AuthenticatedStore()
    ref = store.put(iter((raw,)),max_bytes=len(raw),media_type=record_codec.MAPPED_ARROW_MEDIA)
    cache = ArrowBatchCache(store,bounds())
    with pytest.raises(DataflowError): cache.load(ref)
    assert cache.batch is None and store.closed == 1
    del buffer; sink.close()


def test_original_pack_stream_accepts_empty_pieces_and_still_checks_eof():
    raw = pack([('one','p',b'first'),('two','p',b'last')])
    chunks = (b'',raw[:7],b'',raw[7:],b'')
    assert list(state_codec.iter_kernel_pack_members(iter(chunks),bounds=bounds(),max_bytes=len(raw))) == [
        (('one','p'),b'first'),(('two','p'),b'last')]
    def failed_tail():
        yield from chunks
        raise DataflowError('CORRUPT_ARTIFACT','Original EOF authentication failed')
    with pytest.raises(DataflowError):
        list(state_codec.iter_kernel_pack_members(failed_tail(),bounds=bounds(),max_bytes=len(raw)))


def test_terminal_stop_survives_two_real_failure_envelopes():
    from demiflow.execution.contracts.control_errors import (
        COOPERATIVE_TERMINAL_STOP_REASON, cooperative_stop_error, is_cooperative_stop_error, ServiceStopped)
    from demiflow.execution.contracts.dataflow_failures import failure_payload, restore_failure
    error = cooperative_stop_error(COOPERATIVE_TERMINAL_STOP_REASON)
    for _ in range(2): error = restore_failure(failure_payload(error))
    assert is_cooperative_stop_error(error)
    assert not is_cooperative_stop_error(ServiceStopped('provider failed'))


def test_public_holding_projection_counts_distinct_layouts_same_parent_once():
    import sys
    from demiflow.execution.contracts import buffer_layout as native, dataflow as d
    row = {'bytes': b'x'*8192}
    original = d.Record('a'*64,{},None,row,record_codec.row_bytes(row,max_bytes=bounds().max_row_bytes),0)
    first = native.describe_buffer_block((original,),bounds=bounds())
    second = native.BufferBlock(first.layout,first.buffers,first.owner,first.resident_bytes)
    a,b = (d.clone_record(original,inline=native.BufferRowRef(block,0)) for block in (first,second))
    one,two = (native.buffer_block_holding_facts(block) for block in (first,second))
    assert one.parent_spans == two.parent_spans and one.identity != two.identity
    assert one.block is first and two.block is second
    parent_once = sum(end-start for start,end in one.parent_spans)
    assert parent_once == first.resident_bytes
    expected = sum(record_codec.retained_record_bytes(item,bounds()) for item in (a,b)) - parent_once + sys.getsizeof((a,b))
    assert record_codec.retained_records_bytes((a,b),bounds()) == expected
    assert one.layout_bytes > 0 and two.layout_bytes > 0


def test_write_material_accepts_registered_leaf_and_preserves_original_row_rules():
    from dataclasses import asdict
    from demiflow.execution.storage.segments import MATERIAL_RECORDS_MEDIA, RECORDS_MEDIA
    from demiflow.execution.contracts.write_material import material_reference, selected_material_reference
    original = ArtifactRef('a'*64,20,'run','a'*64,MATERIAL_RECORDS_MEDIA)
    value = dict(schema='demiflow.write-material.v1',material_ref=asdict(original),rows=2,
        origin='receipt',run_id='run',action_id='action',sink_id='sink')
    assert material_reference(value) == original
    assert material_reference(selected_material_reference(value,1),row=True) == original
    old = dict(value,material_ref=asdict(replace(original,media_type=RECORDS_MEDIA)))
    assert material_reference(old).media_type == RECORDS_MEDIA
    for index in (True,-1,2):
        with pytest.raises(DataflowError): selected_material_reference(value,index)
    for media in ('application/json',state_codec.PACK_MEDIA):
        with pytest.raises(DataflowError): material_reference(dict(value,material_ref=asdict(replace(original,media_type=media))))


def test_repartition_registered_symbol_resolves_actual_kernel_owner():
    import importlib
    from demiflow.execution.contracts.dataflow_kinds import _REPARTITION
    module,name = _REPARTITION.split(':')
    function = getattr(importlib.import_module(module),name)
    assert callable(function)
    assert function.__module__ == 'demiflow.execution.kernels.block_partition'
