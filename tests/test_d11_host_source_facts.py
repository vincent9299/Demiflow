"""Actual host probes and passive source facts feed the original D11 planner."""
from dataclasses import replace
from contextlib import closing
import errno
import json
import os
import time

import pytest
from PIL import Image

from demiflow import data
from demiflow.data.sources import FileSource
from demiflow.execution.contracts.dataflow import HostDescriptor, describe_buffer_block, BufferRowRef
from demiflow.execution.contracts.dataflow_codec import encode_wire, decode_wire, decode_wire_document, _identity_project
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.buffer_layout import layout_bytes, FrozenRowLayoutBound
from demiflow.execution.contracts.record_codec import metadata_structure_bound
from demiflow.execution.hosts.domain_probe import execute_probe, request
from demiflow.execution.hosts.shared_capability import observe_host_shared_memory
from demiflow.execution.sources.native_output import source_native_output_bound
from demiflow.execution.sources import snapshots
from test_runtime_v3_s import FakeStore, make_bounds, first_split, source_policy
from test_runtime_v3_remote_host_session import deployed, RUN, deadline
from test_operator_checkpoint_execution import operator_store_capability


def host(**changes):
    return HostDescriptor('local', 'local', 'revision', ('local',), {'memory_bytes': 1 << 20}, (), **changes)


@pytest.mark.parametrize('domains', [False, True])
def test_host_field_is_closed_bool_and_preserves_old_default_wire_identity(domains):
    bounds = make_bounds()
    value = host(**({'source_domains': ('local',), 'online_reclamation_domains': ('local',)} if domains else {}))
    legacy = encode_wire(value, type_name='HostDescriptor', bounds=bounds)
    assert 'shared_memory' not in json.loads(legacy)['payload']
    assert 'shared_memory' not in _identity_project(value)
    assert decode_wire(legacy, type_name='HostDescriptor', bounds=bounds).shared_memory is False
    upgraded = replace(value, shared_memory=True)
    raw = encode_wire(upgraded, type_name='HostDescriptor', bounds=bounds)
    frame = json.loads(raw)
    assert frame['schema'] == 'demiflow.runtime_wire.v6' and frame['payload']['shared_memory'] is True
    assert decode_wire(raw, type_name='HostDescriptor', bounds=bounds) == upgraded
    assert _identity_project(upgraded)['shared_memory'] is True
    for invalid in [1, 'true', None, {}, []]:
        with pytest.raises(DataflowError): replace(value, shared_memory=invalid)
        frame['payload']['shared_memory'] = invalid
        with pytest.raises(DataflowError): decode_wire_document(frame, type_name='HostDescriptor', bounds=bounds)


def test_actual_local_sealed_descriptor_roundtrip_closes_all_fds(tmp_path):
    from demiflow.execution.storage.objects import RunArtifactStore
    bounds = make_bounds()
    with closing(RunArtifactStore(root=tmp_path,store_id='local',journal=None,bounds=bounds)) as store:
        before = set(os.listdir('/proc/self/fd'))
        assert observe_host_shared_memory(host(),store=store,bounds=bounds,deadline=time.monotonic()+5)
        assert set(os.listdir('/proc/self/fd')) == before


def test_unsupported_host_capability_never_becomes_true(tmp_path, monkeypatch):
    from demiflow.execution.storage.objects import RunArtifactStore
    from demiflow.execution.exchange import dataflow_transport
    bounds=make_bounds()
    with closing(RunArtifactStore(root=tmp_path,store_id='local',journal=None,bounds=bounds)) as store:
        def unsupported(name): raise OSError(errno.ENOSYS,'no primitive')
        monkeypatch.setattr(dataflow_transport,'_memfd',unsupported)
        assert observe_host_shared_memory(host(),store=store,bounds=bounds,deadline=time.monotonic()+5) is False


def test_host_probe_rejects_declared_support_and_checks_transfer_failure(tmp_path, monkeypatch):
    from demiflow.execution.storage.objects import RunArtifactStore
    from demiflow.execution.hosts import shared_capability
    bounds=make_bounds()
    with closing(RunArtifactStore(root=tmp_path,store_id='local',journal=None,bounds=bounds)) as store:
        with pytest.raises(DataflowError,match='accepts no declarations'):
            execute_probe(request('shared_memory', {'shared_memory': True}, bounds),
                root=store.root,store_id='local',host_id='local',deadline=time.monotonic()+5)
        def unsupported_pair(): raise OSError(errno.EAFNOSUPPORT,'no unix sockets')
        monkeypatch.setattr(shared_capability.socket,'socketpair',unsupported_pair)
        before=set(os.listdir('/proc/self/fd'))
        assert observe_host_shared_memory(host(),store=store,bounds=bounds,deadline=time.monotonic()+5) is False
        assert set(os.listdir('/proc/self/fd'))==before


def test_native_probe_uses_original_authenticated_host_session(deployed):
    from demiflow.execution.hosts.remote_session import open_host_session
    host_ref, store, _, _ = deployed
    with open_host_session(host_ref, RUN, deadline=deadline()) as session:
        reply = session.probe_domain(request('shared_memory', {}, store._bounds), deadline=deadline())
        assert reply['host_id'] == host_ref.host_id and reply['complete'] is True
        assert reply['result'] == {'shared_memory': True}


def test_public_preparation_receives_observed_host_fact(tmp_path):
    from test_checkpoint_work_window import prepared
    with prepared(tmp_path,data.range(2)) as execution:
        assert execution.services.hosts and all(h.shared_memory is True for h in execution.services.hosts)


def sealed_source(path, fmt, *, bounds=None, options=None):
    from types import SimpleNamespace as NS
    bounds=bounds or make_bounds()
    plan=FileSource(fmt,(str(path),),options or {})
    snapshot=snapshots.snapshot_source(plan,action=NS(action_id='action'),store=FakeStore(),bounds=bounds,
                                       policy=source_policy())
    return snapshot,(first_split(snapshot,plan,bounds=bounds),),bounds


@pytest.mark.parametrize('fmt,body', [('binary_files',b'abc'),('images',b'no-header-read-by-fact')])
def test_source_bound_query_uses_only_sealed_metadata_no_io_or_factory(tmp_path,monkeypatch,fmt,body):
    path=tmp_path/'source';path.write_bytes(body)
    snapshot,splits,bounds=sealed_source(path,fmt,options={'include_paths':True})
    path.unlink()
    def forbidden(*args,**kwargs): raise AssertionError('pure query opened source or constructed reader')
    monkeypatch.setattr(snapshots,'open_source_reader',forbidden)
    monkeypatch.setattr('builtins.open',forbidden)
    proof=source_native_output_bound(snapshot,splits,bounds=bounds)
    assert type(proof) is FrozenRowLayoutBound and min(proof.encoded_bytes,proof.metadata_bytes,proof.backing_bytes)>0
    assert proof.backing_bytes == (len(body) if fmt=='binary_files' else bounds.max_row_bytes)
    from demiflow.execution.sources.chunk_metadata import source_native_layout_bound
    assert source_native_layout_bound(snapshot,splits[0],bounds=bounds) == proof


@pytest.mark.parametrize('fmt,body', [('binary_files',b''),('text',b'abc'),('json',b'[{}]')])
def test_empty_or_plain_source_has_no_native_claim(tmp_path,fmt,body):
    path=tmp_path/'source';path.write_bytes(body)
    snapshot,splits,bounds=sealed_source(path,fmt)
    assert 'native_output_bound' not in snapshot.immutable_identity
    assert source_native_output_bound(snapshot,splits,bounds=bounds) is None
    from demiflow.execution.sources.chunk_metadata import source_native_layout_bound
    proof=source_native_layout_bound(snapshot,splits[0],bounds=bounds)
    if fmt=='binary_files':
        assert type(proof) is FrozenRowLayoutBound and proof.backing_bytes == 1
    else:
        assert proof is None


def test_source_fact_requires_original_split_and_closed_byte_fields(tmp_path):
    from demiflow.execution.contracts.dataflow import thaw_json
    path=tmp_path/'source';path.write_bytes(b'abc')
    snapshot,splits,bounds=sealed_source(path,'binary_files')
    for change in [{'source_id':'b'*64},{'locator':{'file_index':1}},{'start_cursor':{'file_index':0,'record_index':1}}]:
        with pytest.raises(DataflowError):
            source_native_output_bound(snapshot,[replace(splits[0],**change)],bounds=bounds)
    for value in [True,-1,0,'3']:
        facts=thaw_json(snapshot.immutable_identity);facts['native_output_bound']['backing_bytes']=value
        with pytest.raises(DataflowError):
            source_native_output_bound(replace(snapshot,immutable_identity=facts),splits,bounds=bounds)
    facts=thaw_json(snapshot.immutable_identity);facts.pop('native_output_bound')
    assert source_native_output_bound(replace(snapshot,immutable_identity=facts),splits,bounds=bounds) is None


@pytest.mark.parametrize('fmt',['binary_files','images'])
def test_public_reader_actual_native_layout_fits_same_passive_source_bound(tmp_path,monkeypatch,operator_store_capability,fmt):
    from demiflow.execution.sources.source_readers import FileReader
    from demiflow.execution import ExecutionConfig
    from demiflow.execution.pipeline.run_context import RunContext
    path=tmp_path/'源.bin'
    if fmt=='binary_files':
        path.write_bytes(bytes(range(256))*31)
    else:
        path=tmp_path/'源.png';Image.new('RGB',(17,29),(1,2,3)).save(path)
    checked=[]; original=FileReader.next_record
    def observed(reader):
        result=original(reader)
        if result.record is not None:
            record=result.record
            assert type(record.inline) is BufferRowRef
            proof=source_native_output_bound(reader._snapshot,(reader._split,),bounds=reader._services.bounds)
            native=describe_buffer_block((record,),bounds=reader._services.bounds)
            assert len(layout_bytes(native.layout))<=proof.encoded_bytes
            assert metadata_structure_bound(native.layout)<=proof.metadata_bytes
            assert native.resident_bytes<=proof.backing_bytes
            checked.append(proof)
        return result
    monkeypatch.setattr(FileReader,'next_record',observed)
    with RunContext.start(tmp_path/'run',limits={'timeout_s':30},
            execution=ExecutionConfig(workers=1,worker_mode='thread')):
        dataset = (data.read_binary_files if fmt == 'binary_files' else data.read_images)(str(path), include_paths=True)
        rows=dataset.take_all(max_rows=100,max_bytes=1<<20)
    assert len(rows)==len(checked)==1 and rows[0]['path']==str(path)


def test_host_probe_does_not_expand_original_file_slot_grant(tmp_path):
    from demiflow.execution.storage.objects import RunArtifactStore
    bounds = make_bounds(max_open_files=4)
    with closing(RunArtifactStore(root=tmp_path,store_id='local',journal=None,bounds=bounds)) as store:
        before = set(os.listdir('/proc/self/fd'))
        assert observe_host_shared_memory(host(),store=store,bounds=bounds,deadline=time.monotonic()+5) is False
        assert set(os.listdir('/proc/self/fd')) == before
