"""Native blob storage keeps its original construction and finite admission."""
from _publication_consumer_fixtures import consume_lance, write_facts
from demiflow.lance.model import LanceWriteSpec
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
import lance
import pyarrow as pa
import pytest
from _publication_window_fixtures import EXECUTION_BYTES, fixed_publication

from demiflow import data
from demiflow.errors import InvalidLanceRequest
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.contracts.dataflow_errors import DataflowError

LIMITS = dict(memory_bytes=128*1024**2, max_rss_bytes=2*1024**3,
              max_row_bytes=65536, max_batch_bytes=2*1024**2, timeout_s=90)


def _schema():
    field = lance.blob_field('data').with_metadata({b'origin':b'original'})
    return pa.schema([('id', pa.int64()), field], metadata={b'table':b'kept'})


def test_real_dataset_blob_bytes_null_empty_and_metadata(tmp_path):
    schema, target = _schema(), str(tmp_path/'blobs.lance')
    binary = b'full-original\x00\xff'*500
    with RunContext.start(tmp_path/'run', limits=LIMITS) as run, _local_execution(batch_rows=3):
        receipt = consume_lance(data.from_items([{'id':0,'data':binary}, {'id':1,'data':None},
                                  {'id':2,'data':b''}]), LanceWriteSpec(target, mode='create', schema=schema))
        assert receipt.written_rows == 3 and run.journal.execution_commits('action-1')[-1]['status']=='acked'
    dataset = lance.dataset(target)
    assert dataset.schema.equals(schema, check_metadata=True)
    values = dataset.take_blobs('data', indices=[0,1,2])
    try:
        assert values[0].read() == binary and values[1] is None and values[2].read() == b''
    finally:
        for value in values:
            if value is not None:
                value.close()


def test_native_blob_uri_remains_external_reference_without_file_materialization(tmp_path):
    directory = tmp_path/'external'
    directory.mkdir()
    source = directory/'external.bin'
    source.write_bytes(b'old-external-bytes')
    target = str(tmp_path/'uri.lance')
    from lance.dataset import DatasetBasePath
    empty = pa.Table.from_arrays([pa.array([], type=pa.int64()), lance.blob_array([])], schema=_schema())
    lance.write_dataset(empty, target, initial_bases=[DatasetBasePath(str(directory), name='external')])
    with RunContext.start(tmp_path/'run', limits=LIMITS), _local_execution():
        consume_lance(data.from_items([{'id':0,'data':str(source)}]), LanceWriteSpec(target, mode='overwrite', schema=_schema(), expected_version=1))
    # Same-size replacement proves the write stored the original URI semantics,
    # not a driver-created full-file bytes value or copied payload snapshot.
    source.write_bytes(b'new-external-bytes')
    value = lance.dataset(target).take_blobs('data', indices=[0])[0]
    try:
        assert value.read() == b'new-external-bytes'
    finally:
        value.close()


def test_blob_constructor_is_not_called_when_input_and_storage_do_not_fit(tmp_path, monkeypatch):
    calls = []
    def forbidden(*args, **kwargs):
        calls.append(True)
        raise AssertionError('blob constructor before admission')
    monkeypatch.setattr(lance, 'blob_array', forbidden)
    # This exact historical total cannot fund the current real control carrier.
    # Keep its original row/caps and prove no constructor or worker can start.
    limits = {**LIMITS, 'memory_bytes':400*1024, 'max_batch_bytes':32768, 'max_row_bytes':32768}
    target = tmp_path/'rejected.lance'
    with pytest.raises(DataflowError, match='RESOURCE_INFEASIBLE') as error:
        with RunContext.start(tmp_path/'run', limits=limits) as run, _local_execution(batch_rows=1):
            consume_lance(data.from_items([{'id':0,'data':b'x'*14000}]), LanceWriteSpec(str(target), mode='create', schema=_schema()))
    assert error.value.code=='RESOURCE_INFEASIBLE' and not calls
    assert not (target/'_versions').exists()
    assert run.journal.execution_action('action-1')['result'] is None
    for fact in run.journal.execution_commits('action-1'):
        assert fact['status']=='pending' and fact['prepared'] is None and not fact['receipts']


def test_same_blob_payload_fits_original_large_run_and_individual_batch_caps(tmp_path):
    limits = {**LIMITS, 'max_batch_bytes':32768, 'max_row_bytes':32768}
    target = tmp_path/'admitted.lance'
    with RunContext.start(tmp_path/'run', limits=limits), _local_execution(batch_rows=1):
        consume_lance(data.from_items([{'id':0,'data':b'x'*14000}]), LanceWriteSpec(str(target), mode='create', schema=_schema()))
    dataset = lance.dataset(str(target))
    assert dataset.version == 1
    value = dataset.take_blobs('data', indices=[0])[0]
    try:
        assert value.read() == b'x'*14000
    finally:
        value.close()




def test_original_blob_rejects_in_declared_minimum_native_publication_window(tmp_path, monkeypatch):
    calls, windows = [], []
    def forbidden(*args, **kwargs):
        calls.append(True)
        raise AssertionError('blob constructor before admission')
    monkeypatch.setattr(lance, 'blob_array', forbidden)
    # The unchanged native declaration permits row+batch as its minimum. The
    # separate original 400KiB case above still proves the total-budget refusal.
    fixed_publication(monkeypatch, 32768 + 32768)
    from demiflow.execution.outputs import sinks
    original = sinks.publication_blocks
    def observed(*args, **kwargs):
        windows.append(kwargs['bounds'].max_resident_bytes)
        return original(*args, **kwargs)
    monkeypatch.setattr(sinks, 'publication_blocks', observed)
    limits = {**LIMITS, 'memory_bytes':EXECUTION_BYTES, 'max_batch_bytes':32768, 'max_row_bytes':32768}
    target = tmp_path/'rejected.lance'
    with pytest.raises(DataflowError) as error, RunContext.start(tmp_path/'run', limits=limits) as run, _local_execution(batch_rows=1):
        consume_lance(data.from_items([{'id':0,'data':b'x'*14000}]),
                      LanceWriteSpec(str(target), mode='create', schema=_schema()))
    assert error.value.code == 'BUDGET_EXCEEDED'
    assert windows and set(windows) == {65536} and not calls
    assert not (target/'_versions').exists()
    assert all(fact['status']=='pending' and not fact['prepared'] and not fact['receipts']
               for fact in write_facts(run.journal))


def test_original_blob_fits_historical_native_window_with_current_writer_metadata(tmp_path, monkeypatch):
    # The former fixed64KiB writer estimate was replaced with a finite bound of
    # its real schema/file buffer. Do not force this now-feasible window red.
    native_window = 400*1024 - 400*1024//8 - (6*32768 + 4096 + 32768)
    fixed_publication(monkeypatch, native_window)
    limits = {**LIMITS, 'memory_bytes':EXECUTION_BYTES, 'max_batch_bytes':32768, 'max_row_bytes':32768}
    target = tmp_path/'original-window.lance'
    with RunContext.start(tmp_path/'run', limits=limits), _local_execution(batch_rows=1):
        consume_lance(data.from_items([{'id':0,'data':b'x'*14000}]),
                      LanceWriteSpec(str(target), mode='create', schema=_schema()))
    dataset = lance.dataset(str(target))
    assert dataset.version == 1
    value = dataset.take_blobs('data', indices=[0])[0]
    try:
        assert value.read() == b'x'*14000
    finally:
        value.close()
