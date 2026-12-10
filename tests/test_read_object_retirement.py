"""Local content capability survives retirement of its Dataset special entry."""
import hashlib

import pytest

from demiflow import data
from demiflow.collect import FetchPolicy, LocalSource
from demiflow.execution.pipeline.run_context import ExecutionConfig, RunContext
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.executors.dataflow_api import make_native_operation
from demiflow.planning.dataflow_registry import operator_registry
from _local_fetch_fixture import fetched_body


@pytest.mark.parametrize('mode', ['thread', 'process'])
@pytest.mark.parametrize('capture_error', [False, True])
def test_original_bytes_and_null_through_fetch_then_business_projection(tmp_path, mode, capture_error):
    source = tmp_path / 'input'
    source.mkdir()
    raw = b'local verified object'
    path = source / 'body'
    path.write_bytes(raw)
    reference = {'uri': path.as_uri(), 'sha256': hashlib.sha256(raw).hexdigest()}
    projection = {'output': 'raw', 'error_output': 'failure'} if capture_error else {'output': 'raw'}
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(worker_mode=mode)) as run:
        rows = data.from_items([{'ref': reference}, {'ref': None}]).map_fetch(
            request='ref', output='__local_fetch', policy=FetchPolicy(local=LocalSource(str(source))),
            layout='bytes', max_bytes=65536, concurrency=1).map(
                fetched_body, fn_kwargs=projection).take_all(max_rows=2, max_bytes=65536)
        assert run.journal.budget_consumed('requests') == 0
    assert rows == [dict(ref=reference, raw=raw, **({'failure': None} if capture_error else {})),
                    dict(ref=None, raw=None, **({'failure': None} if capture_error else {}))]


def test_file_integrity_errors_are_retained_or_stop_by_explicit_row_projection(tmp_path):
    source = tmp_path / 'input'
    source.mkdir()
    path = source / 'body'
    path.write_bytes(b'wrong digest')
    reference = {'uri': path.as_uri(), 'sha256': '0' * 64}
    def declared():
        return data.from_items([{'ref': reference}]).map_fetch(request='ref', output='__local_fetch',
            policy=FetchPolicy(local=LocalSource(str(source))), layout='bytes', max_bytes=65536,
            concurrency=1)
    with RunContext.start(tmp_path / 'captured'):
        row, = declared().map(fetched_body, fn_kwargs={'output': 'raw', 'error_output': 'failure'}).take(1)
        assert row['raw'] is None and 'SHA256' in row['failure']
    with pytest.raises(ValueError, match='SHA256'):
        with RunContext.start(tmp_path / 'fatal'):
            declared().map(fetched_body, fn_kwargs={'output': 'raw'}).run()


def test_no_dataset_or_native_local_read_dispatch_alias():
    assert not hasattr(data.Dataset, 'read_object')
    assert data.Dataset.map_fetch.__demiflow_flow__['kind'] == 'map_fetch'
    assert 'read_local_object' not in operator_registry()
    for name in ('read_object', 'read_local_object'):
        with pytest.raises(DataflowError, match='unknown|registered|unsupported'):
            make_native_operation(name, {}, bindings={})
