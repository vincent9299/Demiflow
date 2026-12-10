"""One finite inferred write may learn null types without relaxing known types."""
import os
from pathlib import Path
import subprocess
import sys

import lance
import pyarrow as pa
import pytest

from demiflow import data
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution import RunRef
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.execution.pipeline.local_kernel import local_execution
from demiflow.lance.model import LanceWriteSpec
from _publication_consumer_fixtures import write_facts


ROWS = [
    {'image': {'uri': 'file://image', 'sha256': 'original'}, 'pixels': b'original', 'error': None},
    {'image': None, 'pixels': None, 'error': 'request budget exceeded'},
]


def write_graph(root, window=None):
    root = Path(root)
    prior = RunJournal(root/'run').recovery_identity()
    scope = RunContext.resume(RunRef(str(root/'run'), prior['run_id'])) if prior else RunContext.start(root/'run', limits={'batch_rows': 1})
    if window and window != 'after_action':
        import demiflow.execution.checkpoint.commit as protocol
        def crash(name, commit_id):
            fact = RunJournal(root/'run').execution_commit(commit_id)
            if name == window and fact['action_id'] != 'action-1':
                os._exit(37)
        protocol.fault_point = crash
    with scope, local_execution(worker_mode='thread', batch_rows=1):
        result = data.from_items(ROWS).write(LanceWriteSpec(str(root/'out.lance'), mode='create'), mode='create').run()
        if window == 'after_action':
            raise RuntimeError('after confirmed action')
        return result


def assert_output(root):
    written = lance.dataset(str(root/'out.lance'))
    assert written.version == 1
    assert written.to_table().to_pylist() == ROWS
    assert pa.types.is_struct(written.schema.field('image').type)
    assert written.schema.field('pixels').type == pa.binary()
    assert written.schema.field('error').type == pa.string()
    fact, = write_facts(RunJournal(root/'run'))
    assert fact['status'] == 'acked'
    prepared, = fact['prepared']['sinks'].values()
    assert 'inferred_schema' in prepared
    assert prepared['schema_hash'] == fact['receipts']['lance']['data']['schema_hash']
    return fact


def test_inferred_whole_write_unifies_opposite_null_fields_and_replay(tmp_path, monkeypatch):
    with pytest.raises(RuntimeError, match='after confirmed action'):
        write_graph(tmp_path, 'after_action')
    fact = assert_output(tmp_path)
    from demiflow.execution.outputs.lance_sink import LanceSink
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    def forbidden(*args, **kwargs):
        raise AssertionError('confirmed replay may not start computation or publication')
    monkeypatch.setattr(LanceSink, 'prepare', forbidden)
    monkeypatch.setattr(LanceSink, 'commit', forbidden)
    monkeypatch.setattr(DataflowExecution, '_prepare_launch', forbidden)
    write_graph(tmp_path)
    assert assert_output(tmp_path) == fact


@pytest.mark.parametrize('window', ['after_prepared', 'after_sink_commit_before_receipt'])
def test_inferred_schema_survives_process_loss_without_second_native_version(tmp_path, window):
    repo = Path(__file__).resolve().parents[1]
    env = {**os.environ, 'PYTHONPATH': os.pathsep.join((str(repo), str(repo/'tests'))),
           'OPENBLAS_NUM_THREADS': '1', 'OMP_NUM_THREADS': '1'}
    child = subprocess.run([sys.executable, '-B', '-c',
        'from test_lance_inferred_nullable_batches import write_graph; import sys; write_graph(*sys.argv[1:])',
        str(tmp_path), window], env=env, text=True, capture_output=True, timeout=40)
    assert child.returncode == 37, child.stdout + child.stderr
    fact, = write_facts(RunJournal(tmp_path/'run'))
    assert fact['status'] == 'prepared'
    write_graph(tmp_path)
    assert_output(tmp_path)


def test_inferred_known_type_change_has_no_native_publication(tmp_path):
    with pytest.raises(ValueError, match='known type'), RunContext.start(tmp_path/'run', limits={'batch_rows': 1}), \
            local_execution(worker_mode='thread', batch_rows=1):
        data.from_items([{'value': 1}, {'value': 'changed'}]).write(
            LanceWriteSpec(str(tmp_path/'out.lance'), mode='create'), mode='create').run()
    assert not (tmp_path/'out.lance'/'_versions').exists()
    for fact in write_facts(RunJournal(tmp_path/'run')):
        assert fact['status'] == 'pending' and not fact['prepared'] and not fact['receipts']


def test_nullable_cast_admits_full_fixed_width_null_allocation_before_arrow(tmp_path):
    from demiflow.execution.outputs.write_schema import cast_inferred_nullable
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    batch = pa.record_batch({'value': [None]})
    schema = pa.schema([('value', pa.list_(pa.int64(), 1000000))])
    limits = dict(memory_bytes=65536, max_row_bytes=32768, max_batch_bytes=32768, max_control_bytes=65536)
    previous = pa.default_memory_pool()
    pool = pa.proxy_memory_pool(previous)
    pa.set_memory_pool(pool)
    try:
        with pytest.raises(DataflowError, match='original publication workspace'):
            cast_inferred_nullable(batch, schema, limits)
        # Bounded schema encoding allocates at most its metadata window;
        # the 8MB fixed-width null payload must never be constructed.
        assert pool.max_memory() <= limits['max_control_bytes']
        assert pool.bytes_allocated() == 0
    finally:
        pa.set_memory_pool(previous)


def test_nullable_inference_keeps_nested_metadata_and_rejects_changes():
    from demiflow.execution.outputs.write_schema import unify_inferred_nullable
    limits = dict(max_batch_bytes=65536, max_control_bytes=65536)
    old = pa.schema([('value', pa.struct([pa.field('child', pa.null(), metadata={b'unit': b'original'})]))])
    typed = pa.schema([('value', pa.struct([pa.field('child', pa.string(), metadata={b'unit': b'original'})]))])
    assert unify_inferred_nullable(old, typed, limits).equals(typed, check_metadata=True)
    changed = pa.schema([('value', pa.struct([pa.field('child', pa.string(), metadata={b'unit': b'changed'})]))])
    with pytest.raises(ValueError, match='metadata'):
        unify_inferred_nullable(typed, changed, limits)
