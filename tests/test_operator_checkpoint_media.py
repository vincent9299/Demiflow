"""Confirmed native media survives cold recovery without restarting its reader."""
import json

import numpy as np
import pytest
from PIL import Image

from demiflow import data
from demiflow.execution import ExecutionConfig
from demiflow.execution.pipeline.run_context import RunContext
from test_operator_checkpoint_execution import operator_store_capability
from test_operator_checkpoint_file_sources import limits
from test_operator_checkpoint_remote import independent_unfused


@pytest.mark.parametrize('default_resources', [False, True])
@pytest.mark.parametrize(('kind', 'mode'), [('binary_files', 'thread'), ('images', 'process'),
    ('empty_binary', 'thread'), ('mixed_binary', 'process')])
def test_confirmed_media_restores_original_backing_without_restarting_reader(
        tmp_path, monkeypatch, operator_store_capability, kind, mode, default_resources):
    from demiflow.execution.action_driver import dataflow, operator_execution
    from demiflow.execution.sources import snapshots
    from demiflow.execution.checkpoint.coordinator import DataflowCheckpointCoordinator
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    paths = [tmp_path / ('original.png' if kind == 'images' else 'original.bin')]
    if kind != 'images':
        values = [b''] if kind == 'empty_binary' else [bytes(range(64))]
        if kind == 'mixed_binary':
            paths.append(tmp_path / 'empty.bin')
            values.append(b'')
        for path, value in zip(paths, values):
            path.write_bytes(value)
        read, column = data.read_binary_files, 'bytes'
    else:
        values = [np.arange(90, dtype=np.uint8).reshape(5, 6, 3)]
        Image.fromarray(values[0]).save(paths[0])
        read, column = data.read_images, 'image'
    expected = dict(zip(map(str, paths), values))
    def pipeline():
        return read(list(map(str, paths)), include_paths=True).select_columns([column, 'path']).take_all(
            max_rows=3, max_bytes=1 << 20)
    def forbidden(*args, **kwargs):
        raise AssertionError('Confirmed native media requested a global cut, recompile or new reader')
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', independent_unfused)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'begin', forbidden)
    monkeypatch.setattr(DataflowCheckpointCoordinator, 'recover', forbidden)
    execution = ExecutionConfig(workers=5 if len(paths)>1 else 3, partitions=len(paths), worker_mode=mode)
    def interrupt(*args, **kwargs):
        raise RuntimeError('interrupt confirmed native media')
    with pytest.raises(RuntimeError, match='confirmed native media'):
        with RunContext.start(tmp_path / 'run', execution=execution,
                limits={} if default_resources else limits()) as run:
            reference = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(operator_execution, '_publish', interrupt)
                pipeline()
    finalizer = getattr(run, '_drain_finalizer', None)
    if finalizer is not None:
        finalizer.join(10)
        assert not finalizer.is_alive()
    assert run._lease is None
    physical = load_execution_plan(run.directory, 'action-1', purpose='confirmed_results')['physical']
    assert physical.operator_checkpoint
    if default_resources:
        assert physical.bounds.max_resident_bytes == 256 << 20
        assert physical.bounds.max_row_bytes == 16 << 20
        if kind == 'mixed_binary':
            assert len(physical.residency.simultaneous_groups) > 1
            assert any(edge.mode in ('finite_sealed', 'durable_incremental') for edge in physical.exchanges)
    facts = physical.sources[0].immutable_identity
    assert facts.get('native_output_bound', facts.get('checkpoint_output_bound'))['backing_bytes'] > 0
    if kind in ('empty_binary', 'mixed_binary'):
        assert 'native_output_bound' not in facts  # Inline rows never claim all-native output.
    # The original host access check still authenticates the fixed file.
    # A finished source must not construct another reader or decode its rows.
    monkeypatch.setattr(dataflow, 'compile_physical_dataflow', forbidden)
    monkeypatch.setattr(snapshots, 'open_source_reader', forbidden)
    with RunContext.resume(reference, execution=execution) as restored:
        rows = pipeline()
        assert len(rows) == len(expected) and {row['path'] for row in rows} == expected.keys()
        for row in rows:
            value = expected[row['path']]
            if kind != 'images':
                assert row[column] == value
            else:
                assert row[column].dtype == value.dtype
                np.testing.assert_array_equal(row[column], value)
        with restored.journal._connection() as db:
            heads = [json.loads(value[0]) for value in db.execute(
                'SELECT head FROM runtime_operator_checkpoints WHERE head IS NOT NULL')]
            sources = [head for head in heads if head['source_cursor'] is not None]
            assert len(sources) == len(paths)
            assert all(source['source_cursor']['next_sequence'] == 1
                       and source['source_cursor']['end_of_input'] for source in sources)
            assert all(head['completion'] is not None for head in heads)
            assert db.execute('SELECT count(*) FROM runtime_commits').fetchone() == (1,)
