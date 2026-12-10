"""Current graph writes preserve the original sequential carrier qualification."""
from types import SimpleNamespace

import pytest

from demiflow import data
from demiflow.execution.pipeline.managed_native import capture_pipeline
from demiflow.lance import LanceWriteSpec
from demiflow.planning.dataflow_place import batch_carrier


def captured(transform=lambda rows: rows, *, output_ref=None, when=None):
    return capture_pipeline(lambda: transform(data.read_lance('/not-opened/source.lance', version=1)).write(
        LanceWriteSpec('/not-opened/target.lance', mode='create'), mode='create',
        output_ref=output_ref, when=when).run(), {}).compiled.graph


@pytest.mark.parametrize('transform', [lambda rows: rows, lambda rows: rows.limit(3)])
def test_current_write_run_accepts_unchanged_single_source_records(transform):
    graph = captured(transform)
    physical = SimpleNamespace(splits=(object(),), exchanges=())
    assert batch_carrier(graph, physical) == 'original_scan_batches'
    assert batch_carrier(graph, SimpleNamespace(splits=(object(), object()), exchanges=())) is None
    exchange = SimpleNamespace(producer_partitions=(0, 1), consumer_partitions=(0,))
    assert batch_carrier(graph, SimpleNamespace(splits=(object(),), exchanges=(exchange,))) is None


@pytest.mark.parametrize('transform,options', [
    (lambda rows: rows.map(lambda row: row), {}),
    (lambda rows: rows.filter(lambda row: True), {}),
    (lambda rows: rows.rename_columns({'id': 'key'}), {}),
    (lambda rows: rows.sort('id'), {}),
    (lambda rows: rows, {'output_ref': 'written'}),
    (lambda rows: rows, {'when': lambda row: True}),
])
def test_write_does_not_authorize_transformed_or_projected_carriers(transform, options):
    graph = captured(transform, **options)
    assert batch_carrier(graph, SimpleNamespace(splits=(object(),), exchanges=())) is None
