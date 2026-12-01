"""The native static catalogue and actual default map use the same contract."""
import importlib.util
import sys

import lance
import pyarrow as pa
import pytest

from demiflow import data
from demiflow.data.flow_contract import arrow_fields
from demiflow.execution.pipeline.checked import CheckedExecution
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.forge.flow_check import FlowChecker
from demiflow.forge.platform import discover_catalog
from demiflow.forge.runs.manager import DEFAULT_LIMITS


@pytest.mark.parametrize('asynchronous', [False, True])
def test_default_map_checked_plan_executes_same_scalar_contract(tmp_path, monkeypatch, asynchronous):
    uri = str(tmp_path / 'input.lance')
    table = pa.table({'x': [1, 2]}, schema=pa.schema([pa.field('x', pa.int64(), nullable=False)]))
    lance.write_dataset(table, uri)
    module_name = 'unified_map_checked_program'
    path = tmp_path / (module_name + '.py')
    path.write_text('from typing import TypedDict\nfrom demiflow import data\n'
        'class Row(TypedDict):\n    x: int\n' + ('async ' if asynchronous else '') +
        'def transform(row: Row) -> Row:\n    return {"x": row["x"] + 1}\n'
        'def run(*, source):\n    return data.read_lance(source, version=1).map(transform).take_all(max_rows=8,max_bytes=65536)\n')
    catalog = discover_catalog(['demiflow.data'])
    report = FlowChecker(tmp_path, catalog, {'input': {'uri': uri, 'version': 1,
        'fields': arrow_fields(table.schema)}}, []).inspect(path.name + ':run', {'source': uri})
    assert report['status'] == 'checked', report['diagnostics']
    node, = [node for node in report['nodes'] if node['kind'] == 'map']
    assert node['normalized_parameters']['row_result'] == 'mapping'
    assert node['normalized_parameters']['concurrency'] == 1
    assert node['analysis']['cardinality'] == 'one'
    spec = importlib.util.spec_from_file_location(module_name, path)
    program = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, module_name, program)
    spec.loader.exec_module(program)
    checked = CheckedExecution(**{key: report[key] for key in ('nodes', 'edges', 'actions', 'operators')},
        source_root=tmp_path, limits=DEFAULT_LIMITS, record=lambda *args: None, check_stop=lambda: None)
    with RunContext.start(tmp_path / 'run'), checked.bind_context():
        assert program.run(source=uri) == [{'x': 2}, {'x': 3}]
