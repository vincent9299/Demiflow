"""Professional writes retain the existing passive target and workspace checks."""
from pathlib import Path

import pytest
import pyarrow as pa

from demiflow.data.flow_contract import arrow_fields
from demiflow.forge.flow_check import FlowChecker
from test_forge_flow_checks import catalog


@pytest.mark.parametrize('selected', [False, True])
def test_professional_and_generic_lance_have_identical_write_facts(tmp_path, catalog, selected):
    (tmp_path/'flows').mkdir()
    (tmp_path/'operators').mkdir()
    (tmp_path/'operators/rules.py').write_text('from typing import TypedDict\n'
        'class Row(TypedDict):\n    id: int\ndef keep(row: Row) -> bool:\n    return row["id"] > 0\n')
    header = ('from demiflow import data\nfrom demiflow.lance import LanceWriteSpec\n'
        'from operators.rules import keep\ndef run(*, source, target):\n'
        '    schema = data.schema({"fields": [{"name": "id", "type": "int64", "nullable": False}]})\n'
        '    rows = data.read_lance(source, version=1)\n')
    options = ', when=keep' if selected else ''
    professional = "rows.write_lance(target, mode='create', schema=schema, commit_scope='batch'"+options+").run()"
    generic = "rows.write(LanceWriteSpec(target, mode='create', schema=schema, commit_scope='batch'), mode='create'"+options+").run()"
    args = dict(source=str(tmp_path/'input.lance'), target=str(tmp_path/'output.lance'))
    tables = {'input': dict(uri=args['source'], version=1,
        fields=arrow_fields(pa.schema([pa.field('id', pa.int64(), nullable=False)])))}
    reports = []
    for label, expression in [('professional', professional), ('generic', generic)]:
        (tmp_path/f'flows/{label}.py').write_text(header+'    return '+expression+'\n')
        report = FlowChecker(tmp_path, catalog, tables,
            {args['target']: dict(mode='create', expected_version=None)}).inspect('flows/'+label+'.py:run', args)
        assert report['status'] == 'checked', report['diagnostics']
        assert len(report['actions']) == 1
        write, = [node for node in report['nodes'] if node['kind'] == 'write']
        assert write['result'] == 'dataset'
        reports.append(write['normalized_parameters'])
    assert reports[0] == reports[1]
    assert not Path(args['source']).exists() and not Path(args['target']).exists()
    # The professional name grants no extra destination or overwrite permission.
    report = FlowChecker(tmp_path, catalog, tables, {}).inspect('flows/professional.py:run', args)
    assert report['status'] != 'checked'
    assert any(row['rule'] == 'FL-09' for row in report['diagnostics'])
