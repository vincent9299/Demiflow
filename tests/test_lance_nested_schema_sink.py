"""Explicit sink schema survives row callbacks with empty Arrow map values."""
from demiflow.execution import ExecutionConfig
import pyarrow as pa
import pytest
from demiflow import data


@pytest.mark.parametrize('relational', [False, True])
def test_empty_nested_maps_use_declared_schema(tmp_path, relational):
    schema = pa.schema([('id',pa.string()),('sources',pa.list_(pa.struct([
        ('queries',pa.map_(pa.string(),pa.string()))])))])
    rows = data.from_items([{'id':'a','sources':[{'queries':[]}]}])
    if relational:
        rows = rows.join(data.from_items([{'id':'a'}]),on='id').map(lambda row: row)
    path = str(tmp_path/'rows.lance')
    rows.write_lance(path, mode='create', schema=schema).run(directory=tmp_path/'run')
    assert data.read_lance(path, version=1).take_all(max_rows=1, max_bytes=65536) == [{'id':'a','sources':[{'queries':[]}]}]


@pytest.mark.parametrize('scope', ['whole', 'batch'])
def test_unknown_fields_are_not_silently_dropped(tmp_path, scope):
    from demiflow.execution.pipeline.run_context import RunContext
    from _publication_consumer_fixtures import write_facts
    with pytest.raises(ValueError,match='undeclared fields: extra'), \
            RunContext.start(tmp_path/'run', execution=ExecutionConfig(worker_mode='thread', batch_rows=2)) as run:
        data.from_items([{'id':'a'}, {'id':'b','extra':3}]).write_lance(
            str(tmp_path/'bad.lance'), mode='create', schema=pa.schema([('id',pa.string())]),
            commit_scope=scope).run()
    assert not (tmp_path / 'bad.lance' / '_versions').exists()
    assert all(fact['status'] == 'pending' and not fact['receipts'] for fact in write_facts(run.journal))


@pytest.mark.parametrize('explicit', [False, True])
def test_row_schema_conversion_does_not_drop_later_or_nested_fields(tmp_path, explicit):
    schema = pa.schema([('items', pa.list_(pa.struct([('id', pa.string())])))]) if explicit else None
    rows = ([{'items': [{'id': 'a', 'extra': 3}]}] if explicit else
            [{'id': 'a'}, {'id': 'b', 'extra': 3}])
    path = str(tmp_path/'lost-fields.lance')
    with pytest.raises(ValueError, match='undeclared fields: .*extra'):
        data.from_items(rows).write_lance(path, mode='create', schema=schema).run(directory=tmp_path/'run')
    assert not (tmp_path/'lost-fields.lance'/'_versions').exists()
