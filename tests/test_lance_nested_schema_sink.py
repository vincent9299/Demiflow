"""Explicit sink schema survives row callbacks with empty Arrow map values."""
from _publication_consumer_fixtures import consume_lance, consume_rows
from demiflow.lance.model import LanceWriteSpec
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
    consume_lance(rows, LanceWriteSpec(path, mode='create', schema=schema))
    assert consume_rows(data.read_lance(path,version=1), limit=1) == [{'id':'a','sources':[{'queries':[]}]}]


@pytest.mark.parametrize('scope', ['whole', 'batch'])
def test_unknown_fields_are_not_silently_dropped(tmp_path, scope):
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.pipeline.local_kernel import local_execution
    from _publication_consumer_fixtures import write_facts
    with pytest.raises(ValueError,match='undeclared fields: extra'), \
            RunContext.start(tmp_path/'run') as run, local_execution(worker_mode='thread', batch_rows=2):
        data.from_items([{'id':'a'}, {'id':'b','extra':3}]).write(
            LanceWriteSpec(str(tmp_path/'bad.lance'), mode='create', schema=pa.schema([('id',pa.string())])),
            mode='create', commit_scope=scope).run()
    assert not (tmp_path / 'bad.lance' / '_versions').exists()
    assert all(fact['status'] == 'pending' and not fact['receipts'] for fact in write_facts(run.journal))


@pytest.mark.parametrize('explicit', [False, True])
def test_row_schema_conversion_does_not_drop_later_or_nested_fields(tmp_path, explicit):
    schema = pa.schema([('items', pa.list_(pa.struct([('id', pa.string())])))]) if explicit else None
    rows = ([{'items': [{'id': 'a', 'extra': 3}]}] if explicit else
            [{'id': 'a'}, {'id': 'b', 'extra': 3}])
    path = str(tmp_path/'lost-fields.lance')
    with pytest.raises(ValueError, match='undeclared fields: .*extra'):
        consume_lance(data.from_items(rows), LanceWriteSpec(path, mode='create', schema=schema))
    assert not (tmp_path/'lost-fields.lance'/'_versions').exists()
