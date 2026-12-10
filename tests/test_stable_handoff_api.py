"""Real public actions and migration diagnostics from the December handoff."""
import re

import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.lance import LanceWriteSpec


@pytest.mark.parametrize('policy', ['error', 'ignore', 'insert'])
def test_merge_uses_target_matching_options_without_running(tmp_path, monkeypatch, policy):
    rows = data.from_items([{'id': 1, 'value': 'new'}])
    target = LanceWriteSpec(str(tmp_path/'table'), mode='merge', on='id',
                           when_not_matched=policy, expected_version=1)
    def forbidden(*args, **kwargs):
        raise AssertionError('A write declaration executed work')
    monkeypatch.setattr(RunContext, 'start', forbidden)
    implicit = rows.write(target, mode='merge')
    explicit = rows.write(target, mode='merge', on='id', when_not_matched=policy)
    assert implicit._plan == explicit._plan
    with pytest.raises(DataflowError, match='matching options differ'):
        rows.write(target, mode='merge', on='wrong')
    if policy != 'error':
        with pytest.raises(DataflowError, match='matching options differ'):
            rows.write(target, mode='merge', when_not_matched='error')
    with pytest.raises((TypeError, ValueError)):
        rows.write(target, mode='merge', on=[])
    assert not list(tmp_path.iterdir())


def _version(result):
    receipt, = result.write_receipts.values()
    return receipt['data']['committed_version']


@pytest.mark.parametrize('mode,policy', [('create', None), ('merge', 'error'),
                                      ('merge', 'ignore'), ('merge', 'insert')])
def test_managed_preview_resolves_the_same_target_options_without_io(tmp_path, mode, policy):
    from demiflow.lance.flow_contract import normalize_write_spec, normalize_dataset_write
    from demiflow.execution.outputs.target_grants import describe_write_permission
    target = normalize_write_spec(dict(uri=str(tmp_path/'target'), mode=mode,
        on='id' if mode == 'merge' else None, when_not_matched=policy))
    raw = dict(target=target, mode=mode, on=None, when_not_matched=None,
               request_policy=None)
    implicit = normalize_dataset_write(raw)
    explicit = normalize_dataset_write(dict(raw, on=['id'] if mode == 'merge' else [],
        when_not_matched=policy or 'error'))
    assert implicit == explicit
    permission = describe_write_permission(implicit, action_id='action-1', permission_ref='target')
    assert describe_write_permission(raw, action_id='action-1', permission_ref='target') == permission
    assert permission['uri'] == str(tmp_path/'target') and permission['mode'] == mode
    if mode == 'merge':
        with pytest.raises(DataflowError, match='matching options differ'):
            normalize_dataset_write(dict(raw, on=['wrong']))
        if policy != 'error':
            with pytest.raises(DataflowError, match='matching options differ'):
                normalize_dataset_write(dict(raw, when_not_matched='error'))
    assert not list(tmp_path.iterdir())


def test_target_only_merge_and_take_keep_actual_versions(tmp_path):
    uri = str(tmp_path/'scores.lance')
    first = _version(data.from_items([{'case_id': 'c02', 'score': .7}]).write(
        LanceWriteSpec(uri, mode='create'), mode='create').run())
    target = LanceWriteSpec(uri, mode='merge', on='case_id', update_columns=['score'],
                            expected_version=first)
    second = _version(data.from_items([{'case_id': 'c02', 'score': .8}]).write(
        target, mode='merge').run())
    assert second > first
    assert data.read_lance(uri, version=first).take(1) == [{'case_id': 'c02', 'score': .7}]
    assert data.read_lance(uri, version=second).take_all(max_rows=10, max_bytes=1 << 20) == [
        {'case_id': 'c02', 'score': .8}]
    assert data.from_items([{'a': 1}]).take(1) == [{'a': 1}]


def test_collection_budget_reports_observed_requirement_and_effective_limit():
    rows = [{'case_id': f'c{i:02d}', 'html': 'x'*2000} for i in range(72)]
    with pytest.raises(DataflowError) as failed:
        data.from_items(rows).take_all(max_rows=128, max_bytes=65536)
    assert failed.value.code == 'BUDGET_EXCEEDED'
    message = str(failed.value)
    required = int(re.search(r'at least (\d+) bytes', message).group(1))
    maximum = int(re.search(r'effective max_bytes=(\d+)', message).group(1))
    assert required > maximum and maximum <= 65536
    assert 'read/conversion workspace' in message
    assert 'project fewer columns' in message


@pytest.mark.parametrize('old,replacement', [('collect_summary', 'take_all'), ('take_batch', 'pyarrow')])
def test_retired_actions_remain_absent_and_explain_migration(old, replacement):
    rows = data.range(1)
    assert not hasattr(data.Dataset, old) and not hasattr(rows, old)
    with pytest.raises(AttributeError, match=replacement):
        getattr(rows, old)
    with pytest.raises(AttributeError, match='unrelated_missing_attribute'):
        rows.unrelated_missing_attribute


def test_take_all_keeps_required_both_bounds_and_rejects_legacy_limit():
    rows = data.range(1)
    with pytest.raises(TypeError, match='max_rows'):
        rows.take_all(max_bytes=65536)
    with pytest.raises(TypeError, match='max_bytes'):
        rows.take_all(max_rows=1)
    with pytest.raises(TypeError, match='limit'):
        rows.take_all(limit=1)
