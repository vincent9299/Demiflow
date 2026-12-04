"""Current native seals execute; historical authoring reports only remain readable."""
from copy import deepcopy
import json
import time

import pytest

from demiflow import data
from demiflow.execution.host.control import DEFAULT_LIMITS, RunContext
from demiflow.execution.host.inspection import capture_managed_pipeline, validate_native_submission
from demiflow.forge.runs import manager as runs
from demiflow.forge.schema import ForgeError


@pytest.fixture
def submission():
    return capture_managed_pipeline(lambda: data.range(2).take_all(max_rows=2, max_bytes=4096),
                                    {}, limits=DEFAULT_LIMITS).submission


def envelope(contract):
    return ({'format': runs.FORMAT, 'native_submission': True,
             'runtime_contract': 'demiflow_forge_runtime_v1', 'limits': DEFAULT_LIMITS},
            {'format': 'demiflow_forge_native_inspection_v1', 'native_contract': contract})


def test_complete_original_native_seal_is_admitted(submission):
    manifest, report = envelope(submission)
    runs._require_native_execution(manifest, report)


@pytest.mark.parametrize('change', ['old_manifest', 'old_report', 'flag_only', 'kind', 'graph', 'outputs', 'roots'])
def test_flag_or_partial_graph_cannot_revive_retired_execution(submission, change):
    manifest, report = envelope(deepcopy(submission))
    if change == 'old_manifest': manifest['format'] = runs.HISTORICAL_FORMAT
    elif change == 'old_report': report['format'] = 'demiflow_forge_flow_inspection_v3'
    elif change == 'flag_only': report['native_contract'] = {'format': submission['format']}
    elif change == 'kind': report['native_contract']['kind'] = 'run'
    elif change == 'graph': report['native_contract']['graph'] = {'schema': 'forged'}
    elif change == 'outputs': report['native_contract']['outputs'] = [{'uri': '/ungranted'}]
    else: report['native_contract']['object_roots'] = ['/ungranted']
    with pytest.raises(ForgeError, match='read-only|invalid'):
        runs._require_native_execution(manifest, report)


@pytest.mark.parametrize('kind', ['write_table', 'write_file', 'run_stream', 'require', 'count'])
def test_retired_action_kinds_never_allocate_new_execution(tmp_path, kind):
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    with pytest.raises(RecoveryContractError, match='Retired'), RunContext.start(tmp_path / 'run') as run:
        with run.action({'kind': kind}):
            raise AssertionError('retired action entered execution')
    assert run.journal.execution_action('action-1') is None


def test_historical_confirmed_report_remains_read_only(tmp_path):
    from demiflow.execution.journal.run_journal import RunJournal
    from demiflow.execution.journal.run_reader import read_run
    journal = RunJournal(tmp_path / 'history')
    manifest = {'format': runs.HISTORICAL_FORMAT, 'run_id': 'historical', 'outputs': {}}
    journal.initialize(manifest, attempts=True)
    journal.reserve_actions(['old-write'])
    result = {'status': 'committed', 'uri': '/historical/version-1', 'committed_version': 1}
    journal.action_event('old-write', 'receipt', result)
    before = journal.path.read_bytes()
    with read_run(journal.path.parent, deadline=time.monotonic() + 1) as reader:
        value = reader.execution_view()
    assert value['manifest'] == manifest
    assert value['actions']['old-write']['receipt'] == result
    with pytest.raises(ForgeError, match='read-only'):
        runs._require_native_execution(manifest, {'format': 'demiflow_forge_flow_inspection_v3'})
    assert journal.path.read_bytes() == before


def test_reducer_annotations_are_passive_and_use_original_value_validator():
    from typing import TypedDict, NotRequired
    from demiflow.operators.reducer_types import declared_reducer_contract
    from demiflow.data.runtime_contract import validator, RuntimeContractError
    class Row(TypedDict):
        x: int
        note: NotRequired[str]
    def fold(acc: Row | None, row: Row) -> Row:
        return row
    contract = declared_reducer_contract(fold, max_row_bytes=4096)
    check = validator(fold, contract)
    check.inputs((None, {'x': 1}), {})
    assert check.output({'x': 1}) == {'x': 1}
    with pytest.raises(RuntimeContractError, match='expected int'):
        check.output({'x': 'invalid'})
    called = []
    def forbidden():
        called.append(True)
        raise AssertionError('annotation evaluation')
    fold.__annotations__['return'] = 'forbidden()'
    assert declared_reducer_contract(fold, max_row_bytes=4096) is None
    assert called == []


@pytest.mark.parametrize('layout', ['after_arguments', 'following_line'])
@pytest.mark.parametrize('wrong_site', [False, True])
def test_multiline_consumptions_keep_exact_sealed_callsite(tmp_path, layout, wrong_site):
    from demiflow.execution.host.control import NativeExecution, local_execution
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.forge.platform import inspect_modules, LIMITS
    from test_managed_sequential_execution import prepare_flow
    from pathlib import Path
    catalog = inspect_modules(['demiflow.data', 'demiflow.lance'], Path(data.__file__).resolve().parents[1], LIMITS)
    first = ('    rows = data.range(\n        3).materialize()\n' if layout == 'after_arguments' else
             '    rows = (data.range(3)\n        .materialize())\n')
    body = first + '    return rows.write(LanceWriteSpec(target, mode="create"), mode="create").run()\n'
    flow, args, contract, view, grants = prepare_flow(tmp_path, catalog, 1, body=body)
    if wrong_site:
        reference = contract['permissions']['actions'][0]['declaration_ref']
        site = next(row['site'] for row in contract['permissions']['declarations'] if row['id'] == reference)
        site['line'] = site['call_line'] = 999
    context = NativeExecution(contract=contract,
        **{key: view[key] for key in ('nodes', 'edges', 'actions', 'operators')},
        source_root=tmp_path, resource_root=tmp_path, limits=DEFAULT_LIMITS,
        targets=grants, record=lambda *args: None, check_stop=lambda: None)
    from contextlib import nullcontext
    with (pytest.raises(DataflowError, match='call site') if wrong_site else nullcontext()), RunContext.start(
            tmp_path / 'run', limits=DEFAULT_LIMITS), local_execution(worker_mode='thread',
            batch_rows=DEFAULT_LIMITS['batch_rows'], block_size=DEFAULT_LIMITS['batch_rows']), context.bind_context():
        result = flow.run(**args)
        assert result.committed_output_rows == 3
    assert Path(args['target']).exists() is not wrong_site
