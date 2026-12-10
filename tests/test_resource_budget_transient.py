"""Zero-staging request capability uses the original authenticated budget port."""
from dataclasses import replace

import httpx
import pytest

from demiflow.collect import FetchPolicy, HttpSource
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import identity
from demiflow.execution.journal.resource_budget import ResourceBudgetDeclaration
from test_resource_budget_native_request import engine, TransferBudget, open_command, command, NODE
from test_raw_fetch import BODY, origin_server
from test_runtime_v3_native_rpc_replay import interrupted_run


def declaration():
    return ResourceBudgetDeclaration(identity(['transient-http-test']), 0, 128*1024, 2, 1, 10)


def test_real_request_without_staging_has_no_stage_or_storage_refund(tmp_path):
    policy = FetchPolicy(http=HttpSource(allow_private=True))
    with origin_server() as (url, requests), interrupted_run(tmp_path / 'run') as run:
        with engine(run, policy, declaration=declaration()) as setup:
            _, client, _, _, declared, _, _ = setup
            budget = TransferBudget(client, 'actual-transient', declared)
            budget.open()
            started = budget.phase('start', expected_attempt=1)
            assert set(started) == {'attempt', 'remaining_ms', 'storage_bytes'}
            assert started['storage_bytes'] == 0
            budget.extend(1, 0, 128*1024, 1)
            with httpx.Client() as sender:
                response = sender.get(url + '/file')
                assert response.content == BODY
                used = len(response.content)
            budget.finish_attempt(1, used)
            assert requests == {'/file': 1}
            assert run.journal.budget_consumed('requests') == 1
            assert run.journal.budget_consumed('raw_wire_bytes') == used
            assert run.journal.budget_consumed('raw_disk_bytes') == 0
            assert run.journal.budget_consumed('output_admission_bytes') == 0
            with run.journal._connection() as db:
                assert db.execute('SELECT finalized,disk_bytes,disk_closed FROM runtime_raw_attempts').fetchone() == (1,0,1)
            with pytest.raises(DataflowError, match='no persistent staging'):
                budget.phase('release_storage', attempt=1, stage_id='a'*64)
            assert budget.phase('totals') == {'attempts': 1, 'http_requests': 1}


def test_unfinished_transient_request_retains_bytes_and_original_work_owner(tmp_path):
    policy = FetchPolicy(http=HttpSource(allow_private=True))
    with interrupted_run(tmp_path / 'run') as run, engine(run, policy, declaration=declaration()) as setup:
        service, _, lease, _, declared, _, _ = setup
        authority = service._resource_budget
        opening = open_command('original-work', declared)
        original = dict(partition_id='p0', work_id='a'*64, assignment_epoch=1)
        first = authority.apply(opening, lease, **original)
        assert authority.apply(opening, lease, **original) == first
        for changed in ({**original, 'assignment_epoch': 2}, {**original, 'work_id': 'b'*64}):
            with pytest.raises(DataflowError, match='another sender'):
                authority.apply(opening, lease, **changed)
        scope = opening.request_key
        authority.apply(command(scope,2,'start',expected_attempt=1),lease,**original)
        extend = command(scope,3,'extend',attempt=1,expected_grant=0,requests=1,bytes=4096)
        authority.apply(extend,lease,**original)
        authority.apply(extend,lease,**original)
        with pytest.raises(DataflowError, match='no confirmed drain'):
            authority.apply(command(scope,4,'start',expected_attempt=2),lease,**original)
        assert run.journal.budget_consumed('requests') == 1
        assert run.journal.budget_consumed('raw_wire_bytes') == 4096
        assert run.journal.budget_consumed('raw_disk_bytes') == 0


def test_no_storage_does_not_disable_transfer_bounds():
    with pytest.raises(DataflowError):
        replace(declaration(), max_transfer_bytes=0)
    with pytest.raises(DataflowError):
        replace(declaration(), max_object_bytes=-1)
