"""Optional record delivery exercises the actual native worker and original quota."""
import json
import os

import pytest

from demiflow import data
from demiflow.execution.pipeline.local_kernel import local_execution
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.operator_llm.parser import parse_prompt_pack
from test_runtime_v3_native_execution import PACK, native_server


def _prompt(policy):
    return data.from_items([{'item': 'one'}]).map_prompt('enrich',
        config=parse_prompt_pack(PACK), inputs={'payload': 'item'}, output='answer',
        concurrency=1, max_requests=2, options={'trust_env': False,
        'max_response_bytes': 65536, 'max_event_bytes': 65536, 'response_records': policy})


def _saved(run):
    import sqlite3
    path = run.directory / 'state' / 'optional-materials.sqlite'
    with run.journal._connection() as necessary:
        assert necessary.execute("SELECT 1 FROM sqlite_master WHERE name='calls'").fetchone() is None
    if not path.exists():
        return []
    db = sqlite3.connect(path.as_uri() + '?mode=ro', uri=True)
    try:
        return db.execute('SELECT input_json,value_json FROM materials WHERE complete=1').fetchall()
    finally:
        db.close()


@pytest.mark.parametrize('mode', ['thread', 'process'])
@pytest.mark.parametrize('kind', ['prompt', 'embedding'])
def test_optional_records_keep_original_send_charge_and_actual_exit(tmp_path, native_server, mode, kind):
    with RunContext.start(tmp_path / 'run', limits={'max_requests': 2}) as run, local_execution(worker_mode=mode):
        if kind == 'prompt':
            rows = _prompt({}).take_all(max_rows=2, max_bytes=1024**2)
            assert rows == [{'item': 'one', 'answer': 'ok'}]
        else:
            from demiflow.embeddings import EmbeddingModel
            model = EmbeddingModel('fixture', 'v1', 3, os.environ['DF_V3_NATIVE_TEST_URL'])
            rows = data.from_items([{'text': 'one'}]).map_embeddings(model=model,
                inputs={'text': 'text'}, batch_size=1, concurrency=1,
                options={'max_response_bytes': 65536, 'response_records': {}}).take_all(max_rows=2, max_bytes=1024**2)
            assert rows[0]['embedding'] == [1., 0., 0.]
        assert len(native_server) == run.journal.budget_consumed('requests') == 1
        saved = _saved(run)
        assert len(saved) == 1
        assert json.loads(saved[0][0])['native_occurrence']
        assert json.loads(saved[0][1])['status_code'] == 200




@pytest.mark.parametrize('policy', [True, {'unknown': 1}, {'reuse': 1}, {'max_pending': True},
                                   {'max_records': 4097}, {'max_record_bytes': 2**28}])
def test_optional_policy_rejects_unsealed_or_unbounded_options(policy):
    with pytest.raises(ValueError, match='response_records'):
        _prompt(policy)


@pytest.mark.parametrize('store', ['sqlite_journal', 'journal_dir', 'offline_dir', 'offline_store'])
def test_optional_policy_cannot_lower_explicit_store_guarantees(store):
    from demiflow.operator_llm.response_records import response_record_policy
    with pytest.raises(ValueError, match='overlap'):
        response_record_policy({'response_records': {}, store: {'path': '/original'}})


def test_wide_response_is_legal_business_output_but_dropped_optional_record(tmp_path, native_server):
    # The recording ceiling is independently narrower than the original HTTP
    # and output ceilings. No provider response or paid request is truncated.
    native_server.response = {'result': 'x' * 8000}
    with RunContext.start(tmp_path / 'run', limits={'max_requests': 2}) as run, local_execution():
        rows = _prompt({'max_record_bytes': 1024}).take_all(max_rows=2, max_bytes=1024**2)
        assert rows[0]['answer'] == native_server.response['result']
        assert len(native_server) == run.journal.budget_consumed('requests') == 1
        assert _saved(run) == []


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_full_optional_window_and_slow_write_allow_original_ack(tmp_path, native_server, monkeypatch, mode):
    import threading
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    from demiflow.execution.journal import run_records
    from demiflow.operator_llm.response_records import OptionalResponseRecords
    entered, release = threading.Event(), threading.Event()
    store, advance = run_records.store_record, DataflowExecution._advance_after_publication
    observations, owners = [], []
    initialize = OptionalResponseRecords.__init__
    def capture_owner(self, *args, **kwargs):
        initialize(self, *args, **kwargs)
        owners.append(self)
    def slow(*args, **kwargs):
        entered.set()
        assert release.wait(10), 'business ACK waited for optional storage'
        return store(*args, **kwargs)
    def ack(execution, image):
        if not image.cut.final:
            observations.append(image.cut.cut_id)
            assert entered.is_set()
            if mode == 'thread' and not release.is_set():
                assert any(owner.pending and owner.bytes > 0 for owner in owners)
            release.set()
        return advance(execution, image)
    monkeypatch.setattr(run_records, 'store_record', slow)
    monkeypatch.setattr(DataflowExecution, '_advance_after_publication', ack)
    monkeypatch.setattr(OptionalResponseRecords, '__init__', capture_owner)
    try:
        with RunContext.start(tmp_path / 'run', limits={'max_requests': 6, 'checkpoint_rows': 1}) as run, local_execution(worker_mode=mode):
            rows = data.from_items([{'item': str(i)} for i in range(4)]).map_prompt('enrich',
                config=parse_prompt_pack(PACK), inputs={'payload': 'item'}, output='answer',
                concurrency=1, max_requests=6, options={'trust_env': False,
                'max_response_bytes': 65536, 'max_event_bytes': 65536,
                'response_records': {'max_pending': 1}}).take_all(max_rows=6, max_bytes=1024**2)
            assert len(rows) == len(native_server) == run.journal.budget_consumed('requests') == 4
            assert observations
            if mode == 'thread':
                assert all(not owner.pending and owner.bytes == 0 for owner in owners)
    finally:
        release.set()


@pytest.mark.parametrize('failure', ['unavailable', 'permission'])
def test_optional_storage_loss_is_droppable_but_authority_failure_is_explicit(tmp_path, native_server, monkeypatch, failure):
    import sqlite3
    from demiflow.execution.journal import run_records
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    original = run_records.store_record
    def fail(*args, **kwargs):
        if failure == 'permission':
            raise PermissionError('record permission denied')
        # Exercise the real original transaction's SQLite failure classification.
        class Full:
            def __enter__(self):
                error = sqlite3.OperationalError('database or disk is full')
                error.sqlite_errorcode = sqlite3.SQLITE_FULL
                raise error
            def __exit__(self, *args):
                pass
        return original(lambda **unused: Full(), *args[1:], **kwargs)
    monkeypatch.setattr(run_records, 'store_record', fail)
    if failure == 'permission':
        with pytest.raises(PermissionError, match='record permission denied'):
            with RunContext.start(tmp_path / 'run', limits={'max_requests': 2}) as run, local_execution():
                _prompt({}).take_all(max_rows=2, max_bytes=1024**2)
    else:
        with RunContext.start(tmp_path / 'run', limits={'max_requests': 2}) as run, local_execution():
            assert _prompt({}).take_all(max_rows=2, max_bytes=1024**2)[0]['answer'] == 'ok'
    assert len(native_server) == run.journal.budget_consumed('requests') == 1
    assert _saved(run) == []


def test_record_policy_is_sealed_and_instance_buffer_is_admitted(native_server):
    from demiflow.planning.dataflow_compile import compile_kernel_spec
    from demiflow.planning.dataflow_policy import PREFLIGHT_BOUNDS
    from demiflow.execution.seal.program_identity import describe
    first, second = _prompt({}), _prompt({'reuse': True})
    a, b = first._plan.operations[-1], second._plan.operations[-1]
    spec = compile_kernel_spec(a, program_ref=None, bounds=PREFLIGHT_BOUNDS)
    assert spec.configuration['options']['response_records'] == {}
    assert spec.configuration['instance_resident_bytes'] >= 1024**2
    disabled = compile_kernel_spec(_prompt(None)._plan.operations[-1], program_ref=None, bounds=PREFLIGHT_BOUNDS)
    assert spec.profile.requests['memory_bytes'] - disabled.profile.requests['memory_bytes'] == 1024**2 + 4096
    assert describe(a) != describe(b)


def test_optional_live_http_retry_keeps_paid_attempts_and_saves_success(tmp_path, retry_server):
    from test_map_prompt_async import PACK as RETRY_PACK
    with RunContext.start(tmp_path / 'run', limits={'max_requests': 3}) as run, local_execution():
        rows = data.from_items([{'item': 'a'}]).map_prompt('enrich', config=parse_prompt_pack(RETRY_PACK),
            inputs={'payload': 'item'}, output='answer', max_requests=3, concurrency=1,
            options={'trust_env': False, 'stream': True, 'gateway': 'litellm',
                'max_response_bytes': 65536, 'max_event_bytes': 65536, 'response_records': {},
                'http_error_retry': {'statuses': [401], 'max_retries': 2, 'backoff_s': [0, 0]}}
            ).take_all(max_rows=2, max_bytes=1024**2)
        assert rows[0]['answer'] == 'ok'
        assert len(retry_server['requests']) == run.journal.budget_consumed('requests') == 3
        assert all(json.loads(response)['status_code'] == 200 for _, response in _saved(run))

from test_prompt_http_retry import retry_server


def test_optional_agent_records_use_original_scope_and_budget(tmp_path, native_server):
    from demiflow.agent import AgentConfig
    from demiflow.environment import OperatorEnvironment
    native_server.response = {'api_calls': [], 'response': {'result': 'agent-ok'}}
    config = AgentConfig(parse_prompt_pack(PACK), OperatorEnvironment(operators=()),
                         {'response_records': {}}, 2)
    with RunContext.start(tmp_path / 'run', limits={'max_requests': 2}) as run, local_execution():
        rows = data.from_items([{'item': 'one'}]).map_agent('enrich', config=config,
            inputs={'payload': 'item'}, output='answer').take_all(max_rows=2, max_bytes=1024**2)
        assert rows == [{'item': 'one', 'answer': 'agent-ok'}]
        assert len(native_server) == run.journal.budget_consumed('requests') == 1
        assert len(_saved(run)) == 1


def test_optional_codex_exec_uses_same_record_port_and_reaps_real_process(tmp_path, fake_cli):
    from test_codex_exec import PACK as CODEX_PACK
    cli, capture = fake_cli
    with RunContext.start(tmp_path / 'run', limits={'max_requests': 2}) as run, local_execution():
        rows = data.from_items([{'task': 'one', 'images': []}]).map_prompt('author',
            config=parse_prompt_pack(CODEX_PACK), inputs=['task', 'images'], output='answer',
            options={'codex_exec': {'bin': str(cli)}, 'timeout_s': 10, 'response_records': {}}
            ).take_all(max_rows=2, max_bytes=1024**2)
        assert rows[0]['answer'] == 7
        assert run.journal.budget_consumed('requests') == 1
        assert len(_saved(run)) == 1
    event, = [json.loads(line) for line in capture.read_text().splitlines()]
    with pytest.raises(ProcessLookupError):
        os.kill(event['pid'], 0)


def test_optional_codex_agent_two_rows_keep_one_work_owner_and_reap_children(tmp_path, app_server, resource):
    from demiflow.environment import OperatorEnvironment
    from test_codex_agent import PACK as AGENT_PACK, events, assert_stopped
    from test_agentmap_async import configured_agent
    options = {'codex_agent': {'bin': str(app_server[0])}, 'timeout_s': 20,
               'response_records': {'max_record_bytes': 256 << 10, 'buffer_bytes': 4 << 20}}
    config = configured_agent(AGENT_PACK, OperatorEnvironment(resources='resources', runtime='codex'), options)
    with RunContext.start(tmp_path / 'run', limits={'max_requests': 2}) as run, local_execution():
        rows = data.from_items([{'item': str(i), 'resources': {'D1': resource}} for i in range(2)]).map_agent(
            'enrich', config=config, inputs={'payload': 'item'}, output='answer', max_requests=2,
            concurrency=1).take_all(max_rows=3, max_bytes=1024**2)
        assert [row['answer'] for row in rows] == ['done', 'done']
        assert run.journal.budget_consumed('requests') == 2
        assert len(_saved(run)) == 2
    assert len([event for event in events(app_server) if event.get('received', {}).get('method') == 'turn/start']) == 2
    assert_stopped(app_server)


@pytest.mark.asyncio
async def test_repeated_cancel_keeps_optional_bytes_until_actual_original_io_exits():
    import asyncio
    import threading
    from demiflow.operator_llm.response_records import OptionalResponseRecords, response_record_policy
    from demiflow.operator_llm.client import _journal_io
    entered, release = threading.Event(), threading.Event()
    class Journal:
        def _save_optional(self, *args):
            entered.set()
            assert release.wait(5)
            return True
    owner = OptionalResponseRecords(response_record_policy({'response_records': {}}),
                                     create_task=asyncio.create_task, io_workers=4)
    owner.offer(Journal(), 'response', {'scope': 'original'}, {'status_code': 200}, _journal_io)
    try:
        while not entered.is_set():
            await asyncio.sleep(.01)
        task, = owner.pending
        task.cancel()
        await asyncio.sleep(.01)
        task.cancel()
        await asyncio.sleep(.01)
        assert not task.done() and owner.bytes > 0 and owner.pending
    finally:
        release.set()
    failure = await owner.drain()
    assert isinstance(failure, asyncio.CancelledError)
    assert owner.bytes == 0 and not owner.pending

from test_codex_exec import fake_cli
from test_codex_agent import app_server
from test_agentmap_async import resource




def test_optional_record_count_full_drops_only_record_and_keeps_outputs(tmp_path, native_server):
    with RunContext.start(tmp_path / 'run', limits={'max_requests': 3}) as run, local_execution():
        rows = data.from_items([{'item': str(i)} for i in range(3)]).map_prompt('enrich',
            config=parse_prompt_pack(PACK), inputs={'payload': 'item'}, output='answer',
            concurrency=1, max_requests=3, options={'trust_env': False,
            'max_response_bytes': 65536, 'max_event_bytes': 65536,
            'response_records': {'max_records': 1}}).take_all(max_rows=4, max_bytes=1024**2)
        assert len(rows) == len(native_server) == run.journal.budget_consumed('requests') == 3
        assert len(_saved(run)) == 1
        with run.journal._connection() as db:
            owners = db.execute("SELECT path FROM runtime_artifacts WHERE path LIKE 'state/optional-materials.sqlite%'").fetchall()
            assert len(owners) == 2  # fixed original file family, no per-record authority rows


def test_record_policy_drift_is_rejected_before_any_new_http(tmp_path, native_server):
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    class StopAfterAction(Exception):
        pass
    with pytest.raises(StopAfterAction):
        with RunContext.start(tmp_path / 'run', limits={'max_requests': 2}) as run, local_execution():
            ref = run.ref
            assert _prompt({}).take_all(max_rows=2, max_bytes=1024**2)[0]['answer'] == 'ok'
            raise StopAfterAction
    with pytest.raises(RecoveryContractError, match='different|differs|signature|declaration'):
        with RunContext.resume(ref) as resumed, local_execution():
            _prompt({'reuse': True}).take_all(max_rows=2, max_bytes=1024**2)
    assert len(native_server) == 1


def test_plain_cli_uses_optional_record_offer_and_actual_child_exit(tmp_path, native_server):
    import sys
    script = tmp_path / 'plain-cli.py'
    pid = tmp_path / 'cli.pid'
    script.write_text("import json,os,sys\nfrom pathlib import Path\n"
                      "sys.stdin.read()\nPath(sys.argv[1]).write_text(str(os.getpid()))\n"
                      "print(json.dumps({'result':'cli-ok'}))\n")
    with RunContext.start(tmp_path / 'run', limits={'max_requests': 1}) as run, local_execution():
        rows = data.from_items([{'item': 'one'}]).map_prompt('enrich',
            config=parse_prompt_pack(PACK), inputs={'payload': 'item'}, output='answer',
            options={'cli': {'command': [sys.executable, str(script), str(pid)]},
                     'timeout_s': 10, 'response_records': {}}
            ).take_all(max_rows=2, max_bytes=1024**2)
        assert rows == [{'item': 'one', 'answer': 'cli-ok'}]
        assert run.journal.budget_consumed('requests') == 1
        assert len(_saved(run)) == 1
        assert not native_server  # This original paid unit is a CLI session.
    with pytest.raises(ProcessLookupError):
        os.kill(int(pid.read_text()), 0)


def test_dropped_image_record_does_not_own_business_output_material(tmp_path, fixture_http):
    from demiflow.objects import ObjectRef
    from test_prompt_image import node, settings
    from test_managed_image_execution import run_limits
    options = {**settings(tmp_path / 'assets'), 'io_workers': 2,
               'response_records': {'max_record_bytes': 64}}
    with RunContext.start(tmp_path / 'run', limits=run_limits()) as run, local_execution():
        row, = node(tmp_path / 'assets', fixture_http, [{'instruction': 'paint', 'refs': []}],
                    options=options).take(1)
        assert not row.get('error'), row
        assert ObjectRef(**row['image']).read(max_bytes=4096) == fixture_http['raw']
        assert _saved(run) == []
        assert run.journal.budget_consumed('requests') == 1
    assert ObjectRef(**row['image']).read(max_bytes=4096) == fixture_http['raw']

from image_http_fixture import fixture_http



@pytest.mark.parametrize('lose_file', [False, True])
def test_real_resume_optional_hit_or_missing_preserves_original_budget(tmp_path, native_server, monkeypatch, lose_file):
    from demiflow.execution.journal import run_records
    from demiflow.execution.operator_bindings.driver_model_records import DriverModelRecords
    from demiflow.execution.action_driver.dataflow import DataflowExecution
    original_store, original_handle = run_records.store_record, DriverModelRecords.optional_request
    original_advance = DataflowExecution._advance_after_publication
    original_resume = DataflowExecution._resume_workers
    class PacedProvider:
        def wait(self, timeout):
            __import__('time').sleep(.2)
    native_server.barrier = PacedProvider()
    def keep_paused(execution, *, publishing=False):
        if not publishing:
            original_resume(execution)
    hits, acknowledged, injected = [], [], []
    read_documents = []
    def store(*args, **kwargs):
        saved = original_store(*args, **kwargs)
        if saved and acknowledged and not injected:
            injected.append((args[2], args[3]))
            # The record is actually committed after a prior acknowledged cut.
            # Fault before the next admission/cut; the paid result is outside
            # the original confirmation boundary and may be reused or redone.
            raise PermissionError('injected after actual optional save and prior ACK')
        return saved
    def handle(self, command, request, value):
        reply = original_handle(self, command, request, value)
        if command.operation == 'optional_document' and command.options['method'] == 'read':
            hits.append((command.request_key, reply.value is not None))
            read_documents.append(json.loads(command.options['input_document']))
        return reply
    def advance(execution, image):
        if not image.cut.final:
            acknowledged.append(image.cut.cut_id)
        return original_advance(execution, image)
    monkeypatch.setattr(DriverModelRecords, 'optional_request', handle)
    def pipeline():
        return data.from_items([{'item': str(i)} for i in range(8)]).map_prompt('enrich',
            config=parse_prompt_pack(PACK), inputs={'payload': 'item'}, output='answer',
            concurrency=1, max_requests=20, options={'trust_env': False,
            'max_response_bytes': 65536, 'max_event_bytes': 65536,
            'response_records': {'reuse': True}})
    with pytest.raises(PermissionError, match='injected after actual optional save'):
        with RunContext.start(tmp_path / 'run', limits={'max_requests': 20, 'checkpoint_rows': 2}) as run, local_execution():
            ref = run.ref
            with monkeypatch.context() as patch:
                patch.setattr(run_records, 'store_record', store)
                patch.setattr(DataflowExecution, '_advance_after_publication', advance)
                patch.setattr(DataflowExecution, '_resume_workers', keep_paused)
                pipeline().take_all(max_rows=10, max_bytes=1024**2)
    native_server.barrier = None
    assert acknowledged and len(injected) == 1 and len(_saved(run)) >= 3
    assert run.journal.budget_consumed('requests') == len(native_server)
    saved_key, original_document = injected[0]
    saved_request = json.loads(original_document)
    from demiflow.operator_llm.journal import request_key
    assert saved_key == request_key(saved_request)
    assert native_server.count(saved_request['payload']) == 1
    assert any(json.loads(request) == saved_request for request, _ in _saved(run))
    if lose_file:
        auxiliary = run.directory / 'state' / 'optional-materials.sqlite'
        assert auxiliary.is_file()
        auxiliary.unlink()
        assert not auxiliary.exists() and _saved(run) == []
    resumed_hits = len(hits)
    paid_before = len(native_server)
    with RunContext.resume(ref) as resumed, local_execution():
        assert pipeline().take_all(max_rows=10, max_bytes=1024**2) == [
            {'item': str(i), 'answer': 'ok'} for i in range(8)]
        assert len(native_server) == resumed.journal.budget_consumed('requests')
        assert paid_before <= len(native_server) <= paid_before + 8
    # Other genuinely unrecorded in-flight calls may be paid again under D14.
    # This exact saved original request must not be sent again on a hit.
    assert native_server.count(saved_request['payload']) == (2 if lose_file else 1)
    if lose_file:
        # A busy worker optional buffer may miss locally, before a driver RPC.
        # The original missing file, exact second HTTP and cumulative charge
        # above prove recomputation; every actual driver lookup must also miss.
        assert hits[resumed_hits:] and not any(hit for _, hit in hits[resumed_hits:])
        assert len(native_server) > paid_before
    else:
        assert (saved_key, True) in hits[resumed_hits:]
        assert any(key == saved_key and hit and request == saved_request
            for (key, hit), request in zip(hits[resumed_hits:], read_documents[resumed_hits:]))


def test_optional_routed_records_keep_route_scopes_and_original_three_budget_layers(tmp_path, routed_server, monkeypatch):
    from test_runtime_v3_routed_prompt import _pipeline
    from demiflow.execution.operator_bindings.driver_model_records import DriverModelRecords
    original = DriverModelRecords.optional_request
    offers = []
    def handle(self, command, request, value):
        reply = original(self, command, request, value)
        if command.options['method'] == 'store':
            offers.append((command.options['arguments']['route'], reply.value))
        return reply
    monkeypatch.setattr(DriverModelRecords, 'optional_request', handle)
    options = {'max_response_bytes': 65536, 'max_event_bytes': 65536, 'trust_env': False,
               'response_records': {'reuse': True}}
    routes = {name: {'concurrency': 1, 'max_requests': 2, 'options': options} for name in ('a', 'b')}
    with RunContext.start(tmp_path / 'run', limits={'max_requests': 2}) as run, local_execution():
        rows = _pipeline([{'item': 0, 'route': 'a'}, {'item': 0, 'route': 'b'}],
                         total=2, routes=routes, concurrency=2).take_all(max_rows=3, max_bytes=1024**2)
        assert [row['answer'] for row in rows] == ['a', 'b']
        assert len(routed_server.calls) == run.journal.budget_consumed('requests') == 2
        assert {route for route, saved in offers} == {'a', 'b'}
        assert len(_saved(run)) == sum(bool(saved) for route, saved in offers)
        assert _saved(run)  # Concurrent optional file lock contention may drop one offer.
        with run.journal._connection() as db:
            assert db.execute("SELECT sum(consumed) FROM runtime_budgets WHERE name LIKE 'requests%'"
                              ).fetchone()[0] == 6

from test_runtime_v3_routed_prompt import routed_server


@pytest.mark.asyncio
async def test_lookup_and_offer_share_one_original_instance_buffer():
    import asyncio
    import threading
    from demiflow.operator_llm.response_records import OptionalResponseRecords, response_record_policy
    from demiflow.execution.operator_bindings.dataflow_model_journal import RemotePromptJournal
    entered, release = threading.Event(), threading.Event()
    calls = []
    owner = OptionalResponseRecords(response_record_policy({'response_records': {'reuse': True}}),
                                   create_task=asyncio.create_task, io_workers=2)
    class LookupPort:
        optional_records = owner
        _optional_wire_bytes = 65536
        def _check_open(self):
            pass
        def _optional_command(self, *args, **kwargs):
            assert 0 < owner.bytes <= owner.policy['buffer_bytes']
            calls.append(args)
            if len(calls) == 2:
                entered.set()
            assert release.wait(5)
            return None
        def _rpc(self, command):
            return None
    async def forbidden_io(*args):
        pytest.fail('Lookup and offer cannot allocate two optional copy windows')
    lookups = [asyncio.create_task(asyncio.to_thread(
        RemotePromptJournal._lookup, LookupPort(), {'input': index})) for index in range(2)]
    try:
        while not entered.is_set():
            await asyncio.sleep(.01)
        owner.offer(None, 'response', {'input': 1}, {'value': 1}, forbidden_io)
        assert owner.dropped == 1 and not owner.pending
        assert owner.bytes == owner.policy['buffer_bytes']
    finally:
        release.set()
    await asyncio.gather(*lookups)
    assert len(calls) == 2 and owner.bytes == 0
