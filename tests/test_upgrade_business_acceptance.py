"""Public business acceptance through ordinary kernels and original native facts.

Real worker loss, code pins, request accounting, ambiguous native publication,
CAS, output types and actual resource release remain acceptance requirements.
D15 retires queue history and private keyed-writer orchestration; the original
inventory and scenario mapping are retained in the external W17 evidence pack.
HTTP/search/fetch composition is exercised by runtime_v3_operator_business_scenarios.
D13 retires default node reports; original sealed plans and ACKs prove execution.
"""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
from _forge_project_fixtures import declare_existing_flow
import importlib
import importlib.util
import json
import os
import signal
import sys
import time
import uuid
from collections import Counter
from pathlib import Path

import lance
import pyarrow as pa
import pytest

import demiflow.data as data
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.journal.run_journal import RunJournal
from demiflow.operator_llm.journal import UncertainPromptCall
from demiflow.operator_llm.stream_recovery import CALL_RESERVATION
from demiflow.execution.journal.prompt import RunPromptJournal
from demiflow.workbench.graph import model as graph_model
from demiflow.workbench import project_operations as project_ops
from demiflow.forge.runs import manager as runs

from demiflow.lance.model import LanceWriteSpec
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.contracts.dataflow_errors import DataflowError
from unittest.mock import patch

from runtime_v3_owned_crash import run_capacity

LIMITS = {"checkpoint_rows": 2, "checkpoint_interval_ms": 60000}
ENTRY = 'flows/questions.py:select'
PARAMS = 'flows/select_a.json'
KEYED_SCHEMA = pa.schema([('id', pa.string()), ('value', pa.string())])


@pytest.fixture(autouse=True)
def private_runtime_domain(tmp_path, monkeypatch):
    monkeypatch.setenv('DEMIFLOW_FORGE_DOMAIN', str(tmp_path / 'runtime-domain'))


@pytest.fixture
def pidfds():
    from demiflow.resources.process_observation import require_pidfds
    if not sys.platform.startswith('linux'):
        pytest.skip('Local managed units require Linux')
    try:
        require_pidfds()
    except (OSError, RuntimeError) as exc:
        pytest.skip('pidfd exit evidence unavailable: ' + str(exc))


# ---------------------------------------------------------------------------
# Required test-domain helpers (never enter the platform public API).
# ---------------------------------------------------------------------------

def _json_default(value):
    if isinstance(value, bytes):
        return {'__bytes__': value.hex()}
    if isinstance(value, tuple):
        return list(value)
    raise TypeError('unserializable ' + type(value).__name__)


def _canonical(row):
    return json.dumps(row, sort_keys=True, ensure_ascii=False, default=_json_default)


def _assert_value_semantics(expected, actual, path):
    assert type(expected) is type(actual), (path, type(expected), type(actual))
    if isinstance(expected, dict):
        assert set(expected) == set(actual), (path, set(expected), set(actual))
        for key in expected:
            _assert_value_semantics(expected[key], actual[key], path + '.' + str(key))
    elif isinstance(expected, (list, tuple)):
        assert len(expected) == len(actual), (path, len(expected), len(actual))
        for index, (e, a) in enumerate(zip(expected, actual)):
            _assert_value_semantics(e, a, path + '[' + str(index) + ']')
    else:
        assert expected == actual, (path, expected, actual)


def assert_semantics_equal(expected, actual, *, ordering='declared'):
    """Verify field types, nulls, duplicate multiplicity and declared order.

    ordering='declared' compares row sequence exactly; 'unordered' compares the
    multiset (no global sort semantics imposed on unordered operators) while still
    checking per-row type/null/nested fidelity.
    """
    assert ordering in ('declared', 'unordered'), ordering
    assert type(expected) is list and type(actual) is list
    assert len(expected) == len(actual), ('row count', len(expected), len(actual))
    for row in actual:
        assert type(row) is dict, ('row is not a mapping', type(row))
    if ordering == 'declared':
        pairs = zip(expected, actual)
    else:
        assert Counter(_canonical(r) for r in expected) == Counter(_canonical(r) for r in actual), \
            'duplicate multiplicity differs'
        pairs = zip(sorted(expected, key=_canonical), sorted(actual, key=_canonical))
    for index, (e, a) in enumerate(pairs):
        _assert_value_semantics(e, a, 'row[' + str(index) + ']')


def _resource_evidence(run_dir, *, started=None):
    """Observe real allocated quotas / disk after a return; never claim RSS."""
    run_dir = Path(run_dir)
    files = [p for p in run_dir.rglob('*') if p.is_file()] if run_dir.exists() else []
    sqlite_files = sorted(p.name for p in run_dir.rglob('*.sqlite')) if run_dir.exists() else []
    held, released = run_capacity(run_dir) if (run_dir / 'run.sqlite').exists() else ([], frozenset())
    requests_budget = None
    if (run_dir / 'run.sqlite').exists():
        try:
            requests_budget = RunJournal(run_dir).budget_consumed('requests')
        except Exception:
            requests_budget = None
    return dict(elapsed_s=None if started is None else round(time.monotonic() - started, 3),
                file_count=len(files), sqlite_files=sqlite_files,
                capacity_held=held, capacity_released=len(released),
                requests_budget=requests_budget)


def _chain_child_id(run):
    # The unified v3 action owns the checkpoint and final result commits;
    # the former folded %-chain action no longer exists.
    assert run.journal.source_binding('action-1-dataflow-sealed') is not None
    return 'action-1'


def _crash_hook(root):
    marker = Path(root) / 'crashed-once'
    counter = [0]

    def hook(row):
        counter[0] += 1
        if counter[0] == 5 and not marker.exists():
            marker.write_text(json.dumps({'pid': os.getpid(), 'row': counter[0]}))
            os.kill(os.getpid(), signal.SIGKILL)
        return row

    return hook, marker


def _load_business_modules(tmp_path, monkeypatch, sources, entry):
    bizdir = tmp_path / ('biz_' + uuid.uuid4().hex[:8])
    bizdir.mkdir()
    paths, specs, mods = {}, {}, {}
    for name, src in sources.items():
        path = bizdir / (name + '.py')
        path.write_text(src)
        paths[name] = path
        specs[name] = importlib.util.spec_from_file_location(name, path)
        mods[name] = importlib.util.module_from_spec(specs[name])
        monkeypatch.setitem(sys.modules, name, mods[name])
    monkeypatch.syspath_prepend(str(bizdir))
    monkeypatch.setenv('PYTHONPATH', str(bizdir) + os.pathsep + os.environ.get('PYTHONPATH', ''))
    for name in sources:
        specs[name].loader.exec_module(mods[name])
    return mods[entry], paths, bizdir


def build_owned_fixture(tmp_path, *, scenario, monkeypatch=None, **options):
    """Create deterministic fixed-version inputs, small objects and isolated config.

    Returns resource references and independently expected results; never borrows a
    missing historical object's SHA to fabricate a stand-in.
    """
    tmp_path = Path(tmp_path)
    if scenario == 'workbench':
        from demiflow.forge.project import initialize_project
        from demiflow.workbench.projects import workspace as ws
        root = tmp_path / 'workbench'
        initialize_project(root,name='ordinary-business-acceptance')
        for name in ('flows','operators','tables','data'):
            (root/name).mkdir()
        ws.add_location(root,'local',root/'data',writable=True)
        expected = [
            {'case_id': 'c01', 'question': '  三角形的面积是多少？  ',
             'image_uri': 'media/triangle.png', 'normalized_question': '三角形的面积是多少？',
             'score': 0.95, 'selected': True},
            {'case_id': 'c02', 'question': '增长率是多少？', 'image_uri': None,
             'normalized_question': '增长率是多少？', 'score': 0.84, 'selected': True},
        ]
        source=[{k:v for k,v in row.items() if k not in ('normalized_question','selected')} for row in expected]
        source.append({'case_id':'c03','question':'not selected','image_uri':None,'score':0.1})
        lance.write_dataset(pa.Table.from_pylist(source),str(root/'data/candidates.lance'),mode='create')
        project_ops.attach_table(root,'candidates',relative_uri='candidates.lance',version=1,
            dataset_id='candidates',schema_name='candidates',schema_version='1')
        (root/'operators/rules.py').write_text(
            "def selected(row):\n    return row['score']>=0.8\n"
            "def normalize(row):\n    return {**row,'normalized_question':row['question'].strip(),'selected':True}\n")
        (root/'flows/questions.py').write_text(
            "from demiflow import data\nfrom demiflow.lance.model import LanceWriteSpec\n"
            "from operators.rules import selected,normalize\n"
            "def select(*,candidates,target):\n"
            "    rows=data.read_lance(candidates['uri'],version=candidates['version'])\n"
            "    rows.filter(selected).map(normalize).write(LanceWriteSpec(target['uri'],mode='create'),mode='create').run()\n")
        (root/PARAMS).write_text(json.dumps({'format':'demiflow_forge_flow_parameters_v2',
            'arguments':{'candidates':{'kind':'table','alias':'candidates'},
                'target':{'uri':str(root/'data/selected.lance'),'mode':'create'}}}))
        declare_existing_flow(root,ENTRY,params=PARAMS)
        return dict(scenario=scenario, root=root, entry=ENTRY, params=PARAMS, expected=expected)

    if scenario == 'chain':
        form = options.get('form', 'module_helper')
        root = tmp_path / 'chain'
        root.mkdir()
        helper = 'e_helper_' + uuid.uuid4().hex[:8]
        sources = {helper: 'def delta():\n    return 1\n'}
        if form == 'module_helper':
            entry = 'e_entry_' + uuid.uuid4().hex[:8]
            sources[entry] = ('import ' + helper + '\n\n\n'
                              'def transform(row):\n'
                              '    return {"x": row["x"], "value": row["x"] + ' + helper + '.delta()}\n')
        else:
            entry = helper
        module, paths, bizdir = _load_business_modules(root, monkeypatch, sources, entry)
        rows_in = [{'x': i} for i in range(8)]
        expected = [{'x': i, 'value': i + 1} for i in range(8)]
        return dict(scenario=scenario, root=root, form=form, helper_name=helper,
                    helper_path=paths[helper], entry_module=module, bizdir=bizdir,
                    rows_in=rows_in, expected=expected)

    if scenario == 'prompt_journal':
        root = tmp_path / 'prompt-journal'
        root.mkdir()
        return dict(scenario=scenario, root=root)

    if scenario == 'keyed_lance':
        root = tmp_path / 'keyed'
        root.mkdir()
        rows = options.get('rows', [{'id': 'a', 'value': 'one'}, {'id': 'b', 'value': 'two'}])
        return dict(scenario=scenario, root=root, schema=KEYED_SCHEMA, rows=rows,
                    identity=options.get('identity', {'input': 1}),
                    expected=[dict(r) for r in rows])

    raise ValueError('unknown scenario ' + repr(scenario))


def run_workbench_scenario(root, *, entry, params):
    """Drive real prepare/start/show; read actual results, logs and sealed facts."""
    root = Path(root)
    started = time.monotonic()
    prepared = runs.prepare(root, entry, params=params,limits={'max_row_bytes':262144,'max_batch_bytes':524288})
    run_id = prepared['run_id']
    runs.start(root, run_id, expected=prepared['digest'])
    deadline = time.monotonic() + 120
    value = runs.show(root, run_id)
    while value['status'] not in runs.TERMINAL:
        if time.monotonic() > deadline:
            raise AssertionError('workbench run did not terminate: ' + value['status'])
        time.sleep(0.05)
        value = runs.show(root, run_id)
    target = runs.directory(root, run_id)
    journal = RunJournal(target)
    status = journal.execution_status()
    outputs = {o['name']: o for o in value['outputs']}
    rows = None
    for name, output in outputs.items():
        if output.get('result') is not None:
            sampled = project_ops.sample_table(root, 'run:' + run_id + ':' + name, limit=100)['rows']
            # _rowid is the preview scanner's internal Lance row id, not a saved column.
            rows = [{k: v for k, v in row.items() if k != '_rowid'} for row in sampled]
            break
    from demiflow.execution.seal.sealed_plans import load_sealed_plan
    parents={output['result']['write_fact']['parent_action_id'] for output in outputs.values()
        if output.get('result') is not None}
    sealed={action_id:load_sealed_plan(target,action_id) for action_id in parents}
    graph = graph_model.get(root, basis_kind='run', run_id=run_id, attempt=value['attempt'])
    return dict(run_id=run_id, attempt=value['attempt'], status=value['status'],
                execution_status=status, outputs=outputs, rows=rows, sealed=sealed,
                graph=graph, target=target,
                evidence=_resource_evidence(target, started=started))


def run_recovery_scenario(fixture, *, fault):
    """Interrupt a real run with this test's worker, resume the same Run.

    Returns before/after results, commits, budget, resources and request counts.
    """
    scenario = fixture['scenario']
    if scenario == 'chain':
        return _chain_recovery(fixture, fault=fault)
    if scenario == 'prompt_journal':
        return _prompt_journal_recovery(fixture, fault=fault)
    if scenario == 'keyed_lance':
        return _keyed_recovery(fixture, fault=fault)
    raise ValueError('recovery not defined for scenario ' + repr(scenario))


# ---------------------------------------------------------------------------
# Scenario drivers.
# ---------------------------------------------------------------------------

def _make_transform(form, helper, entry_module):
    if form == 'module_helper':
        return entry_module.transform
    if form == 'closure':
        def transform(row):
            return {'x': row['x'], 'value': row['x'] + helper.delta()}
        return transform
    if form == 'default_args':
        def transform(row, mod=helper):
            return {'x': row['x'], 'value': row['x'] + mod.delta()}
        return transform
    raise ValueError(form)


def _chain_recovery(fixture, *, fault):
    root = fixture['root']
    helper = importlib.import_module(fixture['helper_name'])
    transform = _make_transform(fixture['form'], helper, fixture['entry_module'])
    hook, marker = _crash_hook(root)
    rows_in = fixture['rows_in']

    def pipeline():
        return (data.from_items(rows_in).map(transform, concurrency=1)
                .map(hook, concurrency=1))

    def execute():
        with _local_execution(workers=1, worker_mode='process', partitions=1):
            return pipeline().materialize().take_all(max_rows=1_000_000, max_bytes=1024**3)

    run_dir = root / 'run'
    started = time.monotonic()
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    with pytest.raises(DataflowError, match='worker.*(connection|confirmation)') as loss:
        with RunContext.start(run_dir, limits=LIMITS) as run:
            reference = run.ref
            execute()
    assert loss.value.code == 'UNKNOWN_EFFECT'
    assert marker.exists(), 'first run must crash after acked cuts, not fail at load'
    killed = json.loads(marker.read_text())
    assert killed['pid'] != os.getpid() and killed['row'] == 5
    prefix = RunJournal(run_dir).execution_commits('action-1')
    assert prefix and all(f['status'] == 'acked' for f in prefix), 'crash must retain a genuine ACK prefix'
    before = _resource_evidence(run_dir, started=started)
    assert before['capacity_held'] == [] and before['capacity_released'] > 0


    if fault == 'edit_helper':
        fixture['helper_path'].write_text('def delta():\n    return 9999\n')
        importlib.reload(helper)

    rows, commits, refused = None, None, False
    if fault == 'edit_helper':
        with pytest.raises(DataflowError, match='Loaded program code differs from the sealed pin') as excinfo:
            with RunContext.resume(reference):
                execute()
        assert excinfo.value.code == 'INVALID_CONTRACT'
        assert not isinstance(excinfo.value, TimeoutError)
        refused = True
        assert RunJournal(run_dir).execution_commits('action-1') == prefix
    else:
        with RunContext.resume(reference) as run2:
            rows = execute()
            commits = run2.journal.execution_commits(_chain_child_id(run2))
    after = _resource_evidence(run_dir, started=started)
    return dict(before=before, after=after, rows=rows, commits=commits,
                refused=refused, reference=reference)


class _SimulatedPromptLoss(Exception):
    """First-attempt transport/process loss after the effect was reserved."""


def _prompt_journal_recovery(fixture, *, fault):
    run_dir = fixture['root'] / 'run'
    request = {'kind': 'effect', 'id': fault, 'native_response_bytes': 1024}
    started = time.monotonic()
    # The first attempt reserves the effect then loses the transport, leaving the
    # run failed (resumable) — never cleanly succeeded, which cannot be resumed.
    with pytest.raises(_SimulatedPromptLoss):
        with RunContext.start(run_dir) as run:
            reference = run.ref
            journal = run._native_prompt_journal = RunPromptJournal(run)
            CALL_RESERVATION.set(('attempt-one', {'requests': (1, 10)}))
            assert journal.reserve(request) is True
            if fault == 'known_completed':
                journal.response(request, {'ok': True})
            elif fault == 'confirmed_unsent':
                error = RuntimeError('cancelled in transport batch queue')
                error.call = {'request_sent': False, 'batch_cancelled_before_dispatch': True}
                journal.failed(request, error, .01)
            journal.close()  # flush the batched native journal before the loss
            raise _SimulatedPromptLoss('transport loss after effect reservation')
    before = _resource_evidence(run_dir, started=started)

    reused, raised = None, False
    with RunContext.resume(reference) as run2:
        journal2 = run2._native_prompt_journal = RunPromptJournal(run2)
        if fault == 'unknown':
            with pytest.raises(UncertainPromptCall, match='automatic regeneration is forbidden'):
                journal2.check_recovery()
            raised = True
        else:
            journal2.check_recovery()
            CALL_RESERVATION.set(('attempt-two', {'requests': (1, 10)}))
            reused = journal2.reserve(request)
        budget = run2.journal.budget_consumed('requests')
        journal2.close()
    after = _resource_evidence(run_dir, started=started)
    return dict(before=before, after=after, reused=reused, refused=raised,
                requests_budget=budget, reference=reference)


def _keyed_recovery(fixture, *, fault):
    """Recover the same prepared WriteOp scope after its real native commit."""
    from demiflow.execution.outputs.lance_sink import LanceSink
    from demiflow.execution.checkpoint import commit
    root,rows=fixture['root'],fixture['rows']
    target=root/'out.lance'
    lance.write_dataset(pa.Table.from_pylist([],schema=KEYED_SCHEMA),str(target),mode='create')
    spec=LanceWriteSpec(str(target),schema=KEYED_SCHEMA,mode='append',expected_version=1)
    calls=[]
    original=LanceSink.commit
    def counted(sink,prepared,context):
        calls.append(context.commit_id)
        return original(sink,prepared,context)
    def execute():
        return data.from_items(rows).write(spec,mode='append').take_all(max_rows=16,max_bytes=65536)
    def after_commit(where,commit_id):
        fact=run.journal.execution_commit(commit_id)
        if where=='after_sink_commit_before_receipt' and fact['action_id']!='action-1':
            raise OSError('connection lost after commit')
    with patch.object(LanceSink,'commit',counted):
        with pytest.raises(OSError,match='connection lost after commit'),RunContext.start(root/'run') as run:
            reference=run.ref
            with patch.object(commit,'fault_point',after_commit):
                execute()
        before=dict(commits=len(calls),version=lance.dataset(str(target)).version,
            committed_rows=lance.dataset(str(target)).count_rows(),
            evidence=_resource_evidence(root/'run'))
        assert before['commits']==1 and before['version']==2
        with RunContext.resume(reference):
            forwarded=execute()
        assert_semantics_equal(rows,forwarded)
        result=lance.dataset(str(target))
        after=dict(ref={'uri':str(target),'version':result.version},
            final_rows=result.to_table().to_pylist(),commits=len(calls),
            evidence=_resource_evidence(root/'run'))
    return dict(before=before,after=after)


# ===========================================================================
# Scenario 1: workbench normal flow (unified chain, real independent worker).
# ===========================================================================

def test_workbench_normal_flow_real_worker(tmp_path, pidfds):
    fixture = build_owned_fixture(tmp_path, scenario='workbench')
    observed = run_workbench_scenario(fixture['root'], entry=fixture['entry'], params=fixture['params'])
    assert observed['status'] == 'succeeded', observed['execution_status']
    assert observed['rows'] is not None
    assert_semantics_equal(fixture['expected'], observed['rows'], ordering='unordered')
    # Unedited sealed code is not falsely rejected; the run reached a committed output.
    assert any(o['status'] == 'committed' for o in observed['outputs'].values())
    # A real independent worker process executed the run (pid differs from the test).
    worker = observed['execution_status'].get('worker')
    assert worker['pid'] != os.getpid()
    # The display graph is readable from the checked report and bound to this run.
    assert observed['graph'] is not None
    assert observed['graph']['binding']['run_id'] == observed['run_id']
    assert observed['graph']['completeness']['total_nodes'] > 0
    # Original sealed execution and confirmed publication prove the run. D13
    # does not create a default node-observation/identity-bridge reporting ledger.
    assert observed['sealed']
    journal=RunJournal(observed['target'])
    for action_id,sealed in observed['sealed'].items():
        assert sealed['graph'].nodes and sealed['physical']['plan_id']
        assert journal.source_binding(action_id+'-dataflow-sealed') is not None
        commits=journal.execution_commits(action_id)
        assert commits and all(item['status']=='acked' for item in commits)
    for output in observed['outputs'].values():
        if output.get('result') is None:
            continue
        fact=output['result']['write_fact']
        original=journal.execution_commit(fact['commit_id'])
        assert original['status']=='acked' and original['action_id']==fact['scope_id']
    with journal._connection() as db:
        tables={row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if 'node_observations' in tables:
            assert db.execute('SELECT count(*) FROM node_observations').fetchone()[0]==0
    # Real resource state after success: capacity released, single control database.
    assert observed['evidence']['capacity_held'] == [] and observed['evidence']['capacity_released'] > 0


def test_workbench_cancel_releases_resources(tmp_path, pidfds):
    fixture = build_owned_fixture(tmp_path, scenario='workbench')
    root = fixture['root']
    # A slow flow so cancellation can land while running. Forge admits only
    # module-level operator compute boundaries wired by the flow (a nested
    # FunctionDef or an unadmitted import like time is rejected), so the delay
    # is a pure-builtin busy loop in a registered operator.
    (root / 'operators/slow_rules.py').write_text(
        'def slow_marker(case_id: str) -> str:\n'
        '    sum(range(20000000))\n'
        '    return case_id\n')
    (root / 'flows/slow.py').write_text(
        'from demiflow import data\n'
        'from demiflow.lance.model import LanceWriteSpec\n'
        'from operators.slow_rules import slow_marker\n'
        'def run(*, candidates, target):\n'
        '    return (data.read_lance(candidates["uri"], version=candidates["version"])\n'
        '            .map(slow_marker, inputs={"case_id": "case_id"}, output="slow_marker")\n'
        '            .write(LanceWriteSpec(target["uri"],mode="create"),mode="create").run())\n')
    (root / 'flows/slow.json').write_text(json.dumps({
        'format': 'demiflow_forge_flow_parameters_v2',
        'arguments': {'candidates': {'kind': 'table', 'alias': 'candidates'},
                      'target': {'uri':str(root/'data/slow_out.lance'),'mode':'create'}}}))
    declare_existing_flow(root, 'flows/slow.py:run', params='flows/slow.json')
    prepared = runs.prepare(root, 'flows/slow.py:run', params='flows/slow.json')
    run_id = prepared['run_id']
    runs.start(root, run_id, expected=prepared['digest'])
    deadline = time.monotonic() + 30
    value = runs.show(root, run_id)
    while value['status'] != 'running' and value['status'] not in runs.TERMINAL:
        if time.monotonic() > deadline:
            break
        time.sleep(0.02)
        value = runs.show(root, run_id)
    assert value['status'] == 'running', value['status']
    runs.cancel(root, run_id, expected_attempt=value['attempt'])
    deadline = time.monotonic() + 60
    value = runs.show(root, run_id)
    while value['status'] not in runs.TERMINAL:
        assert time.monotonic() < deadline, 'cancel did not terminate the run'
        time.sleep(0.05)
        value = runs.show(root, run_id)
    assert value['status'] == 'cancelled'
    target = runs.directory(root, run_id)
    evidence = _resource_evidence(target)
    assert evidence['capacity_held'] == []


# ===========================================================================
# Scenario 2: function-dependency recovery (chain; shared code pin).
# ===========================================================================

def test_chain_unedited_resume_recovers_exactly_once(tmp_path, monkeypatch, pidfds):
    fixture = build_owned_fixture(tmp_path, scenario='chain', monkeypatch=monkeypatch,
                                  form='module_helper')
    observed = run_recovery_scenario(fixture, fault='crash_worker')
    assert observed['refused'] is False
    assert_semantics_equal(fixture['expected'], observed['rows'], ordering='declared')
    sequences = [f['sequence'] for f in observed['commits']]
    assert sequences == list(range(1, len(sequences) + 1))
    assert all(f['status'] == 'acked' for f in observed['commits'])
    assert len({f['commit_id'] for f in observed['commits']}) == len(observed['commits'])
    assert observed['after']['capacity_held'] == []
    assert observed['after']['capacity_released'] > observed['before']['capacity_released']


@pytest.mark.parametrize('form', ['module_helper', 'closure', 'default_args'])
def test_chain_edited_business_dependency_resume_refused(tmp_path, monkeypatch, pidfds, form):
    fixture = build_owned_fixture(tmp_path, scenario='chain', monkeypatch=monkeypatch, form=form)
    observed = run_recovery_scenario(fixture, fault='edit_helper')
    assert observed['refused'] is True
    assert observed['rows'] is None, 'a refused resume must not produce mixed results'
    # The sealed prefix stays acked; no new-code (9999) row was ever committed.
    assert observed['after']['capacity_held'] == []


# ===========================================================================
# Scenario 3: model calls and unknown effects (real journal + fake transport).
# ===========================================================================

@pytest.mark.parametrize('fault', ['known_completed', 'unknown', 'confirmed_unsent'])
def test_prompt_journal_recovery_three_states(tmp_path, fault):
    fixture = build_owned_fixture(tmp_path, scenario='prompt_journal')
    observed = run_recovery_scenario(fixture, fault=fault)
    if fault == 'known_completed':
        assert observed['refused'] is False
        assert observed['reused'] is False, 'known_completed must reuse without a new reservation'
        assert observed['requests_budget'] == 1, 'no new request budget on reuse'
    elif fault == 'unknown':
        assert observed['refused'] is True, 'unknown must fail closed, never blind resend'
    else:
        assert observed['refused'] is False
        assert observed['reused'] is True, 'confirmed-unsent may re-dispatch under the original rule'
        assert observed['requests_budget'] == 2, 're-dispatch consumes budget again'


# ===========================================================================
# Scenario 4: ordinary WriteOp with original prepare/ACK, CAS and explicit merge.
# ===========================================================================

def test_original_write_scope_recovers_ambiguous_append_without_duplicate_commit(tmp_path):
    fixture = build_owned_fixture(tmp_path, scenario='keyed_lance')
    observed = run_recovery_scenario(fixture, fault='ambiguous_commit')
    assert observed['before']['commits'] == 1
    assert observed['before']['committed_rows'] == len(fixture['rows'])
    assert_semantics_equal(fixture['expected'], observed['after']['final_rows'], ordering='unordered')
    # Reuse the original scope and prepared input, not a new writer keyed by business values.
    assert lance.dataset(**observed['after']['ref']).count_rows() == len(fixture['rows'])
    assert observed['after']['commits'] == 1, 'original prepared publication must not re-commit'
    assert observed['after']['ref']['version']==2
    assert observed['before']['evidence']['capacity_held']==[]
    assert observed['after']['evidence']['capacity_held']==[]


def test_stale_append_cas_refuses_before_business_or_native_write(tmp_path):
    from demiflow.errors import LanceWriteConflict
    uri=tmp_path/'out.lance'
    old=[{'id':'a','value':'one'}]
    lance.write_dataset(pa.Table.from_pylist(old,schema=KEYED_SCHEMA),str(uri),mode='create')
    target=LanceWriteSpec(str(uri),schema=KEYED_SCHEMA,mode='append',expected_version=1)
    foreign=[{'id':'a','value':'foreign'}]
    lance.write_dataset(pa.Table.from_pylist(foreign,schema=KEYED_SCHEMA),str(uri),mode='overwrite')
    calls=[]
    def source():
        calls.append(True)
        yield {'id':'a','value':'changed'}
    with pytest.raises((LanceWriteConflict,DataflowError)),RunContext.start(tmp_path/'run'):
        data.from_iter(source).write(target,mode='append').run()
    assert calls==[]
    assert lance.dataset(str(uri)).version==2
    assert_semantics_equal(foreign,lance.dataset(str(uri)).to_table().to_pylist())


@pytest.mark.parametrize('keys',[['a','a'],[None]])
def test_explicit_merge_rejects_duplicate_or_null_keys_before_commit(tmp_path,keys):
    from demiflow.errors import InvalidLanceRequest
    uri=tmp_path/'out.lance'
    old=[{'id':'a','value':'one'}]
    lance.write_dataset(pa.Table.from_pylist(old,schema=KEYED_SCHEMA),str(uri),mode='create')
    spec=LanceWriteSpec(str(uri),schema=pa.schema([('id',pa.string()),('added',pa.string())]),
        mode='merge',on=('id',),expected_version=1)
    rows=[{'id':key,'added':'changed'} for key in keys]
    with pytest.raises((InvalidLanceRequest,DataflowError),match='[Dd]uplicate|unique|null'),RunContext.start(
            tmp_path/'run',limits={'memory_bytes':1024**3,'max_scratch_bytes':64*1024**2}),_local_execution(
                workers=2,worker_mode='thread',memory_bytes=1024**3):
        data.from_arrow(pa.Table.from_pylist(rows,schema=spec.schema)).write(spec,mode='merge').run()
    assert lance.dataset(str(uri)).version==1
    assert_semantics_equal(old,lance.dataset(str(uri)).to_table().to_pylist())


def test_public_write_append_preserves_duplicate_rows_without_hidden_key_dedup(tmp_path):
    fixture=build_owned_fixture(tmp_path,scenario='keyed_lance')
    root,rows=fixture['root'],fixture['rows']
    uri=root/'out.lance'
    lance.write_dataset(pa.Table.from_pylist([],schema=KEYED_SCHEMA),str(uri),mode='create')
    spec=LanceWriteSpec(str(uri),schema=KEYED_SCHEMA,mode='append',expected_version=1)
    with RunContext.start(root/'run',execution=ExecutionConfig(batch_rows=1)):
        result=data.from_items(rows+rows).write(spec,mode='append',commit_scope='batch').run()
    receipt,=result.write_receipts.values()
    assert receipt['data']['reference']=={'uri':str(uri),'version':5}
    assert_semantics_equal(rows+rows,lance.dataset(str(uri)).to_table().to_pylist())
    assert _resource_evidence(root/'run')['capacity_held']==[]


def test_original_row_budget_refuses_oversized_input_before_target_commit(tmp_path):
    uri=tmp_path/'out.lance'
    old=[{'id':'a','value':'preserved'}]
    lance.write_dataset(pa.Table.from_pylist(old,schema=KEYED_SCHEMA),str(uri),mode='create')
    spec=LanceWriteSpec(str(uri),schema=KEYED_SCHEMA,mode='overwrite',expected_version=1)
    with pytest.raises(DataflowError,match='[Bb]ound|[Bb]udget') as error,RunContext.start(
            tmp_path/'run',limits={'max_row_bytes':512,'max_batch_bytes':2048}):
        data.from_items([{'id':'a','value':'x'*4096}]).write(spec,mode='overwrite').run()
    assert error.value.code=='BUDGET_EXCEEDED'
    assert lance.dataset(str(uri)).version==1
    assert_semantics_equal(old,lance.dataset(str(uri)).to_table().to_pylist())
    assert _resource_evidence(tmp_path/'run')['capacity_held']==[]
