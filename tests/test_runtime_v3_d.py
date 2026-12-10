"""Lane D contracts through the current production modules.

Checkpoint/output cases use the original RunJournal, CommitCoordinator,
RunArtifactStore, sealed plans, authenticated work and completion wire. Bounded
component stores remain explicit fixtures; a missing production import fails.
D004 kills real child processes at native publication fault points and recovers
in fresh processes. Every process verifies its fixed worktree import identity.
"""
from __future__ import annotations
from demiflow.execution.checkpoint.coordinator import ack_source_claims

import hashlib
import json
import os
import subprocess
import sys
import time
import types
from dataclasses import replace
from pathlib import Path

import pytest

# --- IL012 in-process tree binding -----------------------------------------
WORKTREE = Path(__file__).resolve().parent.parent
import demiflow  # noqa: E402

assert Path(demiflow.__file__).resolve().is_relative_to(WORKTREE), demiflow.__file__


from demiflow.execution.contracts.dataflow import (  # noqa: E402
    ArtifactRef, Bounds, CompiledDataflow, DataflowGraph, DriverServices,
    ExchangeSpec, GraphEdge, GraphNode, KernelSpec, LoadedProgram, PhysicalDataflow,
    ProgramDeclaration, Record, RecoveryImage, ResidencyPlan, RuntimePolicy, RuntimeServices,
    SourceCursor, SourceSnapshot, SourceSplit, StageSpec, WorkerAssignment, WorkerLease,
)
from demiflow.execution.contracts.dataflow_codec import (  # noqa: E402
    artifact_reference_from_fields, compute_graph_digest, compute_physical_digest,
)
from demiflow.execution.contracts.dataflow_errors import DataflowError  # noqa: E402
from demiflow.execution.checkpoint import coordinator as ckpt  # noqa: E402
from demiflow.execution.outputs import sinks  # noqa: E402
from demiflow.execution.seal import plan as seal  # noqa: E402
from demiflow.execution.checkpoint import commit as commit_module  # noqa: E402
from demiflow.execution.contracts.recovery_contract import RunRef, SourcePosition, document, identity
from demiflow.execution.pipeline.run_context import RunAction, RunContext  # noqa: E402
from demiflow.execution.journal.run_journal import RunJournal  # noqa: E402
from demiflow.data.datasink import Datasink  # noqa: E402
from demiflow.data.plan import CallableSpec  # noqa: E402

ACTION = "action-d"
SINK_ID = "out"


# --- spec-bound fake store (H031/H032): disk-backed, content-addressed ------
class FakeStore:
    def __init__(self, root):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)

    def _path(self, key):
        return self.root / key

    def put(self, chunks, *, max_bytes, media_type):
        raw = b"".join(chunks)
        if len(raw) > max_bytes:
            raise DataflowError("BUDGET_EXCEEDED", "store put exceeds budget")
        digest = hashlib.sha256(raw).hexdigest()
        path = self._path(digest)
        if not path.exists():
            path.write_bytes(raw)
        return ArtifactRef(digest=digest, size_bytes=len(raw), store_id="test",
                           key=digest, media_type=media_type)

    def read(self, ref, *, max_bytes):
        path = self._path(ref.key)
        if not path.is_file():
            raise DataflowError("CORRUPT_ARTIFACT", "store artifact missing")
        raw = path.read_bytes()
        if len(raw) > max_bytes:
            raise DataflowError("BUDGET_EXCEEDED", "store read exceeds budget")
        yield raw

    def read_into(self, ref, destination):
        with self._path(ref.key).open("rb") as stream:
            assert stream.readinto(destination) == ref.size_bytes

    def inspect(self, ref):
        path = self._path(ref.key)
        if not path.is_file():
            return False
        raw = path.read_bytes()
        if len(raw) != ref.size_bytes or hashlib.sha256(raw).hexdigest() != ref.digest:
            raise DataflowError("INVALID_CONTRACT", "artifact bytes do not match its reference")
        return True

    def object_signature(self, ref):
        # This crash-test store has no reusable checksum proofs. Publication
        # must authenticate its leaves through inspect on every attempt.
        return None

    def reusable_signature(self, ref, *, witness):
        return None

    def _owners_path(self, key):
        return self.root / (key + ".owners.json")

    def retain(self, ref, *, owner):
        p = self._owners_path(ref.key)
        owners = set(json.loads(p.read_text())) if p.exists() else set()
        owners.add(owner)
        p.write_text(json.dumps(sorted(owners)))

    def release(self, ref, *, owner):
        p = self._owners_path(ref.key)
        if not p.exists():
            return
        owners = set(json.loads(p.read_text()))
        owners.discard(owner)
        if owners:
            p.write_text(json.dumps(sorted(owners)))
        else:
            p.unlink()
            data = self._path(ref.key)
            if data.exists():
                data.unlink()

    def tamper(self, ref, raw):
        """Test-only: overwrite bytes without changing the ref (digest drift)."""
        self._path(ref.key).write_bytes(raw)


# --- builders ---------------------------------------------------------------
def make_bounds():
    return Bounds(max_nodes=64, max_edges=64, max_partitions=16, max_depth=8,
                  max_control_bytes=1 << 20, max_row_bytes=1 << 16, max_batch_bytes=1 << 20,
                  max_resident_bytes=1 << 24, max_spill_bytes=1 << 24, max_state_bytes=1 << 20,
                  max_pending_events=1024, max_open_files=64, max_output_rows=10000,
                  timeout_ms=60000)


def make_kernel(*, kind="terminal", configuration=None, implementation_ref=None):
    return KernelSpec(kind=kind, implementation_ref=implementation_ref,
                      configuration=configuration if configuration is not None else {"sink_id": SINK_ID},
                      inputs=(), state="none", effect="journaled", resource_role="cpu",
                      profile=ResourceProfile(requests={"cpu_millis": 100, "memory_bytes": 1024}), output_bound_bytes=1 << 20, mergeable=False)


def make_graph(action_id=ACTION, *, kinds=("source", "transform", "terminal"), same_semantic=False):
    nodes = []
    for index, kind in enumerate(kinds):
        occ = identity(["dataflow-occurrence-v3", action_id, index])
        sem = identity(["dataflow-semantic-v3", "shared" if same_semantic else index])
        nodes.append(GraphNode(occurrence_id=occ, semantic_id=sem, kind=kind,
                               kernel=make_kernel(kind=kind), program_ref=None,
                               shared_token=str(index)))
    edges = tuple(GraphEdge(edge_id=identity(["dataflow-edge-v3", i]),
                            producer=nodes[i].occurrence_id, output_port="out",
                            consumer=nodes[i + 1].occurrence_id, input_port="in")
                  for i in range(len(nodes) - 1))
    graph = DataflowGraph(schema="demiflow.dataflow_graph.v3", action_id=action_id,
                          dag_id="0" * 64, nodes=tuple(nodes), edges=edges,
                          terminals=(nodes[-1].occurrence_id,), sources=(nodes[0].occurrence_id,))
    return replace(graph, dag_id=compute_graph_digest(graph))


def make_physical(action_id, graph, store, *, partitions=("p0", "p1"), with_sources=False,
                  plan_revision=1, route_epoch=0, bounds=None):
    bounds = make_bounds() if bounds is None else bounds
    constants_raw = document({"schema": "demiflow.dataflow_constants.v3", "action_id": action_id,
                              "dag_id": graph.dag_id, "constants": {}})
    constants_ref = store.put(iter([constants_raw]), max_bytes=bounds.max_state_bytes,
                              media_type=seal.CONSTANTS_MEDIA)
    # This plan has one stage, so the stage is granted the plan's whole resident budget.
    # The record codec checks its workspace against the stage grant: with the former 1 KiB
    # (below one batch plus one row, a grant the compiler refuses) every record failed in the
    # codec, before any of the commit, recovery and budget behaviour these tests are about.
    # A grant of only one batch plus one row would still stop D009's 10,001 rows in the codec,
    # not at the sink partition budget that stopped them before the codec check existed.
    stage = StageSpec(stage_id="stage-0", occurrences=tuple(n.occurrence_id for n in graph.nodes),
                      partitions=tuple(partitions), profile=ResourceProfile(requests={"cpu_millis": 100, "memory_bytes": bounds.max_resident_bytes}), replica_min=1, replica_target=1,
                      replica_max=1, resident_bytes=0, output_bytes=0, state_bytes=0, kernel_refs=())
    exchanges = ()
    if route_epoch:
        exchanges = (ExchangeSpec(channel_id=identity(["chan"]), edge_id=identity("e"),
                                  producer_partitions=tuple(partitions),
                                  consumer_partitions=tuple(partitions), mode="finite_sealed",
                                  routing="forward", keys=(), scope_id=None, route_epoch=route_epoch,
                                  credit_rows=10, credit_bytes=1024, storage_bytes=1024,
                                  read_domain="host", reason="test"),)
    sources, splits = (), ()
    if with_sources:
        manifest_ref = store.put(iter([b"{}"]), max_bytes=bounds.max_control_bytes,
                                 media_type=seal.GRAPH_MEDIA)
        sources = (SourceSnapshot(source_id=identity("src-0"), kind="items", immutable_identity={},
                                  finite=True, replay="seek", manifest_ref=manifest_ref),)
        splits = tuple(SourceSplit(split_id=identity("split-" + p), source_id=identity("src-0"), locator={},
                                   start_cursor={}, estimated_bytes=None, required_domain="host")
                       for p in partitions)
    physical = PhysicalDataflow(schema="demiflow.physical_dataflow.v3", dag_id=graph.dag_id,
                                plan_id="0" * 64, plan_revision=plan_revision, stages=(stage,),
                                exchanges=exchanges, residency=ResidencyPlan((), 0, 0, 0), scopes=(),
                                sources=sources, splits=splits,
                                policy=RuntimePolicy(provider="local", durability="durable",
                                                     default_partitions=len(partitions), max_replicas=1,
                                                     fusion=False, checkpoint_rows=100,
                                                     checkpoint_interval_ms=1000, fairness_quantum_bytes=1024,
                                                     control_timeout_ms=1000, store_id="test",
                                                     required_recovery="checkpoint"),
                                bounds=bounds, recovery="checkpoint", limitations=(),
                                constants_ref=constants_ref)
    return replace(physical, plan_id=compute_physical_digest(physical))


def make_record(index, row, bounds):
    body = {"record_id": identity(["rec", index]), "source_position": {"split": "split-p0", "row": index},
            "sequence": index, "inline": row, "payload_ref": None}
    from demiflow.execution.contracts.record_codec import _encode_payload
    raw = _encode_payload(row, max_bytes=bounds.max_row_bytes)
    return Record(record_id=body["record_id"], source_position=body["source_position"],
                  payload_ref=None, inline=row, encoded_bytes=len(raw), sequence=index)


def driver_services(action, physical, store):
    return DriverServices(action=action, journal_service=None, store=store, resources=None,
                          policy=physical.policy, bounds=physical.bounds, hosts=(), clock_ms=lambda: 0)


def runtime_services(action, physical, store, *, partition_ids=("p0", "p1")):
    lease = WorkerLease(allocation_id="alloc", boot_id="boot-0", stage_id="stage-0",
                        partition_ids=tuple(partition_ids), host_id="host-0", endpoint_ref="ep",
                        grant_ref=store.put(iter([b"{}"]), max_bytes=1024, media_type="application/json"), expires_at_ms=9999999999999)
    ref = lease.grant_ref
    from demiflow.execution.contracts.dataflow import SealedExecution
    sealed = SealedExecution(ref, ref, (), ref, ref, (), ref)
    assignment = WorkerAssignment(schema="demiflow.dataflow_assignment.v3", run_id=action.context.ref.run_id,
                                  action_id=action.action_id, attempt=action.context.attempt,
                                  fence=action.context.fence, plan_id=physical.plan_id,
                                  plan_revision=physical.plan_revision, lease=lease, sealed=sealed,
                                  stages=physical.stages, inputs=(), outputs=(), source_splits=physical.splits,
                                  restore_refs=(), bounds=physical.bounds)
    return RuntimeServices(store=store, journal=None, bounds=physical.bounds, assignment=assignment,
                           clock_ms=lambda: 0, check_stop=lambda: None, constants={}, programs={},
                           host_source_domains=('host',), host_store_domains=('host',))


def make_adapter(action, physical, store):
    spec = make_kernel(configuration={"sink_id": SINK_ID})
    return sinks.make_sink_adapter(spec, services=driver_services(action, physical, store))


def prepare_partition(action, physical, store, partition_id, rows):
    from output_v4_fixtures import whole_work, write_rows
    stages = [stage for stage in physical.stages if partition_id in stage.partitions]
    assert len(stages) == 1, 'The test must supply one original sealed work'
    work = whole_work(action.action_id, partition=partition_id, stage=stages[0].stage_id,
                      revision=physical.plan_revision)
    return write_rows(rows, action_id=action.action_id, sink_id=SINK_ID, work=work,
                      store=store, bounds=physical.bounds)




@pytest.fixture
def env(tmp_path):
    run_dir = tmp_path / "run"
    with RunContext.start(run_dir) as run:
        declaration = {"kind": "dataflow", "source": {"source_id": "fixed"}}
        run.journal.bind_execution_action(run.fence, ACTION, declaration)
        action = RunAction(run, ACTION, declaration)
        from demiflow.execution.storage.objects import RunArtifactStore
        from demiflow.execution.storage.staging import DriverArtifactPort
        class FaultStore(RunArtifactStore):
            # Fault injection changes only stored bytes. All allocation,
            # scratch, reading, authentication and release stay production.
            def _path(self, key):
                return self._objects / key
            def tamper(self, ref, raw):
                self._object_path(ref).write_bytes(raw)
        bounds = make_bounds()
        store = FaultStore(root=run_dir / '.dataflow-store', store_id='test',
            journal=DriverArtifactPort(action, bounds=bounds), bounds=bounds)
        try:
            yield types.SimpleNamespace(run=run, action=action, store=store, run_dir=run_dir)
        finally:
            store.close()
            with run.journal._connection() as db:
                pending = [r[0] for r in db.execute(
                    "SELECT action_id FROM runtime_actions WHERE result IS NULL").fetchall()]
            for action_id in pending:
                run.journal.complete_execution_action(run.fence, action_id, {"kind": "test-complete"})


def _code_error(fn, code):
    with pytest.raises(DataflowError) as exc:
        fn()
    assert exc.value.code == code, (exc.value.code, str(exc.value))


@pytest.fixture
def output_env(tmp_path):
    from output_v4_fixtures import checkpoint_fixture
    from test_runtime_v3_real_seams import PreparationOnly
    with pytest.raises(PreparationOnly):
        with RunContext.start(tmp_path / 'current-output-run') as run:
            declaration = {'kind': 'dataflow', 'source': {'source_id': 'fixed'}}
            run.journal.bind_execution_action(run.fence, ACTION, declaration)
            action = RunAction(run, ACTION, declaration)
            current = checkpoint_fixture(run, action)
            try:
                yield current
            finally:
                current.coord.close()
                current.store.close()
            raise PreparationOnly()


def _output_sinks(env):
    return {SINK_ID: make_adapter(env.action, env.physical, env.store)}


def _complete_outputs(env, cut, values=None):
    from output_v4_fixtures import completed_output, register_completed
    if values is None:
        values = ([{'x': 1}], [{'x': 2}])
    assert len(values) == len(env.works)
    for work, rows in zip(env.works, values):
        _, ref = completed_output(env, work, rows)
        register_completed(env, cut, work, ref)
    return env.coord.commit(cut.cut_id, sinks=_output_sinks(env))


# --- D001 -------------------------------------------------------------------
def test_d001(env):
    graph = make_graph()
    physical = make_physical(ACTION, graph, env.store)
    coord = ckpt.DataflowCheckpointCoordinator(env.action, physical, store=env.store)
    try:
        assert coord._participants == (compute_participant_id("stage-0", "p0"), compute_participant_id("stage-0", "p1"))
        # one live driver owner per action
        _code_error(lambda: ckpt.DataflowCheckpointCoordinator(env.action, physical, store=env.store),
                    "INVALID_CONTRACT")
    finally:
        coord.close()
    # a worker (no driver RunAction) cannot construct it
    _code_error(lambda: ckpt.DataflowCheckpointCoordinator(object(), physical, store=env.store),
                "INVALID_CONTRACT")
    # after close a new owner may take over
    coord2 = ckpt.DataflowCheckpointCoordinator(env.action, physical, store=env.store)
    coord2.close()


# --- D002 -------------------------------------------------------------------
def test_d002(tmp_path):
    from output_v4_fixtures import checkpoint_fixture, begin, completed_output, register_completed
    from test_runtime_v3_real_seams import PreparationOnly
    with pytest.raises(PreparationOnly):
        with RunContext.start(tmp_path / 'eoi') as run:
            declaration = {'kind': 'dataflow', 'source': {'source_id': 'fixed'}}
            run.journal.bind_execution_action(run.fence, ACTION, declaration)
            env = checkpoint_fixture(run, RunAction(run, ACTION, declaration), with_sources=True)
            try:
                _code_error(lambda: begin(env, final=True), 'INVALID_CONTRACT')
                cut = begin(env)
                assert cut.sequence == 1
                _code_error(lambda: begin(env), 'CAPACITY_PENDING')
                eoi = tuple(SourceCursor(split.split_id, {'row': 1}, 1, True, None, ())
                            for split in env.physical.splits)
                for work in env.works:
                    _, ref = completed_output(env, work, [{'x': 1}],
                        sources=tuple(cursor for cursor in eoi if cursor.split_id in work.source_split_ids))
                    register_completed(env, cut, work, ref)
                env.coord.commit(cut.cut_id, sinks=_output_sinks(env))
                final = begin(env, final=True, works=[])
                assert final.final and final.sequence == 2 and final.cut_id != cut.cut_id
                env.coord.commit(final.cut_id, sinks=_output_sinks(env))
            finally:
                env.coord.close()
                env.store.close()
            raise PreparationOnly()


# --- D003 -------------------------------------------------------------------
def test_d003(output_env):
    from output_v4_fixtures import begin, completed_output, register_completed
    env = output_env
    cut = begin(env)
    _, first = completed_output(env, env.works[0], [{'x': 1}])
    accepted = register_completed(env, cut, env.works[0], first)
    _code_error(lambda: env.coord.commit(cut.cut_id, sinks=_output_sinks(env)), 'INVALID_CONTRACT')
    assert env.coord.contribute_completion(cut.cut_id, first) is accepted
    conflict_output, conflict = completed_output(env, env.works[0], [{'x': 999}])
    _code_error(lambda: env.coord.contribute(replace(accepted,
        sinks={SINK_ID: conflict_output}, completion_ref=None)), 'INVALID_CONTRACT')
    # A different natural completion cannot replace the adopted original one.
    _code_error(lambda: env.coord.contribute_completion(cut.cut_id, conflict), 'FENCED')
    assert env.coord.contribute_completion(cut.cut_id, first) is accepted
    _code_error(lambda: env.coord.contribute(replace(accepted,
        participant_id='stage-9:p9', completion_ref=None)), 'INVALID_CONTRACT')
    _, second = completed_output(env, env.works[1], [{'x': 2}])
    register_completed(env, cut, env.works[1], second)
    image = env.coord.commit(cut.cut_id, sinks=_output_sinks(env))
    assert set(image.confirmed_sinks) == {SINK_ID}


# --- D004 (incl. V018 real process-kill crash matrix) ------------------------
def _commit_child(run_dir, action_id, fault):
    from output_v4_fixtures import checkpoint_fixture, begin
    with RunContext.start(Path(run_dir)) as run:
        declaration = {'kind': 'dataflow', 'source': {'source_id': 'fixed'}}
        run.journal.bind_execution_action(run.fence, action_id, declaration)
        env = checkpoint_fixture(run, RunAction(run, action_id, declaration))
        cut = begin(env, final=True)
        def crash(name, commit_id):
            if name == fault:
                sys.stdout.flush()
                os._exit(137)
        commit_module.fault_point = crash
        _complete_outputs(env, cut, ([{'x': 1}, {'x': 2}], [{'x': 3}]))
        print(json.dumps({'completed': True}))


def _recover_child(run_dir, action_id):
    from output_v4_fixtures import checkpoint_fixture
    journal = RunJournal(Path(run_dir))
    run_id = journal.recovery_identity()['run_id']
    with RunContext.resume(RunRef(str(run_dir), run_id)) as run:
        action = RunAction(run, action_id, {'kind': 'dataflow', 'source': {'source_id': 'fixed'}})
        env = checkpoint_fixture(run, action, seal=False)
        adapter = make_adapter(action, env.physical, env.store)
        image = env.coord.recover(sinks={SINK_ID: adapter})
        env.coord.close()
        env.store.close()
        run.journal.complete_execution_action(run.fence, action_id, {'kind': 'test-complete'})
        facts = run.journal.execution_commits(action_id)
        marker = adapter._marker(types.SimpleNamespace(commit_id=image.commit_id))
        print(json.dumps({'commit_id': image.commit_id, 'statuses': [f['status'] for f in facts],
            'n_facts': len(facts), 'rows': adapter.inspect(facts[0]['prepared']['sinks'][SINK_ID],
                commit_module.CommitCoordinator(action)._context(image.commit_id))['data']['rows'],
            'marker_exists': marker.is_file()}))


CHILD_SRC = """
import sys, json
sys.path.insert(0, {worktree!r})
sys.path.insert(0, {tests!r})
import test_runtime_v3_d as T
mode, run_dir, action_id = sys.argv[1:4]
if mode == "commit":
    T._commit_child(run_dir, action_id, sys.argv[4])
else:
    T._recover_child(run_dir, action_id)
"""


def test_d004(output_env, tmp_path):
    from output_v4_fixtures import begin
    env = output_env
    cut = begin(env, final=True)
    image = _complete_outputs(env, cut)
    fact = env.run.journal.execution_commit(image.commit_id)
    assert fact['status'] == 'acked' and SINK_ID in fact['receipts']
    assert image.commit_id and image.cut.sequence == 1

    # V018: truly kill a child at native fault points, reconcile in a fresh process
    child = tmp_path / "crash_child.py"
    child.write_text(CHILD_SRC.format(worktree=str(WORKTREE), tests=str(WORKTREE / "tests")))
    python = sys.executable
    for fault in ("after_prepared", "after_sink_commit_before_receipt"):
        run_dir = tmp_path / ("crash-" + fault)
        run_dir.mkdir()
        env_vars = dict(os.environ, PYTHONPATH=str(WORKTREE))
        crashed = subprocess.run([python, "-B", str(child), "commit", str(run_dir), ACTION, fault],
                                 capture_output=True, text=True, env=env_vars, timeout=120)
        assert crashed.returncode == 137, (fault, crashed.returncode, crashed.stderr[-2000:])
        # journal proof exists; publication state is durable
        facts = RunJournal(run_dir).execution_commits(ACTION)
        assert len(facts) == 1 and facts[0]["status"] == "prepared"
        recovered = subprocess.run([python, "-B", str(child), "recover", str(run_dir), ACTION],
                                   capture_output=True, text=True, env=env_vars, timeout=120)
        assert recovered.returncode == 0, recovered.stderr[-2000:]
        result = json.loads(recovered.stdout.strip().splitlines()[-1])
        assert result["n_facts"] == 1, result          # no duplicate billing
        assert result["statuses"] == ["acked"], result  # reconciled, not skipped
        assert result["marker_exists"] is True, result
        assert result["rows"] == 3, result              # p0(2)+p1(1), prepared once


# --- D005 -------------------------------------------------------------------
def test_d005(output_env):
    from output_v4_fixtures import begin
    env = output_env
    _code_error(lambda: env.coord.recover(sinks=_output_sinks(env)), 'INCOMPATIBLE_HISTORY')
    cut = begin(env, final=True)
    image = _complete_outputs(env, cut)
    again = env.coord.recover(sinks=_output_sinks(env))
    assert again.commit_id == image.commit_id and again.cut.cut_id == cut.cut_id
    assert again.source_vector == image.source_vector
    bad = replace(image, confirmed_sinks={'ghost': image.confirmed_sinks[SINK_ID]})
    _code_error(lambda: ack_source_claims(bad, action=env.action), 'UNKNOWN_EFFECT')


# --- D006 -------------------------------------------------------------------
def test_d006(output_env):
    from output_v4_fixtures import begin, completed_output, register_completed
    from test_runtime_v3_artifact_accounting import consumed
    env = output_env
    cut = begin(env)
    _, ref = completed_output(env, env.works[0], [{'x': 1}])
    register_completed(env, cut, env.works[0], ref)
    published = env.store.put(iter((b'published-output',)), max_bytes=1024, media_type='application/octet-stream')
    env.store.retain_closure(published, owner='commit-owner')
    before = consumed(env.run)
    env.coord.abort(cut.cut_id, reason='test abort')
    _code_error(lambda: env.coord.abort(cut.cut_id, reason='stale abort'), 'INVALID_CONTRACT')
    assert env.store.inspect(published) and env.store.inspect(ref)
    assert consumed(env.run) == before  # logical release does not refund physical capacity
    assert env.run.journal.recoverable_driver_closure(published, owner='commit-owner')
    assert not env.run.journal.recoverable_driver_closure(ref, owner=cut.cut_id)
    _code_error(lambda: env.coord.commit(cut.cut_id, sinks=_output_sinks(env)), 'INVALID_CONTRACT')
    assert not env.run.journal.execution_commits(env.action.action_id)


# --- D007 -------------------------------------------------------------------
def test_d007(env):
    graph = make_graph()
    physical = make_physical(ACTION, graph, env.store)
    cut = ckpt.CutRequest(cut_id=identity(["cut"]), sequence=3, plan_revision=1, route_epoch=0,
                          participants=(compute_participant_id("stage-0", "p0"),), final=False)
    cursors = (SourceCursor(split_id=identity("split-p0"), offset={"row": 500}, next_sequence=500,
                            end_of_input=False, lease_ref=None, pending_refs=()),)
    image = RecoveryImage(commit_id=identity("c"), cut=cut, contributions=(), confirmed_sinks={}, source_vector=cursors)
    position = ckpt.source_vector_position(image, action_id=ACTION)
    assert isinstance(position, SourcePosition)
    # ordinal is the cut sequence, NOT the business row offset (no skip-read)
    assert position.next_ordinal == 3
    assert position.source_id == identity(["dataflow-vector", ACTION])
    assert image.source_vector[0].offset == {"row": 500}
    # duplicate split in the vector is refused
    dup = RecoveryImage(commit_id=identity("c"), cut=cut, contributions=(), confirmed_sinks={},
                        source_vector=cursors + cursors)
    _code_error(lambda: ckpt.source_vector_position(dup, action_id=ACTION), "SOURCE_CHANGED")


# --- D008 -------------------------------------------------------------------
class _DurableSink(Datasink):
    def recovery_identity(self):
        return {"format": "test"}

    def prepare(self, blocks, context):
        return {"ok": True}

    def commit(self, prepared, context):
        return {"commit_id": context.commit_id, "sink_id": "x", "status": "committed", "data": {}}

    def inspect(self, prepared, context):
        return None

    def abort(self, prepared, context):
        return None


class _LegacyWriteSink(Datasink):
    def write(self, blocks, context):
        return None


def test_d008(env):
    graph = make_graph()
    physical = make_physical(ACTION, graph, env.store)
    services = driver_services(env.action, physical, env.store)
    # pure declaration assembles a durable four-method artifact sink
    adapter = sinks.make_sink_adapter(make_kernel(configuration={"sink_id": SINK_ID}), services=services)
    assert isinstance(adapter, Datasink)
    for method in ("prepare", "commit", "inspect", "abort"):
        assert getattr(type(adapter), method) is not getattr(Datasink, method)
    # The current graph WriteOp owns write selection; no retired action kind.
    from demiflow import data
    from demiflow.planning.dataflow_compile import compile_kernel_spec
    durable = _DurableSink()
    operation = data.from_items([]).write(durable, mode='append')._plan.operations[-1]
    spec = compile_kernel_spec(operation, program_ref=None, bounds=physical.bounds)
    assert spec.kind == 'WriteOp' and spec.effect == 'committing'
    options = {'mode': 'append', 'commit_scope': 'whole'}
    assert sinks.resolve_native_target(env.action, durable, write_options=options) is durable
    capabilities = sinks.describe_target(durable, **options)
    assert capabilities['commit_lookup'] == 'limited'
    assert not capabilities['durable_prepare']  # methods cannot prove backend guarantees
    _code_error(lambda: sinks.resolve_native_target(env.action, _LegacyWriteSink(),
        write_options=options), 'INVALID_CONTRACT')
    # legacy write callback cannot impersonate a recoverable sink
    _code_error(lambda: sinks.make_sink_adapter(make_kernel(configuration={"sink": _LegacyWriteSink()}),
                                                services=services), "INVALID_CONTRACT")
    _code_error(lambda: sinks.make_sink_adapter(make_kernel(configuration={"sink": object()}),
                                                services=services), "INVALID_CONTRACT")
    # live handle in pure config is refused
    _code_error(lambda: sinks.make_sink_adapter(make_kernel(configuration={"sink_id": SINK_ID, "handle": object()}),
                                                services=services), "INVALID_CONTRACT")


# --- D009 -------------------------------------------------------------------
def test_d009(output_env):
    from output_v4_fixtures import write_records, write_rows, combine
    env = output_env
    bounds, work = env.physical.bounds, env.works[0]
    ref = prepare_partition(env.action, env.physical, env.store, 'p0', [{'x': 1}, {'x': 2}])
    manifest = json.loads(b''.join(env.store.read(ref, max_bytes=bounds.max_control_bytes)))
    assert manifest['rows'] == 2 and manifest['partition_id'] == 'p0'
    assert manifest['columns'] == ['x'] and manifest['bytes'] > 0
    assert env.store.inspect(sinks._artifact_from_json(manifest['partitions'][0]['data_ref']))
    bad = make_record(0, {'x': 1}, bounds)
    bad = replace(bad, encoded_bytes=bad.encoded_bytes + 1)
    _code_error(lambda: write_records([bad], action_id=env.action.action_id, sink_id=SINK_ID,
        work=work, store=env.store, bounds=bounds), 'INVALID_CONTRACT')
    tiny = replace(bounds, max_output_rows=1)
    _code_error(lambda: combine([ref], [work], sink_id=SINK_ID, store=env.store, bounds=tiny), 'BUDGET_EXCEEDED')
    assert not env.run.journal.execution_commits(env.action.action_id)


# --- D010 -------------------------------------------------------------------
def test_d010(output_env):
    import pyarrow as pa
    from output_v4_fixtures import write_rows, combine, read_rows
    env = output_env
    def stage(work, rows, schema=None):
        return write_rows(rows, action_id=env.action.action_id, sink_id=SINK_ID, work=work,
                          store=env.store, bounds=env.physical.bounds, schema=schema)
    def merged(refs, works=None):
        return combine(refs, env.works if works is None else works, sink_id=SINK_ID,
                       store=env.store, bounds=env.physical.bounds)
    first = stage(env.works[0], [{'x': 1}], pa.schema([('x', pa.int64())]))
    second = stage(env.works[1], [{'x': 2}], pa.schema([('x', pa.int64())]))
    value = merged([second, first])
    assert value['total_rows'] == 2 and [p['partition_id'] for p in value['partitions']] == ['p0', 'p1']
    assert read_rows(value, store=env.store, bounds=env.physical.bounds) == [{'x': 1}, {'x': 2}]
    duplicate = stage(env.works[0], [{'x': 3}])
    _code_error(lambda: merged([first, duplicate], env.works[:1]), 'INVALID_CONTRACT')
    assert merged([first, first], env.works[:1])['total_rows'] == 1
    conflict = stage(env.works[1], [{'x': 'changed'}], pa.schema([('x', pa.string())]))
    _code_error(lambda: merged([first, conflict]), 'SOURCE_CHANGED')
    addition = stage(env.works[1], [{'y': 2}], pa.schema([('y', pa.int64())]))
    assert merged([first, addition])['columns'] == ['x', 'y']
    empty = stage(env.works[1], [])
    value = merged([first, empty])
    assert value['total_rows'] == 1
    assert any(p['partition_id'] == 'p1' and p['rows'] == 0 for p in value['partitions'])
    _code_error(lambda: merged([first]), 'INVALID_CONTRACT')


# --- D011 -------------------------------------------------------------------
def test_d011(output_env):
    from output_v4_fixtures import begin
    env = output_env
    image = _complete_outputs(env, begin(env, final=True))
    ack_source_claims(image, action=env.action)
    ack_source_claims(image, action=env.action)
    assert env.run.journal.execution_commit(image.commit_id)['status'] == 'acked'
    pending = replace(image, commit_id=identity(['no-commit']))
    _code_error(lambda: ack_source_claims(pending, action=env.action), 'INVALID_CONTRACT')


# --- program staging helpers (D012/D015/D016) -------------------------------
def _double(row):
    return {"x": row["x"] * 2}


def _fixture_rows():
    yield {'x': 1}


def current_program_bounds(action):
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    _, bounds = resolve_runtime_policy({}, action.context.limits, provider='local')
    return bounds


def compile_programs(action, *, specs=None, bounds=None, batch_rows=None):
    from demiflow import data
    from demiflow.data.plan import MapOp, LogicalPlan
    from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileAction, CompileDefaults, CompileInputs
    from demiflow.planning.dataflow_compile import lower_action
    bounds = make_bounds() if bounds is None else bounds
    specs = (CallableSpec.create(_double),) if specs is None else tuple(specs)
    # Current typed task operators go through the real compiler's owner facts;
    # this unit intentionally tests private task programs, not streaming map.
    source = data.from_iter(_fixture_rows)._source
    request = CompileAction(kind='take', source=source,
        plan=LogicalPlan(tuple(MapOp(spec) for spec in specs)), arguments={'limit': 1},
        action_id=action.action_id)
    return lower_action(request, bounds=bounds,
                        inputs=CompileInputs(defaults=CompileDefaults(batch_rows=batch_rows)))


def _stage_graph(action, compiled, store, *, bounds=None):
    assert isinstance(compiled, CompiledDataflow)
    return seal.stage_dataflow_programs(compiled, action=action, store=store,
                                       bounds=make_bounds() if bounds is None else bounds)


def _program_manifest(store, ref, bounds):
    return json.loads(b"".join(store.read(ref, max_bytes=bounds.max_control_bytes)))


# --- D012 -------------------------------------------------------------------
def test_d012(env):
    # This is the current seal identity test. Its complete graph includes the
    # execution contract's input_distribution/main/keys (wire depth 10), so use
    # the actual policy just like the driver; the old depth-8 refusal is tested
    # independently below, not relaxed in make_bounds or the production codec.
    bounds = current_program_bounds(env.action)
    compiled = compile_programs(env.action, bounds=bounds)
    graph = compiled.graph
    physical = make_physical(ACTION, graph, env.store, bounds=bounds)
    staged = _stage_graph(env.action, compiled, env.store, bounds=bounds)
    sealed = seal.seal_dataflow(env.action, staged, physical, store=env.store)
    assert isinstance(sealed, seal.SealedExecution)
    binding = env.run.journal.source_binding(ACTION + "-dataflow-sealed")
    assert binding is not None and binding["schema"] == seal.SEAL_SCHEMA
    assert binding["graph_digest"] == compute_graph_digest(staged)
    # same action, different plan is refused (write-once fact)
    other_physical = make_physical(ACTION, graph, env.store, plan_revision=2, bounds=bounds)
    _code_error(lambda: seal.seal_dataflow(env.action, staged, other_physical, store=env.store),
                "INVALID_CONTRACT")
    # a failed seal (missing program artifact) never writes the plan fact
    env.run.journal.bind_execution_action(env.run.fence, "action-fail", {"kind": "dataflow"})
    action2 = RunAction(env.run, "action-fail", {"kind": "dataflow"})
    compiled2 = compile_programs(action2, bounds=bounds)
    graph2 = compiled2.graph
    physical2 = make_physical("action-fail", graph2, env.store, bounds=bounds)
    staged2 = _stage_graph(action2, compiled2, env.store, bounds=bounds)
    missing_ref = ArtifactRef(digest="0" * 64, size_bytes=1, store_id="test", key="0" * 64,
                              media_type=seal.PROGRAM_MEDIA)
    bad_graph = replace(staged2, nodes=(replace(staged2.nodes[0], program_ref=missing_ref),)
        + staged2.nodes[1:], program_loads={**staged2.program_loads, staged2.nodes[0].occurrence_id:
            replace(staged2.program_loads[staged2.nodes[0].occurrence_id],manifest_ref=missing_ref)})
    _code_error(lambda: seal.seal_dataflow(action2, bad_graph, physical2, store=env.store),
                "CORRUPT_ARTIFACT")
    assert env.run.journal.source_binding("action-fail-dataflow-sealed") is None


def test_current_execution_contract_still_rejects_original_shallow_wire_bound(env):
    from demiflow.execution.contracts.dataflow_codec import encode_wire
    bounds = make_bounds()
    assert bounds.max_depth == 8
    compiled = compile_programs(env.action, bounds=bounds)
    graph = _stage_graph(env.action, compiled, env.store, bounds=bounds)
    node = next(node for node in graph.nodes if node.kernel.kind == 'MapOp')
    distribution = node.kernel.configuration['execution_contract']['input_distribution']['main']
    assert set(distribution) == {'kind', 'keys', 'key_encoding_version', 'partition_function'}
    with pytest.raises(DataflowError, match='depth budget') as error:
        encode_wire(graph, type_name='DataflowGraph', bounds=bounds)
    assert error.value.code == 'BUDGET_EXCEEDED'
    assert env.run.journal.source_binding(ACTION + '-dataflow-sealed') is None


# --- D013 -------------------------------------------------------------------
def test_d013(env):
    from test_work_completion_contract import make_physical as current_physical
    bounds = current_program_bounds(env.action)
    compiled = compile_programs(env.action, bounds=bounds)
    graph = compiled.graph
    physical = current_physical(ACTION, graph, env.store, bounds=bounds)
    staged = _stage_graph(env.action, compiled, env.store, bounds=bounds)
    sealed = seal.seal_dataflow(env.action, staged, physical, store=env.store)
    loaded_graph, loaded_physical, loaded_sealed = seal.load_dataflow(
        env.run_dir, ACTION, store=env.store, bounds=bounds)
    assert loaded_graph.dag_id == staged.dag_id
    assert loaded_physical.plan_id == physical.plan_id
    assert loaded_sealed == sealed
    # The old shallow unit graph budget cannot decode current compiled owner facts.
    _code_error(lambda: seal.load_dataflow(env.run_dir, ACTION, store=env.store,
                bounds=replace(bounds, max_depth=8)), 'BUDGET_EXCEEDED')
    # Legacy physical carriers remain read-only; a new fixture is not permission
    # to turn a previously sealed v3 plan back into an executable DTO.
    legacy = make_physical(ACTION, graph, env.store, bounds=bounds)
    from demiflow.execution.contracts.dataflow_codec import decode_wire, encode_wire
    legacy_wire = encode_wire(legacy, type_name='PhysicalDataflow', bounds=bounds)
    _code_error(lambda: decode_wire(legacy_wire, type_name='PhysicalDataflow', bounds=bounds),
                'INCOMPATIBLE_HISTORY')
    # wrong action refused
    _code_error(lambda: seal.load_dataflow(env.run_dir, "action-other", store=env.store, bounds=bounds),
                "INCOMPATIBLE_HISTORY")
    # bad digest (tampered graph bytes) refused
    env.store.tamper(sealed.logical_ref, b'{"tampered": true}')
    _code_error(lambda: seal.load_dataflow(env.run_dir, ACTION, store=env.store, bounds=bounds),
                "CORRUPT_ARTIFACT")
    # partial files (a program artifact removed) refused — fresh action, clean seal
    env.run.journal.bind_execution_action(env.run.fence, 'action-partial', {'kind': 'dataflow'})
    action3 = RunAction(env.run, 'action-partial', {'kind': 'dataflow'})
    compiled3 = compile_programs(action3, bounds=bounds)
    graph3 = compiled3.graph
    physical3 = current_physical('action-partial', graph3, env.store, bounds=bounds)
    staged3 = _stage_graph(action3, compiled3, env.store, bounds=bounds)
    sealed3 = seal.seal_dataflow(action3, staged3, physical3, store=env.store)
    env.store._path(sealed3.programs[0].key).unlink()
    _code_error(lambda: seal.load_dataflow(env.run_dir, "action-partial", store=env.store, bounds=bounds),
                "CORRUPT_ARTIFACT")
    # future version refused (fresh action; the v3 seal binding is write-once)
    fact = env.run.journal.source_binding(ACTION + "-dataflow-sealed")
    env.run.journal.bind_execution_action(env.run.fence, "action-future", {"kind": "dataflow"})
    env.run.journal.bind_source(env.run.fence, "action-future-dataflow-sealed",
                                dict(fact, schema="demiflow.dataflow_seal.v99", action_id="action-future"))
    _code_error(lambda: seal.load_dataflow(env.run_dir, "action-future", store=env.store, bounds=bounds),
                "INCOMPATIBLE_HISTORY")


# --- D014 -------------------------------------------------------------------
def test_d014(env):
    # same function used twice: distinct occurrences, both must appear in the bridge
    graph = make_graph(kinds=("transform", "transform"), same_semantic=True)
    bindings = {n.occurrence_id: {"occurrence_id": n.occurrence_id, "mode": "execute"}
                for n in graph.nodes}
    bridge = seal.build_dataflow_identity_bridge(graph, report_digest=compute_graph_digest(graph),
                                                 bindings=bindings)
    assert bridge["schema"] == "demiflow.identity_bridge.v1"
    assert len(bridge["entries"]) == 2
    assert {e["occurrence_id"] for e in bridge["entries"]} == {n.occurrence_id for n in graph.nodes}
    # missing occurrence (no guessing) refused
    partial = {graph.nodes[0].occurrence_id: bindings[graph.nodes[0].occurrence_id]}
    _code_error(lambda: seal.build_dataflow_identity_bridge(graph, report_digest="d", bindings=partial),
                "INVALID_CONTRACT")
    # unknown occurrence refused
    bad = dict(bindings, **{"ghost": {"occurrence_id": "ghost", "mode": "execute"}})
    _code_error(lambda: seal.build_dataflow_identity_bridge(graph, report_digest="d", bindings=bad),
                "INVALID_CONTRACT")


# --- D015 -------------------------------------------------------------------
def test_d015(env):
    compiled = compile_programs(env.action)
    graph = compiled.graph
    bounds = make_bounds()
    staged = _stage_graph(env.action, compiled, env.store)
    declared = {item.occurrence_id for item in compiled.declarations}
    for node in staged.nodes:
        if node.occurrence_id in declared:
            assert node.program_ref is not None and env.store.inspect(node.program_ref)
        else:
            assert node.kind == 'terminal' and node.program_ref is None
    # semantic identity is unchanged by staging (store path never enters identity)
    assert [n.semantic_id for n in staged.nodes] == [n.semantic_id for n in graph.nodes]
    assert staged.dag_id == graph.dag_id
    # a declared program_ref that does not exist cannot be fabricated
    fake_ref = ArtifactRef(digest="1" * 64, size_bytes=1, store_id="test", key="1" * 64,
                           media_type=seal.PROGRAM_MEDIA)
    bad_graph = replace(graph, nodes=(replace(graph.nodes[0], program_ref=fake_ref),) + graph.nodes[1:])
    compiled = CompiledDataflow(graph=bad_graph, declarations=())
    _code_error(lambda: seal.stage_dataflow_programs(compiled, action=env.action, store=env.store, bounds=bounds),
                "CORRUPT_ARTIFACT")
    # an executable node with no declaration and no implementation_ref is refused
    compiled2 = CompiledDataflow(graph=graph, declarations=())
    _code_error(lambda: seal.stage_dataflow_programs(compiled2, action=env.action, store=env.store, bounds=bounds),
                "INVALID_CONTRACT")


@pytest.mark.parametrize("shared", [False, True])
def test_program_size_is_independent_of_checkpoint_state(env, shared):
    bounds = replace(current_program_bounds(env.action), max_state_bytes=9661)
    lookup = b'x' * (128 * 1024)
    def transform(row):
        return {'value': lookup[row['index']]}
    class Lookup:
        def __init__(self):
            self.lookup = lookup
        def __call__(self, row):
            return {'value': self.lookup[row['index']]}
    spec = CallableSpec.create(Lookup()) if shared else CallableSpec.create(transform)
    compiled = compile_programs(env.action, specs=(spec, spec), bounds=bounds)
    staged = _stage_graph(env.action, compiled, env.store, bounds=bounds)
    nodes = [node for node in staged.nodes if node.kind == 'transform']
    assert len(nodes) == 2
    assert all(('shared_actor' in node.kernel.configuration) is shared for node in nodes)
    cache = {}
    for node in nodes:
        manifest = _program_manifest(env.store, node.program_ref, bounds)
        assert manifest['payload_ref']['size_bytes'] > bounds.max_state_bytes
        program = seal.verify_dataflow_program(node.program_ref, expected_pin=manifest['code_identity'],
                                               store=env.store, bounds=bounds, shared_cache=cache,
                                               loading_bytes=bounds.max_resident_bytes,deadline=time.monotonic()+bounds.timeout_ms/1000)
        assert program.value.instantiate()({'index': 100_000}) == {'value': ord('x')}
    assert len(cache) == int(shared)


@pytest.mark.parametrize("opaque", [False, True], ids=["function-slots", "sealed-private-class"])
def test_private_task_loads_large_program_with_small_checkpoint(env, opaque):
    from test_runtime_v3_k import services, spec, InputPort, rec, rows_of
    from demiflow.execution.kernels.operator import OperatorKernel

    bounds = replace(make_bounds(), max_state_bytes=9661)
    lookup = "x" * (128 * 1024)
    count = [0]

    def lookup_row(row):
        count[0] += 1
        return {"count": count[0], "size": len(lookup)}

    class Lookup:
        def __init__(self, lookup):
            self.size = len(lookup)
            self.count = 0

        def __call__(self, row):
            self.count += 1
            return {"count": self.count, "size": self.size}

    declaration = CallableSpec.create(Lookup, fn_constructor_args=[lookup]) if opaque else CallableSpec.create(lookup_row)
    compiled = compile_programs(env.action, specs=(declaration,), bounds=bounds, batch_rows=2)
    staged = _stage_graph(env.action, compiled, env.store, bounds=bounds)
    node, = (node for node in staged.nodes if node.kind == 'transform')
    key = node.occurrence_id
    manifest = _program_manifest(env.store, node.program_ref, bounds)
    payload = artifact_reference_from_fields(manifest["payload_ref"])
    assert payload.size_bytes > bounds.max_state_bytes
    assert node.kernel.configuration.get("task_load_bytes") == (payload.size_bytes if opaque else None)
    program = seal.verify_dataflow_program(node.program_ref, expected_pin=manifest["code_identity"],
                                           store=env.store, bounds=bounds, loading_bytes=bounds.max_resident_bytes, deadline=time.monotonic()+bounds.timeout_ms/1000)
    runtime = services(programs={key: program}, bounds=bounds)
    from demiflow.execution.contracts.dataflow import PartitionWork
    from demiflow.execution.contracts.dataflow_codec import compute_whole_work_id
    # This program/snapshot component has one original work. Keep its real
    # identity and epoch throughout all three calls and the saved snapshots.
    runtime.work = PartitionWork('demiflow.partition_work.v1',
        compute_whole_work_id(env.action.action_id, 0, 'program-stage', 'p0'),
        'program-stage', 'p0', (), ())
    runtime.assignment_epoch = 1
    runtime.assignment.action_id = env.action.action_id
    kernel = OperatorKernel(node.kernel, services=runtime, partition_id="p0")
    observed = []
    try:
        kernel.start()
        if opaque:
            assert kernel._instance is None
        for i in range(3):
            observed.extend(rows_of(kernel.push(node.kernel.inputs[0].name, rec({"i": i}, sequence=i))))
            assert len(kernel.snapshot()) <= bounds.max_state_bytes
    finally:
        kernel.close()
    assert observed == [{"count": n, "size": len(lookup)} for n in (1, 2, 1)]
    # Even a same-length modification is rejected on the next opaque task load.
    if opaque:
        tighter = replace(bounds, max_resident_bytes=payload.size_bytes - 1)
        _code_error(lambda: seal.verify_dataflow_program(node.program_ref, expected_pin=manifest["code_identity"],
            store=env.store, bounds=tighter, loading_bytes=tighter.max_resident_bytes,
            deadline=time.monotonic()+tighter.timeout_ms/1000), "RESOURCE_INFEASIBLE")
        raw = env.store._path(payload.key).read_bytes()
        env.store.tamper(payload, raw[:-1] + bytes([raw[-1] ^ 1]))
        with pytest.raises(DataflowError, match=payload.digest) as corrupted:
            program.load_private()
        assert corrupted.value.code == 'CORRUPT_ARTIFACT'
        assert corrupted.value.context['occurrence_id'] == key
        assert corrupted.value.__cause__ is not None


def test_private_payload_reuses_sealed_buffer_at_tighter_live_windows(tmp_path, monkeypatch):
    from demiflow.execution.storage.objects import RunArtifactStore
    from test_runtime_v3_artifact_accounting import store_fixture
    # Original store, object lease and read_into entry, with no fake file port.
    data = b'x' * ((1 << 20) + 7)
    with store_fixture(tmp_path) as (_, store, port):
        for size in (64 << 10, len(data)):
            raw = data[:size]
            ref = store.put(iter((raw,)), max_bytes=size, media_type=seal.PAYLOAD_MEDIA)
            for window in (2 << 20, 64 << 10, 32 << 10):
                bounds = replace(port._bounds, max_row_bytes=window)
                view = RunArtifactStore(root=store.root, store_id=store.store_id, journal=None,
                                        bounds=bounds, readonly=True)
                destination, extents = bytearray(size), []
                original = view._read
                def observed(ref, **kwargs):
                    for chunk in original(ref, **kwargs):
                        assert chunk.obj is destination and len(chunk) <= window
                        extents.append(len(chunk))
                        yield chunk
                monkeypatch.setattr(view, '_read', observed)
                try:
                    view.read_into(ref, destination)
                    assert sum(extents) == size and destination == raw
                finally:
                    view.close()


# --- D016 -------------------------------------------------------------------
def test_d016(env):
    compiled = compile_programs(env.action)
    bounds = make_bounds()
    staged = _stage_graph(env.action, compiled, env.store)
    ref = next(node.program_ref for node in staged.nodes if node.kind == 'transform')
    manifest = _program_manifest(env.store, ref, bounds)
    pin = manifest["code_identity"]
    loaded = seal.verify_dataflow_program(ref, expected_pin=pin, store=env.store, bounds=bounds, loading_bytes=bounds.max_resident_bytes, deadline=time.monotonic()+bounds.timeout_ms/1000)
    assert isinstance(loaded, LoadedProgram) and loaded.kind == "callable"
    assert loaded.value.instantiate()({"x": 2}) == {"x": 4}
    # a different expected pin is refused
    _code_error(lambda: seal.verify_dataflow_program(ref, expected_pin={"operations": []},
                                                     store=env.store, bounds=bounds, loading_bytes=bounds.max_resident_bytes, deadline=time.monotonic()+bounds.timeout_ms/1000), "INVALID_CONTRACT")
    # payload bytes changed but ref digest unchanged -> digest gate refuses before load
    payload_ref = sinks._artifact_from_json(manifest["payload_ref"])
    env.store.tamper(payload_ref, b"tampered-pickle-bytes")
    _code_error(lambda: seal.verify_dataflow_program(ref, expected_pin=pin, store=env.store, bounds=bounds, loading_bytes=bounds.max_resident_bytes, deadline=time.monotonic()+bounds.timeout_ms/1000),
                "CORRUPT_ARTIFACT")
    # wrong code impersonating the same pin (models importing a different module):
    # rebuild a manifest whose payload is a DIFFERENT function but keep the old pin
    def _other(row):
        return {"x": row["x"] + 100}
    import cloudpickle
    other_payload = cloudpickle.dumps(CallableSpec.create(_other))
    other_ref = env.store.put(iter([other_payload]), max_bytes=bounds.max_state_bytes,
                              media_type=seal.PAYLOAD_MEDIA)
    forged = dict(manifest, payload_ref=sinks._artifact_json(other_ref))
    forged_raw = document(forged, bounds.max_control_bytes)
    forged_ref = env.store.put(iter([forged_raw]), max_bytes=bounds.max_control_bytes,
                               media_type=seal.PROGRAM_MEDIA)
    _code_error(lambda: seal.verify_dataflow_program(forged_ref, expected_pin=pin, store=env.store, bounds=bounds, loading_bytes=bounds.max_resident_bytes, deadline=time.monotonic()+bounds.timeout_ms/1000),
                "INVALID_CONTRACT")


# --- D017 -------------------------------------------------------------------
def test_d017(env):
    bounds = make_bounds()
    config = {"sink_id": SINK_ID, "seed": None, "shuffle_seed": None, "sample_seed": 42}
    node = GraphNode(occurrence_id=identity(["occ-const"]), semantic_id=identity(["sem-const"]),
                     kind="transform", kernel=make_kernel(configuration=config), program_ref=None,
                     shared_token="0")
    graph = DataflowGraph(schema="demiflow.dataflow_graph.v3", action_id=ACTION, dag_id=identity("d"),
                          nodes=(node,), edges=(), terminals=(), sources=(node.occurrence_id,))
    ref1 = seal.resolve_execution_constants(graph, action=env.action, store=env.store, bounds=bounds)
    constants1 = json.loads(b"".join(env.store.read(ref1, max_bytes=bounds.max_state_bytes)))["constants"]
    generated = constants1[node.occurrence_id]
    assert isinstance(generated["seed"], int) and isinstance(generated["shuffle_seed"], int)
    assert "sample_seed" not in generated  # explicit seed preserved, not overwritten
    # a second call (e.g. after crash recovery) reads the ORIGINAL constants
    ref2 = seal.resolve_execution_constants(graph, action=env.action, store=env.store, bounds=bounds)
    assert ref2 == ref1
    constants2 = json.loads(b"".join(env.store.read(ref2, max_bytes=bounds.max_state_bytes)))["constants"]
    assert constants2 == constants1
    # explicit-only config generates nothing
    explicit = replace(node, kernel=make_kernel(configuration={"sink_id": SINK_ID, "seed": 7}))
    graph2 = replace(graph, action_id="action-explicit", nodes=(explicit,))
    env.run.journal.bind_execution_action(env.run.fence, "action-explicit", {"kind": "dataflow"})
    action2 = RunAction(env.run, "action-explicit", {"kind": "dataflow"})
    ref3 = seal.resolve_execution_constants(graph2, action=action2, store=env.store, bounds=bounds)
    constants3 = json.loads(b"".join(env.store.read(ref3, max_bytes=bounds.max_state_bytes)))["constants"]
    assert constants3 == {}
from demiflow.resources.contracts import ResourceProfile

from demiflow.execution.contracts.dataflow_codec import compute_participant_id


def test_only_owner_can_replace_or_abort_parked_cut(env):
    from output_v4_fixtures import checkpoint_fixture
    original=checkpoint_fixture(env.run,env.action,with_sources=True)
    physical,coordinator=original.physical,original.coord
    try:
        coordinator.observe_input_satisfied([split.split_id for split in physical.splits])
        assert coordinator.inputs_complete() and not coordinator.sources_exhausted()
        assert coordinator.satisfied_splits() == tuple(sorted(split.split_id for split in physical.splits))
        from output_v4_fixtures import sealed_whole_works
        from demiflow.execution.checkpoint.residency import DURABLE_SCHEMA, durable_metadata
        works = sealed_whole_works(env.action.action_id, physical)
        residency = durable_metadata(physical, schema=DURABLE_SCHEMA, epoch=0,
            active_stages=tuple(stage.stage_id for stage in physical.stages),
            active_partitions=tuple(partition for stage in physical.stages for partition in stage.partitions),
            visited=set(), completed=set(), phase_done=False, finite_seals={},
            satisfied_splits=coordinator.satisfied_splits(), deliveries={}, edge_eoi=(),
            satisfied_inputs=(), bounds=physical.bounds)
        cut = coordinator.begin(final=False, residency=residency,
            work_specs={work.work_id: work for work in works},
            work_assignments={work.work_id: ('allocation-' + work.partition_id, 'boot', 3) for work in works},
            completed_work={}, chunk_frontiers={}, handoff_completions={})
        same_fields = replace(cut)
        assert same_fields == cut and same_fields is not cut
        coordinator.abort_pending(same_fields, reason='stale owner')
        _code_error(lambda: coordinator.update_residency(same_fields, {}), 'FENCED')
        snapshot = {**residency, 'deliveries': {'record': {'consumed': True}}}
        coordinator.update_residency(cut, snapshot)
        snapshot['deliveries'].clear()
        assert coordinator._pending[cut.cut_id].residency['deliveries'] == {'record': {'consumed': True}}
        coordinator.abort_pending(cut, reason='cancel')
        coordinator.abort_pending(cut, reason='already cancelled')
        _code_error(lambda: coordinator.update_residency(cut, {}), 'FENCED')
        _code_error(lambda: coordinator.abort(cut.cut_id, reason='not pending'), 'INVALID_CONTRACT')
    finally:
        coordinator.close()
        original.store.close()
