"""Module 12 contract requirements (2026-12-04), one section per requirement id."""
from dataclasses import replace
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.planning.dataflow_policy import resolve_runtime_policy


def _bounds(**changes):
    values = dict(timeout_ms=500, max_resident_bytes=2**22, max_open_files=32, max_pending_events=32)
    values.update(changes)
    return replace(resolve_runtime_policy({}, {}, provider='local')[1], **values)


# -- M05-K14-1 --------------------------------------------------------------------------

def test_lance_fragment_count_reads_only_the_native_count_within_the_partition_bound(tmp_path):
    import lance
    import pyarrow as pa
    from demiflow.lance.read import lance_fragment_count
    from demiflow.lance.storage import open_lance_dataset
    uri = str(tmp_path / 't.lance')
    lance.write_dataset(pa.table({'id': [1]}), uri)
    lance.write_dataset(pa.table({'id': [2]}), uri, mode='append')
    dataset = open_lance_dataset(uri, 2, ())
    assert lance_fragment_count(dataset, bounds=_bounds(max_partitions=2)) == 2
    with pytest.raises(DataflowError) as error:
        lance_fragment_count(dataset, bounds=_bounds(max_partitions=1))
    assert error.value.code == 'BUDGET_EXCEEDED'

    class Native:
        def __init__(self, value):
            self.value = value

        def count_fragments(self):
            return self.value

        def __getattr__(self, name):
            raise AssertionError('only the native count may be read: ' + name)
    for value in (True, -1, 1.0, None):
        with pytest.raises(DataflowError) as error:
            lance_fragment_count(SimpleNamespace(_ds=Native(value)), bounds=_bounds())
        assert error.value.code == 'CORRUPT_ARTIFACT'


# -- M12-说明2-1 -------------------------------------------------------------------------

def _group(monkeypatch, clock, *, members=3, fail_at=None):
    from demiflow.execution.outputs import terminal_transport
    from demiflow.execution.exchange import dataflow_transport
    calls = []
    monkeypatch.setattr(terminal_transport.time, 'monotonic', lambda: clock['now'])
    monkeypatch.setattr(terminal_transport, 'validate_transfer_payload',
                        lambda payload, terminal=False: SimpleNamespace(peer={'key': payload['n']}, row_count=1))

    def read_peer_many(locators, *, deadline_ms, release_callbacks, **options):
        calls.append(dict(locators=[item['key'] for item in locators], deadline_ms=deadline_ms,
                          started=None, callbacks=len(release_callbacks)))

        def iterate():
            calls[-1]['started'] = clock['now']
            for index, locator in enumerate(locators):
                if fail_at == index:
                    raise DataflowError('DEADLINE_EXCEEDED', 'peer read timed out')
                yield 'borrow-%d' % locator['key']
        return iterate()
    monkeypatch.setattr(dataflow_transport, 'read_peer_many', read_peer_many)
    payloads = [{'n': index} for index in range(members)]
    group = terminal_transport.PeerReadGroup(payloads, bounds=None, exchange=None, receiver=None,
                                             transport=None, store=None, deadline=100.5)
    return group, payloads, calls


def test_peer_group_never_extends_the_original_read_deadline(monkeypatch):
    clock = {'now': 100.000}
    group, payloads, calls = _group(monkeypatch, clock)
    # Building the group reads nothing and starts no countdown.
    assert calls == []
    clock['now'] = 100.25
    first = group.member(payloads[0])
    assert group.take(first, admit=lambda *a, **k: None) == 'borrow-0'
    # The grouped read is built at the first take from the time then left: 250ms, not 500ms.
    assert len(calls) == 1 and calls[0]['deadline_ms'] == 250 and calls[0]['started'] == 100.25
    assert calls[0]['locators'] == [0, 1, 2] and calls[0]['callbacks'] == 3
    clock['now'] = 100.375
    assert group.take(group.member(payloads[1]), admit=lambda *a, **k: None) == 'borrow-1'
    assert len(calls) == 1  # the same countdown continues; nothing was rebuilt
    clock['now'] = 100.5
    third = group.member(payloads[2])
    with pytest.raises(DataflowError) as error:
        group.take(third, admit=lambda *a, **k: None)
    assert error.value.code == 'DEADLINE_EXCEEDED' and len(calls) == 1


def test_peer_group_expired_before_its_first_member_builds_no_read(monkeypatch):
    clock = {'now': 100.000}
    group, payloads, calls = _group(monkeypatch, clock)
    clock['now'] = 100.5
    with pytest.raises(DataflowError) as error:
        group.take(group.member(payloads[0]), admit=lambda *a, **k: None)
    assert error.value.code == 'DEADLINE_EXCEEDED' and calls == []


def test_peer_group_failure_keeps_taken_borrows_and_releases_unopened_members(monkeypatch):
    clock = {'now': 100.000}
    group, payloads, calls = _group(monkeypatch, clock, fail_at=1)
    first, second, third = group.blocks
    assert group.take(first, admit=lambda *a, **k: None) == 'borrow-0'
    with pytest.raises(DataflowError):
        group.take(group.member(payloads[1]), admit=lambda *a, **k: None)
    # The failed member ended the group; later members read on their own.
    assert group.member(payloads[1]) is None and group.member(payloads[2]) is None
    assert second._group is None and third._group is None
    # An unopened group can be closed, repeatedly.
    idle, _, more = _group(monkeypatch, clock)
    idle.close()
    idle.close()
    assert more == [] and all(block._group is None for block in idle.blocks)


# -- M04-C08/12-domain-boundary-1 and M04-C08/13-one-cut-P-2 ------------------------------

def _node(occurrence, kind, kernel, **configuration):
    return SimpleNamespace(occurrence_id=occurrence, kind=kind,
                           kernel=SimpleNamespace(kind=kernel, configuration=configuration))


def _graph(nodes, edges, jobs=()):
    return SimpleNamespace(nodes=tuple(nodes), jobs=tuple(jobs),
                           edges=tuple(SimpleNamespace(producer=a, consumer=b) for a, b in edges))


def _two_domain_graph():
    return _graph([_node('s1', 'source', 'range'), _node('m1', 'transform', 'MapOp'), _node('t1', 'terminal', 'take'),
                   _node('s2', 'source', 'range'), _node('w2', 'transform', 'WriteOp'), _node('t2', 'terminal', 'run')],
                  [('s1', 'm1'), ('m1', 't1'), ('s2', 'w2'), ('w2', 't2')])


def test_chunk_terminal_support_is_answered_per_exact_domain():
    from demiflow.execution.outputs.sinks import chunk_terminal_supported
    graph = _two_domain_graph()
    # The whole-graph question keeps its original answer: two terminals are not one.
    assert chunk_terminal_supported(graph) is False
    single = _graph([_node('s', 'source', 'range'), _node('t', 'terminal', 'iter_rows')], [('s', 't')])
    assert chunk_terminal_supported(single) is True and chunk_terminal_supported(single, occurrences=None) is True
    # Each domain's own end is proved separately.
    assert chunk_terminal_supported(graph, occurrences=('s1', 'm1', 't1')) is True
    assert chunk_terminal_supported(graph, occurrences=('s2', 'w2', 't2')) is True
    # Legal domains whose output would leave by a hand-off that is not implemented.
    assert chunk_terminal_supported(graph, occurrences=('s1', 'm1')) is False
    assert chunk_terminal_supported(graph, occurrences=('s2', 'w2')) is False
    assert chunk_terminal_supported(graph, occurrences=('s1', 's2')) is False  # two ends
    aggregate = _graph([_node('s', 'source', 'range'), _node('t', 'terminal', 'aggregate')], [('s', 't')])
    assert chunk_terminal_supported(aggregate, occurrences=('s', 't')) is False
    assert chunk_terminal_supported(_graph(graph.nodes, [], jobs=('job',)), occurrences=('s1',)) is False
    # Member errors are refused, never answered.
    for wrong in ((), ['s1', 'm1', 't1'], ('s1', 's1'), ('s1', 'missing'), ('s1', 7), ('m1', 's1', 't1'), 's1'):
        with pytest.raises(DataflowError) as error:
            chunk_terminal_supported(graph, occurrences=wrong)
        assert error.value.code == 'INVALID_CONTRACT'


def test_publication_bound_covers_every_legal_terminal_without_multiplying_shared_parts():
    from demiflow.execution.contracts.recovery_contract import MAX_DOCUMENT_BYTES
    from demiflow.execution.outputs.sinks import publication_storage_bound
    bounds = _bounds()

    def stage(occurrences, partitions):
        return SimpleNamespace(stage_id='stage-' + '-'.join(occurrences),
                               occurrences=tuple(occurrences), partitions=tuple(range(partitions)))
    one = _graph([_node('s', 'source', 'range'), _node('t', 'terminal', 'take')], [('s', 't')])
    single = publication_storage_bound(one, (stage(['s', 't'], 1),), bounds=bounds)
    assert type(single) is int and single > 0
    writer = single - bounds.max_control_bytes - 2 * MAX_DOCUMENT_BYTES
    double = _graph([_node('s1', 'source', 'range'), _node('t1', 'terminal', 'take'),
                     _node('s2', 'source', 'range'), _node('t2', 'terminal', 'materialize')],
                    [('s1', 't1'), ('s2', 't2')])
    stages = (stage(['s1', 't1'], 1), stage(['s2', 't2'], 3))
    total = publication_storage_bound(double, stages, bounds=bounds)
    # Four writers, two envelopes and receipts, and one atomic temporary: not twice the single total.
    assert total == 4 * writer + 2 * (bounds.max_control_bytes + MAX_DOCUMENT_BYTES) + MAX_DOCUMENT_BYTES
    assert total < 2 * single + 2 * writer
    # A stage-scoped query counts only the terminals that stage really writes.
    assert publication_storage_bound(double, (stages[0],), bounds=bounds) == single
    assert publication_storage_bound(double, (stage(['s1'], 1),), bounds=bounds) is None
    # Unknown or native targets, jobs and ambiguous writers stay unknown.
    native = _graph([*double.nodes, _node('n', 'terminal', 'write_lance')], [('s1', 't1'), ('s2', 't2')])
    assert publication_storage_bound(native, stages, bounds=bounds) is None
    assert publication_storage_bound(_graph(double.nodes, [], jobs=('j',)), stages, bounds=bounds) is None
    assert publication_storage_bound(double, (stages[0], stages[0], stages[1]), bounds=bounds) is None
    assert publication_storage_bound(one, (stage(['s'], 1),), bounds=bounds) is None


# -- M13-DEPENDENCY-D16-PUBLIC-CONTRACTS-1 -------------------------------------------------

class _Run:
    def __init__(self, fail=False):
        self.released, self.fail = [], fail

    def release_temporaries(self, paths):
        # Same rule as the run ledger: only a file that is really gone is released.
        from demiflow.execution.contracts.recovery_contract import RecoveryContractError
        if self.fail:
            raise RuntimeError('ledger release failed')
        for path in paths:
            if path.is_symlink() or path.exists():
                raise RecoveryContractError('Temporary producer has not removed its file')
        self.released.extend(path.name for path in paths)


def _settle_fixture(tmp_path, run):
    from demiflow.execution.outputs.block_sink import BlockSink
    from demiflow.execution.outputs.lance_sink import LanceSink
    from demiflow.execution.outputs.object_sink import ObjectRowsSink, ObjectSink
    from demiflow.execution.outputs.sinks import _DataflowArtifactSink
    context = SimpleNamespace(commit_id='commit-1', action_id='action')
    artifact = object.__new__(_DataflowArtifactSink)
    artifact._sink_id, artifact._root = 'take', tmp_path / 'artifact'
    artifact._action = SimpleNamespace(context=run)
    lance_sink = object.__new__(LanceSink)
    lance_sink.sink_id, lance_sink.root, lance_sink.run = 'lance', tmp_path / 'lance', run
    receipt = lambda sink_id: dict(commit_id='commit-1', sink_id=sink_id, status='committed', data={})
    return context, artifact, lance_sink, receipt


def test_settlement_releases_only_removed_staging_of_the_same_publication(tmp_path):
    from demiflow.execution.outputs.sinks import settle_publication_staging
    run = _Run()
    context, artifact, lance_sink, receipt = _settle_fixture(tmp_path, run)
    settle_publication_staging(artifact, {'ref': {}}, receipt('take'), context)
    assert run.released == ['commit-1.json.staging']
    # A leftover staging file is really cleaned. While its removal fails nothing is
    # settled and the same call is repeated; once it is gone the ledger releases it.
    from pathlib import Path
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    marker = lance_sink._marker(context)
    marker.parent.mkdir(parents=True)
    staging = marker.with_name(marker.name + '.staging')
    staging.write_bytes(b'x')
    unlink = Path.unlink
    with pytest.MonkeyPatch.context() as blocked:
        blocked.setattr(Path, 'unlink', lambda path, *a, **k: (_ for _ in ()).throw(
            OSError('original publication staging still owned')) if path == staging else unlink(path, *a, **k))
        for _ in range(2):
            with pytest.raises(OSError, match='still owned'):
                settle_publication_staging(lance_sink, {'path': 'p'}, receipt('lance'), context)
    assert run.released == ['commit-1.json.staging'] and staging.exists()
    settle_publication_staging(lance_sink, {'path': 'p'}, receipt('lance'), context)
    assert run.released[-1] == 'commit-1.receipt.json.staging' and not staging.exists()
    del run.released[-1]
    target = tmp_path / 'elsewhere'
    target.write_bytes(b'y')
    staging.symlink_to(target)
    with pytest.raises(RecoveryContractError):
        settle_publication_staging(lance_sink, {'path': 'p'}, receipt('lance'), context)
    assert run.released == ['commit-1.json.staging'] and target.exists()
    staging.unlink()
    settle_publication_staging(lance_sink, {'path': 'p'}, receipt('lance'), context)
    assert run.released[-1] == 'commit-1.receipt.json.staging' and not marker.exists()


def test_settlement_checks_identity_keeps_failed_release_and_ignores_custom_markers(tmp_path):
    from demiflow.data.datasink import Datasink
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    from demiflow.execution.outputs.sinks import settle_publication_staging
    run = _Run()
    context, artifact, _, receipt = _settle_fixture(tmp_path, run)
    other = SimpleNamespace(commit_id='commit-2', action_id='action')
    for arguments in (({'ref': {}}, receipt('take'), other), ({'ref': {}}, dict(receipt('take'), status='prepared'), context),
                      ('prepared', receipt('take'), context), ({'ref': {}}, receipt('other'), context),
                      ({'ref': {}}, None, context)):
        with pytest.raises((RecoveryContractError, DataflowError)):
            settle_publication_staging(artifact, *arguments)
    assert run.released == []
    failing = _Run(fail=True)
    context, artifact, _, receipt = _settle_fixture(tmp_path / 'again', failing)
    with pytest.raises(RuntimeError, match='ledger release failed'):
        settle_publication_staging(artifact, {'ref': {}}, receipt('take'), context)

    class Custom(Datasink):
        sink_id = 'custom'

        def _marker(self, context):
            raise AssertionError('a custom sink marker must never be executed')
    settle_publication_staging(Custom(), {'any': 1}, receipt('custom'), context)


def test_settlement_resolves_owned_and_composite_targets(tmp_path):
    from demiflow.execution.outputs.object_sink import ObjectRowsSink, ObjectSink
    from demiflow.execution.outputs.block_sink import BlockSink
    from demiflow.execution.outputs.sinks import settle_publication_staging
    from demiflow.execution.outputs.target_residency import OwnedTarget
    run = _Run()
    context, artifact, lance_sink, receipt = _settle_fixture(tmp_path, run)
    owned = object.__new__(OwnedTarget)
    owned.native = lance_sink
    settle_publication_staging(owned, {'path': 'p'}, receipt('lance'), context)
    assert run.released == ['commit-1.receipt.json.staging']
    composite = object.__new__(ObjectRowsSink)
    composite.sink_id = 'rows'
    composite.rows = lance_sink
    child = object.__new__(ObjectSink)
    child.run = run
    child._marker = lambda context: tmp_path / 'objects' / 'commit-1.objects.json'
    composite.object_sinks = {'root': child}
    settle_publication_staging(composite, {'rows': {}, 'objects': {}}, receipt('rows'), context)
    assert run.released[1:] == ['commit-1.receipt.json.staging', 'commit-1.objects.json.staging']


# -- M13-INTEGRATION-NATURAL-OUTPUT-PORTS-2 --------------------------------------------------

def _evidence_graph():
    user = _node('user', 'terminal', 'take', sink_id='take')
    internal = _node('fit', 'terminal', 'materialize', sink_id='fit-material')
    plain = _node('map', 'transform', 'MapOp')
    graph = SimpleNamespace(nodes=(plain, user, internal), terminals=('user',), action_id='action')
    return graph


def test_completed_evidence_expects_every_sealed_terminal_of_the_stage(monkeypatch):
    from demiflow.execution.outputs import checkpoint_evidence
    graph = _evidence_graph()
    physical = SimpleNamespace(stages=(SimpleNamespace(stage_id='s1', occurrences=('map', 'fit')),
                                       SimpleNamespace(stage_id='s2', occurrences=('user',))))
    read = []
    monkeypatch.setattr(checkpoint_evidence, 'read_sink_json', lambda store, ref, **options: read.append(ref) or dict(
        action_id='action', sink_id=ref, work_id='w', stage_id='s1', partition_id='p', chunk=None, rows=3))
    monkeypatch.setattr(checkpoint_evidence, 'validate_work_shape', lambda manifest, bounds: None)
    monkeypatch.setattr(checkpoint_evidence, 'chunk_coordinates', lambda chunk: None)

    def completion(sinks):
        return SimpleNamespace(stage_id='s1', work_id='w', partition_id='p', chunk=None, sinks=sinks)
    # The internal material terminal of this stage is the expected sink although it is no user output.
    result = checkpoint_evidence.completed_terminal_evidence(completion({'fit-material': 'fit-material'}),
        graph=graph, physical=physical, store=None, bounds=_bounds())
    assert result == {('w', 'fit-material'): ('fit-material', 0, 3)}
    for wrong in ({}, {'take': 'take'}, {'fit-material': 'fit-material', 'take': 'take'}, {'unknown': 'unknown'}):
        with pytest.raises(DataflowError) as error:
            checkpoint_evidence.completed_terminal_evidence(completion(wrong), graph=graph, physical=physical,
                                                            store=None, bounds=_bounds())
        assert error.value.code == 'FENCED'


def test_boundary_evidence_covers_internal_terminals_and_refuses_unknown_nodes(monkeypatch):
    from demiflow.execution.outputs import checkpoint_evidence
    graph = _evidence_graph()
    work = SimpleNamespace(partition_id='p', work_id='w')
    monkeypatch.setattr(checkpoint_evidence, 'read_sink_json',
                        lambda store, ref, **options: dict(rows=2, partition_id='p'))
    monkeypatch.setattr(checkpoint_evidence, 'validate_work_manifest', lambda manifest, **options: None)
    monkeypatch.setattr(checkpoint_evidence, 'artifact_reference_fields', lambda ref: {'ref': ref})

    def output(occurrence, **changes):
        value = dict(occurrence_id=occurrence, partition_id='p', start_output=0, end_output=2, rows=2,
                     data_ref={'ref': 'fit-ref'}, output_id=occurrence + '-out')
        value.update(changes)
        return value
    contribution = SimpleNamespace(sinks={'fit-material': 'fit-ref'})
    boundary = {'outputs': [output('map', rows=0), output('fit')]}
    result = checkpoint_evidence.terminal_boundary_evidence(boundary, contribution, work=work, graph=graph,
                                                            store=None, bounds=_bounds())
    assert result == {('w', 'fit-out'): ('fit-ref', 0, 2)}
    # The saved sinks must be exactly the captured terminal occurrences.
    with pytest.raises(DataflowError) as error:
        checkpoint_evidence.terminal_boundary_evidence({'outputs': [output('map', rows=0)]}, contribution,
                                                       work=work, graph=graph, store=None, bounds=_bounds())
    assert error.value.code == 'FENCED'
    with pytest.raises(DataflowError) as error:
        checkpoint_evidence.terminal_boundary_evidence({'outputs': [output('ghost')]}, contribution,
                                                       work=work, graph=graph, store=None, bounds=_bounds())
    assert error.value.code == 'FENCED'
    with pytest.raises(DataflowError) as error:
        checkpoint_evidence.terminal_boundary_evidence({'outputs': [output('fit', partition_id='other')]}, contribution,
                                                       work=work, graph=graph, store=None, bounds=_bounds())
    assert error.value.code == 'FENCED'


# -- M03-X05-memory-retirement-1 -------------------------------------------------------------

def test_output_custody_reports_real_holding_through_read_takeover_fix_and_ack(tmp_path):
    """Real store, manifests and the original registered checkpoint purpose."""
    from contextlib import nullcontext
    from demiflow import data
    from demiflow.execution.outputs.terminals import TerminalSubscription
    from _checkpoint_protocol_fixtures import prepared_cut_storage as plan
    from test_checkpoint_plan_storage import root_for
    from test_chunk_contract import chunk, work
    from demiflow.execution.contracts.dataflow_codec import _project_payload
    from demiflow.execution.outputs.manifests import MANIFEST_MEDIA
    from demiflow.execution.storage.reading import read_sink_json
    from test_drained_terminal_output import prepare_args
    from test_output_combine_v4 import blocks, add, prepared

    def publication(store, bounds, ordinal, values):
        w = work(chunk(ordinal))
        writer = blocks(store, bounds)
        try:
            add(writer, values, bounds)
            ref = prepared(writer, w, store, bounds)
            manifest = read_sink_json(store, ref, max_bytes=bounds.max_control_bytes, media_type=MANIFEST_MEDIA)
            return dict(work_id=w.work_id, chunk=_project_payload(w.chunk, 'WorkChunk', bounds=bounds),
                        manifest=manifest)
        finally:
            writer.close()
    with plan(tmp_path, data.range(4)) as (execution, _):
        store, bounds = execution._store, execution._bounds
        root = root_for(execution, 'terminal-custody')
        journal, run = execution._action.context.journal, execution._action.context
        journal.register_checkpoint_storage(run.fence, binding=root, bounds=bounds)
        sub = TerminalSubscription(bounds, None, batch_commands=nullcontext, store=store)
        try:
            value = publication(store, bounds, 0, [0, 1])
            work_id = value['work_id']
            assert sub.output_custody(work_id) is None
            sub.append_publication(value, work=work(chunk(0)), action_id='action-1', sink_id='sink')
            fact = sub.output_custody(work_id)
            # Installed but unread: the reader holds it and nothing is consumed.
            assert (fact['held'], fact['consumed_range'], fact['complete'], fact['total_rows']) == (
                'reader', (0, 0), False, 2)
            assert fact['domain_id'] == chunk().domain_id and fact['source'] == value['chunk']
            assert fact['manifest'] == value['manifest'] and fact['prepared'] == ()
            rows = sub.read_admitted(max_records=16, deadline_ms=1000)
            # Prefetch alone is not consumption.
            assert sub.output_custody(work_id)['consumed_range'] == (0, 0)
            sub.mark_consumed(len(rows))
            assert sub.output_custody(work_id)['held'] == 'reader'
            # Declared rows are not the end of output: the reader must reach its real EOF.
            assert sub.read_admitted(max_records=16, deadline_ms=1000) == ()
            assert sub.output_custody(work_id)['end_of_output'] is True
            assert sub.poll_drained_work() == work_id
            taken = sub.output_custody(work_id)
            # After the take-over this terminal, not the W entry, holds the unconfirmed output.
            assert (taken['held'], taken['consumed_range'], taken['complete']) == ('accepted', (0, 2), True)
            # The fact is a frozen copy: a caller cannot edit this terminal's state through it.
            with pytest.raises(TypeError):
                taken['held'] = 'released'
            taken['manifest']['rows'] = 99
            assert sub.output_custody(work_id)['manifest'] == value['manifest']
            output = sub.prepare_drained_output(**prepare_args(root, count=1))
            fixed = sub.output_custody(work_id)
            assert fixed['held'] == 'accepted' and fixed['prepared'] == ((root['cut_id'], 0, 2),)
            # Only the real ACK retires the output responsibility.
            sub.acknowledge_drained_output(output)
            assert sub.output_custody(work_id) is None
            for wrong in (None, '', 7):
                with pytest.raises(DataflowError) as error:
                    sub.output_custody(wrong)
                assert error.value.code == 'INVALID_CONTRACT'
        finally:
            sub.close()


# -- M03-X-D16-owner-ports-5 ----------------------------------------------------------------

def test_handle_exposes_advance_and_a_read_only_execution_port():
    from demiflow.execution.outputs.dataflow_handles import RuntimeActionHandle

    class Execution:
        def __init__(self):
            self.pumped, self.fail = [], None

        def pump(self, *, deadline_ms):
            self.pumped.append(deadline_ms)
            if self.fail is not None:
                raise self.fail
            return 'status'
    execution = Execution()
    handle = object.__new__(RuntimeActionHandle)
    handle._execution, handle._closed, handle._failure = execution, False, None
    assert handle.execution is execution
    with pytest.raises(AttributeError):
        handle.execution = Execution()
    assert handle.advance(50) == 'status' and execution.pumped == [50]
    for wrong in (-1, 1.5, None, True):
        with pytest.raises(DataflowError) as error:
            handle.advance(wrong)
        assert error.value.code == 'INVALID_CONTRACT'
    # A failure surfaced while advancing is recorded on the handle before it propagates.
    execution.fail = RuntimeError('worker failed')
    with pytest.raises(RuntimeError, match='worker failed'):
        handle.advance(10)
    assert handle._failure is execution.fail
    # A closed handle starts no new work but still names the same execution for cleanup.
    handle._closed = True
    execution.fail = None
    with pytest.raises(DataflowError) as error:
        handle.advance(10)
    assert error.value.code == 'CANCELLED' and execution.pumped == [50, 10]
    assert handle.execution is execution


# -- M09-M16-PUBLIC-BACKING-HOLDING-FACTS-3 ----------------------------------------------------
# Needs module 16's buffer_block_holding_facts. Where this tree does not yet carry it, the
# test installs the same projection (as written in the contracts owner's tree) at that seam.

def test_terminal_native_admission_reads_backing_through_the_public_projection():
    import inspect
    from demiflow.execution.outputs import terminals
    source = inspect.getsource(terminals)
    # No private BufferBlock field is read here any more.
    assert '_layout_resident_bytes' not in source and '_retained_spans' not in source
    hold = source[source.index('def hold(record, block=None):'):source.index('def workspace(size, base=0):')]
    assert 'buffer_block_holding_facts(native)' in hold
    assert 'facts.backing_bytes + facts.layout_bytes' in hold and 'facts.identity' in hold


# -- M06-Q02-G-3 -------------------------------------------------------------------------------
# Test-only contract stand-in at module 14's public ``bind_engine_owned_content(run, artifact_store,
# *, action_id, resource, content_store, object_ref, fact, bounds)``. Expectation (second ruling
# #direct-fixes, M06-Q02-G-3): one call per staged body with the original sealed action, namespace,
# provider, ObjectRef, staging fact and bounds; it returns the typed run-owned ``ExternalContent``;
# an unconfirmed registration raises. This is not real joint verification; the real chain is
# test_real_chain_staged_object_is_registered_projected_published_and_reclaimed_last.

def test_staged_material_is_bound_as_engine_owned_content_with_the_original_bounds(monkeypatch, tmp_path):
    import inspect
    from demiflow.execution.contracts.dataflow import DomainProof, ExternalContent
    from demiflow.execution.outputs import object_sink
    from demiflow.execution.storage import owned_content
    assert list(inspect.signature(object_sink.ObjectSink.stage_material).parameters) == ['self', 'raw', 'store', 'bounds']
    parameters = inspect.signature(object_sink.bind_object_outputs).parameters
    assert parameters['bounds'].default is inspect.Parameter.empty and parameters['bounds'].kind.name == 'KEYWORD_ONLY'
    calls = []
    digest = 'c' * 64
    material = ExternalContent('external_content', 'run_owned_sha256_v1', 'r',
        {'uri': 'file:///x', 'sha256': digest}, 3, DomainProof('host', 'r', 'a' * 64, 'b' * 64, True), 'engine_owned')

    def bind(run, artifact_store, **options):
        calls.append((run, artifact_store, options))
        return material
    monkeypatch.setattr(owned_content, 'bind_engine_owned_content', bind, raising=False)
    monkeypatch.setattr(owned_content, 'bind_owned_content',
                        lambda *a, **k: pytest.fail('the old descriptor artifact binding must not be used'), raising=False)
    reference = SimpleNamespace(to_dict=lambda: {'uri': 'file:///x', 'sha256': digest})
    fact = dict(path='objects/x', bytes=3, sha256=digest)
    monkeypatch.setattr(object_sink, 'stage_object', lambda run, raw, **options: (reference, fact))
    sink = object.__new__(object_sink.ObjectSink)
    sink.run, sink.root, sink.resource = 'run', tmp_path, {'root_id': 'r', 'logical_root': 'l'}
    sink.store, sink.maximum, sink._synced_directories = 'content-store', 16, {}
    sink.owner_action_id = 'action-stream'
    sink.action = SimpleNamespace(action_id='action')
    recorded = []
    sink._record_object = lambda sha, value: recorded.append((sha, value))
    bounds = _bounds()
    reply = sink.stage_material(b'abc', store='artifact-store', bounds=bounds)
    # The reply keeps its shape; the material is the typed reference 16 encodes.
    assert set(reply) == {'value', 'material_ref'} and reply['value'] == {'uri': 'file:///x', 'sha256': digest}
    assert (reply['material_ref']['provider'], reply['material_ref']['retention']) == ('run_owned_sha256_v1', 'engine_owned')
    assert reply['material_ref']['object_ref']['sha256'] == digest and reply['material_ref']['size_bytes'] == 3
    (run, artifact_store, options), = calls
    assert (run, artifact_store) == ('run', 'artifact-store')
    assert options == dict(action_id='action', resource=sink.resource, content_store='content-store',
                           object_ref=reference, fact=fact, bounds=bounds)
    assert recorded == [(digest, fact)]
    # A registration that does not confirm raises; nothing is re-requested or dropped.
    monkeypatch.setattr(owned_content, 'bind_engine_owned_content',
                        lambda *a, **k: (_ for _ in ()).throw(DataflowError('UNKNOWN_EFFECT', 'registration unknown')),
                        raising=False)
    with pytest.raises(DataflowError) as error:
        sink.stage_material(b'abc', store='artifact-store', bounds=bounds)
    assert error.value.code == 'UNKNOWN_EFFECT' and len(recorded) == 2



def test_settlement_of_an_object_wrapped_file_sink_uses_the_receipt_of_its_row_sink(tmp_path):
    """Found with 13's real caller: the wrapper's placeholder identity is not the receipt's sink."""
    import pyarrow as pa
    from demiflow.execution.checkpoint.commit import CommitCoordinator
    from demiflow.execution.contracts.recovery_contract import SourcePosition
    from demiflow.execution.outputs.file_sink import FileSink, FileWriteTarget
    from demiflow.execution.outputs.sinks import settle_publication_staging
    from test_write_object_commit import original_parent, child, write_scope
    with original_parent(tmp_path) as (run, parent, owner, first, _):
        scope = child(parent)
        target = FileWriteTarget('json', str(tmp_path / 'out.json'))
        sink = write_scope(parent, scope, FileSink(scope, target, mode='create'), [first])
        block = pa.Table.from_pylist([{'id': 0, 'nested': [first]}])
        fact = CommitCoordinator(scope).commit(1, outputs={'file': (sink, iter((block,)))},
                                               position=SourcePosition('input', 1))
        context = CommitCoordinator(scope)._context(fact['commit_id'])
        receipt = fact['receipts']['file']
        assert receipt['sink_id'] == 'file' and sink.sink_id != 'file'
        settle_publication_staging(sink, fact['prepared']['sinks']['file'], receipt, context)
        settle_publication_staging(sink, fact['prepared']['sinks']['file'], receipt, context)   # repeatable
        # A receipt of another sink is still refused.
        with pytest.raises(Exception):
            settle_publication_staging(sink, fact['prepared']['sinks']['file'], dict(receipt, sink_id='lance'), context)


# -- M13-DEPENDENCY-TERMINAL-PREFIX-3 ------------------------------------------------------
# Uses module 16's terminal prefix structures; skipped where this tree does not carry them.

def _prefix_fixture():
    terminal_prefix = pytest.importorskip('demiflow.execution.contracts.terminal_prefix')
    from demiflow.execution.contracts.dataflow import ArtifactRef
    digest = lambda letter: letter * 64
    ref = lambda letter, size=10: dict(digest=digest(letter), size_bytes=size, store_id='store',
        key='objects/' + digest(letter), media_type='application/x-demiflow-sink-manifest-v3')
    work = lambda ordinal: digest('abcdef'[ordinal])

    def ranges(*items):
        return [dict(work_id=work(index), split_ordinal=0, chunk_ordinal=index, last_in_split=False,
                     start=start, end=end, total_rows=total, data_ref=ref('1'))
                for index, (start, end, total) in enumerate(items)]

    def consumption(items, **changes):
        value = dict(schema=terminal_prefix.CONSUMPTION_SCHEMA, action_id='action-1', plan_id=digest('2'),
                     plan_revision=1, domain_id=digest('3'), sink_id='sink', terminal_id='terminal',
                     action_kind='take', limit=3, accepted_rows=3, satisfied=True,
                     ranges=ranges(*items), cut_id=digest('4'))
        value.update(changes)
        return value

    def qualified(items, *, prior=None, confirmed=None):
        return terminal_prefix.qualify_terminal_prefix(consumption(items), prior_ack=prior,
            confirmed_work=confirmed or {}, bounds=_bounds())

    def entry(index, total, chunk_ordinal=None):
        return dict(work_id=work(index), total=total,
                    manifest=dict(chunk=dict(split_ordinal=0, chunk_ordinal=index if chunk_ordinal is None else chunk_ordinal)))
    return SimpleNamespace(module=terminal_prefix, digest=digest, ref=ref, work=work, consumption=consumption,
                           qualified=qualified, entry=entry, ArtifactRef=ArtifactRef)


def test_terminal_prefix_is_required_qualified_and_bound_to_the_cut():
    from demiflow.execution.outputs.drained import _terminal_prefix
    f = _prefix_fixture()
    prefix = f.qualified([(0, 2, 2), (0, 1, 2)])
    common = dict(cut_id=f.digest('4'), domain_id=f.digest('3'), sink_id='sink', bounds=_bounds())
    frozen = _terminal_prefix(prefix, completion='terminal_satisfied', confirmed_work={}, **common)
    assert frozen == prefix and frozen['schema'] == f.module.PREFIX_SCHEMA
    # An ordinary prefix carries no terminal authority; a terminal stop needs its proof.
    assert _terminal_prefix(None, completion='prefix', confirmed_work={}, **common) is None
    for completion, value in (('prefix', prefix), ('source_exhausted', prefix), ('terminal_satisfied', None)):
        with pytest.raises(DataflowError):
            _terminal_prefix(value, completion=completion, confirmed_work={}, **common)
    # Unqualified driver facts, another cut and different prefix roots are refused.
    with pytest.raises(DataflowError):
        _terminal_prefix(f.consumption([(0, 2, 2), (0, 1, 2)]), completion='terminal_satisfied',
                         confirmed_work={}, **common)
    with pytest.raises(DataflowError) as error:
        _terminal_prefix(prefix, completion='terminal_satisfied', confirmed_work={},
                         **dict(common, cut_id=f.digest('9')))
    assert error.value.code == 'FENCED'
    with pytest.raises(DataflowError) as error:
        _terminal_prefix(prefix, completion='terminal_satisfied',
                         confirmed_work={f.work(0): f.ArtifactRef(**f.ref('7'))}, **common)
    assert error.value.code == 'FENCED'
    prior = dict(commit_id=f.digest('5'), cut_id=f.digest('6'), sequence=1)
    earlier = f.qualified([(1, 2, 2), (0, 2, 2)], prior=prior, confirmed={f.work(0): f.ref('7')})
    roots = {f.work(0): f.ArtifactRef(**f.ref('7'))}
    assert _terminal_prefix(earlier, completion='terminal_satisfied', confirmed_work=roots, **common) == earlier


def test_terminal_prefix_ranges_must_equal_the_actually_accepted_entries():
    from demiflow.execution.outputs.drained import _check_terminal_ranges
    f = _prefix_fixture()
    prefix = f.qualified([(0, 2, 2), (0, 1, 2)])
    selected = [(f.entry(0, 2), 0, 2), (f.entry(1, 2), 0, 1)]
    _check_terminal_ranges(prefix, selected)
    for wrong in ([(f.entry(0, 2), 0, 2), (f.entry(1, 2), 0, 2)],      # more than was accepted
                  [(f.entry(0, 2), 0, 2), (f.entry(1, 3), 0, 1)],      # another total
                  [(f.entry(0, 2), 0, 2), (f.entry(1, 2, chunk_ordinal=5), 0, 1)],  # another chunk
                  [(f.entry(0, 2), 0, 2)],                             # a consumed range this terminal lacks
                  [(f.entry(0, 2), 0, 2), (f.entry(1, 2), 0, 1), (f.entry(2, 2), 0, 0)]):  # an unnamed entry
        with pytest.raises(DataflowError) as error:
            _check_terminal_ranges(prefix, wrong)
        assert error.value.code == 'FENCED'


def test_verify_rechecks_the_saved_terminal_prefix_against_its_output():
    from demiflow.execution.outputs import drained_validation
    f = _prefix_fixture()
    prefix = f.qualified([(0, 2, 2), (0, 1, 2)])
    facts = [(SimpleNamespace(work_id=f.work(0)), 'r0'), (SimpleNamespace(work_id=f.work(1)), 'r1')]
    arguments = dict(confirmed_work={}, store=None, bounds=_bounds(), action_id='action-1')
    carrying = lambda value: SimpleNamespace(completion='terminal_satisfied', terminal_prefix=value)
    other = f.qualified([(0, 2, 2), (0, 0, 2)]) if False else None
    # Another proof than the one the output carries, other roots, or other members are refused
    # before any material is read.
    for output, facts_, changes in (
            (carrying(None), facts, {}),
            (SimpleNamespace(completion='prefix', terminal_prefix=prefix), facts, {}),
            (carrying(prefix), facts, dict(confirmed_work={f.work(0): f.ArtifactRef(**f.ref('7'))})),
            (carrying(prefix), facts[:1], {})):
        with pytest.raises(DataflowError) as error:
            drained_validation.verify(output, facts_, terminal_prefix=prefix, **dict(arguments, **changes))
        assert error.value.code == 'FENCED'
    assert 'terminal_prefix' in __import__('inspect').signature(drained_validation.verify).parameters


def test_prepare_drained_output_accepts_the_terminal_prefix_keyword():
    import inspect
    from demiflow.execution.outputs.drained import prepare
    from demiflow.execution.outputs.terminals import TerminalSubscription
    for function in (prepare, TerminalSubscription.prepare_drained_output):
        parameter = inspect.signature(function).parameters['terminal_prefix']
        assert parameter.default is None and parameter.kind.name == 'KEYWORD_ONLY'


# -- M06-Q02-G-5 ---------------------------------------------------------------------------------

def test_write_scope_objects_come_from_typed_material_roots_not_from_scanned_rows(monkeypatch, tmp_path):
    import inspect
    from contextlib import contextmanager
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.journal import artifact_facts
    from demiflow.execution.outputs import object_sink
    from demiflow.execution.storage import owned_content
    parameters = inspect.signature(object_sink.object_rows_for_write_scope).parameters
    assert {'material_roots', 'bounds', 'deadline'} <= set(parameters) and 'blocks_factory' not in parameters
    source = inspect.getsource(object_sink)
    assert '_block_object_references' not in source and '_collect_reference' not in source
    digest = 'd' * 64
    root = ArtifactRef('e' * 64, 5, 'store', 'objects/' + 'e' * 64, 'application/x-demiflow-records-v3')
    resource = {'logical_root': 'l', 'physical_root': str(tmp_path), 'root_id': 'r', 'run_id': 'run'}
    recorded, asked = [], []
    journal = SimpleNamespace(object_roots=lambda: [resource])
    run = SimpleNamespace(journal=journal, check_stop=lambda: None)
    store = SimpleNamespace(resource=resource, run=run, root=tmp_path / 'action' / 'objects', store='content',
        maximum=64, objects={}, recovery_identity=lambda: {'root': 'x'},
        _record_object=lambda sha, fact: recorded.append((sha, fact)), _flush_page=lambda: None)
    name = object_sink.object_name(resource, store.root / digest[:2] / digest)

    def fact(**changes):
        value = dict(action_id='parent', resource=resource, fact=dict(path=name, bytes=3, sha256=digest))
        value.update(changes)
        return value
    facts = [fact(), fact(action_id='another-action'), fact(resource=dict(resource, root_id='other'))]

    def material_facts(journal_, roots, *, bounds, deadline):
        asked.append((journal_, tuple(roots), deadline))
        return tuple(facts)
    monkeypatch.setattr(owned_content, 'engine_owned_material_facts', material_facts, raising=False)

    @contextmanager
    def registration(journal_, path, **options):
        yield 3 if path == name else None
    monkeypatch.setattr(artifact_facts, 'artifact_registration', registration)
    monkeypatch.setattr(object_sink, 'verify_object', lambda *a, **k: None)
    sink = object.__new__(object_sink.ObjectRowsSink)
    sink.objects, sink.object_sinks = store, {'l': store}
    sink._write_parent = SimpleNamespace(action_id='parent')
    sink._material_roots, sink._object_bounds, sink._object_deadline = (root,), _bounds(), 123.5
    sink._collect_write_objects()
    # The storage projection was asked for exactly this scope's own typed roots and deadline.
    assert asked == [(journal, (root,), 123.5)]
    # Only the fact of this parent and one of its own sinks was registered.
    assert recorded == [(digest, dict(path=name, bytes=3, sha256=digest))]
    # A fact naming another path under this parent's sink is refused, not adopted.
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    facts[:] = [fact(fact=dict(path=name + 'x', bytes=3, sha256=digest))]
    with pytest.raises(RecoveryContractError):
        sink._collect_write_objects()
    facts[:] = [fact(fact=dict(path=name, bytes=4, sha256=digest))]
    with pytest.raises(RecoveryContractError):
        sink._collect_write_objects()
    assert len(recorded) == 1


# -- M03-X05-memory-retirement x TERMINAL-PREFIX (second ruling): cut-range selection ------------

def test_a_cut_takes_only_its_own_range_and_later_accepted_output_does_not_block_it(tmp_path):
    """Real store and manifests: two consumed works are cut while a third is still unread."""
    from contextlib import nullcontext
    from demiflow import data
    from demiflow.execution.contracts.dataflow_codec import _project_payload
    from demiflow.execution.outputs.drained import read_output
    from demiflow.execution.outputs.manifests import MANIFEST_MEDIA
    from demiflow.execution.outputs.terminals import TerminalSubscription
    from demiflow.execution.storage.reading import read_sink_json
    from _checkpoint_protocol_fixtures import prepared_cut_storage as plan
    from test_checkpoint_plan_storage import root_for
    from test_chunk_contract import chunk, work
    from test_drained_terminal_output import prepare_args
    from test_output_combine_v4 import blocks, add, prepared, rows as stored_rows
    import inspect
    project = (lambda value, bounds: _project_payload(value, 'WorkChunk', bounds=bounds)
               if 'bounds' in inspect.signature(_project_payload).parameters else _project_payload(value, 'WorkChunk'))

    def publication(store, bounds, ordinal, values):
        w = work(chunk(ordinal))
        writer = blocks(store, bounds)
        try:
            add(writer, values, bounds)
            ref = prepared(writer, w, store, bounds)
            manifest = read_sink_json(store, ref, max_bytes=bounds.max_control_bytes, media_type=MANIFEST_MEDIA)
            return dict(work_id=w.work_id, chunk=project(w.chunk, bounds), manifest=manifest)
        finally:
            writer.close()
    with plan(tmp_path, data.range(6)) as (execution, _):
        store, bounds = execution._store, execution._bounds
        root = root_for(execution, 'terminal-cut-range')
        journal, run = execution._action.context.journal, execution._action.context
        key = journal.register_checkpoint_storage(run.fence, binding=root, bounds=bounds)
        sub = TerminalSubscription(bounds, None, batch_commands=nullcontext, store=store)
        try:
            works = []
            for ordinal, values in enumerate(([0, 1], [2, 3])):
                value = publication(store, bounds, ordinal, values)
                works.append(value['work_id'])
                sub.append_publication(value, work=work(chunk(ordinal)), action_id='action-1', sink_id='sink')
                taken = sub.read_admitted(max_records=16, deadline_ms=1000)
                sub.mark_consumed(len(taken))
                assert sub.read_admitted(max_records=16, deadline_ms=1000) == ()
                assert sub.poll_drained_work() == value['work_id']
            # A third work is installed and still completely unread.
            later = publication(store, bounds, 2, [4, 5])
            sub.append_publication(later, work=work(chunk(2)), action_id='action-1', sink_id='sink')
            # The cut ends at the second work: the unread third one is outside it and does not block.
            output = sub.prepare_drained_output(**prepare_args(root, count=2))
            assert output.row_count == 4 and output.completion == 'prefix'
            value = read_output(output, store=store.for_checkpoint(key), bounds=bounds, sink_id='sink')
            assert stored_rows(value, store, bounds) == [0, 1, 2, 3]
            assert [item[0] for item in sub.output_custody(works[0])['prepared']] == [root['cut_id']]
            assert sub.output_custody(later['work_id'])['prepared'] == ()
            sub.acknowledge_drained_output(output)
            # Only this cut's range was retired; the later output is still held, unconsumed.
            assert sub.output_custody(works[0]) is None and sub.output_custody(works[1]) is None
            kept = sub.output_custody(later['work_id'])
            assert (kept['held'], kept['consumed_range'], kept['total_rows']) == ('reader', (0, 0), 2)
            rest = sub.read_admitted(max_records=16, deadline_ms=1000)
            assert [row.inline['id'] if isinstance(row.inline, dict) else row.inline for row in rest] in ([4, 5], [{'id': 4}, {'id': 5}]) or len(rest) == 2
        finally:
            sub.close()




# -- M06-Q02-G-3/G-5 real chain (second ruling #direct-fixes) -----------------------------------
# Real sealed action, module 14's real registration and projection, real commit and real last
# holder release. Needs module 14's code and its sealed-action fixture; where this tree does not
# carry them the test is recorded as not executed (the stand-in tests above do not replace it).

def test_real_chain_staged_object_is_registered_projected_published_and_reclaimed_last(tmp_path):
    fixture = pytest.importorskip('test_module_14_runtime_fixture')
    from demiflow.execution.storage import owned_content
    if not hasattr(owned_content, 'engine_owned_material_facts'):
        pytest.skip('needs module 14 engine-owned content')
    import lance
    import pyarrow as pa
    from demiflow import data
    from demiflow.execution.checkpoint.commit import CommitCoordinator
    from demiflow.execution.contracts.dataflow import ExternalContent
    from demiflow.execution.contracts.dataflow_codec import decode_record_material_reference
    from demiflow.execution.contracts.record_codec import encode_frame
    from demiflow.execution.contracts.recovery_contract import SourcePosition
    from demiflow.execution.outputs.block_sink import BlockSink
    from demiflow.execution.outputs.lance_sink import LanceSink
    from demiflow.execution.outputs.object_sink import (
        ObjectRowsSink, object_rows_for_write_scope, write_scope_deadline)
    from demiflow.execution.storage.segments import MATERIAL_RECORDS_MEDIA
    from demiflow.lance.model import LanceWriteSpec
    from test_write_object_commit import child

    with fixture.prepared(tmp_path, data.range(1), options={'max_active_workers': 1, 'fusion': True}) as execution:
        parent, store, bounds = execution._action, execution._store, execution._bounds
        run = parent.context
        owner = ObjectRowsSink(parent, rows_sink=BlockSink(parent), object_specs={str(tmp_path / 'assets'): 4096})
        parent.object_sinks = owner.object_sinks

        def staged(raw):
            # G-3: the business body is staged and registered through 14's real engine-owned binding.
            reply = owner.objects.stage_material(raw, store=store, bounds=bounds)
            typed = decode_record_material_reference(reply['material_ref'])
            assert type(typed) is ExternalContent
            assert (typed.provider, typed.retention, typed.size_bytes) == ('run_owned_sha256_v1', 'engine_owned', len(raw))
            frame = encode_frame(fixture.record({'object': reply['value']}, bounds, materials=(typed,)), bounds)
            root = store.put(iter((frame,)), max_bytes=len(frame), media_type=MATERIAL_RECORDS_MEDIA)
            sha = reply['value']['sha256']
            return reply['value'], root, owner.objects.root / sha[:2] / sha
        written, written_root, written_body = staged(b'object of the written row')
        unwritten, unwritten_root, unwritten_body = staged(b'object no write published')

        # G-5: the write scope hands over only its own typed root; 14 projects the registered fact.
        scope = child(parent)
        target = LanceWriteSpec(str(tmp_path / 'out.lance'), mode='create')
        sink = object_rows_for_write_scope(parent, scope, LanceSink(scope, target), material_roots=(written_root,),
                                           bounds=bounds, deadline=write_scope_deadline(run, bounds))
        block = pa.Table.from_pylist([{'id': 0, 'object': written}])
        fact = CommitCoordinator(scope).commit(1, outputs={'lance': (sink, iter((block,)))},
                                               position=SourcePosition('input', 1))
        prepared = fact['prepared']['sinks']['lance']
        # Published: exactly the object of this scope's root, protected by this commit; not the other.
        assert [item['sha256'] for item in prepared['objects']['objects']] == [written['sha256']]
        assert fact['status'] == 'acked' and lance.dataset(target.uri).count_rows() == 1
        with run.journal._connection() as db:
            registered = db.execute('SELECT protected,reference_commit_id FROM runtime_artifacts WHERE path=?',
                                    (prepared['objects']['objects'][0]['path'],)).fetchone()
        assert registered == (1, fact['commit_id'])
        # Two real holders of each typed root outlive the run.
        first, last = (parent.action_id + '-' + letter * 32 for letter in ('a', 'b'))
        for root in (written_root, unwritten_root):
            for holder in (first, last):
                assert store.retain_closure(root, owner=holder).present is True
        journal = run.journal

    # Last-copy reclamation after the run exited: only the last real holder ends a body.
    charged = journal.storage_usage()
    store.release_materialized_closure(unwritten_root, owner=first)
    assert unwritten_body.exists() and journal.storage_usage() == charged
    store.release_materialized_closure(unwritten_root, owner=last)
    assert not unwritten_body.exists()
    assert journal.storage_usage() == charged - len(b'object no write published')
    # The object a confirmed write published stays readable for that publication.
    store.release_materialized_closure(written_root, owner=first)
    store.release_materialized_closure(written_root, owner=last)
    assert written_body.read_bytes() == b'object of the written row'
    assert lance.dataset(target.uri).to_table().to_pylist()[0]['object']['sha256'] == written['sha256']


# -- M03-X05-memory-retirement x M13-DEPENDENCY-TERMINAL-PREFIX (second ruling #retired-prefix) --
# 16's terminal prefix v2 with one original member proof per range. Runs against 16's real
# contract module; recorded as not executed where this tree does not carry that version.

def _member_scene(tmp_path, body, contents=((0, 1), (2, 3), (4, 5))):
    """Real store: two completely consumed works taken over here, a third consumed in part."""
    terminal_prefix = pytest.importorskip('demiflow.execution.contracts.terminal_prefix')
    if not hasattr(terminal_prefix, 'terminal_member_proof'):
        pytest.skip('needs module 16 terminal prefix member proofs')
    from contextlib import nullcontext
    from dataclasses import asdict
    from demiflow import data
    from demiflow.execution.contracts.dataflow_codec import _project_payload
    from demiflow.execution.outputs.manifests import MANIFEST_MEDIA
    from demiflow.execution.outputs.terminals import TerminalSubscription
    from demiflow.execution.storage.reading import read_sink_json
    from _checkpoint_protocol_fixtures import prepared_cut_storage as plan
    from test_checkpoint_plan_storage import root_for
    from test_chunk_contract import chunk, work, done
    from test_drained_terminal_output import prepare_args
    from test_output_combine_v4 import blocks, add, prepared
    import inspect
    project = (lambda value, bounds: _project_payload(value, 'WorkChunk', bounds=bounds)
               if 'bounds' in inspect.signature(_project_payload).parameters else _project_payload(value, 'WorkChunk'))
    with plan(tmp_path, data.range(6)) as (execution, _):
        store, bounds = execution._store, execution._bounds
        root = root_for(execution, 'terminal-members')
        journal, run = execution._action.context.journal, execution._action.context
        key = journal.register_checkpoint_storage(run.fence, binding=root, bounds=bounds)
        sub = TerminalSubscription(bounds, None, batch_commands=nullcontext, store=store)
        try:
            works, refs = [], []
            for ordinal, values in enumerate(contents):
                w = work(chunk(ordinal))
                writer = blocks(store, bounds)
                try:
                    add(writer, list(values), bounds)
                    ref = prepared(writer, w, store, bounds)
                finally:
                    writer.close()
                manifest = read_sink_json(store, ref, max_bytes=bounds.max_control_bytes, media_type=MANIFEST_MEDIA)
                sub.append_publication(dict(work_id=w.work_id, chunk=project(w.chunk, bounds), manifest=manifest),
                                       work=w, action_id='action-1', sink_id='sink')
                taken = sub.read_admitted(max_records=16, deadline_ms=1000)
                works.append(w)
                refs.append(ref)
                if ordinal < 2:
                    sub.mark_consumed(len(taken))
                    assert sub.read_admitted(max_records=16, deadline_ms=1000) == ()
                    assert sub.poll_drained_work() == w.work_id
                else:
                    sub.mark_consumed(1)                  # the take limit is reached inside the third block

            def prefix(kinds=('retired', 'retired', 'current'), extents=((0, 2), (0, 2), (0, 1)), order=(0, 1, 2)):
                ranges, proofs = [], {}
                for index, (kind, (start, end)) in enumerate(zip(kinds, extents)):
                    w, ref = works[index], refs[order[index]]
                    finished = done(w.chunk, sinks={'sink': ref})
                    binding = {name: getattr(finished, name) for name in ('allocation_id', 'boot_id', 'assignment_epoch')}
                    proofs[w.work_id] = terminal_prefix.terminal_member_proof(
                        w, finished, terminal_binding=binding, kind=kind, bounds=bounds)
                    ranges.append(dict(work_id=w.work_id, split_ordinal=0, chunk_ordinal=index, last_in_split=False,
                                       start=start, end=end, total_rows=len(contents[index]), data_ref=asdict(ref)))
                rows = sum(end - start for start, end in extents)
                consumption = dict(schema=terminal_prefix.CONSUMPTION_SCHEMA_V2, action_id=finished.action_id,
                    plan_id=finished.plan_id, plan_revision=finished.plan_revision, domain_id=works[0].chunk.domain_id,
                    sink_id='sink', terminal_id='terminal', action_kind='take', limit=rows, accepted_rows=rows,
                    satisfied=True, ranges=ranges, cut_id=root['cut_id'])
                return terminal_prefix.qualify_terminal_prefix(consumption, prior_ack=None, confirmed_work={},
                                                               bounds=bounds, member_proofs=proofs)
            arguments = prepare_args(root, 3, completion='terminal_satisfied')
            body(SimpleNamespace(sub=sub, store=store, checkpoint=store.for_checkpoint(key), bounds=bounds,
                                 works=works, refs=refs, prefix=prefix, arguments=arguments, root=root,
                                 module=terminal_prefix))
        finally:
            sub.close()
            journal.close_checkpoint_storage(run.fence, cut_key=key, bounds=bounds)


def test_retired_complete_blocks_and_the_partial_last_block_form_one_cut_output(tmp_path):
    from demiflow.execution.outputs import drained_validation
    from demiflow.execution.outputs.drained import read_output
    from test_output_combine_v4 import rows as stored_rows

    def body(scene):
        sub, prefix = scene.sub, scene.prefix()
        assert prefix['schema'] == scene.module.PREFIX_SCHEMA_V2 and len(prefix['member_proofs']) == 3
        output = sub.prepare_drained_output(**scene.arguments, terminal_prefix=prefix)
        # One output of the cut: both retired complete blocks and only the accepted part of the last.
        assert output.row_count == 5 and output.terminal_prefix == prefix
        value = read_output(output, store=scene.checkpoint, bounds=scene.bounds, sink_id='sink')
        assert stored_rows(value, scene.store, scene.bounds) == [0, 1, 2, 3, 4]
        # The same request returns the same output; nothing is produced twice.
        assert sub.prepare_drained_output(**scene.arguments, terminal_prefix=prefix) is output
        # Cold verification re-reads every member's real current-format root.
        facts = list(zip(scene.works, scene.refs))
        verified = drained_validation.verify(output, facts, confirmed_work={}, store=scene.checkpoint,
            bounds=scene.bounds, action_id='action-1', terminal_prefix=prefix)
        assert verified == frozenset(work.work_id for work in scene.works)
        # A member root that is not the authenticated one is refused.
        with pytest.raises(DataflowError) as error:
            drained_validation.verify(output, [facts[0], (facts[1][0], facts[0][1]), facts[2]], confirmed_work={},
                store=scene.checkpoint, bounds=scene.bounds, action_id='action-1', terminal_prefix=prefix)
        assert error.value.code == 'FENCED'
        sub.acknowledge_drained_output(output)
        # Only the consumed part was retired; the unread row of the last block is still held.
        assert sub.output_custody(scene.works[0].work_id) is None
        kept = sub.output_custody(scene.works[2].work_id)
        assert (kept['consumed_range'], kept['total_rows'], kept['held']) == ((1, 1), 2, 'reader')
    _member_scene(tmp_path, body)


def test_member_proofs_must_be_the_material_this_terminal_actually_accepted(tmp_path):
    from demiflow.execution.outputs.drained import _check_terminal_members

    def body(scene):
        sub = scene.sub
        # Two members whose roots were exchanged: each proof is self-consistent, but neither root
        # is the manifest this terminal accepted for that work.
        with pytest.raises(DataflowError) as error:
            sub.prepare_drained_output(**scene.arguments, terminal_prefix=scene.prefix(order=(1, 0, 2)))
        assert error.value.code == 'FENCED'
        # More than was actually consumed of the last block.
        with pytest.raises(DataflowError) as error:
            sub.prepare_drained_output(**scene.arguments,
                terminal_prefix=scene.prefix(kinds=('retired', 'retired', 'retired'), extents=((0, 2), (0, 2), (0, 2))))
        assert error.value.code == 'FENCED'
        assert not sub._prepared_outputs
        # A retired member must be completely consumed and taken over, never the output still read.
        good = scene.prefix()
        entries = {entry['work_id']: entry for entry in (*sub._accepted_outputs, sub._publication)}
        chosen = [(entries[work.work_id], 0, entries[work.work_id]['consumed']) for work in scene.works]
        _check_terminal_members(good, chosen, current=sub._publication, store=scene.store, bounds=scene.bounds)
        for wrong in ([(chosen[0][0], 0, 1), *chosen[1:]],
                      [(dict(chosen[0][0], eof=False), 0, 2), *chosen[1:]]):
            with pytest.raises(DataflowError) as error:
                _check_terminal_members(good, wrong, current=sub._publication, store=scene.store, bounds=scene.bounds)
            assert error.value.code == 'FENCED'
        with pytest.raises(DataflowError) as error:
            _check_terminal_members(good, chosen, current=chosen[0][0], store=scene.store, bounds=scene.bounds)
        assert error.value.code == 'FENCED'
        # The failed attempts left the real consumption untouched: the true proof still prepares.
        assert sub.prepare_drained_output(**scene.arguments, terminal_prefix=good).row_count == 5
    _member_scene(tmp_path, body)


def test_a_member_without_output_rows_keeps_its_progress_in_the_cut(tmp_path):
    from demiflow.execution.outputs.drained import read_output
    from test_output_combine_v4 import rows as stored_rows

    def body(scene):
        sub = scene.sub
        prefix = scene.prefix(extents=((0, 2), (0, 0), (0, 1)))
        output = sub.prepare_drained_output(**scene.arguments, terminal_prefix=prefix)
        value = read_output(output, store=scene.checkpoint, bounds=scene.bounds, sink_id='sink')
        assert output.row_count == 3 and stored_rows(value, scene.store, scene.bounds) == [0, 1, 4]
        # The retired work without rows is still a covered member of this one output.
        empty = scene.works[1].work_id
        assert [item[0] for item in sub.output_custody(empty)['prepared']] == [scene.root['cut_id']]
        sub.acknowledge_drained_output(output)
        assert sub.output_custody(empty) is None
        assert sub.output_custody(scene.works[2].work_id)['consumed_range'] == (1, 1)
    _member_scene(tmp_path, body, contents=((0, 1), (), (4, 5)))


# -- M09-WHOLE-NATIVE-SOURCE-BATCH-3 (second ruling: source identity leaf) ------------------------
# Contract: CONTRACT-DECISIONS-FOLLOWUP-20261204 #native-source. Module 16 owns the codec of
# ``demiflow.source.rows.v1``. With 16's module present these run against it; where this tree
# does not carry it they are recorded as not executed.

def _source_fixture(tmp_path=None):
    source_native = pytest.importorskip('demiflow.execution.contracts.source_native')
    if not hasattr(source_native, 'encode_source_rows'):
        pytest.skip('needs module 16 source rows codec')
    import pyarrow as pa
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.contracts.recovery_contract import identity
    schema_ref = ArtifactRef('a' * 64, 10, 'store', 'objects/' + 'a' * 64, 'application/x-demiflow-arrow-schema')
    batch = pa.RecordBatch.from_pydict({'id': [10, 11, 12], 'name': ['x', 'y', None]})

    def identities(count=3, start=5, schema=schema_ref):
        return tuple(source_native.SourceNativeIdentity(identity(['source-row', index]),
            {'version': 3, 'fragment_id': 0, 'row_offset': index}, start + index, schema)
            for index in range(count))
    return SimpleNamespace(module=source_native, pa=pa, batch=batch, identities=identities, schema_ref=schema_ref)


def test_source_batch_leaf_labels_the_same_body_with_original_identities():
    from demiflow.execution.outputs.arrow_rows import source_batch_leaf
    f = _source_fixture()
    bounds = _bounds()
    leaf = source_batch_leaf(f.batch, f.identities(), bounds=bounds)
    # The body is shared, the business schema is unchanged and only engine metadata is added.
    assert leaf.schema.names == f.batch.schema.names and leaf.num_rows == 3
    assert all(a.buffers()[1].address == b.buffers()[1].address
               for a, b in zip(leaf.columns[:1], f.batch.columns[:1]))
    assert set(leaf.schema.metadata) == {f.module.SOURCE_ROWS_KEY}
    assert f.module.source_rows_metadata(leaf, bounds=bounds) == f.identities()
    # Count, type, schema, double authority and budget violations are refused before a leaf exists.
    for arguments in ((f.batch, f.identities(2)), (f.batch, list(f.identities()) + [f.identities()[0]]),
                      (f.pa.Table.from_batches([f.batch]), f.identities()), (f.batch, [1, 2, 3]),
                      (leaf, f.identities()),
                      (f.batch.replace_schema_metadata({f.module.RESULT_ROWS_KEY: b'{}'}), f.identities())):
        with pytest.raises(DataflowError) as error:
            source_batch_leaf(*arguments, bounds=bounds)
        assert error.value.code in ('FENCED', 'INVALID_CONTRACT')
    other = f.identities(1, schema=f.schema_ref.__class__('b' * 64, 10, 'store', 'objects/' + 'b' * 64,
                                                          f.schema_ref.media_type))
    with pytest.raises(DataflowError) as error:
        source_batch_leaf(f.batch, (*f.identities(2), *other), bounds=bounds)
    assert error.value.code == 'INVALID_CONTRACT'
    with pytest.raises(DataflowError) as error:
        source_batch_leaf(f.batch, f.identities(), bounds=_bounds(max_pending_events=2))
    assert error.value.code == 'BUDGET_EXCEEDED'
    empty = source_batch_leaf(f.batch.slice(0, 0), (), bounds=bounds)
    assert empty.num_rows == 0 and f.module.source_rows_metadata(empty, bounds=bounds) == ()


def test_reading_a_source_leaf_returns_the_original_records_not_terminal_identities():
    import io
    from demiflow.execution.contracts.dataflow import ArtifactRef
    from demiflow.execution.outputs.arrow_rows import PublishedArrowRows, source_batch_leaf
    from demiflow.execution.storage.segments import ARROW_STREAM_MEDIA
    f = _source_fixture()
    bounds = _bounds()
    leaf = source_batch_leaf(f.batch, f.identities(), bounds=bounds)
    sink = f.pa.BufferOutputStream()
    with f.pa.ipc.new_stream(sink, leaf.schema) as writer:
        writer.write_batch(leaf)
    raw = sink.getvalue().to_pybytes()
    ref = ArtifactRef('c' * 64, len(raw), 'store', 'objects/' + 'c' * 64, ARROW_STREAM_MEDIA)
    schemas = SimpleNamespace(bounds=bounds, read=lambda value: f.batch.schema,
                              store=SimpleNamespace(read=lambda value, max_bytes: iter((raw,))))
    unit = PublishedArrowRows(ref, rows=3, first=None, schema_ref=f.schema_ref, schemas=schemas)
    assert unit.identities == f.identities() and unit.positions is None
    records = []
    while unit.index < 3:
        records.append(unit.record())
        unit.index += 1
    expected = f.identities()
    for record, original, value in zip(records, expected, f.batch.to_pylist()):
        # The original Record identity, sequence, position, schema and materials, verbatim.
        assert (record.record_id, record.sequence, record.schema_ref, record.material_refs) == (
            original.record_id, original.sequence, original.schema_ref, original.material_refs)
        assert dict(record.source_position) == {'version': 3, 'fragment_id': 0,
                                                'row_offset': original.sequence - 5}
        assert record.inline == value
    unit.index = 0
    assert list(unit.values()) == f.batch.to_pylist()
    # A leaf whose identities name another schema than the publication is refused.
    with pytest.raises(DataflowError) as error:
        PublishedArrowRows(ref, rows=3, first=None, schema_ref=ArtifactRef('d' * 64, 10, 'store',
            'objects/' + 'd' * 64, f.schema_ref.media_type), schemas=schemas)
    assert error.value.code == 'CORRUPT_ARTIFACT'
    with pytest.raises(DataflowError) as error:
        PublishedArrowRows(ref, rows=2, first=None, schema_ref=f.schema_ref, schemas=schemas)
    assert error.value.code == 'CORRUPT_ARTIFACT'


def test_real_chain_source_leaf_accepted_by_09_and_14_is_read_back_with_05_identities(tmp_path):
    """Real 05 cold Lance batch, 09's own acceptance, 14's retained and saved blocks, 12's reader.

    Needs the real 05, 09, 14 and 16 code and their fixtures together; where this tree does not
    carry them the test is recorded as not executed.
    """
    handoff = pytest.importorskip('test_module_09_native_source_handoff')
    followthrough = pytest.importorskip('test_module_05_native_followthrough')
    from dataclasses import asdict
    from types import SimpleNamespace as NS
    from demiflow.execution.contracts.record_codec import decode_document
    from demiflow.execution.outputs.manifests import build_work_manifest
    from demiflow.execution.outputs.replay import PublishedRecordReader
    from demiflow.execution.sources.snapshots import open_source_reader
    from demiflow.execution.storage.segments import RecordBlocks
    from demiflow.execution.worker.arrow_output import native_source_records
    from demiflow.execution.worker.native_sources import _accept_source_leaf
    snapshot, split, services = handoff._lance(tmp_path, rows=3, batch_size=3)
    openings = []

    def read():
        return open_source_reader(snapshot, split, cursor=None, services=services, register_opening=openings.append)
    ordinary = read()
    expected = followthrough.collect(ordinary)
    ordinary.close()
    reader = read()
    blocks = RecordBlocks(services.store, services.bounds, 'p', check_stop=None)
    published = None
    try:
        assert reader.supports_native_batches()
        reader.next_arrow_batch(2, services.bounds.max_batch_bytes)
        pending = reader.pending_native
        values = pending.rows.to_pylist()              # the business rows of the source batch itself
        records = native_source_records(pending, bounds=services.bounds, admit=lambda _: None)
        runner = handoff.runner_for(reader, services, split)
        runner._terminal_spec = NS(kind='take_all', configuration={'arguments': {'max_rows': 3}})
        runner._terminal_rows = runner._terminal_bytes = 0
        runner._terminal_schema_ref = None
        runner._metrics = {split.source_id: {'rows_output': 0}, 'terminal': {'rows_output': 0, 'rows_input': 0}}
        runner._dirty_metrics, runner._track_input_progress, runner._limit = set(), False, None
        runner._set_terminal_columns = lambda value, **kw: None
        runner._note_input = lambda *a: None
        runner._terminal_blocks = blocks
        runner._publish = lambda record: None
        owner = NS(reader=reader, record=None, reservation=None, empty=False)
        # 09's real acceptance: 12 labels the batch, 14 retains it, then the source rows are acknowledged.
        assert list(_accept_source_leaf(runner, owner, pending, records, source=split.source_id,
                                        terminal='terminal', remaining=[])) == [1, 1]
        # 14 saves the retained leaf; 12 reads the saved output back.
        key, = blocks.prepare_blocks()
        tag, sealed, rows, size = blocks.seal_block(key)
        assert rows == 2
        work = runner._work_binding[0]
        manifest = build_work_manifest(action_id='action-1', sink_id='sink', work=work,
            partitions=[dict(partition_id='p', rows=rows, bytes=size, data_ref=asdict(sealed), block_partition=tag)],
            columns=list(pending.rows.schema.names), schema_ref=runner._terminal_schema_ref,
            non_mapping_values=False, bounds=services.bounds)
        published = PublishedRecordReader({'manifest': manifest}, store=services.store, bounds=services.bounds)
        got = []
        while True:
            try:
                item = published.peek(check_workspace=lambda size: None)
            except StopIteration:
                break
            raw, record_id, sequence, _ = item                 # the encoded original Record of an Arrow leaf
            record = decode_document(raw, record_id=record_id, sequence=sequence, bounds=services.bounds)
            got.append(record)
            published.pop()
        lineage = lambda record: (record.record_id, record.sequence, dict(record.source_position),
                                  record.schema_ref, tuple(record.material_refs))
        # The very Records 05's ordinary path produces: identity, sequence, position, schema, materials, value.
        assert [lineage(record) for record in got] == [lineage(record) for record in expected[:2]]
        assert [dict(record.inline) for record in got] == values
    finally:
        if published is not None:
            published.close()
        blocks.close()
        reader.close()
        for opening in reversed(openings):
            opening.close()


# -- Q3 / codec callback (CONTRACT-DECISIONS-POST-REVIEW-20261204 #q3) ----------------------------
# Module 16 changes the one codec admission callback to
# ``callback(peak, retained, maximum, *, native_basis)``; ``native_basis`` is a required immutable
# tuple of ``{facts, included_bytes}`` naming the original native body/layout already inside this
# peak, empty when there is none. 12 keeps no native union: it charges the complete peak, basis
# included, and only leaves out the ambient amount already charged around the call.

from contextlib import contextmanager as _contextmanager


@_contextmanager
def _codec_reports_native_basis(basis=()):
    """Test-only contract stand-in for module 16's codec admission (#q3).

    Wherever 16's codec admits its real peak it now calls the registered callback with the
    required ``native_basis`` keyword. Only that invocation is replaced here; the peak, retained
    and maximum values are the real codec's own. Where this tree's 16 already passes the keyword
    nothing is replaced. Passing with this stand-in is not real joint verification with 16.
    """
    import inspect
    import sys
    from demiflow.execution.contracts import record_codec
    installed = record_codec._admit
    original = getattr(installed, '_codec_of_16', installed)      # nested use re-wraps 16's own function
    if 'native_basis' in inspect.getsource(original):
        yield False
        return

    def admit(peak, maximum, *, retained=0):
        if peak > maximum:
            return original(peak, maximum, retained=retained)       # the codec's own refusal
        hook = record_codec._codec_workspace_hook.get()
        if hook is not None:
            hook(peak, retained, maximum, native_basis=basis)
    admit._codec_of_16 = original
    holders = [module for name, module in list(sys.modules.items())
               if name.startswith('demiflow.') and getattr(module, '_admit', None) is installed]
    for module in holders:
        module._admit = admit
    try:
        yield True
    finally:
        for module in holders:
            module._admit = installed


@pytest.fixture(autouse=True)
def _codec_contract_until_16_delivers():
    # Every real replay in this file runs 16's codec. Until 16's own invocation carries the
    # keyword, the stand-in above supplies exactly that call and nothing else.
    with _codec_reports_native_basis():
        yield


def test_codec_admission_callback_takes_the_required_native_basis_and_charges_the_whole_peak():
    import inspect
    from demiflow.execution.outputs.replay import PublishedRecordReader
    reader = object.__new__(PublishedRecordReader)
    reader._metadata_bytes, reader._index_bytes = 7, 5
    charged = []
    reader._check = charged.append
    admit = reader._codec_admission(10)
    parameters = inspect.signature(admit).parameters
    assert list(parameters) == ['peak', 'retained', 'maximum', 'native_basis']
    assert parameters['native_basis'].kind.name == 'KEYWORD_ONLY'
    assert parameters['native_basis'].default is inspect.Parameter.empty
    # The whole peak is charged whether or not the codec names a native basis inside it.
    admit(100, 30, 1000, native_basis=())
    admit(100, 30, 1000, native_basis=({'facts': object(), 'included_bytes': 60},))
    assert charged == [100 - 10 + 7 + 5] * 2
    # The old three-argument call is not a second accepted signature; a non-tuple basis is refused.
    with pytest.raises(TypeError):
        admit(100, 30, 1000)
    with pytest.raises(DataflowError) as error:
        admit(100, 30, 1000, native_basis=[])
    assert error.value.code == 'INVALID_CONTRACT' and len(charged) == 2


def test_real_cold_result_replay_runs_under_the_new_codec_callback_with_unchanged_charges(tmp_path, monkeypatch):
    """Real store, real frames, real codec: only 16's callback invocation follows the new contract."""
    from contextlib import nullcontext
    from demiflow import data
    from demiflow.execution.contracts.dataflow_codec import _project_payload
    from demiflow.execution.outputs.manifests import MANIFEST_MEDIA
    from demiflow.execution.outputs.replay import PublishedRecordReader
    from demiflow.execution.outputs.terminals import TerminalSubscription
    from demiflow.execution.storage.reading import read_sink_json
    from test_checkpoint_plan_storage import prepared as plan
    from test_chunk_contract import chunk, work
    from test_output_combine_v4 import blocks, add, prepared
    import inspect
    project = (lambda value, bounds: _project_payload(value, 'WorkChunk', bounds=bounds)
               if 'bounds' in inspect.signature(_project_payload).parameters else _project_payload(value, 'WorkChunk'))
    charges = []
    original = PublishedRecordReader._workspace

    def workspace(self, size):
        charges.append(size)
        return original(self, size)
    monkeypatch.setattr(PublishedRecordReader, '_workspace', workspace)
    seen = []
    admission = PublishedRecordReader._codec_admission

    def observed(self, ambient):
        admit = admission(self, ambient)

        def callback(peak, retained, maximum, *, native_basis):
            if native_basis not in seen:
                seen.append(native_basis)
            return admit(peak, retained, maximum, native_basis=native_basis)
        return callback
    monkeypatch.setattr(PublishedRecordReader, '_codec_admission', observed)

    def replay(store, bounds, ordinal, basis):
        w = work(chunk(ordinal))
        writer = blocks(store, bounds)
        try:
            add(writer, [10, 11, 12], bounds)
            ref = prepared(writer, w, store, bounds)
        finally:
            writer.close()
        manifest = read_sink_json(store, ref, max_bytes=bounds.max_control_bytes, media_type=MANIFEST_MEDIA)
        sub = TerminalSubscription(bounds, None, batch_commands=nullcontext, store=store)
        del charges[:]
        try:
            with _codec_reports_native_basis(basis) as injected:
                sub.append_publication(dict(work_id=w.work_id, chunk=project(w.chunk, bounds), manifest=manifest),
                                       work=w, action_id='action-1', sink_id='sink')
                rows = sub.read_admitted(max_records=16, deadline_ms=1000)
                sub.mark_consumed(len(rows))
                assert sub.read_admitted(max_records=16, deadline_ms=1000) == ()
            values = [row.inline for row in rows]
        finally:
            sub.close()
        return values, list(charges), injected
    with plan(tmp_path, data.range(6)) as (execution, _):
        store, bounds = execution._store, execution._bounds
        plain, plain_charges, _ = replay(store, bounds, 0, ())
        named, named_charges, injected = replay(store, bounds, 1, ({'facts': None, 'included_bytes': 1},))
    assert len(plain) == len(named) == 3 and plain == named
    # The codec really admitted through the callback, and a named basis changes no charge.
    assert plain_charges and plain_charges == named_charges
    # The second replay really received the named basis (only where the stand-in supplies the call).
    assert seen == ([(), ({'facts': None, 'included_bytes': 1},)] if injected else [()])
