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
        return SimpleNamespace(occurrences=tuple(occurrences), partitions=tuple(range(partitions)))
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
