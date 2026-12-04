"""A013 · Dataset.schema stays a pure declaration query for every plan."""

from demiflow import data
from demiflow.execution.pipeline.run_context import RunContext


def _action_spy(monkeypatch):
    calls = []
    orig = RunContext.action

    def counting(self, declaration, **kw):
        calls.append(declaration.get("kind"))
        return orig(self, declaration, **kw)

    monkeypatch.setattr(RunContext, "action", counting)
    return calls


def _plain():
    return data.from_items([{"id": 0, "name": "x"}]).map(lambda r: r)


def _stream():
    return data.from_items([{"id": 0}]).map(lambda r: r, execution="thread", concurrency=2)


def test_schema_plain_map_stays_unknown_without_action(monkeypatch):
    dataset = _plain()
    calls = _action_spy(monkeypatch)
    assert dataset.schema() is None
    assert calls == []


def test_schema_streaming_does_not_run_callable(monkeypatch):
    dataset = _stream()
    calls = _action_spy(monkeypatch)
    assert dataset.schema() is None
    assert calls == []


def test_schema_starts_no_action_and_reads_no_source(tmp_path, monkeypatch):
    opened = tmp_path / "source-opened"

    def source():
        opened.touch()
        yield from ({"id": i} for i in range(6))
    calls = _action_spy(monkeypatch)
    assert data.from_iter(source).map(lambda r: r).schema() is None
    assert calls == [] and not opened.exists()
