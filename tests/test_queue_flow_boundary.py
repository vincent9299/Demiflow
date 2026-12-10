"""Retired business queue API is refused by read-only flow inspection."""
from pathlib import Path

from demiflow import data
from demiflow.forge.platform import inspect_modules, LIMITS
from demiflow.forge.flow_check import FlowChecker
from test_collect_flow_contract import base, root


def test_queue_catalog_and_typed_rejection_are_pure(root):
    path = root/'data/queue.sqlite'
    source = root/'flows/queue.py'
    source.write_text('from demiflow import data\n'
        'def run():\n'
        f"    return data.read_queue({str(path)!r}).run_stream()\n")
    catalog = inspect_modules(['demiflow.data'], Path(data.__file__).resolve().parents[1], LIMITS)
    assert catalog['inspection_complete'], catalog['diagnostics']
    report = FlowChecker(root, catalog, {}, []).inspect('flows/queue.py:run', {})
    assert report['status'] != 'checked'
    assert report['diagnostics']
    assert not hasattr(data,'read_queue')
    assert not path.exists() and not list((root/'data').iterdir())
