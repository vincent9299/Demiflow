"""A released writer's confirmed v3 bytes remain read-only on the current SDK."""
import json
import os
from pathlib import Path
import subprocess
import sys

from demiflow.execution.contracts.dataflow import ArtifactRef
from demiflow.execution.outputs.sinks import _DataflowArtifactSink, publication_blocks
from demiflow.execution.storage.objects import readonly_run_store
from demiflow.execution.seal.sealed_plans import sealed_read_bounds
from demiflow.execution.journal.run_reader import _ReadonlyJournal
from runtime_v3_history_scenarios import _file_digests


ORIGINAL_WRITER = r'''
import json
from pathlib import Path
import sys
import demiflow
from demiflow import data
from demiflow.execution.run_context import RunContext
from demiflow.execution import commit
assert Path(demiflow.__file__).resolve().parent.parent == Path(sys.argv[1])
root, mode = Path(sys.argv[2]), sys.argv[3]
def interrupt(point, commit_id):
    if point == 'after_prepared':
        raise RuntimeError('original interrupted execution')
if mode == 'interrupted':
    commit.fault_point = interrupt
try:
    with RunContext.start(root) as run, data.local_execution():
        rows = data.from_items([{'x': 1}, {'x': None}, {'x': 1}]).take_all()
        assert rows == [{'x': 1}, {'x': None}, {'x': 1}]
except RuntimeError as error:
    assert mode == 'interrupted' and str(error) == 'original interrupted execution'
'''


def original(checkout, root, mode):
    result = subprocess.run([sys.executable, '-B', '-c', ORIGINAL_WRITER, str(checkout), str(root), mode],
        cwd=root.parent, env=dict(os.environ, PYTHONPATH=str(checkout)), capture_output=True, text=True, timeout=120)
    assert result.returncode == 0, result.stdout + result.stderr
    return root


def test_original_confirmed_v3_publication_read_does_not_rewrite_history(tmp_path, legacy_seal_writer):
    root = original(legacy_seal_writer, tmp_path / 'published', 'complete')
    journal = _ReadonlyJournal(root)
    facts = journal.execution_commits('action-1')
    assert facts and all(fact['status'] == 'acked' for fact in facts)
    prepared = facts[-1]['prepared']['sinks']['take_all']
    ref = ArtifactRef(**prepared['ref'])
    assert ref.media_type == 'application/x-demiflow-sink-publication-v3'
    before = _file_digests(root)
    bounds = sealed_read_bounds()
    store = readonly_run_store(root, store_id=ref.store_id, bounds=bounds)
    try:
        manifest = json.loads(b''.join(store.read(ref, max_bytes=bounds.max_control_bytes)))
        assert manifest['schema'] == 'demiflow.dataflow_sink_publication.v3'
        from demiflow.execution.journal.publication_facts import observation_action
        from demiflow.execution.checkpoint.commit import commit_write_context
        import hashlib
        action = observation_action(journal, 'action-1', journal.execution_action('action-1')['declaration'])
        sink = _DataflowArtifactSink(sink_id='take_all', store=store, action=action,
                                    bounds=bounds, configuration={})
        context = commit_write_context(action, facts[-1]['commit_id'])
        assert sink.inspect(prepared, context)['status'] == 'committed'
        assert hashlib.sha256(sink._publication_bytes(manifest['manifest'], context)).hexdigest() == ref.digest
        batches = publication_blocks(manifest['manifest'], store=store, bounds=bounds,
            batch_rows=2, publication_workspace=False, publication_metadata=False)
        assert [row for batch in batches for row in batch.to_pylist()] == [{'x': 1}, {'x': None}, {'x': 1}]
    finally:
        store.close()
    assert journal.execution_commits('action-1') == facts
    assert _file_digests(root) == before


def test_original_unfinished_v3_execution_cannot_be_revived(tmp_path, legacy_seal_writer):
    from demiflow.execution.journal.dataflow_history import load_execution_version
    from demiflow.execution.checkpoint.history import validate_resume_compatibility
    root = original(legacy_seal_writer, tmp_path / 'interrupted', 'interrupted')
    journal = _ReadonlyJournal(root)
    facts = journal.execution_commits('action-1')
    assert facts and facts[-1]['status'] == 'prepared'
    before = _file_digests(root)
    history = load_execution_version(root, 'action-1', max_bytes=4 * 1024**2)
    store = readonly_run_store(root, store_id=history.original_plan_ref.store_id, bounds=sealed_read_bounds())
    try:
        report = validate_resume_compatibility(history, store=store)
        assert not report.supported and report.reasons
    finally:
        store.close()
    assert journal.execution_commits('action-1') == facts
    assert _file_digests(root) == before


def test_retired_native_writer_remains_readonly_without_loading_its_write_class(tmp_path, legacy_seal_writer):
    """Actual released terminal-write bytes remain inspectable after retirement."""
    from demiflow.execution.journal.publication_facts import inspect_native_write_receipt
    from demiflow.execution.outputs import sinks
    root = tmp_path/'native-published'
    script = ORIGINAL_WRITER.replace(
        "rows = data.from_items([{'x': 1}, {'x': None}, {'x': 1}]).take_all()\n        assert rows == [{'x': 1}, {'x': None}, {'x': 1}]",
        "data.from_items([{'x': 1}, {'x': None}, {'x': 1}]).write_lance(str(root/'output.lance'), mode='create')")
    result = subprocess.run([sys.executable, '-B', '-c', script, str(legacy_seal_writer), str(root), 'complete'],
        cwd=tmp_path, env=dict(os.environ, PYTHONPATH=str(legacy_seal_writer)), capture_output=True, text=True, timeout=120)
    assert result.returncode == 0, result.stdout+result.stderr
    before = _file_digests(root)
    journal = _ReadonlyJournal(root)
    facts = journal.execution_commits('action-1')
    assert facts[-1]['intent']['sinks'] == ['write_lance']
    receipt = inspect_native_write_receipt(journal, 'action-1')
    assert receipt['committed_version'] == 1 and receipt['written_rows'] == 3
    assert not hasattr(sinks, 'NativeTerminalSink') and not hasattr(sinks, 'make_native_terminal_sink')
    assert journal.execution_commits('action-1') == facts and _file_digests(root) == before
