"""M003: RemoteEmbeddingRecovery.__init__ binds a narrow worker capability."""
from types import SimpleNamespace

from demiflow.execution.pipeline.run_context import RunContext
from driver_operator_test_support import remote_embedding
from demiflow.execution.operator_bindings.dataflow_model_journal import RemotePromptJournal


def _action(run):
    return SimpleNamespace(context=run, action_id='act-1', object_sinks={})


def test_init_binds_no_default_record_store(tmp_path):
    with RunContext.start(tmp_path / 'run', limits={'max_requests': 5}) as run:
        actor = SimpleNamespace(_journal=None, options={'max_response_bytes': 4096})
        rec = remote_embedding(actor, _action(run), 'node')
        assert isinstance(rec.journal, RemotePromptJournal)
        assert rec.journal.records_enabled is False
        assert not hasattr(run, "_native_prompt_journal")
        assert rec.inflight == {}
        assert rec.semantic_owners == ()
        assert rec.row_local is True
        assert rec.copy_inputs is False
        assert rec.actor is actor and rec.node_id == 'node'


def test_init_keeps_node_handles_without_any_default_writer(tmp_path):
    with RunContext.start(tmp_path / 'run', limits={'max_requests': 5}) as run:
        actor = SimpleNamespace(_journal=None, options={'max_response_bytes': 4096})
        first = remote_embedding(actor, _action(run), 'node-a')
        second = remote_embedding(actor, _action(run), 'node-b')
        assert second.journal is not first.journal
        assert first.journal.records_enabled is second.journal.records_enabled is False
        assert not hasattr(run, "_native_prompt_journal")


def test_init_does_not_start_client_or_private_store(tmp_path):
    with RunContext.start(tmp_path / 'run', limits={'max_requests': 5}) as run:
        actor = SimpleNamespace(_journal=None, options={'max_response_bytes': 4096})
        rec = remote_embedding(actor, _action(run), 'node')
        # No private success store and no client acquisition happened.
        assert not hasattr(rec, 'client')
        assert actor._journal is None
        assert rec._response_bound is None