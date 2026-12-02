"""Existing seal, inspection and delivery boundaries stay inside module 12."""
from contextlib import contextmanager
import copy
import gc

import lance
import pyarrow as pa
import pytest

from demiflow.data.datasink import Datasink
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, identity
from demiflow.execution.outputs.sinks import describe_sink_program
from demiflow.execution.outputs.target_grants import inspect_write_fact
from demiflow.execution.pipeline.run_context import RunAction
from demiflow.lance.model import LanceWriteSpec
from test_d11_transports import bounds
from test_d11_terminal_transport import open_terminal, finish
from test_write_object_commit import original_parent, publication, commit


class PassiveSink(Datasink):
    def recovery_identity(self):
        return {'target': 'original', 'version': 3}

    def on_write_start(self):
        pytest.fail('identity cannot start a target')

    prepare = commit = inspect = on_write_start


def test_sink_program_identity_preserves_the_original_encoder(tmp_path, monkeypatch):
    from demiflow.execution.seal.plan import _base_code_identity_from_value
    from demiflow.execution.seal.program_identity import describe
    from demiflow.execution.seal.business_sources import stable_code_identity
    from demiflow.execution.outputs.lance_sink import LanceSink

    def forbidden(*args, **kwargs):
        pytest.fail('identity cannot construct a native adapter')
    monkeypatch.setattr(LanceSink, '__init__', forbidden)
    schema = pa.schema([('id', pa.int64()), ('value', pa.large_binary())], metadata={b'v': b'1'})
    for target in [LanceWriteSpec(str(tmp_path/'absent.lance'), schema=schema, mode='create'), PassiveSink()]:
        expected = _base_code_identity_from_value('sink', target)
        actual = describe_sink_program(target, describe_code=lambda cls: stable_code_identity(describe(cls)))
        assert actual == expected and identity(actual) == identity(expected)
    assert not (tmp_path/'absent.lance').exists()


def test_sink_program_identity_rejects_missing_declaration():
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    with pytest.raises(DataflowError, match='not a Datasink'):
        describe_sink_program(object(), describe_code=lambda cls: None)
    with pytest.raises(DataflowError, match='lacks a durable recovery identity'):
        describe_sink_program(Datasink(), describe_code=lambda cls: None)


@pytest.mark.parametrize('damage', [None, 'parent', 'scope', 'marker'])
def test_original_graph_fact_inspection_reads_wrapped_objects_without_effects(tmp_path, monkeypatch, damage):
    from demiflow.execution.outputs.lance_sink import LanceSink
    from demiflow.execution.outputs.object_sink import ObjectSink
    from demiflow.execution.seal.program_identity import describe
    from demiflow.execution.contracts.recovery_contract import UnresolvedCommit
    with original_parent(tmp_path) as (run, parent, owner, first, _):
        target = LanceWriteSpec(str(tmp_path/'out.lance'), mode='create')
        declaration = {'schema': 'demiflow.write.v1', 'node_id': 'writer',
            'request': {'scope': 'whole'}, 'target': describe(target),
            'options': {'mode': 'create'}}
        scope_id = identity([parent.action_id, 'inspection'])
        run.journal.bind_commit_scope(run.fence, scope_id, parent.action_id, declaration)
        scope = RunAction(run, scope_id, declaration)
        sink, block, _ = publication(parent, scope, target, [first])
        fact = commit(scope, sink, block)
        original = copy.deepcopy(fact)
        output = {'occurrence_id': 'writer', 'commit_scope': 'whole', 'target_kind': 'lance_whole',
                  'target': describe(target), 'mode': 'create', 'parent_action_id': parent.action_id}
        entry = {'declaration': declaration}
        if damage == 'parent':
            fact['prepared']['sinks']['lance']['parent_action_id'] = identity('foreign')
        elif damage == 'scope':
            fact['prepared']['sinks']['lance']['scope_id'] = identity('foreign')
        elif damage == 'marker':
            from demiflow.execution.checkpoint.commit import CommitCoordinator
            sink.objects._marker(CommitCoordinator(scope)._context(fact['commit_id'])).unlink()
        def forbidden(*args, **kwargs):
            pytest.fail('inspection cannot prepare, commit, register or allocate')
        with monkeypatch.context() as patch:
            for cls in (LanceSink, ObjectSink):
                patch.setattr(cls, 'prepare', forbidden)
                patch.setattr(cls, 'commit', forbidden)
            patch.setattr(run.journal, 'bind_source', forbidden)
            patch.setattr(run, 'allocate_artifact', forbidden)
            if damage is None:
                assert inspect_write_fact(scope, output, entry, fact) == fact['receipts']['lance']
            else:
                with pytest.raises((RecoveryContractError, UnresolvedCommit)):
                    inspect_write_fact(scope, output, entry, fact)
        assert run.journal.execution_commit(original['commit_id']) == original
        assert lance.dataset(target.uri).version == 1


def test_terminal_admission_and_physical_release_use_original_batch(bounds):
    a, b, locator, producer, exchange, sub, commands = open_terminal(bounds)
    phases = []
    depth = 0
    @contextmanager
    def batch():
        nonlocal depth
        depth += 1
        try:
            yield
        finally:
            depth -= 1
    sub._batch_commands = batch
    def send(command):
        assert depth > 0
        phases.append(command['phase'])
        commands.append(command)
    producer.send_business = send
    try:
        records = sub.read(max_records=3, deadline_ms=500)
        assert phases == ['input_admitted'] and depth == 0
        del records
        gc.collect()
        sub.drain_releases()
        assert phases == ['input_admitted', 'release_body'] and depth == 0
        finish(a, b, locator, producer, exchange, commands)
    finally:
        sub.close()
        a.close()
        b.close()
