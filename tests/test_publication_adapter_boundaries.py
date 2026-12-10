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
from test_d11_terminal_transport import finish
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
        expected = ({'sink': 'demiflow.lance.spec', 'declaration': target.to_dict()}
                    if isinstance(target, LanceWriteSpec) else
                    {'sink': stable_code_identity(describe(type(target))),
                     'declaration': {'target': 'original', 'version': 3}})
        assert _base_code_identity_from_value('sink', target) == expected
        actual = describe_sink_program(target, describe_code=lambda cls: stable_code_identity(describe(cls)))
        assert actual == expected and identity(actual) == identity(expected)
    assert not (tmp_path/'absent.lance').exists()


def test_sink_program_identity_rejects_missing_declaration():
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    with pytest.raises(DataflowError, match='not a Datasink'):
        describe_sink_program(object(), describe_code=lambda cls: None)
    with pytest.raises(DataflowError, match='lacks a durable recovery identity'):
        describe_sink_program(Datasink(), describe_code=lambda cls: None)


@pytest.mark.parametrize('kind', ['lance', 'file'])
@pytest.mark.parametrize('damage', [None, 'parent', 'scope', 'marker'])
def test_original_graph_fact_inspection_reads_wrapped_objects_without_effects(tmp_path, monkeypatch, damage, kind):
    from demiflow.execution.outputs.lance_sink import LanceSink
    from demiflow.execution.outputs.object_sink import ObjectSink, object_rows_for_write_scope
    from demiflow.execution.outputs.file_sink import FileSink, FileWriteTarget
    from test_write_object_commit import write_scope
    from demiflow.execution.seal.program_identity import describe
    from demiflow.execution.contracts.recovery_contract import UnresolvedCommit
    with original_parent(tmp_path) as (run, parent, owner, first, _):
        target = (LanceWriteSpec(str(tmp_path/'out.lance'), mode='create') if kind == 'lance'
                  else FileWriteTarget('json', str(tmp_path/'out.json')))
        target_identity = describe(target) if kind == 'lance' else target.declaration()
        declaration = {'schema': 'demiflow.write.v1', 'node_id': 'writer',
            'request': {'scope': 'whole'}, 'target': target_identity,
            'options': {'mode': 'create'}}
        scope_id = identity([parent.action_id, 'inspection'])
        run.journal.bind_commit_scope(run.fence, scope_id, parent.action_id, declaration)
        scope = RunAction(run, scope_id, declaration)
        if kind == 'lance':
            sink, block, _ = publication(parent, scope, target, [first])
        else:
            block = pa.Table.from_pylist([{'id': 0, 'nested': [first]}])
            sink = write_scope(parent, scope, FileSink(scope, target, mode='create'), [first])
        if kind == 'lance':
            fact = commit(scope, sink, block)
        else:
            from demiflow.execution.checkpoint.commit import CommitCoordinator
            from demiflow.execution.contracts.recovery_contract import SourcePosition
            fact = CommitCoordinator(scope).commit(1, outputs={'file': (sink, iter((block,)))},
                                                    position=SourcePosition('input', 1))
        original = copy.deepcopy(fact)
        output = {'occurrence_id': 'writer', 'commit_scope': 'whole', 'target_kind': 'lance_whole' if kind == 'lance' else 'file',
                  'target': target_identity, 'mode': 'create', 'parent_action_id': parent.action_id}
        entry = {'declaration': declaration}
        if damage == 'parent':
            fact['prepared']['sinks'][kind]['parent_action_id'] = identity('foreign')
        elif damage == 'scope':
            fact['prepared']['sinks'][kind]['scope_id'] = identity('foreign')
        elif damage == 'marker':
            from demiflow.execution.checkpoint.commit import CommitCoordinator
            sink.objects._marker(CommitCoordinator(scope)._context(fact['commit_id'])).unlink()
        def forbidden(*args, **kwargs):
            pytest.fail('inspection cannot prepare, commit, register or allocate')
        with monkeypatch.context() as patch:
            for cls in (LanceSink, ObjectSink, FileSink):
                patch.setattr(cls, 'prepare', forbidden)
                patch.setattr(cls, 'commit', forbidden)
            patch.setattr(FileSink, '__init__', forbidden)
            patch.setattr(run.journal, 'bind_source', forbidden)
            patch.setattr(run, 'allocate_artifact', forbidden)
            if damage is None:
                assert inspect_write_fact(scope, output, entry, fact) == fact['receipts'][kind]
            else:
                with pytest.raises((RecoveryContractError, UnresolvedCommit)):
                    inspect_write_fact(scope, output, entry, fact)
        assert run.journal.execution_commit(original['commit_id']) == original
        if kind == 'lance':
            assert lance.dataset(target.uri).version == 1
        else:
            import json
            from pathlib import Path
            assert json.loads(Path(target.path).read_text()) == {'id': 0, 'nested': [first]}


def open_terminal(bounds, directory, *, rows=3):
    """One real shared-transport block delivered to a terminal subscription.

    The transfer document is projected with the same original bounds, as its
    current contract requires.
    """
    from dataclasses import replace
    from types import SimpleNamespace
    from contextlib import nullcontext
    import numpy as np
    from demiflow.execution.contracts.dataflow import TransferBlock, describe_buffer_block
    from demiflow.execution.contracts.transport import transfer_document
    from demiflow.execution.exchange.dataflow_transport import PeerBuffers
    from demiflow.execution.exchange.deliveries import DeliveryExchange
    from demiflow.execution.outputs.terminals import TerminalSubscription
    from demiflow.execution.contracts.dataflow_codec import compute_physical_digest
    from test_d11_transports import endpoint, record
    from demiflow.execution.contracts.dataflow import ExchangeSpec, PhysicalDataflow, ResidencyPlan, StageSpec
    from demiflow.execution.contracts.recovery_contract import document
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    from demiflow.resources.contracts import ResourceProfile
    from test_runtime_v3_d import FakeStore
    # The exchange is built over its sealed plan and store, as its current contract requires.
    store = FakeStore(directory / 'store')
    store._bounds, store.store_id = bounds, 'test'
    spec = ExchangeSpec('channel', identity(['edge', 'channel']), ('partition',), ('consumer',),
        'durable_incremental', 'forward', (), None, 2, 8, 16384, 65536, 'local', 'original exchange')
    stage = lambda part: StageSpec(f'stage-{part}', (identity(['occurrence', part]),), (part,),
        ResourceProfile(requests={'cpu_millis': 1000, 'memory_bytes': 65536}), 1, 1, 1, 65536, 0, 0, ())
    policy, _ = resolve_runtime_policy({}, {}, provider='local')
    raw = document({})
    physical = PhysicalDataflow(schema='demiflow.physical_dataflow.v3', dag_id=identity('dag'),
        plan_id=identity('plan'), plan_revision=1, stages=(stage('consumer'), stage('partition')),
        exchanges=(spec,), residency=ResidencyPlan((), 0, 0, 0), scopes=(), sources=(), splits=(),
        policy=replace(policy, store_id=store.store_id), bounds=bounds, recovery='checkpoint', limitations=(),
        constants_ref=store.put(iter((raw,)), max_bytes=len(raw), media_type='application/json'))
    physical = replace(physical, plan_id=compute_physical_digest(physical))
    source = endpoint('source')
    controller = replace(endpoint('unused'), allocation_id=None, controller_id='action-reader')
    a = PeerBuffers(bounds=bounds, endpoint=source)
    b = PeerBuffers(bounds=bounds, endpoint=controller, serve=False)
    a.bind_peer(controller, shared_allowed=True)
    b.bind_peer(source, shared_allowed=True)
    records = tuple(record({'array': np.arange(4) + index}) for index in range(rows))
    native = describe_buffer_block(records, bounds=bounds)
    size = sum(item.encoded_bytes for item in records)
    locator = a.put(native, format='buffer_views', row_count=rows, encoded_bytes=size,
                    carriers=('local_channel',), deadline_ms=500)
    block = TransferBlock('demiflow.transfer_block.v1', 'b' * 64, rows, size, None, locator)
    payload = dict(delivery_id='d' * 64, producer_partition='partition', target_partition=None,
        edge_id=None, route_epoch=0, block=transfer_document(block, bounds=bounds), first_route_sequence=0,
        last_route_sequence=rows - 1)
    commands = []
    import demiflow.execution.contracts.transport as transport_contract
    # The producer's passive public host binding: its installed transport and its started work.
    snapshot = getattr(transport_contract, 'EndpointBindingSnapshot', SimpleNamespace)(
        worker_identity=('source', 'boot-source'), installed_transport=source,
        work=('a' * 64, 1, 'partition'), work_started=True)
    producer = SimpleNamespace(_transport_endpoint=source, send_business=commands.append,
        logical_worker_identity=(('source', 'boot-source'), ('a' * 64, 1)),
        binding_snapshot=lambda: snapshot)
    exchange = DeliveryExchange(bounds=bounds, physical=physical, store=store)
    subscription = TerminalSubscription(bounds, exchange, batch_commands=nullcontext)
    # The terminal owns its one non-serving controller transport and installs the original pair.
    b.close()
    subscription.bind_transport(controller, bounds=bounds, shared_min_bytes=1, deadline_ms=500)
    subscription.bind_transport(controller, bounds=bounds, shared_min_bytes=1, deadline_ms=500,
                                producer=source, shared_allowed=True)
    b = subscription.transport
    subscription.receive(payload, producer, work_id='a' * 64, assignment_epoch=1)
    return a, b, locator, producer, exchange, subscription, commands


def test_terminal_admission_and_physical_release_use_original_batch(bounds, tmp_path):
    a, b, locator, producer, exchange, sub, commands = open_terminal(bounds, tmp_path)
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
