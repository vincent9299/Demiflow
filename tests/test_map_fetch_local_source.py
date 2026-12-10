"""Local content acquisition uses the same map and original material authority."""
from dataclasses import replace
import hashlib
from pathlib import Path

import pytest

from demiflow import data
from demiflow.collect import FetchPolicy, LocalSource
from demiflow.execution.pipeline.run_context import ExecutionConfig, RunContext
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.filesystem_access import local_read_roots
from demiflow.execution.hosts.configuration import validate_local_read_access
from demiflow.objects import ObjectRef, iter_local_object
from test_checkpoint_work_window import prepared
from test_runtime_v3_artifact_accounting import store_fixture


def consumed(run):
    with run.journal._connection() as db:
        record = db.execute("SELECT consumed FROM runtime_budgets WHERE name='artifact_staging_bytes'").fetchone()
        return 0 if record is None else record[0]


def content(root, payload=b'verified local content'):
    digest = hashlib.sha256(payload).hexdigest()
    path = root / digest[:2] / digest
    path.parent.mkdir(parents=True)
    path.write_bytes(payload)
    return {'uri': path.as_uri(), 'sha256': digest}, payload


def select_result(row):
    return {**row, 'again': row['result']['raw_ref']}


@pytest.mark.parametrize('mode', ['thread', 'process'])
@pytest.mark.parametrize('layout', ['reference', 'bytes'])
def test_actual_local_fetch_relocations_and_material_output(tmp_path, mode, layout):
    ref, body = content(tmp_path / 'inputs')
    original = dict(ref, uri='file:///historical-inputs/' + ref['sha256'][:2] + '/' + ref['sha256'])
    policy = FetchPolicy(max_object_bytes=65536, max_attempts=1,
        local=LocalSource(str(tmp_path / 'inputs'), ('/historical-inputs',), 'sha256_prefix2'))
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(workers=1, partitions=1,
                                                                   worker_mode=mode)) as run:
        dataset = data.from_items([{'request': original}]).map_fetch(policy=policy,
                        max_bytes=65536, concurrency=1)
        if layout == 'bytes':
            dataset = dataset.map(select_result).map_fetch(request='again', output='copy',
                        layout='bytes', max_bytes=65536, concurrency=1)
        rows = dataset.take_all(max_rows=1, max_bytes=1024**2)
        result = rows[0]['result']
        assert result['status'] == 'ok' and result['attempts'] == result['http_requests'] == 0
        assert result['raw_ref']['uri'] != ref['uri']
        assert ObjectRef(**result['raw_ref']).read(max_bytes=65536) == body
        if layout == 'bytes':
            assert rows[0]['copy']['body'] == body
            assert rows[0]['copy']['attempts'] == rows[0]['copy']['http_requests'] == 0
        assert run.journal.budget_consumed('requests') == 0
    # The output has its own original material dependency, not a fragile alias
    # of the external source file. Confirmed output remains readable after exit.
    Path(ref['uri'].removeprefix('file://')).unlink()
    assert ObjectRef(**result['raw_ref']).read(max_bytes=65536) == body


def test_local_null_skips_io_and_failures_expose_no_reference(tmp_path):
    ref, _ = content(tmp_path / 'inputs')
    wrong = dict(ref, sha256='0' * 64)
    policy = FetchPolicy(local=LocalSource(str(tmp_path / 'inputs')))
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(workers=1, worker_mode='thread')):
        rows = data.from_items([{'request': None}, {'request': wrong}]).map_fetch(
            policy=policy, concurrency=1).take_all(max_rows=2, max_bytes=65536)
    assert rows[0]['result'] is None
    assert rows[1]['result']['status'] == 'error' and rows[1]['result']['raw_ref'] is None
    assert 'SHA256' in rows[1]['result']['detail']


@pytest.mark.parametrize('bad', ['relative', '/a/../b', '/a//b', '/a/', '//a', '/a\x00'])
def test_generic_filesystem_requirements_have_a_closed_canonical_shape(bad):
    with pytest.raises(DataflowError, match='local_read_roots'):
        local_read_roots((bad,))


@pytest.mark.parametrize('bad', [None, [], ['/a', '/a'], ['/a'] * 17, {'/a': True}])
def test_generic_filesystem_requirements_are_bounded_unique(bad):
    with pytest.raises(DataflowError, match='local_read_roots'):
        local_read_roots(bad)


@pytest.mark.parametrize('budget', ['incomplete_control', 'incomplete_storage', 'complete'])
def test_sealed_local_capability_is_passive_and_remote_access_is_not_inferred(tmp_path, monkeypatch, budget):
    missing = tmp_path / 'does-not-exist'
    dataset = data.from_items([{'request': None}]).map_fetch(
        policy=FetchPolicy(local=LocalSource(str(missing))), max_bytes=65536, concurrency=1)
    from demiflow.collect.fetch_declaration import FetchFactory
    with monkeypatch.context() as patch:
        patch.setattr(FetchFactory, '__new__', lambda *a, **k: pytest.fail('passive capture constructed fetch'))
        if budget != 'complete':
            # The original 1 MiB fixture cannot admit this carrier's control
            # and completion lanes; passive capture grants no extra capacity.
            with pytest.raises(DataflowError) as failure:
                with prepared(tmp_path, dataset, limits=(
                        {'max_control_bytes': 64 << 20} if budget == 'incomplete_storage' else {})):
                    pytest.fail('Incomplete original control reservation was accepted')
            assert failure.value.code == 'RESOURCE_INFEASIBLE'
            return
        # Independent candidate material and the original 64 MiB control
        # format both need storage; preserve the insufficient case above.
        with prepared(tmp_path, dataset, limits={'max_control_bytes': 64 << 20,
                                                'max_scratch_bytes': 512 << 20}) as execution:
            node, = [node for node in execution._graph.nodes if 'local_read_roots' in node.kernel.configuration]
            assert node.kernel.configuration['local_read_roots'] == (str(missing),)
            assert not missing.exists()
            validate_local_read_access(execution._graph, execution.services.hosts)
            for provider in ('native_remote', 'ray_core'):
                hosts = tuple(replace(host, provider=provider) for host in execution.services.hosts)
                with pytest.raises(DataflowError, match='path-access proof'):
                    validate_local_read_access(execution._graph, hosts)
            with pytest.raises(DataflowError, match='local_read_roots'):
                replace(node.kernel, configuration={**thaw_json(node.kernel.configuration), 'local_read_roots': ['/a', '/a']})


def test_remote_rejection_precedes_source_snapshot_and_business(tmp_path, monkeypatch):
    import demiflow.execution.action_driver.dataflow as driver
    original = driver.make_driver_services
    def services(*args, **kwargs):
        value = original(*args, **kwargs)
        return replace(value, hosts=tuple(replace(host, provider='native_remote') for host in value.hosts))
    monkeypatch.setattr(driver, 'make_driver_services', services)
    monkeypatch.setattr(driver, 'snapshot_source', lambda *a, **k: pytest.fail('opened source before access proof'))
    with pytest.raises(DataflowError, match='path-access proof'):
        with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(worker_mode='thread')):
            data.from_items([{'request': None}]).map_fetch(policy=FetchPolicy(
                local=LocalSource(str(tmp_path / 'absent'))), concurrency=1).run()


@pytest.mark.parametrize('bad', ['checksum', 'size', 'symlink', 'outside'])
def test_local_invalid_source_never_publishes_partial_material(tmp_path, bad):
    ref, body = content(tmp_path / 'inputs', b'x' * 131072)
    path = Path(ref['uri'].removeprefix('file://'))
    root, digest, maximum = tmp_path / 'inputs', ref['sha256'], len(body)
    if bad == 'checksum':
        digest = '0' * 64
    elif bad == 'size':
        maximum -= 1
    elif bad == 'symlink':
        link = root / 'link'
        link.symlink_to(path)
        ref = dict(ref, uri=link.as_uri())
    else:
        root = tmp_path / 'other-root'
    with store_fixture(tmp_path) as (run, store, port):
        before = consumed(run)
        chunks = iter_local_object(ref['uri'], digest, root=root, max_bytes=maximum,
                                  chunk_bytes=16384, check_stop=lambda: None)
        try:
            with pytest.raises((OSError, ValueError)):
                store.put(chunks, max_bytes=maximum, media_type='application/octet-stream')
        finally:
            chunks.close()
        assert consumed(run) == before
        assert not list((store.root / store.store_id / 'staging').iterdir())


def test_source_changed_during_stream_never_becomes_a_verified_artifact(tmp_path):
    ref, body = content(tmp_path / 'inputs', b'a' * 131072)
    path = Path(ref['uri'].removeprefix('file://'))
    with store_fixture(tmp_path) as (run, store, port):
        def mutate():
            chunks = iter_local_object(ref['uri'], ref['sha256'], root=tmp_path / 'inputs',
                max_bytes=len(body), chunk_bytes=16384, check_stop=lambda: None)
            try:
                yield next(chunks)
                with path.open('r+b') as output:
                    output.seek(100000); output.write(b'z')
                yield from chunks
            finally:
                chunks.close()
        before = consumed(run)
        with pytest.raises(ValueError, match='changed|SHA256'):
            store.put(mutate(), max_bytes=len(body), media_type='application/octet-stream')
        assert consumed(run) == before


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_local_direct_bytes_layout_retains_original_null_and_size_contract(tmp_path, mode):
    ref, body = content(tmp_path / 'inputs', b'x' * 40000)
    with RunContext.start(tmp_path / 'run', execution=ExecutionConfig(workers=1, worker_mode=mode)) as run:
        result, = data.from_items([{'request': ref}]).map_fetch(policy=FetchPolicy(
            local=LocalSource(str(tmp_path / 'inputs'))), layout='bytes',
            max_bytes=65536, concurrency=1).take_all(max_rows=1, max_bytes=1024**2)
        assert result['result']['body'] == body and result['result']['raw_ref'] is None
        assert run.journal.budget_consumed('requests') == 0


def test_local_policy_changes_original_sealed_declaration_identity(tmp_path):
    from types import SimpleNamespace
    from demiflow.collect.fetch_declaration import FetchDeclaration
    from demiflow.execution.seal.program_identity import describe
    source = LocalSource(str(tmp_path / 'first'))
    declaration = FetchDeclaration('request', 'result', FetchPolicy(local=source), 1)
    other = replace(declaration, policy=FetchPolicy(local=replace(source, root=str(tmp_path / 'second'))))
    bounds = SimpleNamespace(max_spill_bytes=1024**2)
    assert declaration.budget_projection(bounds)['declaration_digest'] != other.budget_projection(bounds)['declaration_digest']
    assert describe(declaration) != describe(other)
    assert not (tmp_path / 'first').exists() and not (tmp_path / 'second').exists()


def test_cancelled_local_stream_never_publishes_or_loses_staging_charge(tmp_path):
    ref, body = content(tmp_path / 'inputs', b'x' * 131072)
    checks = []
    def check_stop():
        checks.append(True)
        if len(checks) == 2:
            raise DataflowError('CANCELLED', 'original source stop')
    with store_fixture(tmp_path) as (run, store, port):
        chunks = iter_local_object(ref['uri'], ref['sha256'], root=tmp_path / 'inputs',
            max_bytes=len(body), chunk_bytes=16384, check_stop=check_stop)
        try:
            with pytest.raises(DataflowError, match='original source stop'):
                store.put(chunks, max_bytes=len(body), media_type='application/octet-stream')
        finally:
            chunks.close()
        assert len(checks) == 2 and consumed(run) == 0
        assert not list((store.root / store.store_id / 'staging').iterdir())
