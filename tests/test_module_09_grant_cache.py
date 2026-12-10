"""The physical journal caches only its original validated grant document."""
import json
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.worker.runtime import WorkerJournalClient
from test_runtime_v3_b import worker_env


def _client(item, document):
    reads = []
    def read(ref, *, max_bytes):
        assert ref == item.assignment.lease.grant_ref
        assert max_bytes == item.assignment.bounds.max_control_bytes
        reads.append(ref)
        yield json.dumps(document).encode()
    def request(*args, **kwargs):
        pytest.fail('a rejected grant reached the authenticated request port')
    root = WorkerJournalClient(transport=SimpleNamespace(store=SimpleNamespace(read=read), request=request),
        lease=item.assignment.lease, bounds=item.assignment.bounds,
        action_id=item.assignment.action_id, assignment=item.assignment)
    return root, reads


def test_foreign_or_malformed_grant_is_not_cached_or_used_for_a_request(tmp_path):
    with worker_env(tmp_path) as env:
        item = env.make(load=False)
        source = item.services.journal._grant()
        assert item.services.journal._grant_assignment is item.assignment
        for field, value in (
                ('run_id', 'foreign-run'), ('attempt', True), ('fence', 'foreign-fence'),
                ('allocation_id', 'foreign-allocation'), ('boot_id', 'foreign-boot'),
                ('scope_id', 'foreign-scope'), ('controller_epoch', True),
                ('action_id', 'foreign-action'), ('plan_id', 'a'*64),
                ('plan_revision', True), ('stage_id', 'foreign-stage'),
                ('partition_ids', ['foreign-partition']), ('grant_id', None)):
            root, reads = _client(item, {**source, field: value})
            with pytest.raises(DataflowError) as caught:
                root.check_grant()
            assert caught.value.code in ('FENCED', 'INVALID_CONTRACT'), field
            assert root._grant_doc is None and root._pending == {}, field
            assert len(reads) == 1


def test_all_work_views_use_one_validated_root_cache_and_same_renewed_lease(tmp_path):
    with worker_env(tmp_path) as env:
        item = env.make(load=False)
        source = item.services.journal._grant()
        root, reads = _client(item, source)
        work = item.execution._initial_work(item.stage, item.assignment.lease.partition_ids[0])
        view = root.bind_work(work, assignment_epoch=1)
        with ThreadPoolExecutor(4) as pool:
            documents = list(pool.map(lambda _: view._grant(), range(8)))
        assert len(reads) == 1 and all(doc is root._grant() for doc in documents)
        assert '_grant_doc' not in view.__dict__ and '_grant_lock' not in view.__dict__
        lease = root._lease
        root.renew_lease({'schema': 'demiflow.worker_lease_renew.v1', 'kind': 'renew_lease',
            'operation_id': 'original-renewal', 'previous_expires_at_ms': lease.expires_at_ms, **{k: source[k] for k in ('run_id', 'attempt', 'fence')},
            'allocation_id': lease.allocation_id, 'boot_id': lease.boot_id,
            'expires_at_ms': lease.expires_at_ms+1000})
        assert view._lease is root._lease and view._lease.expires_at_ms == lease.expires_at_ms+1000
        assert view._grant() is documents[0] and len(reads) == 1
