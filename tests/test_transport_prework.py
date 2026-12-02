"""Restricted transport proof precedes user construction on the original Worker."""
from pathlib import Path
import time
from types import SimpleNamespace as NS

import pytest

from demiflow import data
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.transport import TransportEndpoint
from demiflow.execution.pipeline.local_kernel import local_execution


class ConstructionProbe:
    def __init__(self, path):
        Path(path).write_text('constructed')

    def __call__(self, row):
        return row


@pytest.mark.parametrize('mode', ['thread', 'process'])
def test_failed_physical_probe_never_constructs_or_dispatches_user_work(tmp_path, monkeypatch, mode):
    path = tmp_path / 'business-construction'
    observed = []
    def failed_probe(execution, ready, *, deadline):
        assert ready and deadline > time.monotonic()
        for lease, _, _ in ready:
            endpoint = execution._endpoints[lease.allocation_id]
            assert endpoint._activated and endpoint._work_binding is None
        assert not path.exists()
        observed.append(True)
        raise DataflowError('RESOURCE_INFEASIBLE', 'original physical pair probe failed')
    monkeypatch.setattr(DataflowExecution, '_probe_restricted_transports', failed_probe)
    with pytest.raises(DataflowError, match='original physical pair probe failed'):
        with local_execution(worker_mode=mode, workers=2, partitions=1):
            dataset = data.from_items([{'v': 1}]).map(ConstructionProbe, fn_constructor_args=[str(path)])
            dataset.take(1)
    assert observed == [True] and not path.exists()


@pytest.mark.parametrize('shared', [True, False])
def test_restricted_probe_uses_each_original_actual_pair_without_work_ids(shared):
    spec = NS(transport_requirement='same_host_shared')
    observed = []
    class Endpoint:
        def __init__(self, key, *, producer):
            self._assignment = NS(inputs=() if producer else (spec,), outputs=(spec,) if producer else ())
            self.identity = TransportEndpoint(key, None, 'boot-' + key, 'host', 'process-' + key,
                'domain', ('shm', 'tcp'), ('buffer_views',))
        def transport_endpoint(self, *, deadline_ms):
            assert deadline_ms > 0
            return self.identity
        def bind_transport_reader(self, destination, *, reader_endpoint, deadline_ms):
            assert destination is reader_endpoint.identity and deadline_ms > 0
            observed.append((self.identity, destination))
            return shared
    execution = DataflowExecution.__new__(DataflowExecution)
    execution._physical = NS(exchanges=(spec,))
    execution._endpoints = {key: Endpoint(key, producer=key == 'a') for key in ('a', 'b')}
    ready = [(NS(allocation_id=key), None, None) for key in ('a', 'b')]
    if shared:
        execution._probe_restricted_transports(ready, deadline=time.monotonic() + 1)
    else:
        with pytest.raises(DataflowError, match='Actual transport pair'):
            execution._probe_restricted_transports(ready, deadline=time.monotonic() + 1)
    assert len(observed) == 1
