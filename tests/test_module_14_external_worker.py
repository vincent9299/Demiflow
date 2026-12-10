"""Actual original work-bound reader, native query and typed material output."""
from dataclasses import asdict
import time

import pytest

from demiflow import data
from demiflow.objects import LocalObjectStore
from demiflow.execution.contracts.dataflow import ExternalContent, thaw_json
from demiflow.execution.storage.streams import materialize_row
from test_module_14_runtime_fixture import prepared
from test_module_15_external_challenge import external_reader


@pytest.mark.parametrize('worker_mode', ('thread', 'process'))
def test_actual_worker_authenticates_sealed_external_reader_before_material_output(tmp_path, worker_mode):
    root = tmp_path / 'external'
    body = b'original external worker material'
    reference = LocalObjectStore(root, store_id='external').put(body)
    dataset = data.from_items([{'ref': asdict(reference)}]).map(external_reader(root))
    # Keep all three physical workers inside the original RAM and scratch
    # grants, with finite metadata sized for these small documents.
    with prepared(tmp_path, dataset, limits={'max_control_bytes': 9 << 20, 'memory_bytes': 1 << 30,
            'checkpoint_rows': 1000, 'checkpoint_interval_ms': 60000},
            options={'max_active_workers': 3, 'default_partitions': 1, 'worker_mode': worker_mode}) as ex:
        ex.start()
        records = ()
        deadline = time.monotonic() + 15
        while not records and time.monotonic() < deadline:
            ex.pump(deadline_ms=10)
            records = ex._terminal.read(max_records=1,
                deadline_ms=max(1, min(1000, int((deadline - time.monotonic()) * 1000))))
        assert len(records) == 1
        record, = records
        try:
            value = materialize_row(record, store=ex._store, bounds=ex._bounds)
            assert value['body'] == body
            external, = (ref for ref in record.material_refs if type(ref) is ExternalContent)
            assert dict(external.object_ref) == asdict(reference)
            assert external.size_bytes == len(body) and external.retention == 'provider_persistent'
            binding = ex._action.context.journal.external_content_binding(external, bounds=ex._bounds)
            assert binding['proof']['host_id'] in {host.host_id for host in ex.services.hosts}
            ex._terminal.mark_consumed(1)
        finally:
            # A consumption receipt does not release the returned native row
            # views. End their actual lifetime before transport/worker close.
            del record, records


@pytest.mark.parametrize('fault', ('declaration', 'occurrence', 'work', 'epoch'))
def test_real_worker_rejects_changed_external_binding_before_business_read(tmp_path, monkeypatch, fault):
    from dataclasses import replace
    from demiflow.execution.storage import owned_content
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    import demiflow.objects
    root = tmp_path / 'external'
    reference = LocalObjectStore(root, store_id='external').put(b'not readable through a changed binding')
    dataset = data.from_items([{'ref': asdict(reference)}]).map(external_reader(root))
    original = owned_content.bind_external_content
    entered = []
    def changed(store, *, spec, services, occurrence):
        entered.append((services.work.work_id, services.assignment_epoch))
        if fault == 'declaration':
            spec = replace(spec, configuration={**thaw_json(spec.configuration), 'material_output': False})
        elif fault == 'occurrence':
            occurrence = 'f' * 64
        else:
            from types import SimpleNamespace
            if fault == 'work':
                services = SimpleNamespace(work=None)
            else:
                services = SimpleNamespace(work=services.work, assignment=services.assignment,
                                           assignment_epoch=0)
        return original(store, spec=spec, services=services, occurrence=occurrence)
    monkeypatch.setattr(owned_content, 'bind_external_content', changed)
    monkeypatch.setattr(demiflow.objects, '_read_bound_local_object',
                        lambda *a, **kw: pytest.fail('Changed original binding reached business content read'))
    with prepared(tmp_path, dataset, limits={'max_control_bytes': 9 << 20, 'memory_bytes': 1 << 30,
            'checkpoint_rows': 1000, 'checkpoint_interval_ms': 60000},
            options={'max_active_workers': 3, 'default_partitions': 1, 'worker_mode': 'thread'}) as ex:
        with pytest.raises(DataflowError, match='original work occurrence|exact sealed provider declaration|original admitted work'):
            ex.start()
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                ex.pump(deadline_ms=10)
            pytest.fail('Changed original binding was not rejected')
        assert entered and all(work and epoch > 0 for work, epoch in entered)
