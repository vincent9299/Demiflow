"""Original sealed payload requirements are admitted before a managed process starts."""
from dataclasses import replace
import hashlib
import json

import cloudpickle
import lance
import pyarrow as pa
import pytest

from demiflow import data
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import document
from demiflow.execution.hosts.capacity import local_capacity_domain
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.pipeline.training_deployment import TrainingDeployment
from demiflow.execution.seal.plan import PROGRAM_SCHEMA, PROGRAM_MEDIA, PAYLOAD_MEDIA, program_load_scratch_bytes
from demiflow.execution.contracts.dataflow_codec import artifact_reference_fields
from test_runtime_v3_artifact_accounting import store_fixture
from test_training_dataset_action import recipe
from test_training_domain import setup_request
from training_action_programs import answer_steps, managed_trainer
from training_capacity import managed_training_domain


def test_passive_payload_extent_uses_original_pin_without_loading_business(tmp_path, monkeypatch):
    import demiflow.execution.seal.business_sources as sources
    def forbidden(*args, **kwargs):
        pytest.fail('Passive requirement loaded business code')
    raw = b'x' * (3 << 20)
    with store_fixture(tmp_path) as (_, store, _):
        payload = store.put(iter((raw,)), max_bytes=len(raw), media_type=PAYLOAD_MEDIA)
        pin = {'original': 'code-pin'}
        # A sealed program manifest names its occurrence by the original sha256 identity.
        occurrence = hashlib.sha256(b'trainer').hexdigest()
        manifest = dict(schema=PROGRAM_SCHEMA, kind='callable', occurrence_id=occurrence,
                        code_identity=pin, payload_ref=artifact_reference_fields(payload))
        packed = document(manifest)
        ref = store.put(iter((packed,)), max_bytes=len(packed), media_type=PROGRAM_MEDIA)
        monkeypatch.setattr(cloudpickle, 'load', forbidden)
        monkeypatch.setattr(sources, 'mount_sources', forbidden)
        read = store.read
        def metadata_only(ref_arg, **kwargs):
            assert ref_arg == ref, 'Requirement read business payload'
            return read(ref_arg, **kwargs)
        monkeypatch.setattr(store, 'read', metadata_only)
        assert program_load_scratch_bytes(ref, expected_pin=pin, store=store, bounds=store._bounds) == len(raw)
        with pytest.raises(DataflowError, match='pin differs'):
            program_load_scratch_bytes(ref, expected_pin={'other': 'pin'}, store=store, bounds=store._bounds)


def _prepare(tmp_path, options=None):
    source = tmp_path / 'train.lance'
    lance.write_dataset(pa.table({'x': [1]}), str(source))
    _, binding = setup_request(tmp_path, managed=True)
    return source, replace(binding, provider_options={
        'cpu_millis': 100, 'memory_bytes': 16 << 20, **(options or {})})


def _run(tmp_path, source, binding, trainer=managed_trainer):
    with RunContext.start(tmp_path / 'run', training=TrainingDeployment('project', binding)):
        fitted = data.read_lance(str(source), version=1).fit(recipe=replace(recipe(), trainer=trainer))
        rows = answer_steps(data.from_items([{'x': 9}]), fitted.select(steps=[1, 3]))
        assert rows.count().take_all(max_rows=1, max_bytes=65536) == [{'count': 2}]


@pytest.mark.parametrize('failure', ['missing_domain', 'one_byte_domain', 'zero_request', 'one_byte_request'])
def test_missing_or_insufficient_capacity_rejects_before_ensure_and_trainer(tmp_path, monkeypatch, failure):
    from demiflow.resources.local import LocalResourceProvider
    def no_training_ensure(self, allocation_id, spec, **kwargs):
        if spec['request']['launch']['bootstrap_ref'] == 'training':
            pytest.fail('Rejected training grant reached ensure_present')
        return ensure(self, allocation_id, spec, **kwargs)
    ensure = LocalResourceProvider.ensure_present
    monkeypatch.setattr(LocalResourceProvider, 'ensure_present', no_training_ensure)
    options = {'scratch_bytes': 0 if failure == 'zero_request' else 1} if failure.endswith('request') else {}
    source, binding = _prepare(tmp_path, options)
    capacity = None if failure == 'missing_domain' else 1 if failure == 'one_byte_domain' else 2 << 20
    with local_capacity_domain(str(tmp_path / 'capacity'), scratch_bytes=capacity), pytest.raises(
            Exception, match='scratch|payload extent'):
        _run(tmp_path, source, binding)
    assert not list((tmp_path / 'run-driver-resources/units').glob('fit-*/*/identity.json'))
    assert not list((tmp_path / 'run/training').glob('*/ready.json'))
    assert not list((tmp_path / 'run/training').glob('*/error.json'))


def _large_trainer():
    payload = b'large original sealed program' * 100000
    def trainer(request, context):
        assert len(payload) == 2900000
        return managed_trainer(request, context)
    return trainer


def test_large_sealed_program_gets_exact_floor_and_original_physical_release(tmp_path):
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    from demiflow.execution.storage.objects import readonly_run_store
    from demiflow.execution.seal.plan import load_sealed_dataflow
    source, binding = _prepare(tmp_path)
    with managed_training_domain(tmp_path, scratch_bytes=4 << 20):
        _run(tmp_path, source, binding, _large_trainer())
    sealed_plan = load_execution_plan(tmp_path / 'run', 'action-1')
    physical, sealed = sealed_plan['physical'], sealed_plan['sealed']
    store = readonly_run_store(tmp_path / 'run', store_id=sealed.logical_ref.store_id, bounds=physical.bounds)
    try:
        graph, _, pins = load_sealed_dataflow(sealed, action_id='action-1', store=store, bounds=physical.bounds)
        job, = graph.jobs
        required = program_load_scratch_bytes(job.program_ref, expected_pin=pins['programs'][job.occurrence_id],
            store=store, bounds=physical.bounds)
    finally:
        store.close()
    envelope, = (tmp_path / 'run-driver-resources/units').glob('fit-*/*/envelope.json')
    grant = json.loads(envelope.read_bytes())
    assert grant['scratch_bytes'] == required > 2 << 20
    assert grant['memory_bytes'] == 16 << 20 and grant['cpu_millis'] == 100
    proof = json.loads((envelope.parent / 'cleanup.json').read_bytes())
    assert all(proof[key] for key in ('birth_identity_gone', 'unit_stopped', 'descendants_empty'))
    assert not list((tmp_path / 'run-driver-resources').rglob('payload-scratch/*.json'))
