"""Real Pipeline launch, exact deployment authorization and pure request decoding."""
from dataclasses import replace
import io
import json
import os
from pathlib import Path
import shlex
import sys
from types import SimpleNamespace

import pytest

from demiflow.execution.pipeline import driver
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from demiflow.execution.pipeline.package_loader import PipelineBundleRef
from demiflow.execution.hosts.pipeline_deployment import (
    PipelineWorkerDeployment, admitted_pipeline_worker, driver_worker_scope,
    inherited_worker_admission, pipeline_worker_binding, resolve_pipeline_worker,
    select_pipeline_worker, worker_admission_fd,
)
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, document
from demiflow.planning.policy import BUILT_IN_RULE_VERSION, parse_platform_planning_policy


def request(**changes):
    policy = parse_platform_planning_policy(None)
    values = dict(run_id='launch-1', bundle=PipelineBundleRef('/not-opened', 'sha256:' + 'a' * 64),
        bundle_root='/not-opened', submission_backend='local', platform_preflight_imports=('json',),
        planning_policy=policy.to_dict(), planning_policy_digest=policy.digest,
        planning_rule_version=BUILT_IN_RULE_VERSION)
    return driver.PipelineDriverRequest(**{**values, **changes})


def test_complete_execution_roundtrip_is_pure_and_keeps_attempt_settings(tmp_path, monkeypatch):
    cfg = ExecutionConfig(workers=1, partitions=2, batch_rows=3, block_size=4,
        worker_mode='process', resource_root=tmp_path/'resources',
        diagnostics_root=tmp_path/'diagnostics', diagnostics=(('callback_timing', .5),),
        diagnostic_buffer_bytes=4096, exchange_shared_min_bytes=8192, node_groups={'g': 2})
    value = request(execution=cfg).to_dict()
    monkeypatch.setattr(Path, 'resolve', lambda *a, **k: pytest.fail('decoder inspected a host path'))
    monkeypatch.setattr(driver.importlib, 'import_module', lambda *a: pytest.fail('business import'))
    decoded = driver.PipelineDriverRequest.from_dict(json.loads(document(value)))
    assert decoded.to_dict() == value and decoded.execution == cfg
    assert decoded.execution.durable_value() == cfg.durable_value()
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize('key,value', [
    ('run_id', 1), ('run_id', 'é' * 129), ('bundle_root', 'a' * 4097),
    ('namespace', None), ('namespace', 'x'), ('bundle_namespace', 'bad-module'),
    ('platform_preflight_imports', ['json', 'json']), ('platform_preflight_imports', ['x.'*130+'x']),
    ('platform_preflight_imports', ['m'+str(i) for i in range(129)]),
    ('planning_policy_digest', 'f' * 63), ('planning_policy', None),
    ('submission_backend', True), ('worker_host_ref', 1), ('backend', 'ray'),
    ('schema_version', 'future'), ('execution', {}),
])
def test_request_fields_reject_without_import_allocation_or_coercion(key, value, tmp_path):
    raw = request().to_dict()
    raw[key] = value
    with pytest.raises((ValueError, TypeError, RecoveryContractError)):
        driver.PipelineDriverRequest.from_dict(raw)
    assert list(tmp_path.iterdir()) == []


def test_full_request_limit_nonfinite_and_execution_reference_conflict():
    raw = request().to_dict()
    raw['padding'] = 'a' * 65536
    with pytest.raises(RecoveryContractError, match='budget'):
        driver.PipelineDriverRequest.from_dict(raw)
    raw = request().to_dict()
    raw['execution']['diagnostics'] = [['callback_timing', float('nan')]]
    with pytest.raises(RecoveryContractError, match='Nonfinite'):
        driver.PipelineDriverRequest.from_dict(raw)
    with pytest.raises(ValueError, match='conflicts'):
        request(worker_host_ref='one', execution=ExecutionConfig(worker_host_ref='two'))
    cfg = request(worker_host_ref='one').execution
    assert cfg.worker_host_ref == 'one'
    assert request(execution=cfg).worker_host_ref == 'one'


def legacy(backend):
    raw = request(submission_backend=backend, namespace='jobs' if backend == 'ray' else '').to_dict()
    for name in ('execution', 'worker_host_ref', 'submission_backend'):
        del raw[name]
    return dict(raw, schema_version='demiflow_pipeline_driver_v9', backend=backend)


def test_v9_translation_keeps_original_worker_intent_and_cannot_be_resubmitted():
    local = driver.PipelineDriverRequest.from_dict(legacy('local'))
    assert admitted_pipeline_worker(local).provider == 'local'
    ray = driver.PipelineDriverRequest.from_dict(legacy('ray'))
    with pytest.raises(DataflowError, match='original admitted'):
        admitted_pipeline_worker(ray)
    installed = PipelineWorkerDeployment('core-v1', 'v1', 'ray_core', namespace='workers')
    with pipeline_worker_binding(installed):
        assert admitted_pipeline_worker(ray) == installed
        with pytest.raises(DataflowError):
            admitted_pipeline_worker(local)
    with pytest.raises(ValueError, match='once'):
        ray.to_dict()
    with pytest.raises(ValueError):
        driver.PipelineDriverRequest.from_dict(dict(legacy('ray'), submission_backend='local'))


@pytest.mark.parametrize('raw', [b'{', b' ' * 65537, b'{"schema_version":"future"}'], ids=['invalid-json','oversized','unknown-version'])
def test_main_read_and_decode_failures_use_one_error_boundary(raw, tmp_path, monkeypatch, capsys):
    path = tmp_path/'input.json'; path.write_bytes(raw)
    monkeypatch.setattr(driver, 'execute_driver', lambda *a: pytest.fail('executed invalid request'))
    assert driver.main(['--request', str(path)]) == 1
    error = json.loads(capsys.readouterr().err.splitlines()[-1])
    assert error['type'] and sorted(p.name for p in tmp_path.iterdir()) == ['input.json']


def test_stdin_read_is_bounded_and_base_exception_is_not_converted(monkeypatch):
    class Input:
        def read(self, amount):
            assert amount == 65537
            return document(request().to_dict())
    monkeypatch.setattr(sys, 'stdin', Input())
    monkeypatch.setattr(driver, 'execute_driver', lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))
    with pytest.raises(KeyboardInterrupt):
        driver.main([])


def test_admission_fd_is_exact_sealed_closed_and_not_in_request(tmp_path):
    binding = PipelineWorkerDeployment('core-v1', 'v7', 'ray_core', namespace='workers')
    raw = request(worker_host_ref='core-v1').to_dict()
    assert raw['namespace'] == '' and 'binding' not in raw
    with worker_admission_fd(raw, binding) as parent_fd:
        child_fd = os.dup(parent_fd)
        with inherited_worker_admission(child_fd, raw):
            assert resolve_pipeline_worker('core-v1') == binding
            with pytest.raises(OSError): os.fstat(child_fd)
        assert os.fstat(parent_fd)
    with pytest.raises(OSError): os.fstat(parent_fd)
    with worker_admission_fd(raw, binding) as parent_fd:
        child_fd = os.dup(parent_fd)
        with pytest.raises(ValueError, match='does not match'):
            with inherited_worker_admission(child_fd, dict(raw, run_id='another')):
                pytest.fail('foreign request admitted')
        with pytest.raises(OSError): os.fstat(child_fd)
    path = tmp_path/'unsealed'; path.write_text('{}')
    fd = os.open(path, os.O_RDONLY)
    with pytest.raises((ValueError, OSError)):
        with inherited_worker_admission(fd, raw): pytest.fail('unsealed admitted')
    with pytest.raises(OSError): os.fstat(fd)


def test_new_submission_backend_never_selects_workers_and_unknown_ref_precedes_bundle(monkeypatch):
    assert admitted_pipeline_worker(request(submission_backend='ray')).provider == 'local'
    monkeypatch.setattr(PipelineBundleRef, 'verify', lambda *_: pytest.fail('unknown deployment reached bundle'))
    with pytest.raises(DataflowError, match='no admitted'):
        driver.execute_driver(request(worker_host_ref='uninstalled'))
    installed = PipelineWorkerDeployment('core-v1', 'v1', 'ray_core', namespace='workers')
    with pipeline_worker_binding(installed):
        assert admitted_pipeline_worker(request(worker_host_ref='core-v1')).provider == 'ray_core'
        with pytest.raises(DataflowError):
            admitted_pipeline_worker(request())


def test_explicit_ray_core_uses_only_its_binding_and_missing_optional_is_early(monkeypatch):
    binding = PipelineWorkerDeployment('core-v1', 'v1', 'ray_core', namespace='workers')
    monkeypatch.setitem(sys.modules, 'ray', None)
    with pipeline_worker_binding(binding), pytest.raises(DataflowError, match='UNSUPPORTED_CAPABILITY.*Ray Core'):
        with driver_worker_scope(request(worker_host_ref='core-v1')):
            pytest.fail('missing carrier admitted')


def make_bundle(tmp_path, evidence, *, expected_provider='local', affinity=None):
    root = tmp_path/'bundle'; (root/'pipeline').mkdir(parents=True)
    (root/'pipeline/__init__.py').write_text('')
    body = '''from demiflow.pipeline import PipelineProgram
from demiflow.execution.pipeline.run_context import current_run
from demiflow.lance import LanceWriteSpec
from demiflow.execution.seal.sealed_plans import load_execution_plan
from pathlib import Path
import json
import os
import sys

class Main(PipelineProgram):
    execution = EXECUTION
    def run(self, ctx):
        run = current_run()
        rows = ctx.data.range(4).map(lambda row: {'id': row['id']+3, 'pid': os.getpid()}).take_all(max_rows=4, max_bytes=65536)
        result = ctx.data.range(2).write(LanceWriteSpec(TARGET, mode='create'), mode='create').run()
        assert result.run_ref == run.ref and result.committed_output_rows == 2
        plans = [load_execution_plan(run.directory, action)['physical'].policy.provider for action in ('action-1', 'action-2')]
        assert plans == [PROVIDER, PROVIDER]
        assert all(row['pid'] != os.getpid() for row in rows)
        if PROVIDER != 'ray_core':
            assert 'ray' not in sys.modules
        facts = {'rows': rows, 'driver_pid': os.getpid(), 'run_id': run.ref.run_id, 'directory': str(run.directory),
                 'providers': plans, 'configuration': run.execution.deployment_value(),
                 'resource_root': str(ctx.data._executor.resource_root),
                 'entry': run.entry_identity, 'committed': result.committed_output_rows,
                 'ack': [[x['status'] for x in run.journal.execution_commits(action)] for action in ('action-1','action-2')]}
        Path(EVIDENCE).write_text(json.dumps(facts))
'''
    for old,new in {'EXECUTION':repr({'mode':'native','backend':affinity} if affinity else {'mode':'portable'}),
                    'TARGET':repr(str(tmp_path/'out.lance')), 'PROVIDER':repr(expected_provider),
                    'EVIDENCE':repr(str(evidence))}.items():
        body=body.replace(old,new)
    (root/'pipeline/main.py').write_text(body)
    return PipelineBundleRef.load(root)


def local_environment(tmp_path, monkeypatch, *, native=False):
    from demiflow.execution.hosts import python_environment
    from test_runtime_v3_native_deployment import _managed_host
    base = Path(__file__).resolve().parents[1]
    bootstrap = tmp_path/'platform_bootstrap.py'
    # Isolate only interpreter preparation and the SSH transport for the local
    # simulation. Request/FD/bootstrap/RunContext/sessions/Worker/ACK are real.
    native_setup = ''
    deployments = ()
    if native:
        deployment, _, _ = _managed_host(tmp_path)
        deployments = (PipelineWorkerDeployment(deployment.reference, 'v1', 'native_remote', native=deployment),)
        native_setup = f'''from test_runtime_v3_native_deployment import _managed_host
from demiflow.execution.hosts import remote_session
_, remote_session._start_transport, _ = _managed_host(Path({str(tmp_path)!r}))
'''
    bootstrap.write_text(f'''import os, sys, runpy
from pathlib import Path
sys.path[:0] = [{str(base)!r}, {str(base/'tests')!r}]
os.environ['PYTHONPATH'] = {str(base)!r}
os.environ['DEMIFLOW_RESOURCE_ROOT'] = {str(tmp_path/'capacity')!r}
os.environ['OPENBLAS_NUM_THREADS'] = '1'
os.environ['OMP_NUM_THREADS'] = '1'
{native_setup}
assert sys.argv[1:3] == ['-m', 'demiflow.execution.pipeline.driver']
sys.argv = [sys.argv[2], *sys.argv[3:]]
runpy.run_module('demiflow.execution.pipeline.driver', run_name='__main__')
''')
    interpreter = tmp_path/'platform-python'
    interpreter.write_text('#!/bin/sh\nexec '+shlex.quote(sys.executable)+' -B '+shlex.quote(str(bootstrap))+' "$@"\n')
    interpreter.chmod(0o700)
    monkeypatch.setattr(python_environment, 'prepare_local_environment', lambda *a, **k: interpreter)
    requirements=tmp_path/'requirements.txt'; requirements.write_text('pyarrow==25.0.1\n')
    environment=SimpleNamespace(runtime=SimpleNamespace(platform_preflight_imports=('json',)),
        planning_policy=parse_platform_planning_policy(None), platform_requirements=requirements,
        candidate_wheelhouse=None, dependency_setup_timeout_seconds=60, worker_deployments=deployments,
        default_worker_host_ref=deployments[0].reference if deployments else None, execution=None)
    return environment


@pytest.mark.parametrize('native', [False, True])
def test_local_submission_runs_current_sdk_and_ack_with_independent_worker_deployment(tmp_path, monkeypatch, native):
    from demiflow.execution.hosts import backend_for
    from demiflow.execution.contracts import PipelineRunRequest
    from demiflow.execution.contracts.target import PipelineExecutionTarget
    evidence = tmp_path/'evidence.json'
    bundle=make_bundle(tmp_path, evidence, expected_provider='native_remote' if native else 'local')
    environment=local_environment(tmp_path, monkeypatch, native=native)
    (tmp_path/'declared-resources').mkdir()
    cfg=ExecutionConfig(workers=1, partitions=1, worker_mode='process', batch_rows=1, memory_bytes=256 << 20,
                        node_groups={'shared': 1}, exchange_shared_min_bytes=8192, resource_root=tmp_path/'declared-resources')
    target = PipelineExecutionTarget('local', 180)
    result=backend_for(bundle, environment, target).run(
        PipelineRunRequest('public-launch', bundle, target), execution=cfg)
    assert result.status=='SUCCEEDED' and result.backend_type=='local'
    facts=json.loads(evidence.read_text())
    assert [x['id'] for x in facts['rows']]==[3,4,5,6] and facts['committed']==2
    assert all(status=='acked' for group in facts['ack'] for status in group)
    assert all(group for group in facts['ack'])
    assert facts['entry']['submission_backend']=='local'
    assert facts['configuration']['node_groups']=={'shared':1}
    assert facts['configuration']['exchange_shared_min_bytes']==8192
    assert facts['resource_root']==str(tmp_path/'declared-resources')
    if native:
        assert facts['configuration']['worker_host_ref']==environment.default_worker_host_ref
        assert Path(facts['directory']).is_relative_to(tmp_path/'shared')
    import lance
    assert lance.dataset(str(tmp_path/'out.lance')).count_rows()==2


def test_ray_submission_rejects_uninstalled_remote_binding_before_job_or_directory(tmp_path, monkeypatch):
    from demiflow.execution.hosts.ray import RayPipelineBackend
    from demiflow.execution.contracts import PipelineRunRequest
    from demiflow.execution.contracts.target import PipelineExecutionTarget
    bundle=make_bundle(tmp_path, tmp_path/'evidence.json')
    environment=local_environment(tmp_path, monkeypatch)
    installed=PipelineWorkerDeployment('core-v1', 'v1', 'ray_core')
    environment.worker_deployments=(installed,)
    target=PipelineExecutionTarget('ray',60,'http://localhost:8265','jobs')
    backend=RayPipelineBackend(job_api_address=target.job_api_address,namespace='jobs',execution_environment=environment)
    with pytest.raises(DataflowError, match='deployment-side'):
        backend.run(PipelineRunRequest('launch',bundle,target),execution=ExecutionConfig(worker_host_ref='core-v1'))
    assert not (tmp_path/'evidence.json').exists()


def test_ray_bundle_constructor_carries_complete_config_and_does_not_infer_worker(tmp_path):
    from demiflow.execution.hosts.ray import _prepare_bundle
    from demiflow.execution.contracts import PipelineRunRequest
    from demiflow.execution.contracts.target import PipelineExecutionTarget
    bundle = make_bundle(tmp_path, tmp_path/'evidence.json')
    target = PipelineExecutionTarget('ray', 60, 'http://localhost:8265', 'jobs')
    submission = PipelineRunRequest('launch', bundle, target)
    cfg = ExecutionConfig(workers=1, partitions=2, node_groups={'g': 1},
                          diagnostics=(('callback_timing', 0.5),), diagnostic_buffer_bytes=4096)
    (tmp_path/'package').mkdir()
    packaged = _prepare_bundle(submission, tmp_path/'package', 'jobs', ('json',),
                               parse_platform_planning_policy(None), execution=cfg)
    assert packaged.submission_backend == 'ray' and packaged.worker_host_ref is None
    assert packaged.execution == cfg and packaged.namespace == 'jobs'
    assert driver.PipelineDriverRequest.from_dict(packaged.to_dict()) == packaged
    assert (tmp_path/'package'/packaged.bundle_root/'pipeline/main.py').is_file()
    bad = tmp_path/'must-not-create'
    with pytest.raises(DataflowError):
        _prepare_bundle(submission, bad, 'jobs', ('json',), parse_platform_planning_policy(None),
                        execution=ExecutionConfig(worker_host_ref='unknown'))
    assert not bad.exists()


def test_current_platform_artifact_and_trusted_config_reach_default_worker_selection(tmp_path):
    import zipfile
    from demiflow.config import parse_demiflow_config
    base=Path(__file__).resolve().parents[1]
    wheel=tmp_path/'demiflow-1.0.0-py3-none-any.whl'
    with zipfile.ZipFile(wheel, 'w') as archive:
        for name in ('demiflow/execution/pipeline/driver.py','demiflow/execution/contracts/pipeline.py'):
            archive.write(base/name,name)
        archive.writestr('demiflow-1.0.0.dist-info/METADATA','Metadata-Version: 2.1\nName: demiflow\nVersion: 1.0.0\n')
    (tmp_path/'requirements.txt').write_text('pyarrow==25.0.1\n')
    cfg=ExecutionConfig(workers=1, partitions=2, node_groups={'group':1})
    binding=PipelineWorkerDeployment('selected-v1','v1','ray_core',namespace='worker-space')
    raw=dict(schema_version='demiflow_config_v6',planning={},
        execution=dict(runtime_wheel=wheel.name,platform_requirements='requirements.txt',
            platform_preflight_imports=['json'],platform_wheels=dict(directory=None,packages=[]),
            candidate_wheelhouse='candidate',local_environment_cache='cache',dependency_setup_timeout_seconds=60,
            job_defaults=cfg.deployment_value()),
        connections=dict(ray_job=dict(enabled=False),worker_hosts=dict(default=binding.reference,
                                                                      deployments=[binding.to_dict()])))
    environment=parse_demiflow_config(raw,component_path=tmp_path/'trusted.yaml')
    installed, actual=select_pipeline_worker(environment)
    assert installed == binding and actual.worker_host_ref == binding.reference
    assert actual.node_groups == cfg.node_groups
    assert environment.runtime.distribution=='demiflow' and not environment.ray_job_enabled
    old=json.loads(json.dumps(raw));old['schema_version']='demiflow_config_v5'
    del old['execution']['job_defaults'];del old['connections']['worker_hosts']
    local=select_pipeline_worker(parse_demiflow_config(old,component_path=tmp_path/'trusted.yaml'))
    assert local[0].provider == 'local' and local[1].worker_host_ref is None
    raw['connections']['worker_hosts']['default']='unknown'
    with pytest.raises(ValueError,match='Unknown'):
        parse_demiflow_config(raw,component_path=tmp_path/'trusted.yaml')


def test_unknown_installed_reference_and_native_affinity_fail_before_launch(tmp_path, monkeypatch):
    from demiflow.execution.hosts.local import LocalPipelineBackend
    from demiflow.execution.contracts import PipelineRunRequest
    from demiflow.execution.contracts.target import PipelineExecutionTarget
    environment=local_environment(tmp_path,monkeypatch)
    bundle=make_bundle(tmp_path,tmp_path/'business.json',affinity='ray')
    with pytest.raises(ValueError,match='affinity'):
        LocalPipelineBackend(environment).run(PipelineRunRequest('launch',bundle,PipelineExecutionTarget('local',60)))
    with pytest.raises(DataflowError,match='not installed'):
        LocalPipelineBackend(environment).run(PipelineRunRequest('launch',bundle,PipelineExecutionTarget('local',60)),
            execution=ExecutionConfig(worker_host_ref='unknown'))
    assert not (tmp_path/'business.json').exists()


def test_actual_ray_core_binding_uses_common_worker_and_original_ack(tmp_path):
    ray=pytest.importorskip('ray')
    import tempfile
    from demiflow.execution.hosts.pipeline_deployment import pipeline_worker_binding
    if ray.is_initialized():
        pytest.skip('This test owns a fresh isolated Ray cluster only')
    bundle=make_bundle(tmp_path,tmp_path/'evidence.json',expected_provider='ray_core')
    policy=parse_platform_planning_policy(None)
    binding=PipelineWorkerDeployment('ray-test-v1','v1','ray_core',namespace='workers')
    cfg=ExecutionConfig(worker_host_ref=binding.reference,workers=1,partitions=1,batch_rows=1,
                        worker_mode='process',memory_bytes=256 << 20)
    submitted=driver.PipelineDriverRequest(run_id='local-ray-worker',bundle=bundle,bundle_root=bundle.root,
        submission_backend='local',platform_preflight_imports=('json',),planning_policy=policy.to_dict(),
        planning_policy_digest=policy.digest,planning_rule_version=BUILT_IN_RULE_VERSION,execution=cfg)
    with tempfile.TemporaryDirectory(prefix='df-pipe-ray-') as ray_root:
        try:
            ray.init(address=None,namespace='workers',num_cpus=2,include_dashboard=False,
                     object_store_memory=80 << 20,_memory=768 << 20,_temp_dir=ray_root)
            with pipeline_worker_binding(binding):
                driver.execute_driver(submitted)
            facts=json.loads((tmp_path/'evidence.json').read_text())
            assert facts['providers']==['ray_core','ray_core'] and facts['committed']==2
            assert all(x=='acked' for group in facts['ack'] for x in group)
            assert ray.is_initialized()  # Driver borrowed, never closed our connection.
        finally:
            ray.shutdown()
