"""Opt-in E1 composition on one explicitly authorised, idle physical GPU.

The tiny local model is a deterministic CUDA tensor computation. This proves
the original Dataset/service/resource path, not model quality or throughput.
"""
import json
import os
from pathlib import Path
import threading
import time

import pytest

from demiflow import data
from demiflow.execution.action_driver.dataflow import DataflowExecution
from demiflow.execution.contracts.dataflow_codec import _thaw_json
from demiflow.execution.hosts.devices import device_pool
from demiflow.execution.hosts.managed_devices import physical_devices
from demiflow.execution.pipeline.run_context import ExecutionConfig, RunContext
from demiflow.lance.model import LanceWriteSpec
from runtime_v3_managed_http_scenarios import managed_fixture, events, _SERVER
from test_runtime_v3_physical_gpu import physical_gpu, _idle_physical_gpu, _smi
from test_runtime_v3_managed_service_gpu import _released


_CUDA_WORK = '''
        vectors=[]
        for text in body['input']:
            feature=json.loads(text)
            record('gpu_begin', n=feature['n'], monotonic_ns=time.monotonic_ns())
            first_gpu_work=not ledger.with_suffix('.gpu-started').exists()
            ledger.with_suffix('.gpu-started').touch()
            before=torch.cuda.Event(enable_timing=True)
            after=torch.cuda.Event(enable_timing=True)
            before.record()
            vector=torch.tensor(feature['rgb'],device='cuda')*weights
            # The first real GPU request remains computing while the CPU gate
            # releases other media. Both intervals contain actual arithmetic.
            deadline=time.monotonic()+(.5 if first_gpu_work else .01)
            steps=0
            while time.monotonic()<deadline:
                torch.add(matrix,matrix,out=product)
                torch.cuda.synchronize()
                steps+=1
            after.record(); torch.cuda.synchronize()
            vectors.append(vector.cpu().tolist())
            record('gpu_end', n=feature['n'], monotonic_ns=time.monotonic_ns(),
                   elapsed_ms=before.elapsed_time(after), steps=steps,
                   allocated_peak=torch.cuda.max_memory_allocated(),
                   reserved_peak=torch.cuda.max_memory_reserved())
'''


def _cpu_media(row, *, root, overlap):
    import hashlib
    import json
    import os
    from pathlib import Path
    import time
    import numpy as np
    from PIL import Image
    if os.environ.get('CUDA_VISIBLE_DEVICES') != '':
        raise RuntimeError('CPU media worker inherited a CUDA device')
    path = row['path']
    n = int(Path(path).stem)
    directory = Path(root)
    first = True
    if overlap:
        try:
            fd = os.open(directory / 'first-media', os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        except FileExistsError:
            first = False
        else:
            os.close(fd)
    if overlap and not first:
        deadline = time.monotonic() + 20
        while not (directory / 'service/events.gpu-started').exists():
            if time.monotonic() >= deadline:
                raise RuntimeError('E1 CPU/GPU overlap gate never reached actual GPU work')
            time.sleep(.01)
    started, cpu_start = time.monotonic_ns(), time.process_time_ns()
    with Image.open(path) as image:
        if image.size != (64, 64) or image.mode != 'RGB':
            raise RuntimeError('E1 fixed media shape differs before decoding')
        pixels = np.asarray(image)
    rgb = pixels.mean(axis=(0, 1)).tolist()
    payload = memoryview(pixels).cast('B')
    deadline = time.monotonic() + (.2 if overlap and not first else .01)
    turns = 0
    while time.monotonic() < deadline:
        digest = hashlib.sha256(payload).hexdigest()
        turns += 1
    observation = {'n': n, 'pid': os.getpid(), 'start_ns': started,
        'end_ns': time.monotonic_ns(), 'cpu_ns': time.process_time_ns()-cpu_start,
        'iterations': turns, 'sha256': digest}
    (directory / 'cpu' / f'{n}.json').write_text(json.dumps(observation))
    return {'n': n, 'text': json.dumps({'n': n, 'rgb': rgb})}


@pytest.fixture(scope='module')
def fixed_media(tmp_path_factory):
    from PIL import Image
    media = tmp_path_factory.mktemp('e1-fixed-media')
    paths = [media / f'{n:02d}.png' for n in range(16)]
    for n, path in enumerate(paths):
        Image.new('RGB', (64, 64), (n+1, n+2, n+3)).save(path)
    return tuple(str(path) for path in paths)


@pytest.mark.parametrize('mode,memory', [('overlap', 8*1024**3), ('serial', 2144*1024**2)])
def test_sixteen_media_eight_partitions_one_physical_model(
        tmp_path, monkeypatch, request, physical_gpu, fixed_media, mode, memory):
    import hashlib
    import lance
    import numpy as np
    import pyarrow as pa

    selected, _ = physical_gpu
    (tmp_path / 'cpu').mkdir()
    fixture = managed_fixture(tmp_path / 'service', monkeypatch, mode='cuda_e1', request=request)
    source = _SERVER.replace("        record('request')", "        record('request')\n"+_CUDA_WORK)
    source = source.replace("gpu_vector if mode.startswith('cuda') else [3,4,0]", 'vectors[i]')
    source = source.replace("    torch.cuda.synchronize()\nserver=", "    torch.cuda.synchronize()\n"
        "    weights=torch.tensor([1.,2.,3.],device='cuda')\n"
        "    matrix=torch.ones((256,256),device='cuda'); product=torch.empty_like(matrix)\nserver=")
    fixture['script'].write_text(source)
    fixture['service'].gpus = (next(i for i, item in enumerate(physical_devices())
                                  if item['uuid'] == selected['uuid']),)
    fixture['service'].startup_timeout_s = 30
    # The generic CPU HTTP fixture's 0.5 seconds can expire while CUDA's
    # interpreter teardown is still alive. Keep a finite GPU teardown window
    # inside the original five-second run cancellation grace.
    fixture['service'].shutdown_timeout_s = 3
    fixture['expected_uuid'] = selected['uuid']
    monkeypatch.setenv('CUDA_DEVICE_ORDER', 'PCI_BUS_ID')
    evidence = {'mode': mode, 'run_memory': memory, 'service_rss': 2*1024**3,
                'hardware_uuid': selected['uuid'], 'work_started': [], 'charged_samples': [],
                'service_shutdown_s': 3, 'confirmed_phases': [], 'media': [{'path': path,
                    'sha256': hashlib.sha256(Path(path).read_bytes()).hexdigest()}
                    for path in fixed_media]}
    prepare, handle = DataflowExecution.prepare, DataflowExecution._handle_event
    advance = DataflowExecution._advance_after_publication

    def save():
        (tmp_path / 'e1-proof.json').write_text(json.dumps(evidence, indent=2))

    def prepared(execution):
        result = prepare(execution)
        graph, physical = execution._graph, execution._physical
        kinds = {node.occurrence_id: node.kernel.kind for node in graph.nodes}
        evidence['plan'] = {'stages': [dict(id=stage.stage_id,
            kinds=[kinds[occ] for occ in stage.occurrences],
            partitions=list(stage.partitions), replicas=stage.replica_target,
            resident_bytes=stage.resident_bytes, profile=_thaw_json(stage.profile.requests))
            for stage in physical.stages],
            'source_splits': len(physical.splits),
            'control_reserved_bytes': physical.residency.control_reserved_bytes,
            'groups': [list(group) for group in physical.residency.simultaneous_groups],
            'exchanges': [dict(mode=edge.mode, producers=list(edge.producer_partitions),
                               consumers=list(edge.consumer_partitions)) for edge in physical.exchanges]}
        save()
        source_stages = [stage for stage in physical.stages if set(stage.occurrences) & set(graph.sources)]
        evidence['source_partitions'] = sum(len(stage.partitions) for stage in source_stages)
        cpu = next(stage.stage_id for stage in physical.stages
                   if any(kinds[occ] == 'MapOp' for occ in stage.occurrences))
        gpu = next(stage.stage_id for stage in physical.stages
                   if any(kinds[occ] == 'embedding' for occ in stage.occurrences))
        same_group = any(cpu in group and gpu in group
                         for group in physical.residency.simultaneous_groups)
        assert same_group == (mode == 'overlap'), evidence['plan']
        return result

    def observed(execution, event):
        result = handle(execution, event)
        if event.kind == 'work_started':
            assert len(evidence['work_started']) < 80
            evidence['work_started'].append(dict(event.payload, work_id=event.work_id,
                allocation_id=event.allocation_id, boot_id=event.boot_id,
                stage_id=execution._scheduler._lease_stage[event.allocation_id]))
            snapshot = device_pool('local').snapshot()
            if snapshot['active']:
                evidence['charged_samples'].append({'devices': snapshot,
                    'scheduler_resident': execution._scheduler._resident_used,
                    'original_limit': execution._bounds.max_resident_bytes})
            save()
        return result

    def advanced(execution, image):
        residency = execution._checkpoint.residency
        assert len(evidence['confirmed_phases']) < 32
        evidence['confirmed_phases'].append({'commit_id': image.commit_id,
            'phase_complete': residency['phase_complete'],
            'active_stages': list(residency['active_stages']),
            'final': image.cut.final})
        save()
        return advance(execution, image)

    monkeypatch.setattr(DataflowExecution, 'prepare', prepared)
    monkeypatch.setattr(DataflowExecution, '_handle_event', observed)
    monkeypatch.setattr(DataflowExecution, '_advance_after_publication', advanced)
    stop = threading.Event()
    monitor_errors = []

    def monitor():
        try:
            deadline = time.monotonic() + 90
            while time.monotonic() < deadline and not stop.wait(.05):
                history = events(fixture)
                if any(row['event'] == 'gpu_begin' for row in history):
                    process = next(row for row in history if row['event'] == 'start')
                    nvml = _smi('pid,gpu_uuid,used_gpu_memory', 'compute-apps')
                    assert any(line.split(',')[0].strip() == str(process['pid']) and
                               line.split(',')[1].strip() == selected['uuid']
                               for line in nvml.splitlines()), nvml
                    evidence['active_cuda_process'] = {'pid': process['pid'], 'nvml': nvml,
                                                       'devices': device_pool('local').snapshot()}
                    active, = evidence['active_cuda_process']['devices']['active']
                    assert [item['device_id'] for item in active['devices']] == [selected['uuid']]
                    allocation = Path(os.environ['DEMIFLOW_RESOURCE_ROOT']) / 'capacity/allocations' / (
                        active['allocation_id'] + '.json')
                    original = json.loads(allocation.read_text())
                    assert original['state'] != 'RELEASED'
                    assert original['effective']['memory_bytes'] >= evidence['service_rss']
                    evidence['active_cuda_process']['original_memory_allocation'] = original
                    return
        except BaseException as exc:
            monitor_errors.append(repr(exc))

    monitor_thread = threading.Thread(target=monitor, daemon=True)
    monitor_thread.start()
    failure = None
    try:
        _idle_physical_gpu()  # Recheck immediately before original admission.
        with RunContext.start(tmp_path / 'run', limits={
                'memory_bytes': memory, 'max_rss_bytes': 2*1024**3,
                'max_row_bytes': 65536, 'max_batch_bytes': 65536,
                'timeout_s': 90, 'cancel_grace_s': 5,
                'checkpoint_interval_ms': 60000, 'max_requests': 16},
                execution=ExecutionConfig(workers=20, partitions=8, batch_rows=1, block_size=1,
                    worker_mode='process', memory_bytes=memory,
                    native_resources={'max_rss_bytes': 2*1024**3})) as run:
            # The original RunContext configuration fixes eight logical split
            # cursors over the same sixteen immutable media paths in both runs.
            dataset = data.from_items([{'path': path} for path in fixed_media]).map(
                _cpu_media, fn_kwargs={'root': str(tmp_path), 'overlap': mode == 'overlap'},
                backend_options={'ray': {'worker_resources': {'memory_bytes': 96*1024**2}}})
            dataset = dataset.map_embeddings(model=fixture['model'], inputs={'text': 'text'},
                batch_size=1, concurrency=1, max_requests=16, service=fixture['service'],
                options={'timeout_s': 30, 'max_response_bytes': 65536})
            target = tmp_path / 'output.lance'
            dataset.select_columns(['n', 'embedding']).write(LanceWriteSpec(str(target), mode='create',
                schema=pa.schema([('n', pa.int64()), ('embedding', pa.list_(pa.float32(), 3))])),
                mode='create').run()
            assert run.journal.execution_commits('action-1')[-1]['status'] == 'acked'
            actual = sorted(lance.dataset(str(target)).to_table().to_pylist(), key=lambda row: row['n'])
            assert [row['n'] for row in actual] == list(range(16))
            for row in actual:
                n = row['n']
                vector = np.array([n+1, 2*(n+2), 3*(n+3)], dtype=np.float32)
                np.testing.assert_allclose(row['embedding'], vector/np.linalg.norm(vector), rtol=1e-6)
            evidence['output'] = actual
        history = events(fixture)
        evidence['service_events'] = history
        evidence['cpu_work'] = [json.loads(path.read_text()) for path in sorted((tmp_path/'cpu').glob('*.json'))]
        begins = {row['n']: row for row in history if row['event'] == 'gpu_begin'}
        ends = {row['n']: row for row in history if row['event'] == 'gpu_end'}
        assert set(begins) == set(ends) == set(range(16))
        assert all(row['steps'] > 0 and row['elapsed_ms'] > 0 and
                   0 < row['allocated_peak'] < 8*1024**2 and row['reserved_peak'] <= 16*1024**2
                   for row in ends.values())
        starts = [row for row in history if row['event'] == 'start']
        overlaps = [(cpu['n'], n) for cpu in evidence['cpu_work'] for n in ends
            if cpu['cpu_ns'] > 0 and max(cpu['start_ns'], begins[n]['monotonic_ns']) <
            min(cpu['end_ns'], ends[n]['monotonic_ns'])]
        evidence['actual_cpu_gpu_overlaps'] = overlaps
        if mode == 'overlap':
            assert len(starts) == 1, history
            assert overlaps, 'No actual CPU/GPU compute interval overlapped'
        else:
            assert not overlaps, 'Finite CPU/GPU phases unexpectedly overlapped'
            gpu = next(stage for stage in evidence['plan']['stages'] if 'embedding' in stage['kinds'])
            cpu = next(stage for stage in evidence['plan']['stages'] if 'MapOp' in stage['kinds'])
            evidence['cpu_gpu_coexistence_minimum'] = (gpu['resident_bytes'] + cpu['resident_bytes'] +
                                                      evidence['plan']['control_reserved_bytes'])
            assert evidence['cpu_gpu_coexistence_minimum'] > memory
            # Parking may confirm a partial GPU input prefix. It is still an
            # original ACK/retirement boundary, not whole-stage EOI.
            gpu_cuts = [cut for cut in evidence['confirmed_phases']
                        if gpu['id'] in cut['active_stages']]
            assert len(starts) == len(gpu_cuts)
            assert len({item['worker_process_id'] for item in evidence['work_started']
                        if item['stage_id'] == gpu['id']}) == len(starts)
            evidence['model_rebuild_reason'] = 'Original CPU/GPU/control reservations cannot coexist; each ' \
                'initialization belongs to an original confirmed GPU phase and its real Worker process.'
        assert evidence['charged_samples']
        assert not monitor_errors, monitor_errors
        assert evidence['active_cuda_process']['devices']['active']
        assert all(sample['scheduler_resident'] <= sample['original_limit']
                   for sample in evidence['charged_samples'])
        evidence['released'] = _released(fixture)
        evidence['compute_apps_after'] = _smi('pid,gpu_uuid,used_gpu_memory', 'compute-apps')
        # Keep the exact layout gate, but collect the independent output,
        # residency and physical-exit evidence before reporting a layout gap.
        assert evidence['source_partitions'] == 8, evidence['plan']
    except BaseException as exc:
        failure = repr(exc)
        raise
    finally:
        stop.set()
        monitor_thread.join(16)
        evidence['failure'] = failure
        evidence['monitor_errors'] = monitor_errors
        evidence['service_events'] = events(fixture)
        evidence['cpu_work'] = [json.loads(path.read_text()) for path in sorted((tmp_path/'cpu').glob('*.json'))]
        save()
