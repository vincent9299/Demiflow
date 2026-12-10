import json
import os
import sys
import pytest
from demiflow.execution.hosts import capacity
from demiflow.execution.hosts import native_preparation as engine
from demiflow.execution.hosts.bounded_process import ProcessSlots

GiB = 1024**3


def memory_files(root, *, inactive=6*GiB, dirty=0, writeback=0):
    (root/'memory.max').write_text(str(10*GiB))
    (root/'memory.current').write_text(str(9*GiB))
    (root/'memory.stat').write_text(f'inactive_file {inactive}\nfile_dirty {dirty}\nfile_writeback {writeback}\n')


@pytest.mark.parametrize('dirty,writeback,expected', [(0,0,3), (2,1,6), (6,1,9)])
def test_only_clean_inactive_file_is_discounted(tmp_path, dirty, writeback, expected):
    memory_files(tmp_path, dirty=dirty*GiB, writeback=writeback*GiB)
    assert capacity.sample_cgroup_memory(tmp_path) == (expected*GiB, 10*GiB)


@pytest.mark.parametrize('content', [None, 'inactive_file invalid\n', 'inactive_file 999\n'])
def test_unavailable_or_partial_statistics_keep_raw_charge(tmp_path, content):
    memory_files(tmp_path)
    (tmp_path/'memory.stat').unlink()
    if content is not None:
        (tmp_path/'memory.stat').write_text(content)
    assert capacity.sample_cgroup_memory(tmp_path) == (9*GiB, 10*GiB)


@pytest.fixture
def preparation(tmp_path, monkeypatch):
    cg = tmp_path/'cgroup'; cg.mkdir()
    memory_files(cg)
    sample = lambda: capacity.sample_cgroup_memory(cg)
    monkeypatch.setattr(engine, 'sample_cgroup_memory', sample)
    limits = engine.PreparationLimits(memory_bytes=128*1024**2, max_rss_bytes=2*GiB,
        max_scratch_bytes=GiB, threads=1, cgroup_headroom_bytes=2*GiB,
        timeout_s=15, admission_timeout_s=.1)
    slots = ProcessSlots(tmp_path/'resources', limits, memory=sample)
    slots.initialize()
    # Use the real 08 child protocol; the finite worker has no SQL dependency.
    (tmp_path/'finite_preparation.py').write_text("""
from pathlib import Path
import sys
import time
from demiflow.execution.hosts.native_preparation import prepare_in_child

def prepare(request):
    if request['pressure']:
        Path(request['stat']).write_text(
            'inactive_file 6442450944\\nfile_dirty 6442450944\\nfile_writeback 0\\n')
        time.sleep(5)
    return [{'k': 1}]

if __name__ == '__main__':
    prepare_in_child(Path(sys.argv[1]), prepare)
""")
    diagnostics = tmp_path/'diagnostics'
    def run(*, pressure=False):
        return engine.run_preparation(worker='finite_preparation', job='finite_rows',
            request={'pressure': pressure, 'stat': str(cg/'memory.stat')}, slots=slots,
            diagnostics=diagnostics,
            environment={'PYTHONPATH': os.pathsep.join([str(tmp_path), *map(str, sys.path)])})
    return cg, run, diagnostics


def test_cache_saturated_cgroup_can_prepare_and_real_pressure_still_blocks(preparation):
    cg, run, diagnostics = preparation
    assert run() == [{'k': 1}]
    reports = [json.loads(path.read_text()) for path in diagnostics.rglob('result.json')]
    assert len(reports) == 1 and reports[0]['success'] and reports[0]['complete']
    assert reports[0]['cgroup_memory_policy'] == 'current-minus-clean-inactive-file-v1'
    memory_files(cg, dirty=6*GiB)
    with pytest.raises(TimeoutError, match='admission timed out'):
        run()
    assert len(list(diagnostics.rglob('result.json'))) == 1


def test_nonreclaimable_pressure_stops_active_worker(preparation):
    import psutil
    _, run, _ = preparation
    with pytest.raises(engine.PreparationError) as caught:
        run(pressure=True)
    report = caught.value.report
    assert report['guard'] == 'cgroup_memory'
    assert report['complete'] and not report['success']
    assert report['exit_code'] is not None and not psutil.pid_exists(report['pid'])
