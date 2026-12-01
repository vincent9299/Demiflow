"""Workbench process monitoring stays independent of the pipeline API."""
import json
import subprocess
import sys


def test_independent_watchdog_import_does_not_load_pipeline_or_native_runtime():
    code = """
import json, os, sys, threading
def forbidden(*args, **kwargs):
    raise AssertionError("watchdog import started runtime work")
threading.Thread.start = forbidden
def audit(event, args):
    if event in {"subprocess.Popen", "os.fork", "os.posix_spawn", "socket.connect", "socket.bind", "os.mkdir"}:
        forbidden()
sys.addaudithook(audit)
from demiflow.forge.process import process_identity
assert "demiflow.execution" not in sys.modules
assert not any(name == "demiflow.workbench.runs" or name.startswith("demiflow.workbench.runs.") for name in sys.modules)
import demiflow.workbench.analysis.watchdog_service
from demiflow.workbench.analysis.watchdog import ParentWatch
watch = ParentWatch(process_identity(os.getpid()))
assert not watch.stopped()
watch.close()
print(json.dumps(sorted(sys.modules)))
"""
    result = subprocess.run([sys.executable, "-B", "-c", code], capture_output=True, check=True, timeout=5)
    assert len(result.stdout) < 128*1024
    names = set(json.loads(result.stdout))
    assert "demiflow.forge.process" in names
    runtime_names = {name for name in names if name.startswith("demiflow.execution.")}
    allowed_facades = {'demiflow.execution.host', 'demiflow.execution.host._surface',
                       'demiflow.execution.host.control', 'demiflow.execution.compiler_support',
                       'demiflow.execution.compiler_support.capabilities'}
    assert all(name in allowed_facades or name == 'demiflow.execution.contracts'
               or name.startswith('demiflow.execution.contracts.') for name in runtime_names)
    assert not any(name == "demiflow.workbench.runs" or name.startswith("demiflow.workbench.runs.") for name in names)
    assert not names & {'demiflow.execution.pipeline.readiness', 'demiflow.execution.pipeline.run_context', "pyarrow", "numpy", "lance", "jupyter_client"}
