"""Observe the real callback and miss decision without default runtime telemetry."""
import json
import os
import threading
from pathlib import Path


def install(monkeypatch=None):
    destination = os.environ.get('DEMIFLOW_TEST_CALLBACK_OUTCOMES')
    if not destination:
        return
    import demiflow.execution.kernels.dataflow as module
    call, miss = module._observed_call, module._business_miss
    local = threading.local()
    def emit(value):
        raw = (json.dumps(value, separators=(',', ':'))+'\n').encode()
        assert len(raw) <= 32768
        fd = os.open(destination, os.O_CREAT | os.O_APPEND | os.O_WRONLY, 0o600)
        try:
            os.write(fd, raw)
        finally:
            os.close(fd)
    def observed(function, *args, **kwargs):
        value = args[1] if len(args) > 1 else None
        batch = type(value) is list
        inputs = value if batch else [value]
        local.rows = inputs
        try:
            result = call(function, *args, **kwargs)
        except BaseException as error:
            emit({'event':'call', 'error':type(error).__name__, 'batch':batch})
            raise
        emit({'event':'call', 'none':result is None, 'batch':batch, 'rows':inputs})
        return result
    def decision(error, configuration):
        reason = miss(error, configuration)
        if reason is not None:
            emit({'event':'miss', 'reason':reason, 'rows':getattr(local,'rows',[])})
        return reason
    if monkeypatch is None:
        module._observed_call, module._business_miss = observed, decision
    else:
        monkeypatch.setattr(module, '_observed_call', observed)
        monkeypatch.setattr(module, '_business_miss', decision)
