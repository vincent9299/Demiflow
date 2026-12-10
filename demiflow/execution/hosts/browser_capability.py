"""Observe Linux isolation on the original host, under its finite probe grant."""
import json
import subprocess
import sys

from ..contracts.dataflow_errors import DataflowError


def probe_browser_network(*, store, bounds, deadline):
    """Exercise the exact pre-exec primitive in one disposable child.

    The Python helper's32MiB startup allowance is separate from its512-byte
    reply. No business code, browser, network connection or resource pool runs.
    A completed negative observation grants no capability.
    """
    from .domain_probe import remaining
    from demiflow.resources import network_isolation
    if bounds.max_resident_bytes < 32 * 1024**2 or bounds.max_open_files < 6:
        return None
    from ..contracts.record_codec import admit_workspace
    admit_workspace(32 * 1024**2, bounds)
    with store.file_slots(6):
        try:
            result = subprocess.run([sys.executable, '-I', '-B', network_isolation.__file__],
                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                timeout=remaining(deadline)/1000, check=False, close_fds=True)
        except (OSError, subprocess.TimeoutExpired):
            return None
        remaining(deadline)
        if result.returncode or len(result.stdout) > 512:
            return None
        value = json.loads(result.stdout)
        if (value.get('policy') != network_isolation.POLICY
                or value.get('policy_digest') != network_isolation.POLICY_DIGEST):
            raise DataflowError('FENCED', 'Host isolation probe changed its original policy')
        return 'isolated_http_v1'


def observe_browser_network(host, *, store, bounds, deadline, provider=None):
    """Return the original host's authenticated completed capability probe."""
    from .domain_probe import invoke_probe, request
    reply = invoke_probe(host, request('browser_network', {}, bounds),
        store=store, bounds=bounds, deadline=deadline, provider=provider)
    if reply.get('complete') is not True:
        return None
    result = reply.get('result')
    if (type(result) is not dict or set(result) != {'browser_network'}
            or result['browser_network'] not in (None, 'isolated_http_v1')):
        raise DataflowError('INVALID_CONTRACT', 'Invalid original browser host observation')
    return result['browser_network']
