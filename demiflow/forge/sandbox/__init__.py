"""Compatibility facade forwarding `demiflow.forge.sandbox` to `demiflow.forge.runtime.sandbox`."""
import sys as _sys

from demiflow.forge.runtime.sandbox import *  # noqa: F401,F403

for _sub in (
    'backends',
    'common',
    'inputs',
    'model_channel',
    'model_http',
    'policy',
    'run_tools',
    'sandbox',
    'sandbox_child',
    'sandbox_entry',
    'sandbox_native',
    'sandbox_relay',
    'sandbox_shims',
    'server',
    'transport',
):
    try:
        _mod = __import__(f'demiflow.forge.runtime.sandbox.{_sub}', fromlist=['*'])
        _sys.modules[f'{__name__}.{_sub}'] = _mod
    except Exception:
        pass
