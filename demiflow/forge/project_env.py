"""Compatibility re-export shim forwarding `demiflow.forge.project_env` to `demiflow.forge.runtime.env.dotenv`."""
import sys as _sys

from demiflow.forge.runtime.env import dotenv as _dotenv

globals().update({k: v for k, v in vars(_dotenv).items() if not k.startswith('__')})
__all__ = [k for k in vars(_dotenv) if not k.startswith('_')]
_sys.modules[__name__] = _dotenv
