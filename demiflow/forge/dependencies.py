"""Compatibility re-export shim forwarding `demiflow.forge.dependencies` to `demiflow.forge.runtime.env.packages`."""
import sys as _sys

from demiflow.forge.runtime.env import packages as _packages

globals().update({k: v for k, v in vars(_packages).items() if not k.startswith('__')})
__all__ = [k for k in vars(_packages) if not k.startswith('_')]
_sys.modules[__name__] = _packages
