"""Forge unified runtime namespace package.

Subpackages (orthogonal, unidirectional, zero business-domain coupling):
- `demiflow.forge.runtime.context`: shared project/SDK/rules context assembly.
- `demiflow.forge.runtime.env`: project Python binding, dependency rules, and package loader.
- `demiflow.forge.runtime.sandbox`: OS isolation boundary, shims, control & model channels.
- `demiflow.forge.runtime.agents`: pluggable third-party Coding Agent client adapters.
- `demiflow.forge.runtime.session`: minimal managed Agent session handle & subreaper supervisor.
"""
