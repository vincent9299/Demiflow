"""Neutral selector composition; owners retain their controls and fixed refs.

The resolver returns the owners' actual DatasetRef and Path, with no JSON
conversion or captured workspace control. Construct it in the calling process;
isolated inspection receives only the admitted fixed controls and paths.
"""
from pathlib import Path
import re
from typing import Any, Callable, Protocol

from demiflow.forge.schema import ForgeError


class TableResolver(Protocol):
    def __call__(self, root: Path, control: dict, selector: str) -> tuple[dict, Any, Path]: ...


def make_resolver(registered_table: TableResolver,
                  run_result: Callable[..., tuple[dict, Any, Path]]) -> TableResolver:
    def resolve(root, control, selector):
        if isinstance(selector, str) and selector.startswith('run:'):
            parts = selector.split(':')
            if (len(parts) not in (3, 4) or len(parts) == 4
                    and not re.fullmatch(r'(?:[1-9]|[12][0-9]|3[0-2])', parts[3])):
                raise ForgeError('Invalid run output reference')
            return run_result(root, parts[1], parts[2],
                              attempt=int(parts[3]) if len(parts) == 4 else None)
        return registered_table(root, control, selector)
    return resolve


def result_handler(root, result, *, allowed_roots=None, denied_paths=()):
    """Host callback scoped to one project. Only a verified, in-scope table can cross the channel."""
    root = Path(root).resolve()
    allowed = [root / 'data', *(Path(p).resolve() for p in (allowed_roots or ()))]
    denied = [root / '.forge', *(Path(p).resolve() for p in denied_paths)]

    def read(request):
        if type(request) is not dict or set(request) != {'selector'}:
            raise ForgeError('Expected one table selector', code='invalid_request')
        selector = request['selector']
        if not isinstance(selector, str) or not selector.startswith('run:') or len(selector) > 256:
            raise ForgeError('Invalid result selector', code='invalid_request')
        control, _, path = make_resolver(None, result)(root, {}, selector)
        path = Path(path).resolve()
        if (not any(path.is_relative_to(p) for p in allowed)
                or any(path.is_relative_to(p) for p in denied)):
            raise PermissionError('Table outside project input scope')
        return dict(control=control, path=str(path))

    return read
