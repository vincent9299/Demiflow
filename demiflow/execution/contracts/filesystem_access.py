"""Bounded passive filesystem requirements, separate from source snapshots."""
from pathlib import PurePosixPath

from .dataflow_errors import DataflowError


def local_read_roots(value):
    """Validate unique canonical read roots; this conveys no access permission."""
    if type(value) not in (list, tuple) or not 1 <= len(value) <= 16:
        raise DataflowError('INVALID_CONTRACT', 'local_read_roots requires 1..16 paths')
    result = []
    for root in value:
        if (type(root) is not str or not 1 <= len(root.encode('utf8')) <= 4096
                or '\x00' in root or not root.startswith('/') or root.startswith('//')):
            raise DataflowError('INVALID_CONTRACT', 'local_read_roots requires canonical absolute paths')
        path = PurePosixPath(root)
        if str(path) != root or '..' in path.parts or len(path.parts) > 64 or root in result:
            raise DataflowError('INVALID_CONTRACT', 'local_read_roots requires distinct canonical absolute paths')
        result.append(root)
    return tuple(result)
