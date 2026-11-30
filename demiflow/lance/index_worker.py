"""Private entry point for Lance index preparation and version inspection."""
from pathlib import Path
import sys

from demiflow.execution.hosts.native_preparation import prepare_in_child


def _prepare(request):
    from .index import _prepare_index
    return _prepare_index(request)


if __name__ == '__main__':
    prepare_in_child(Path(sys.argv[1]), _prepare)
