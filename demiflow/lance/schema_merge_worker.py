"""Private process entry for Lance schema merge preparation."""
from pathlib import Path
import sys

from demiflow.execution.hosts.native_preparation import prepare_in_child


def _prepare(request):
    if request.get("existing") is True:
        from .existing_merge import prepare_existing_merge
        return prepare_existing_merge(request)
    from .schema_merge import prepare_schema_merge
    return prepare_schema_merge(request)


if __name__ == '__main__':
    prepare_in_child(Path(sys.argv[1]), _prepare)
