"""Restore only registered host capabilities in a detached Forge watcher."""
from pathlib import Path
import sys

if __name__ == '__main__':
    sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from demiflow.forge.operations.watch import run
from demiflow.workbench.workflows.resolver import WorkbenchHost


def load_host(binding):
    def scope(key, root):
        if key not in binding['scopes']:
            raise PermissionError('Project is outside the authorised scope')
        return binding['scopes'][key]

    return WorkbenchHost(registry_path=binding['registry'], permission_ceiling=binding['ceiling'],
                         source_scope=scope)


if __name__ == '__main__':
    run(sys.argv[1], load_host)
