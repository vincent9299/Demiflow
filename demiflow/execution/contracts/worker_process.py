"""Local ports for child processes inside an already admitted worker unit."""
from typing import Mapping, Protocol


class OwnedProcessControl(Protocol):
    """Start and close one operator child under its already admitted unit."""
    def device_binding(self) -> Mapping | None:
        """Read and verify this operator's original optional device grant."""
        ...

    def spawn(self, command, *, cwd, env, shutdown_timeout_s, resource_fds=()):
        """Start one command tree under the original unit and current work grant."""
        ...

    async def close(self, process, *, shutdown_timeout_s) -> None:
        """Confirm exit of this port's exact process; unknown exit retains ownership."""
        ...


class WorkerProcessControl(Protocol):
    """Project only permitted operator lifecycles from an authenticated work."""
    def operator(self, occurrence_id: str) -> OwnedProcessControl:
        """Bind one lifecycle to an occurrence in this authenticated work."""
        ...
