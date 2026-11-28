"""Web conversation standby warm-pool (`prewarm`) scheduling over `forge.development`.

Caches idle/standby `ManagedSession` handles per conversation, evicts idle handles past
`WARM_IDLE_SECONDS`, and invalidates/rebuilds handles whenever project environment,
Python interpreter, policy hash, sandbox permissions, or the developer instructions a
not-yet-used handle was opened with change. Every close reports its observed cleanup,
which the host records on the turns a parked session served.
"""
from __future__ import annotations

from dataclasses import dataclass, field, replace
import hashlib
import os
from pathlib import Path
import threading
import time
from typing import Any, Callable

from demiflow.forge.development import build_development_callbacks, open_author_session
from demiflow.forge.runtime.session import ManagedSession, SessionCallbacks, SessionOptions
from demiflow.forge.schema import ForgeError
from demiflow.workbench.conversations.common import digest

WARM_IDLE_SECONDS = 600.0
WARM_SANDBOX_SECONDS = 2400.0
_DEVELOPER_INSTRUCTIONS = '_developer_instructions'


def compute_session_fingerprint(options: SessionOptions, *, policy_hash: str) -> str:
    """Deterministic compatibility digest for warm handle reuse & invalidation.

    Host-private ``_`` configuration keys are excluded, except the developer
    instructions: a session opened with project context assembled earlier must
    not serve a first turn whose freshly assembled context differs.
    """
    agent_config = options.agent_config or {}
    clean_agent_cfg = {
        k: v
        for k, v in sorted(agent_config.items())
        if not str(k).startswith('_')
    }
    instructions = agent_config.get(_DEVELOPER_INSTRUCTIONS) or ''
    basis = {
        'project_root': str(Path(options.project_root).resolve(strict=False)),
        'role': options.role,
        'mode': options.mode,
        'agent': options.agent or '',
        'agent_config': clean_agent_cfg,
        'developer_instructions': hashlib.sha256(instructions.encode()).hexdigest() if instructions else '',
        'project_python': str(options.project_python) if options.project_python else '',
        'read_roots': [str(Path(p).resolve(strict=False)) for p in (options.read_roots or ())],
        'denied_paths': sorted(str(Path(p).resolve(strict=False)) for p in (options.denied_paths or ())),
        'direct_network': bool(options.direct_network),
        'policy_hash': policy_hash,
    }
    return digest(basis)


def _delivered(options: SessionOptions) -> SessionOptions:
    """Options as later turns see them: the native session consumed its developer instructions."""
    return replace(options, agent_config={
        k: v for k, v in (options.agent_config or {}).items() if k != _DEVELOPER_INSTRUCTIONS
    })


def _extract_handle_pid(handle: ManagedSession | None) -> int | None:
    if handle is None:
        return None
    for attr in ('supervisor_pid', 'pid'):
        val = getattr(handle, attr, None)
        if isinstance(val, int) and val > 0:
            return val
    for proc_attr in ('process', '_process', '_supervisor'):
        proc = getattr(handle, proc_attr, None)
        pid = getattr(proc, 'pid', None)
        if isinstance(pid, int) and pid > 0:
            return pid
    return None


class _WarmProcessView:
    """Process-status projection exposing `.pid` and `.poll()` for warm handle observability."""

    def __init__(self, entry: WarmEntry):
        self._entry = entry
        self._fallback_pid = os.getpid()

    @property
    def pid(self) -> int:
        real_pid = _extract_handle_pid(self._entry.handle)
        return real_pid if real_pid is not None else self._fallback_pid

    def poll(self) -> int | None:
        if self._entry.dead or self._entry.handle is None:
            return 0
        for proc_attr in ('process', '_process', '_supervisor'):
            proc = getattr(self._entry.handle, proc_attr, None)
            poll_fn = getattr(proc, 'poll', None)
            if callable(poll_fn):
                return poll_fn()
        real_pid = _extract_handle_pid(self._entry.handle)
        if real_pid is not None and real_pid != os.getpid():
            if not Path(f'/proc/{real_pid}').exists():
                return 1
        return None


@dataclass
class WarmEntry:
    """One cached standby or between-turns `ManagedSession` in `WarmPool`."""

    session_id: str
    policy_hash: str
    provider: str
    root_path: str
    fingerprint: str
    workspace: str | None = None
    standby: bool = False
    reserved: bool = False
    operation: str = 'message'
    handle: ManagedSession | None = None
    idle: bool = False
    dead: bool = False
    busy_tid: str | None = None
    idle_since: float = field(default_factory=time.time)
    sandbox_deadline: float = 0.0
    ready_event: threading.Event = field(default_factory=threading.Event)
    boot_error: BaseException | None = None

    def __post_init__(self) -> None:
        self.process = _WarmProcessView(self)

    def is_alive(self) -> bool:
        return not self.dead and self.handle is not None and self.process.poll() is None

    def matches_options(self, options: SessionOptions, *, policy_hash: str, min_remaining: float = 60.0) -> bool:
        if self.dead or self.handle is None or self.process.poll() is not None:
            return False
        if self.policy_hash != policy_hash or self.provider != (options.agent or ''):
            return False
        if Path(self.root_path).resolve(strict=False) != Path(options.project_root).resolve(strict=False):
            return False
        target_fp = compute_session_fingerprint(options, policy_hash=policy_hash)
        if self.fingerprint != target_fp:
            return False
        if options.mode == 'restricted' and self.sandbox_deadline > 0.0:
            if self.sandbox_deadline - time.time() <= min_remaining:
                return False
        if type(self.handle).is_compatible is not ManagedSession.is_compatible:
            if not self.handle.is_compatible(options):
                return False
        return True


class WarmPool:
    """Thread-safe standby and idle session handle pool owned by `workbench.conversations`."""

    def __init__(
        self,
        *,
        idle_seconds: float = WARM_IDLE_SECONDS,
        on_cleanup_reserved: Callable[[str], None] | None = None,
        on_closed: Callable[[str, str], None] | None = None,
    ) -> None:
        self._lock = threading.RLock()
        self.idle_seconds = float(idle_seconds)
        self._on_cleanup_reserved = on_cleanup_reserved
        self._on_closed = on_closed
        self.entries: dict[str, WarmEntry] = {}

    def get(self, session_id: str) -> WarmEntry | None:
        with self._lock:
            return self.entries.get(session_id)

    def values(self):
        with self._lock:
            return list(self.entries.values())

    def items(self):
        with self._lock:
            return list(self.entries.items())

    def pop(self, session_id: str, default=None):
        with self._lock:
            return self.entries.pop(session_id, default)

    def __len__(self) -> int:
        with self._lock:
            return len(self.entries)

    def __bool__(self) -> bool:
        with self._lock:
            return bool(self.entries)

    def __getitem__(self, session_id: str) -> WarmEntry:
        with self._lock:
            return self.entries[session_id]

    def __contains__(self, session_id: object) -> bool:
        with self._lock:
            return session_id in self.entries

    def _retire_entry(self, entry: WarmEntry | None) -> str:
        """Close an entry already removed from the pool; report and return its observed cleanup.

        Only a confirmed reap (`close() == 'complete'`) counts as released.
        """
        if entry is None:
            return 'complete'
        entry.busy_tid = None
        entry.idle = False
        entry.standby = False
        entry.dead = True
        entry.ready_event.set()
        handle = entry.handle
        entry.handle = None
        cleanup = 'complete'
        if handle is not None:
            try:
                cleanup = 'complete' if handle.close() == 'complete' else 'unconfirmed'
            except Exception:
                cleanup = 'unconfirmed'
        if entry.reserved and self._on_cleanup_reserved is not None:
            entry.reserved = False
            try:
                self._on_cleanup_reserved(entry.session_id)
            except Exception:
                pass
        if self._on_closed is not None:
            self._on_closed(entry.session_id, cleanup)
        return cleanup

    def _take_replaced(self, session_id: str, root_path: str, keep: WarmEntry | None) -> list[WarmEntry]:
        """Remove idle entries a new author of this conversation replaces (caller holds the lock):
        its own other than `keep`, and other conversations' on an overlapping project root."""
        taken: list[WarmEntry] = []
        target_root = Path(root_path).resolve(strict=False)
        for sid, other in list(self.entries.items()):
            if other is keep or other.busy_tid is not None:
                continue
            other_root = Path(other.root_path).resolve(strict=False)
            if sid == session_id or target_root == other_root or target_root in other_root.parents or other_root in target_root.parents:
                self.entries.pop(sid, None)
                taken.append(other)
        return taken

    def close_conflicting(self, session_id: str, root_path: str) -> list[str]:
        """Close other conversations' idle sessions on an overlapping root before admission."""
        with self._lock:
            taken = self._take_replaced(session_id, root_path, keep=self.entries.get(session_id))
        return [self._retire_entry(entry) for entry in taken]

    def evict_expired(self, *, now: float | None = None, min_remaining: float = 60.0) -> None:
        now_ts = time.time() if now is None else now
        to_retire: list[WarmEntry] = []
        with self._lock:
            for sid, entry in list(self.entries.items()):
                if entry.busy_tid is not None:
                    continue
                expired_idle = entry.idle and (now_ts - entry.idle_since >= self.idle_seconds)
                expired_sandbox = entry.sandbox_deadline > 0.0 and (entry.sandbox_deadline - now_ts <= min_remaining)
                dead_proc = entry.dead or (entry.ready_event.is_set() and not entry.is_alive())
                if expired_idle or expired_sandbox or dead_proc:
                    self.entries.pop(sid, None)
                    to_retire.append(entry)
        for entry in to_retire:
            self._retire_entry(entry)

    def adopt_reserved(
        self,
        *,
        workspace: str,
        root_path: str,
        provider: str,
        policy_hash: str,
        operation: str = 'message',
    ) -> WarmEntry | None:
        self.evict_expired()
        with self._lock:
            for entry in list(self.entries.values()):
                if (
                    entry.reserved
                    and not entry.dead
                    and (not entry.ready_event.is_set() or entry.is_alive())
                    and entry.operation == operation
                    and entry.workspace == workspace
                    and entry.root_path == root_path
                    and entry.provider == provider
                    and entry.policy_hash == policy_hash
                ):
                    return entry
        return None

    def find_matching_standby(
        self,
        *,
        session_id: str | None,
        reserved: bool,
        workspace: str,
        root_path: str,
        provider: str,
        policy_hash: str,
        fingerprint: str,
        operation: str = 'message',
        min_remaining: float = 60.0,
    ) -> WarmEntry | None:
        self.evict_expired(min_remaining=min_remaining)
        with self._lock:
            if not reserved and session_id is not None:
                existing = self.entries.get(session_id)
                if (
                    existing is not None
                    and not existing.dead
                    and (not existing.ready_event.is_set() or existing.is_alive())
                    and existing.operation == operation
                    and existing.policy_hash == policy_hash
                    and existing.provider == provider
                    and existing.root_path == root_path
                    and existing.fingerprint == fingerprint
                ):
                    return existing
                return None
            for existing in self.entries.values():
                if (
                    existing.reserved
                    and not existing.dead
                    and (not existing.ready_event.is_set() or existing.is_alive())
                    and existing.operation == operation
                    and existing.workspace == workspace
                    and existing.policy_hash == policy_hash
                    and existing.provider == provider
                    and existing.root_path == root_path
                    and existing.fingerprint == fingerprint
                ):
                    return existing
        return None

    def start_prewarm(
        self,
        *,
        session_id: str,
        workspace: str,
        root_path: str,
        provider: str,
        policy_hash: str,
        options: SessionOptions,
        callbacks: SessionCallbacks | None = None,
        reserved: bool = False,
        operation: str = 'message',
        sandbox_deadline: float = 0.0,
        on_ready: Callable[[], None] | None = None,
    ) -> WarmEntry:
        """Retire previous idle entries and asynchronously pre-open a `ManagedSession`."""
        fingerprint = compute_session_fingerprint(options, policy_hash=policy_hash)
        to_retire: list[WarmEntry] = []
        with self._lock:
            for sid, old in list(self.entries.items()):
                if old.busy_tid is None:
                    self.entries.pop(sid, None)
                    to_retire.append(old)
            entry = WarmEntry(
                session_id=session_id,
                policy_hash=policy_hash,
                provider=provider,
                root_path=root_path,
                fingerprint=fingerprint,
                workspace=workspace,
                standby=True,
                reserved=reserved,
                operation=operation,
                idle=False,
                sandbox_deadline=sandbox_deadline,
            )
            self.entries[session_id] = entry

        for old in to_retire:
            self._retire_entry(old)

        def _boot() -> None:
            try:
                handle = open_author_session(options, callbacks=callbacks)
                with self._lock:
                    if entry.dead or self.entries.get(session_id) is not entry:
                        try:
                            handle.close()
                        except Exception:
                            pass
                        return
                    entry.handle = handle
                    if entry.busy_tid is None:
                        entry.idle = True
                        entry.idle_since = time.time()
            except BaseException as exc:
                with self._lock:
                    entry.boot_error = exc
                    entry.dead = True
                    if self.entries.get(session_id) is entry and entry.busy_tid is None:
                        self.entries.pop(session_id, None)
            finally:
                entry.ready_event.set()
                if on_ready is not None:
                    on_ready()

        threading.Thread(target=_boot, name='demiflow-warm-boot', daemon=True).start()
        return entry

    def acquire_or_open(
        self,
        *,
        session_id: str,
        workspace: str,
        root_path: str,
        provider: str,
        policy_hash: str,
        turn_id: str,
        options: SessionOptions,
        callbacks: SessionCallbacks | None = None,
        operation: str = 'message',
        sandbox_deadline: float = 0.0,
        min_remaining: float = 60.0,
        lease_fd: int | None = None,
    ) -> tuple[ManagedSession, WarmEntry, bool, bool]:
        """Return `(handle, entry, warm_reused, standby_prewarmed)`, rebuilding on fingerprint mismatch.

        The handle serves this turn with its developer instructions, so the entry
        is recorded as compatible with later turns, which resume without them.
        Every exception carries `cleanup` for what it started for this turn: nothing
        before the launch, or what runtime.session observed of a failed launch.
        """
        try:
            fingerprint = compute_session_fingerprint(_delivered(options), policy_hash=policy_hash)
            candidate: WarmEntry | None = None

            with self._lock:
                existing = self.entries.get(session_id)
                if existing is not None and existing.busy_tid is None and not existing.dead:
                    candidate = existing
                    existing.busy_tid = turn_id
                    existing.idle = False
                conflicting = self._take_replaced(session_id, root_path, keep=candidate)

            replaced = [self._retire_entry(old) for old in conflicting]
            self.evict_expired(min_remaining=min_remaining)

            if candidate is not None:
                candidate.ready_event.wait(timeout=40.0)
                if (
                    candidate.boot_error is None
                    and candidate.operation == operation
                    and candidate.matches_options(options, policy_hash=policy_hash, min_remaining=min_remaining)
                ):
                    was_standby = candidate.standby
                    candidate.standby = False
                    candidate.reserved = False
                    candidate.fingerprint = fingerprint
                    assert candidate.handle is not None
                    if hasattr(candidate.handle, 'update_bridge_handlers'):
                        candidate.handle.update_bridge_handlers(options.bridge_handlers)
                    return candidate.handle, candidate, True, was_standby
                with self._lock:
                    if self.entries.get(session_id) is candidate:
                        self.entries.pop(session_id, None)
                replaced.append(self._retire_entry(candidate))

            # A fresh author starts only once every session it replaces is confirmed closed.
            if any(cleanup != 'complete' for cleanup in replaced):
                raise ForgeError('Previous author cleanup is unknown', code='inspection_incomplete')
            if callbacks is None and options.role == 'developer':
                callbacks = build_development_callbacks(options.project_root)
        except BaseException as error:
            error.cleanup = 'complete'  # nothing was started for this turn
            raise
        handle = open_author_session(options, callbacks=callbacks, lease_fd=lease_fd)
        entry = WarmEntry(
            session_id=session_id,
            policy_hash=policy_hash,
            provider=provider,
            root_path=root_path,
            fingerprint=fingerprint,
            workspace=workspace,
            standby=False,
            reserved=False,
            operation=operation,
            handle=handle,
            idle=False,
            busy_tid=turn_id,
            sandbox_deadline=sandbox_deadline,
        )
        entry.ready_event.set()
        if operation == 'message':
            with self._lock:
                self.entries[session_id] = entry
        return handle, entry, False, False

    def park_idle(self, entry: WarmEntry, *, min_remaining: float = 60.0) -> bool:
        """Park a healthy `ManagedSession` back into the warm pool after a completed turn.

        False leaves the session to the caller, which closes it and records the result.
        """
        if entry.dead or entry.handle is None or entry.process.poll() is not None:
            return False
        if entry.sandbox_deadline > 0.0 and entry.sandbox_deadline - time.time() <= min_remaining:
            return False
        with self._lock:
            entry.busy_tid = None
            entry.standby = False
            entry.reserved = False
            entry.idle = True
            entry.idle_since = time.time()
            self.entries[entry.session_id] = entry
        return True

    def release_and_close(self, entry: WarmEntry | None) -> str:
        """Remove a session handle from the pool and close it, returning its observed cleanup."""
        if entry is None:
            return 'complete'
        with self._lock:
            if self.entries.get(entry.session_id) is entry:
                self.entries.pop(entry.session_id, None)
        return self._retire_entry(entry)

    def close_idle(self) -> None:
        with self._lock:
            idle_entries = [
                self.entries.pop(sid)
                for sid, entry in list(self.entries.items())
                if entry.busy_tid is None
            ]
        for entry in idle_entries:
            self._retire_entry(entry)

    def close_all(self) -> None:
        with self._lock:
            all_entries = list(self.entries.values())
            self.entries.clear()
        for entry in all_entries:
            self._retire_entry(entry)


__all__ = [
    'WARM_IDLE_SECONDS',
    'WARM_SANDBOX_SECONDS',
    'WarmEntry',
    'WarmPool',
    'compute_session_fingerprint',
]
