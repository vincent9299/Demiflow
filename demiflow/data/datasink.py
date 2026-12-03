"""Backend-neutral datasink contract."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, Iterable, Mapping
import json

from demiflow.execution.contracts.write_result import WriteResult


@dataclass(frozen=True)
class WriteContext:
    task_index: int = 0
    run_id: str | None = None
    action_id: str | None = None
    commit_id: str | None = None
    attempt: int | None = None
    fence: str | None = None


def validate_write_result(result: WriteResult) -> WriteResult:
    counts = (result.written_rows, result.failed_rows, result.blocks_written)
    if any(
        value is not None
        and (isinstance(value, bool) or not isinstance(value, int) or value < 0)
        for value in counts
    ):
        raise ValueError("WriteResult counts must be non-negative integers or None")
    if not isinstance(result.target, str):
        raise TypeError("WriteResult target must be a string")
    if not isinstance(result.metadata, Mapping):
        raise TypeError("WriteResult metadata must be a mapping")
    try:
        json.dumps(dict(result.metadata), allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise TypeError("WriteResult metadata must contain strict JSON values") from exc
    return result


class Datasink(ABC):
    commit_scope = "whole"

    def recovery_identity(self):
        """Immutable destination/config declaration, without live credentials."""
        raise NotImplementedError('Durable sinks must declare native recovery identity')

    def prepare(self, blocks: Iterable[Any], context: WriteContext) -> Mapping[str, Any]:
        """Stage bounded data without publishing it; return durable references.

        Recovery-capable adapters implement all four methods below. The driver
        provides identity/ownership. A legacy write callback is never taken as
        proof that it can inspect or safely repeat a publication.
        """
        raise NotImplementedError("Datasink has no durable prepare contract")

    def commit(self, prepared: Mapping[str, Any], context: WriteContext) -> Mapping[str, Any]:
        """Publish prepared data once for context.commit_id and return its receipt.

        Whether a repeated commit is safe depends on the target's real ability
        to recognise this commit; the contract does not promise idempotence. An
        unknown outcome is resolved through inspect, never by publishing again.
        """
        raise NotImplementedError("Datasink has no durable commit contract")

    def inspect(self, prepared: Mapping[str, Any], context: WriteContext) -> Mapping[str, Any] | None:
        """Return a verified receipt, or None only when definitely uncommitted.

        Unknown outcomes raise UnresolvedCommit. A transport error, missing
        permission, or incomplete history is never proof of non-publication.
        """
        raise NotImplementedError("Datasink has no durable inspect contract")

    def abort(self, prepared: Mapping[str, Any], context: WriteContext) -> None:
        """Remove owned unpublished staging only; never undo committed data."""
        raise NotImplementedError("Datasink has no durable abort contract")

    def on_write_start(self, schema: Any = None) -> None:
        """Receive the input schema once before worker write calls begin."""
        pass

    def write(self, blocks: Iterable[Any], context: WriteContext) -> Any:
        """Write one iterable of backend-native blocks and return a backend-supported task result."""
        raise NotImplementedError

    def on_write_complete(self, result: WriteResult) -> None:
        """Receive the validated aggregate WriteResult after all write tasks commit."""
        pass

    def on_write_failed(self, error: Exception) -> None:
        """Receive the original write exception when the managed write fails."""
        pass


@dataclass(frozen=True)
class FileWriteTarget:
    """The passive declaration of the existing whole-file replacement."""

    commit_scope = "whole"

    format: str
    path: str
    options: tuple = ()

    def __post_init__(self):
        from pathlib import Path
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        from demiflow.execution.contracts.recovery_contract import RecoveryContractError

        if self.format not in ('json', 'csv', 'parquet'):
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'Unknown file output format')
        if type(self.path) is not str or not self.path:
            raise DataflowError('INVALID_CONTRACT', 'File output requires a path')
        if '..' in Path(self.path).parts:
            raise RecoveryContractError('File output destination contains a symlink or traversal')
        options = dict(self.options)
        if options.pop('filesystem', None) is not None:
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'File output requires a local filesystem')
        if self.format == 'json' and not options.pop('lines', True):
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'write_json requires lines=True for bounded streaming')
        if self.format != 'parquet' and options:
            raise TypeError('unsupported write_' + self.format + ' options: ' + str(sorted(options)))
        object.__setattr__(self, 'options', tuple(options.items()))

    @classmethod
    def from_arguments(cls, arguments):
        """Normalize the declared file format, destination and writer options."""
        from demiflow.execution.contracts.dataflow_errors import DataflowError

        if arguments.get('native_options'):
            raise DataflowError('UNSUPPORTED_CAPABILITY', 'File output requires a local filesystem')
        return cls(arguments.get('format'), arguments.get('path'),
                   tuple((arguments.get('options') or {}).items()))


    def declaration(self):
        """Return the plain serializable file target configuration."""
        return {'format': self.format, 'path': self.path, 'options': dict(self.options)}


def _require_graph_write_target(target):
    from demiflow.lance.model import LanceWriteSpec

    if type(target) not in (FileWriteTarget, LanceWriteSpec) and not isinstance(target, Datasink):
        from demiflow.execution.contracts.dataflow_errors import DataflowError

        raise DataflowError('UNSUPPORTED_CAPABILITY', 'Graph write requires a supported passive target declaration')
