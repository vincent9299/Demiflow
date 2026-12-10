"""Minimal contracts for running one immutable Pipeline bundle."""
from __future__ import annotations

from packaging.utils import canonicalize_name, parse_wheel_filename

import hashlib
import json
import platform
import re
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable, Mapping, Protocol


if TYPE_CHECKING:
    from demiflow.execution.pipeline.execution_config import ExecutionConfig


PIPELINE_RUNTIME_ABI = "demiflow-pipeline-v12"


@dataclass(frozen=True)
class PlatformRuntimeIdentity:
    distribution: str
    version: str
    wheel_filename: str
    wheel_sha256: str
    platform_requirements_filename: str
    platform_requirements_sha256: str
    platform_preflight_imports: tuple[str, ...]
    platform_wheels: tuple["ResolvedWheel", ...]
    pipeline_runtime_abi: str
    environment_policy: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "distribution": self.distribution,
            "version": self.version,
            "wheel_filename": self.wheel_filename,
            "wheel_sha256": self.wheel_sha256,
            "platform_requirements_filename": self.platform_requirements_filename,
            "platform_requirements_sha256": self.platform_requirements_sha256,
            "platform_preflight_imports": list(self.platform_preflight_imports),
            "platform_wheels": [item.to_dict() for item in self.platform_wheels],
            "pipeline_runtime_abi": self.pipeline_runtime_abi,
            "environment_policy": self.environment_policy,
        }

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> "PlatformRuntimeIdentity":
        fields = {
            "distribution", "version", "wheel_filename", "wheel_sha256",
            "platform_requirements_filename", "platform_requirements_sha256",
            "platform_preflight_imports", "pipeline_runtime_abi",
            "platform_wheels", "environment_policy",
        }
        if not isinstance(value, Mapping) or set(value) != fields:
            raise ValueError("Platform runtime identity fields are unsupported")
        imports = value["platform_preflight_imports"]
        if not isinstance(imports, list) or not imports or any(
            not isinstance(item, str) for item in imports
        ):
            raise ValueError("Platform runtime preflight imports are invalid")
        raw_wheels = value["platform_wheels"]
        if not isinstance(raw_wheels, list):
            raise ValueError("Platform runtime wheels are invalid")
        wheels = tuple(ResolvedWheel.from_mapping(item) for item in raw_wheels)
        result = cls(
            distribution=str(value["distribution"]),
            version=str(value["version"]),
            wheel_filename=str(value["wheel_filename"]),
            wheel_sha256=str(value["wheel_sha256"]),
            platform_requirements_filename=str(
                value["platform_requirements_filename"]
            ),
            platform_requirements_sha256=str(
                value["platform_requirements_sha256"]
            ),
            platform_preflight_imports=tuple(imports),
            platform_wheels=wheels,
            pipeline_runtime_abi=str(value["pipeline_runtime_abi"]),
            environment_policy=str(value["environment_policy"]),
        )
        if (
            result.distribution != "demiflow"
            or result.pipeline_runtime_abi != PIPELINE_RUNTIME_ABI
            or not result.version
            or not result.wheel_filename.endswith(".whl")
            or not result.platform_requirements_filename.endswith(".txt")
            or re.fullmatch(r"[0-9a-f]{64}", result.wheel_sha256) is None
            or re.fullmatch(
                r"[0-9a-f]{64}", result.platform_requirements_sha256
            ) is None
            or len(set(result.platform_preflight_imports))
            != len(result.platform_preflight_imports)
            or any(
                re.fullmatch(
                    r"[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*",
                    item,
                ) is None
                for item in result.platform_preflight_imports
            )
            or tuple(item.name for item in result.platform_wheels)
            != tuple(sorted({item.name for item in result.platform_wheels}))
            or result.environment_policy != "demiflow-python-env-v4"
        ):
            raise ValueError("Platform runtime identity is invalid")
        return result


@dataclass(frozen=True)
class PipelineRunRequest:
    run_id: str
    bundle: object
    target: Any

    def __post_init__(self) -> None:
        if not self.run_id.strip():
            raise ValueError("Pipeline run_id is required")
        from demiflow.execution.contracts.target import PipelineExecutionTarget
        if not isinstance(self.target, PipelineExecutionTarget):
            raise TypeError("PipelineRunRequest requires PipelineExecutionTarget")


@dataclass(frozen=True)
class PipelineRunResult:
    run_id: str
    bundle_digest: str
    entrypoint: str
    status: str
    backend_type: str
    driver_id: str
    log_tail: tuple[str, ...] = ()
    logs_truncated: bool = False


@dataclass(frozen=True)
class PipelineRunReadiness:
    ready: bool
    bundle_digest: str
    entrypoint: str
    backend_type: str
    configured_timeout_seconds: int
    requirements_declared: bool
    requirements_sha256: str
    platform_requirements_sha256: str
    platform_preflight_imports: tuple[str, ...]
    environment_declaration_id: str
    environment_cache_status: str
    required_environment_names: tuple[str, ...]
    missing_environment_names: tuple[str, ...]
    issues: tuple[str, ...]


@dataclass(frozen=True)
class PipelineRunObservation:
    kind: str
    phase: str
    elapsed_ms: int
    event: str = ""
    action: str = ""
    action_phase: str = ""
    rows: int | None = None
    batches: int | None = None
    duration_ms: int | None = None
    backend_status: str = ""
    logs_truncated: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {key: value for key, value in self.__dict__.items() if value not in ("", None)}


PipelineRunObserver = Callable[[PipelineRunObservation], None]


class PipelineBackend(Protocol):
    TYPE: str

    def run(
        self,
        request: PipelineRunRequest,
        *,
        timeout_seconds: int | None = None,
        cancellation: Any = None,
        observer: PipelineRunObserver | None = None,
        execution: "ExecutionConfig | None" = None,
    ) -> PipelineRunResult: ...


@dataclass(frozen=True)
class FrozenRequirements:
    path: Path | None
    bundle_relative_path: str
    text: str
    sha256: str

    @property
    def nonempty(self) -> bool:
        return bool(self.text.strip())

@dataclass(frozen=True)
class ResolvedWheel:
    name: str
    version: str
    filename: str
    sha256: str

    def __post_init__(self) -> None:
        if canonicalize_name(self.name) != self.name or not self.name:
            raise ValueError("resolved wheel name must be canonical")
        if not self.version:
            raise ValueError("resolved wheel version is required")
        if Path(self.filename).name != self.filename or not self.filename.endswith(".whl"):
            raise ValueError("resolved wheel filename is invalid")
        if len(self.sha256) != 64 or any(character not in "0123456789abcdef" for character in self.sha256):
            raise ValueError("resolved wheel sha256 is invalid")
        try:
            distribution, version, _build, _tags = parse_wheel_filename(self.filename)
        except Exception as exc:
            raise ValueError("resolved wheel filename is invalid") from exc
        if canonicalize_name(str(distribution)) != self.name or str(version) != self.version:
            raise ValueError("resolved wheel filename does not match its identity")

    def to_dict(self) -> dict[str, str]:
        return {
            "name": self.name,
            "version": self.version,
            "filename": self.filename,
            "sha256": self.sha256,
        }

    @classmethod
    def from_mapping(cls, value) -> "ResolvedWheel":
        if not isinstance(value, Mapping) or set(value) != {
            "name", "version", "filename", "sha256",
        }:
            raise ValueError("resolved wheel fields are invalid")
        return cls(
            str(value["name"]), str(value["version"]),
            str(value["filename"]), str(value["sha256"]),
        )

@dataclass(frozen=True)
class PythonEnvironmentResolution:
    platform_requirements_sha256: str
    candidate_requirements_sha256: str
    wheelhouse_sha256: str
    wheels: tuple[ResolvedWheel, ...]
    schema_version: str = "demiflow_python_environment_resolution_v1"

    @property
    def resolution_digest(self):
        import json
        return hashlib.sha256(json.dumps(
            self.to_dict(), sort_keys=True, separators=(",", ":"), ensure_ascii=False,
        ).encode()).hexdigest()

    def to_dict(self):
        return {
            "schema_version": self.schema_version,
            "platform_requirements_sha256": self.platform_requirements_sha256,
            "candidate_requirements_sha256": self.candidate_requirements_sha256,
            "wheelhouse_sha256": self.wheelhouse_sha256,
            "wheels": [wheel.to_dict() for wheel in self.wheels],
        }

    @classmethod
    def from_mapping(cls, value):
        if not isinstance(value, Mapping) or set(value) != {
            "schema_version", "platform_requirements_sha256",
            "candidate_requirements_sha256", "wheelhouse_sha256", "wheels",
        } or value["schema_version"] != "demiflow_python_environment_resolution_v1":
            raise ValueError("unsupported Python environment resolution")
        wheels = tuple(ResolvedWheel.from_mapping(wheel) for wheel in value["wheels"])
        return cls(
            str(value["platform_requirements_sha256"]),
            str(value["candidate_requirements_sha256"]),
            str(value["wheelhouse_sha256"]), wheels,
        )


NATIVE_SUBMISSION_FORMAT = 'demiflow.managed_native_submission.v2'
NATIVE_SEQUENCE_SUBMISSION_FORMAT = 'demiflow.managed_native_submission.v3'
NATIVE_CONSUMPTION_KINDS = frozenset({'take', 'take_all', 'iter_rows', 'iter_batches', 'materialize', 'run'})


def passive_action_closure(indexed, reference, prior):
    """Project bounded data/value dependencies, stopping at prior consumptions.

    Same-action values remain declarations and bring their own dependencies.
    A consumption result is usable only after its original action; walking its
    inputs would instead authorize repeated execution. No domain kind grants
    execution here.
    """
    if len(indexed) > 1024 or reference not in indexed:
        raise ValueError('Invalid passive dependency closure')
    reached, values, pending = set(), set(), [(reference, False, 0)]
    while pending:
        ref, value_edge, depth = pending.pop()
        if depth > 128 or ref not in indexed:
            raise ValueError('Passive dependency exceeds its bounded closure')
        row = indexed[ref]
        consumption = row['kind'] in NATIVE_CONSUMPTION_KINDS
        if ref != reference and consumption:
            if ref not in prior:
                raise ValueError('Passive dependency requires an earlier completed action')
            values.add(ref)
            continue
        if value_edge:
            if row['role'] != 'value':
                raise ValueError('Passive value dependency changes its owner')
            values.add(ref)
        if ref in reached:
            continue
        reached.add(ref)
        pending.extend((item, False, depth + 1) for item in row['inputs'])
        pending.extend((item, True, depth + 1) for item in row['value_inputs'])
    return {name: [ref for ref in indexed if ref in selected] for name, selected in (
        ('source_refs', {ref for ref in reached if indexed[ref]['role'] == 'source'}),
        ('target_refs', {ref for ref in reached if indexed[ref]['kind'] == 'write'}),
        ('value_refs', values))}


def validate_action_permissions(value):
    """Validate bounded source-level permissions, never an executable graph.

    References point into the original passive API facts. They authorize a
    sequence for later native compilation; they are not compiled occurrences,
    results, target grants or reserved reliable-fact capacity.
    """
    from .recovery_contract import document
    if type(value) is not dict or set(value) != {'actions', 'declarations'}:
        raise ValueError('Invalid managed action permissions')
    actions, declarations = value['actions'], value['declarations']
    if (type(actions) is not list or not 1 <= len(actions) <= 128
            or type(declarations) is not list or not 1 <= len(declarations) <= 1024):
        raise ValueError('Managed action permission input exceeds its bound')
    indexed, edges = {}, 0
    for row in declarations:
        if type(row) is not dict or set(row) != {'id', 'api', 'kind', 'role', 'site', 'arguments', 'inputs', 'value_inputs', 'admission'}:
            raise ValueError('Invalid passive API declaration')
        if (any(type(row[key]) is not str or not 1 <= len(row[key]) <= 512
                for key in ('id', 'api', 'kind', 'role')) or row['id'] in indexed
                or type(row['arguments']) is not dict
                or any(type(row[key]) is not list or len(row[key]) > 1024 for key in ('inputs', 'value_inputs'))):
            raise ValueError('Invalid passive API identity/arguments')
        admission = row['admission']
        if (type(admission) is not dict or set(admission) != {
                'capability', 'arguments', 'native', 'operator', 'callbacks'}
                or type(admission['capability']) is not dict or type(admission['arguments']) is not dict
                or type(admission['callbacks']) is not dict
                or admission['operator'] is not None and type(admission['operator']) is not dict):
            raise ValueError('Invalid original passive admission facts')
        site = row['site']
        if (type(site) is not dict or set(site) not in ({'path', 'line', 'column'}, {'path', 'line', 'column', 'call_line', 'call_column'})
                or type(site['path']) is not str or not 1 <= len(site['path']) <= 4096
                or site['path'].startswith('/') or '..' in site['path'].split('/')
                or type(site['line']) is not int or site['line'] < 1
                or type(site['column']) is not int or site['column'] < 0):
            raise ValueError('Invalid passive API call site')
        if 'call_line' in site and (type(site['call_line']) is not int or site['call_line'] < site['line']
                or type(site['call_column']) is not int or site['call_column'] < 0):
            raise ValueError('Invalid passive method call site')
        if any(type(ref) is not str or ref not in indexed for ref in (*row['inputs'], *row['value_inputs'])):
            raise ValueError('Passive input must name an earlier declaration')
        edges += len(row['inputs']) + len(row['value_inputs'])
        if edges > 4096:
            raise ValueError('Passive permission edge input exceeds its bound')
        indexed[row['id']] = row
    prior = set()
    for ordinal, action in enumerate(actions, 1):
        if type(action) is not dict or set(action) != {
                'ordinal', 'action_id', 'kind', 'declaration_ref', 'source_refs', 'target_refs', 'value_refs'}:
            raise ValueError('Invalid managed consumption permission')
        if (type(action['ordinal']) is not int or action['ordinal'] != ordinal
                or action['action_id'] != 'action-' + str(ordinal)
                or type(action['kind']) is not str
                or action['kind'] not in NATIVE_CONSUMPTION_KINDS):
            raise ValueError('Managed consumption must follow the original ordinal')
        reference = action['declaration_ref']
        if type(reference) is not str or reference not in indexed or reference in prior:
            raise ValueError('Managed consumption has no unique passive declaration')
        if indexed[reference]['kind'] != action['kind']:
            raise ValueError('Managed consumption kind differs from its declaration')
        for name in ('source_refs', 'target_refs', 'value_refs'):
            refs = action[name]
            if (type(refs) is not list or len(refs) > 1024
                    or any(type(ref) is not str or ref not in indexed for ref in refs)
                    or len(set(refs)) != len(refs)):
                raise ValueError('Invalid managed permission reference')
        if (any(indexed[ref]['role'] != 'source' for ref in action['source_refs'])
                or any(indexed[ref]['kind'] != 'write' for ref in action['target_refs'])
                or any(ref not in prior and indexed[ref]['role'] != 'value' for ref in action['value_refs'])):
            raise ValueError('Managed source/target/value reference changes its owner')
        expected = passive_action_closure(indexed, reference, prior)
        if any(set(action[name]) != set(refs) for name, refs in expected.items()):
            raise ValueError('Managed permission references differ from their passive input closure')
        prior.add(reference)
    # The host report already has this bound. The 128 list limit above does
    # not confer capacity under the journal's independent 16 MiB reservation.
    document(value, 8 * 1024**2)
    return value
