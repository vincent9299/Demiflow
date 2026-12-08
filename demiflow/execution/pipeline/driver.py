"""Pipeline Driver shared by Local subprocess and Ray Job execution."""
from __future__ import annotations


import argparse
import importlib
import json
import re
import sys
from contextlib import ExitStack
from dataclasses import asdict, dataclass, field, replace
from pathlib import Path
from typing import Any, Mapping

from demiflow._compat.error_transport import error_from_exception, validate_error
from demiflow._compat.observability import setup_logging

from demiflow.execution.operator_bindings.deployment import bundle_environment_names
from demiflow.execution.hosts.environment import select_pipeline_environment
from demiflow.pipeline.core import Pipeline
from demiflow.pipeline.discovery import discover_pipeline_definition
from demiflow.execution.pipeline.package_loader import PipelineBundleRef
from demiflow.planning.policy import BUILT_IN_RULE_VERSION, parse_platform_planning_policy
from demiflow.execution.pipeline.package_loader import load_bundle_packages
from demiflow.execution.pipeline.execution_config import ExecutionConfig, _freeze_mapping, _plain_mapping
from demiflow.execution.contracts.recovery_contract import document


DRIVER_REQUEST_SCHEMA = "demiflow_pipeline_driver_v10"
_LEGACY_REQUEST_SCHEMA = "demiflow_pipeline_driver_v9"
_MAX_REQUEST_BYTES = 65536
_COMMON_FIELDS = frozenset(("schema_version", "run_id", "bundle", "bundle_root", "namespace",
    "bundle_namespace", "platform_preflight_imports", "planning_policy", "planning_policy_digest",
    "planning_rule_version"))
_CURRENT_FIELDS = _COMMON_FIELDS | {"submission_backend", "worker_host_ref", "execution"}
_MODULE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*\Z")


def _text(value, name, maximum=256, *, empty=False):
    if (type(value) is not str or not empty and not value or value != value.strip()
            or "\x00" in value or len(value.encode('utf-8')) > maximum):
        raise ValueError("Invalid bounded Driver " + name)
    return value


@dataclass(frozen=True)
class PipelineDriverRequest:
    """Bounded Driver submission, independent of the admitted Worker deployment.

    ``submission_backend`` describes where the Driver was submitted. The
    separately admitted ``worker_host_ref`` and complete ``execution`` settings
    select its workers; this value neither grants a host nor carries secrets.
    Bundle identity, policy digest and preflight imports are verified before
    loading the business entry. Only ``from_dict`` decodes the retired v9 shape.
    """
    run_id: str
    bundle: PipelineBundleRef
    bundle_root: str
    submission_backend: str
    platform_preflight_imports: tuple[str, ...]
    planning_policy: Mapping[str, Any]
    planning_policy_digest: str
    planning_rule_version: str
    namespace: str = ""
    bundle_namespace: str = ""
    execution: ExecutionConfig = field(default_factory=ExecutionConfig)
    worker_host_ref: str | None = None
    _legacy_worker_backend: str | None = field(default=None, init=False, repr=False, compare=False)

    def __post_init__(self):
        _text(self.run_id, 'run_id')
        _text(self.bundle_root, 'bundle_root', 4096)
        _text(self.namespace, 'namespace', empty=True)
        _text(self.bundle_namespace, 'bundle_namespace', empty=True)
        _text(self.planning_rule_version, 'planning_rule_version')
        if self.bundle_namespace and _MODULE.fullmatch(self.bundle_namespace) is None:
            raise ValueError('Invalid Driver bundle namespace')
        if type(self.submission_backend) is not str or self.submission_backend not in {'local', 'ray'}:
            raise ValueError('Unsupported Driver submission backend')
        if self.submission_backend == 'local' and self.namespace:
            raise ValueError('Local submission cannot name a Ray Jobs namespace')
        if type(self.bundle) is not PipelineBundleRef:
            raise TypeError('Driver bundle must be a PipelineBundleRef')
        _text(self.bundle.root, 'bundle.root', 4096)
        _text(self.bundle.runtime_abi, 'bundle.runtime_abi')
        if (type(self.bundle.content_digest) is not str
                or re.fullmatch(r'sha256:[0-9a-f]{64}', self.bundle.content_digest) is None):
            raise ValueError('Invalid Driver bundle digest')
        if (type(self.planning_policy_digest) is not str
                or re.fullmatch(r'[0-9a-f]{64}', self.planning_policy_digest) is None):
            raise ValueError('Invalid Driver planning policy digest')
        imports = self.platform_preflight_imports
        if (type(imports) is not tuple or not 1 <= len(imports) <= 128
                or any(type(name) is not str or len(name.encode('utf-8')) > 256
                       or _MODULE.fullmatch(name) is None for name in imports)
                or len(set(imports)) != len(imports)):
            raise ValueError('Invalid platform_preflight_imports')
        if type(self.execution) is not ExecutionConfig:
            raise TypeError('Driver execution must be an ExecutionConfig')
        if self.worker_host_ref is not None:
            _text(self.worker_host_ref, 'worker_host_ref')
        selected = self.execution.worker_host_ref
        if self.worker_host_ref is not None and selected is not None and self.worker_host_ref != selected:
            raise ValueError('Driver Worker reference conflicts with execution')
        selected = self.worker_host_ref if self.worker_host_ref is not None else selected
        if not isinstance(self.planning_policy, Mapping):
            raise TypeError('Driver planning policy must be a mapping')
        policy = parse_platform_planning_policy(self.planning_policy)
        if policy.digest != self.planning_policy_digest:
            raise ValueError('Driver planning policy digest mismatch')
        if (self.execution.planning is not None
                and parse_platform_planning_policy(self.execution.planning).digest != policy.digest):
            raise ValueError('Driver execution planning policy differs')
        object.__setattr__(self, 'planning_policy', _freeze_mapping(policy.to_dict()))
        object.__setattr__(self, 'worker_host_ref', selected)
        object.__setattr__(self, 'execution', replace(self.execution,
            worker_host_ref=selected, planning=policy.to_dict()))
        document(self._value(), _MAX_REQUEST_BYTES)

    def _value(self):
        return {
            "schema_version": DRIVER_REQUEST_SCHEMA,
            "run_id": self.run_id, "bundle": asdict(self.bundle),
            "bundle_root": self.bundle_root, "submission_backend": self.submission_backend,
            "worker_host_ref": self.worker_host_ref, "execution": self.execution.deployment_value(),
            "namespace": self.namespace, "bundle_namespace": self.bundle_namespace,
            "platform_preflight_imports": list(self.platform_preflight_imports),
            "planning_policy": _plain_mapping(self.planning_policy),
            "planning_policy_digest": self.planning_policy_digest,
            "planning_rule_version": self.planning_rule_version,
        }

    def to_dict(self) -> dict[str, Any]:
        """Return the current bounded submission shape, never a legacy alias."""
        if self._legacy_worker_backend is not None:
            raise ValueError('Legacy Driver requests may only enter the original execution boundary once')
        value = self._value()
        document(value, _MAX_REQUEST_BYTES)
        return value

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "PipelineDriverRequest":
        """Purely decode v10 or translate the original closed v9 entry once.

        Legacy worker intent still requires a matching admitted deployment at
        the host boundary. A submission name never grants its worker carrier.
        """
        document(value, _MAX_REQUEST_BYTES)
        if type(value) is not dict:
            raise ValueError('Driver request must be an object')
        version = value.get('schema_version')
        legacy = version == _LEGACY_REQUEST_SCHEMA
        if legacy:
            fields = _COMMON_FIELDS | {'backend'}
            if set(value) - fields or fields - {'namespace', 'bundle_namespace'} - set(value):
                raise ValueError('Invalid legacy Driver request fields')
        elif version != DRIVER_REQUEST_SCHEMA or set(value) != _CURRENT_FIELDS:
            raise ValueError('Unsupported Driver request schema or fields')
        bundle_value = value['bundle']
        if type(bundle_value) is not dict or set(bundle_value) != {'root', 'content_digest', 'runtime_abi'}:
            raise ValueError('Invalid PipelineBundleRef fields')
        imports = value['platform_preflight_imports']
        if type(imports) is not list:
            raise ValueError('Invalid platform_preflight_imports')
        result = cls(run_id=value['run_id'], bundle=PipelineBundleRef(**bundle_value),
            bundle_root=value['bundle_root'],
            submission_backend=value['backend'] if legacy else value['submission_backend'],
            namespace=value.get('namespace', ''), bundle_namespace=value.get('bundle_namespace', ''),
            platform_preflight_imports=tuple(imports), planning_policy=value['planning_policy'],
            planning_policy_digest=value['planning_policy_digest'],
            planning_rule_version=value['planning_rule_version'],
            execution=ExecutionConfig() if legacy else ExecutionConfig.from_deployment_value(value['execution']),
            worker_host_ref=None if legacy else value['worker_host_ref'])
        if legacy:
            object.__setattr__(result, '_legacy_worker_backend', value['backend'])
        return result


def execute_driver(request: PipelineDriverRequest) -> None:
    """Validate the bundle and admitted Worker host, then use the original run."""
    from demiflow.execution.hosts.pipeline_deployment import (
        admitted_pipeline_worker, pipeline_run_directory, validate_pipeline_affinity,
    )
    from demiflow.execution.pipeline.run_context import RunContext

    if type(request) is not PipelineDriverRequest:
        raise TypeError('execute_driver requires a validated PipelineDriverRequest')
    binding = admitted_pipeline_worker(request)
    bundle_root = Path(request.bundle_root).expanduser().resolve()
    bundle = PipelineBundleRef(root=str(bundle_root), content_digest=request.bundle.content_digest,
                               runtime_abi=request.bundle.runtime_abi)
    bundle.verify()
    definition = discover_pipeline_definition(bundle_root)
    validate_pipeline_affinity(definition, binding)
    if request.planning_rule_version != BUILT_IN_RULE_VERSION:
        raise ValueError("Driver planning rule version mismatch")
    policy = parse_platform_planning_policy(request.planning_policy)
    if policy.digest != request.planning_policy_digest:
        raise ValueError("Driver planning policy digest mismatch")
    configuration = request.execution
    if request._legacy_worker_backend is not None and binding.provider != 'local':
        configuration = replace(configuration, worker_host_ref=binding.reference)
    if configuration.resource_root is None:
        configuration = replace(configuration, resource_root=bundle_root / 'pipeline')
    # The admitted connection belongs to RunContext through actual drain.
    # An outer submission scope must not disconnect it on an early return.
    with RunContext.start(pipeline_run_directory(binding), execution=configuration,
            entry_identity={'launcher_run_id': request.run_id, 'bundle_digest': bundle.content_digest,
                'entrypoint': definition.entrypoint, 'submission_backend': request.submission_backend,
                'worker_host_ref': request.worker_host_ref, 'worker_deployment_digest': binding.digest,
                'planning_policy_digest': request.planning_policy_digest}) as run:
        # Limits and deployment have been checked before any business import.
        for module_name in request.platform_preflight_imports:
            importlib.import_module(module_name)
        packages = load_bundle_packages(bundle_root, namespace=request.bundle_namespace or None)
        required_names = bundle_environment_names(bundle_root)
        select_pipeline_environment(required_names, required_names=required_names)
        pipeline = Pipeline.load(bundle_root, packages.pipeline_package)
        run.default_executor._candidate_execution = definition.execution
        pipeline._execute_program(dataset_executor=run.default_executor)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--request")
    parser.add_argument("--worker-admission-fd", type=int)
    args = parser.parse_args(argv)
    setup_logging(force=True)
    descriptor = args.worker_admission_fd
    try:
        if args.request:
            with Path(args.request).open('rb') as stream:
                raw = stream.read(_MAX_REQUEST_BYTES + 1)
        else:
            stream = getattr(sys.stdin, 'buffer', sys.stdin)
            raw = stream.read(_MAX_REQUEST_BYTES + 1)
        if isinstance(raw, str):
            raw = raw.encode('utf-8')
        if len(raw) > _MAX_REQUEST_BYTES:
            raise ValueError('Driver request exceeds 65536 UTF-8 bytes')
        value = json.loads(raw)
        from demiflow.execution.hosts.pipeline_deployment import inherited_worker_admission
        with inherited_worker_admission(descriptor, value):
            descriptor = None  # 08 consumed and closed its inherited descriptor.
            request = PipelineDriverRequest.from_dict(value)
            execute_driver(request)
    except Exception as exc:
        context = None
        if hasattr(exc, "responsibility") and hasattr(exc, "code"):
            context = {
                "code": str(exc.code),
                "responsibility": str(exc.responsibility),
                "stage_ordinal": int(getattr(exc, "stage_ordinal", -1)),
            }
        print(json.dumps(_driver_error(exc, context=context), ensure_ascii=False), file=sys.stderr)
        return 1
    finally:
        if type(descriptor) is int and descriptor >= 3:
            import os
            try:
                os.close(descriptor)
            except OSError:
                pass  # Already consumed by 08 before its validation failed.
    return 0


def _driver_error(exc: Exception, *, context=None) -> dict[str, Any]:
    raw = getattr(exc, "error", None)
    if isinstance(raw, Mapping):
        value = validate_error(raw)
    else:
        value = error_from_exception(exc)
    merged = dict(value["context"] or {})
    if context:
        merged.update(context)
    if bool(getattr(exc, "reconciliation_required", False)):
        merged["reconciliation_required"] = True
    receipt = getattr(exc, "receipt", None)
    if receipt is not None and callable(getattr(receipt, "to_dict", None)):
        receipt_value = dict(receipt.to_dict())
        receipt_value.pop("error", None)
        merged["write_receipt"] = receipt_value
    return validate_error({**value, "context": merged})


if __name__ == "__main__":
    raise SystemExit(main())
