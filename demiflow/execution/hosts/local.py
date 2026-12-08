"""Local isolated-process PipelineBackend."""
from __future__ import annotations


import json
import math
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any, Mapping

from demiflow.errors import PipelineRunCancelled, PipelineRunFailure, PipelineRunTimeout
from demiflow.pipeline.discovery import discover_pipeline_definition
from demiflow.execution.hosts.environment import pipeline_environment_names, prompt_environment_names, select_pipeline_environment
from demiflow.execution.contracts import PipelineRunObservation, PipelineRunRequest, PipelineRunResult
from demiflow.execution.pipeline.driver import PipelineDriverRequest
from demiflow._compat.error_transport import make_error, validate_error
from demiflow.execution.journal.observation import emit_observation, parse_pipeline_log_observation
from demiflow.planning.policy import BUILT_IN_RULE_VERSION


class LocalPipelineBackend:
    TYPE = "local"

    def __init__(self, execution_environment):
        self.execution_environment = execution_environment

    def run(
        self, request: PipelineRunRequest, *, timeout_seconds=None,
        cancellation=None, observer=None, execution=None,
    ) -> PipelineRunResult:
        started = time.monotonic()
        try:
            result = self._run_impl(
                request, timeout_seconds=timeout_seconds,
                cancellation=cancellation, observer=observer, execution=execution,
            )
        except PipelineRunCancelled:
            status = "CANCELLED"
            raise
        except PipelineRunTimeout:
            status = "TIMED_OUT"
            raise
        except Exception:
            status = "FAILED"
            raise
        else:
            status = result.status
            return result
        finally:
            emit_observation(observer, PipelineRunObservation(
                "terminal", "terminal", round((time.monotonic()-started)*1000),
                backend_status=status if "status" in locals() else "FAILED",
                logs_truncated=(result.logs_truncated if "result" in locals() else False),
            ))

    def _run_impl(
        self, request: PipelineRunRequest, *, timeout_seconds=None,
        cancellation=None, observer=None, execution=None,
    ) -> PipelineRunResult:
        started = time.monotonic()
        request.bundle.verify()
        definition = discover_pipeline_definition(Path(request.bundle.root))
        from .pipeline_deployment import select_pipeline_worker, validate_pipeline_affinity
        binding, execution = select_pipeline_worker(self.execution_environment, execution)
        validate_pipeline_affinity(definition, binding)
        if request.target.backend != self.TYPE:
            raise ValueError("PipelineExecutionTarget is not local")
        driver = PipelineDriverRequest(
            run_id=request.run_id,
            bundle=request.bundle,
            bundle_root=request.bundle.root,
            submission_backend=self.TYPE,
            worker_host_ref=execution.worker_host_ref, execution=execution,
            platform_preflight_imports=(
                self.execution_environment.runtime.platform_preflight_imports
            ),
            planning_policy=self.execution_environment.planning_policy.to_dict(),
            planning_policy_digest=self.execution_environment.planning_policy.digest,
            planning_rule_version=BUILT_IN_RULE_VERSION,
        )
        operator_environment = select_pipeline_environment(
            pipeline_environment_names(request.bundle.root),
            required_names=prompt_environment_names(request.bundle.root),
        )
        from demiflow.execution.seal.requirements import read_candidate_requirements
        from demiflow.execution.hosts.python_environment import prepare_local_environment
        requirements = read_candidate_requirements(request.bundle.root)
        from demiflow.execution.seal.requirements import read_platform_requirements, read_candidate_environment_lock
        platform = read_platform_requirements(self.execution_environment.platform_requirements)
        lock_path = Path(request.bundle.root) / "pipeline/environment-lock.json"
        resolution = (
            read_candidate_environment_lock(
                request.bundle.root, platform, requirements,
                wheelhouse=self.execution_environment.candidate_wheelhouse,
            )
            if requirements.nonempty or lock_path.is_file()
            else None
        )
        effective_timeout = min(request.target.timeout_seconds, int(timeout_seconds)) if timeout_seconds is not None else request.target.timeout_seconds
        deadline_at = time.monotonic() + effective_timeout
        setup_deadline = min(
            deadline_at,
            time.monotonic() + self.execution_environment.dependency_setup_timeout_seconds,
        )
        emit_observation(observer, PipelineRunObservation("phase", "preparing_environment", 0))
        python = prepare_local_environment(
            self.execution_environment, requirements,
            deadline_at=setup_deadline, cancellation=cancellation,
            resolution=resolution,
        )
        remaining = math.ceil(deadline_at - time.monotonic())
        if remaining <= 0:
            raise PipelineRunTimeout("pipeline run timed out during environment setup")
        process_result = _run_isolated(
            driver.to_dict(),
            timeout_seconds=remaining,
            cancellation=cancellation,
            operator_environment=operator_environment,
            python_executable=str(python), observer=observer, worker_binding=binding,
        )
        entrypoint = definition.entrypoint
        return PipelineRunResult(
            run_id=request.run_id,
            bundle_digest=request.bundle.content_digest,
            entrypoint=entrypoint,
            status="SUCCEEDED",
            backend_type=self.TYPE,
            driver_id=process_result["driver_id"],
            log_tail=process_result["log_tail"],
            logs_truncated=process_result["logs_truncated"],
        )


def _run_isolated(
    request: Mapping[str, Any], *, timeout_seconds: int,
    cancellation: Any = None, operator_environment: Mapping[str, str] | None = None,
    termination_grace_seconds: int = 2,
    output_limit_bytes: int = 1_000_000,
    python_executable: str | None = None, observer=None, worker_binding=None,
) -> dict[str, Any]:
    from demiflow.execution.contracts.recovery_contract import document
    from .pipeline_deployment import worker_admission_fd, _LOCAL
    payload = document(dict(request), 65536)
    PipelineDriverRequest.from_dict(dict(request))
    command = (python_executable or sys.executable, "-m", 'demiflow.execution.pipeline.driver')
    started = time.monotonic()
    with tempfile.TemporaryFile() as stdout_file:
        inherited_names = (
            "PATH", "HOME", "TMPDIR", "LANG", "LC_ALL",
            "DEMIURGE_LOG_LEVEL", "DEMIURGE_LOG_FORMAT", "DEMIURGE_LOG_JSON",
        )
        child_environment = {
            name: os.environ[name] for name in inherited_names
            if name in os.environ
        }
        child_environment.update(dict(operator_environment or {}))
        from demiflow.resources.capacity import ENVELOPE_ENV, inherited_process_allocation, inherited_envelope
        from demiflow.resources.process_observation import UNIT_ENV
        inherited_environment, unit_fds = inherited_process_allocation()
        envelope = inherited_envelope()
        if envelope is not None and envelope['control_reserved'] is None:
            raise PipelineRunFailure('A leaf allocation has no original Driver control slice')
        for name in (UNIT_ENV, ENVELOPE_ENV):
            child_environment.pop(name, None)
        child_environment.update(inherited_environment)
        child_environment.setdefault("DEMIURGE_LOG_LEVEL", "INFO")
        child_environment.setdefault("DEMIURGE_LOG_FORMAT", "json")
        bundle_root = Path(str(request["bundle_root"])).resolve()
        emit_observation(observer, PipelineRunObservation(
            "phase", "submitting_driver", round((time.monotonic()-started)*1000),
        ))
        with worker_admission_fd(dict(request), worker_binding or _LOCAL) as admission_fd:
            process = subprocess.Popen(
                (*command, '--worker-admission-fd', str(admission_fd)), cwd=bundle_root,
                stdin=subprocess.PIPE, stdout=stdout_file,
                stderr=subprocess.PIPE, start_new_session=True, env=child_environment,
                pass_fds=(admission_fd, *unit_fds),
            )
        stderr_chunks: list[bytes] = []
        stderr_size = [0]
        thread = threading.Thread(
            target=_forward_stderr,
            args=(process.stderr, stderr_chunks, stderr_size, output_limit_bytes, observer, started),
            daemon=True,
        )
        thread.start()
        emit_observation(observer, PipelineRunObservation(
            "phase", "running_driver", round((time.monotonic()-started)*1000),
        ))
        assert process.stdin is not None
        process.stdin.write(payload)
        process.stdin.close()
        deadline = started + max(1, int(timeout_seconds))
        while True:
            if bool(getattr(cancellation, "requested", False)):
                emit_observation(observer, PipelineRunObservation(
                    "phase", "stopping", round((time.monotonic()-started)*1000),
                ))
                _terminate(process, termination_grace_seconds)
                raise PipelineRunCancelled(
                    str(getattr(cancellation, "reason", "cancelled"))
                )
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                emit_observation(observer, PipelineRunObservation(
                    "phase", "stopping", round((time.monotonic()-started)*1000),
                ))
                _terminate(process, termination_grace_seconds)
                raise PipelineRunTimeout("pipeline run timed out")
            try:
                process.wait(timeout=min(remaining, 0.25))
                break
            except subprocess.TimeoutExpired:
                continue
        thread.join(timeout=2)
        stdout_file.seek(0)
        stdout = stdout_file.read(output_limit_bytes + 1)
        stderr = b"".join(stderr_chunks)[-output_limit_bytes:]
        if process.returncode != 0:
            raise PipelineRunFailure(_fallback_error(stderr or stdout))
        if len(stdout) > output_limit_bytes:
            raise PipelineRunFailure("pipeline process output exceeded limit")
        return {
            "driver_id": f"pid:{process.pid}",
            "log_tail": tuple(
                stderr.decode("utf-8", errors="replace").splitlines()
            ),
            "logs_truncated": stderr_size[0] > output_limit_bytes,
        }




def _fallback_error(data: bytes):
    text = data.decode("utf-8", errors="replace")
    for line in reversed(text.splitlines()):
        try:
            value = json.loads(line)
            return validate_error(value)
        except (TypeError, ValueError, json.JSONDecodeError):
            continue
    return make_error(
        module='demiflow.execution.hosts.local',
        type_name="ProcessFailure", message=text,
    )

def _terminate(process, grace):
    if process.poll() is not None:
        return
    os.killpg(process.pid, signal.SIGTERM)
    try:
        process.wait(timeout=max(1, int(grace)))
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
    process.wait()


def _forward_stderr(stream, chunks, size, limit, observer=None, started=None):
    if stream is None:
        return
    for line in iter(stream.readline, b""):
        try:
            sys.stderr.buffer.write(line)
            sys.stderr.buffer.flush()
        except Exception:
            pass
        if started is not None:
            value = parse_pipeline_log_observation(
                line, elapsed_ms=round((time.monotonic()-started)*1000),
            )
            if value is not None:
                emit_observation(observer, value)
        chunks.append(line)
        size[0] += len(line)
        while chunks and size[0] > limit: size[0] -= len(chunks.pop(0))
