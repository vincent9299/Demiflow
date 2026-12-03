"""Optional numeric timing around one actual domain HTTP attempt.

This borrows the original worker ring. It owns no request authority, retry,
resource or response body; a disabled or broken sampler is a no-op.
"""
import time


class _NoSample:
    def __enter__(self):
        return self

    def status(self, code):
        pass

    def bind_stream(self, response):
        pass

    def __exit__(self, *exc):
        return False


_NONE = _NoSample()


class _RequestSample:
    def __init__(self, observe, elapsed):
        self.observe, self.elapsed = observe, elapsed
        self.started = time.monotonic_ns()
        self.error = 0

    def __enter__(self):
        return self

    def status(self, code):
        self.error = int(code >= 400)

    def bind_stream(self, response):
        # Local response metadata only: reuse this exact actual-send sampling
        # decision without retaining a callback or business body in the parser.
        if self.observe is not None:
            response.extensions['_demiflow_request_sample_start_ns'] = self.started

    def __exit__(self, kind, value, traceback):
        elapsed = max(0, time.monotonic_ns() - self.started)
        if self.elapsed is not None:
            self.elapsed(elapsed)
        if self.observe is not None:
            try:
                import asyncio
                import httpx
                error = (self.error if kind is None else
                         3 if isinstance(value, (asyncio.CancelledError, GeneratorExit)) else
                         2 if isinstance(value, (TimeoutError, httpx.TimeoutException)) else 1)
                self.observe(elapsed, error)
            except Exception:
                pass
        return False


def request_sample(observations, batch_size=1, *, elapsed=None):
    """One actual-send clock shared by explicit control/business and sampling."""
    observe = None
    if observations is not None:
        try:
            observe = observations.sample('request_timing', batch_size)
        except Exception:
            pass
    return _RequestSample(observe, elapsed) if observe is not None or elapsed is not None else _NONE


def bind_model_diagnostics(actor, *, services, node_id):
    """Bind trusted model instances to the same work and occurrence sampler."""
    from demiflow.execution.journal.dataflow_operator_observations import CallbackObservations
    from demiflow.operator_llm.routed import RoutedPromptActor
    from demiflow.operator_llm.native_actor import is_native_prompt_actor
    from demiflow.embeddings.runtime import EmbeddingActor

    diagnostics = getattr(services, 'diagnostics', None)
    observations = (None if diagnostics is None else CallbackObservations(
        diagnostics=diagnostics, occurrence=node_id,
        assignment_epoch=getattr(services, 'assignment_epoch', None)))
    actors = actor.actors.values() if type(actor) is RoutedPromptActor else (actor,)
    for target in actors:
        if type(target) is EmbeddingActor:
            target._diagnostics = observations
        elif is_native_prompt_actor(target):
            target._runtime._diagnostics = observations
            # Output requirements belong to the sealed actor, not to reporting.
            # Binding/rebinding happens before a work can create any clients.
            target._runtime._retain_call_output = bool(
                target.call_output or target.error_output or target.environment is not None)
