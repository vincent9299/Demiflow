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

    def __exit__(self, *exc):
        return False


_NONE = _NoSample()


class _RequestSample:
    def __init__(self, observe):
        self.observe = observe
        self.started = time.monotonic_ns()
        self.error = 0

    def __enter__(self):
        return self

    def status(self, code):
        self.error = int(code >= 400)

    def __exit__(self, kind, value, traceback):
        try:
            self.observe(max(0, time.monotonic_ns() - self.started),
                         1 if kind is not None else self.error)
        except Exception:
            pass
        return False


def request_sample(observations, batch_size=1):
    """Choose before constructing a timer; never inspect the request or result."""
    if observations is not None:
        try:
            observe = observations.sample('request_timing', batch_size)
            if observe is not None:
                return _RequestSample(observe)
        except Exception:
            pass
    return _NONE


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
