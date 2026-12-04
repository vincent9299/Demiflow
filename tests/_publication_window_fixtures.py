"""Original business windows with independently funded real control transport.

The run floor is derived in terminal_replay_admission from the current raw
carrier, seven independent reply workspaces, framing, tail and finite metadata.
These helpers only tighten an actual consumer or seal an actual worker profile;
no runtime grant, ACK, publication fact or transport result is fabricated.
"""
from dataclasses import replace
# Same finite transport formula as terminal_replay_admission, kept outside test
# modules so code-pin of a test's pure business function gains no test graph.
CONTROL_MINIMUM = 3*(64*1024+4) + 7*64*1024 + 20*1024 + 64*1024
EXECUTION_BYTES = ((8*(CONTROL_MINIMUM+(1<<20))+(1<<20)-1)//(1<<20))*(1<<20)


def execution_bytes_for(provider):
    """Fund the actual carrier's raw receive plus independent reply windows."""
    if provider == 'local':
        return EXECUTION_BYTES
    if provider != 'ray_core':
        raise ValueError('Unknown publication test carrier')
    from demiflow.execution.contracts.recovery_contract import MAX_DOCUMENT_BYTES
    # Ray keeps its original aggregate pull beside a possible K3 reply.
    minimum = 3*(2*MAX_DOCUMENT_BYTES) + 7*64*1024 + 20*1024 + 64*1024
    return ((8*(minimum+(1<<20))+(1<<20)-1)//(1<<20))*(1<<20)


def narrow_consumer(monkeypatch, resident_bytes):
    """Keep the consumer's original credit without changing the sealed run."""
    from demiflow.execution.outputs.dataflow_handles import RuntimeActionHandle
    original = RuntimeActionHandle.__init__
    def initialize(handle, execution, *, bounds):
        original(handle, execution, bounds=bounds)
        handle._bounds = replace(bounds, max_resident_bytes=min(bounds.max_resident_bytes, resident_bytes))
    monkeypatch.setattr(RuntimeActionHandle, '__init__', initialize)


def fixed_terminal(monkeypatch, resident_bytes):
    """Seal the historical terminal window before real admission and launch."""
    from demiflow.execution.action_driver import services
    from demiflow.planning import dataflow_compile
    from demiflow.execution.contracts.dataflow import TERMINAL_WORKSPACE
    original = dataflow_compile.terminal_budget
    resolve = services.resolve_action_runtime
    def terminal(*args, **kwargs):
        budget = original(*args, **kwargs)
        return budget._replace(configuration={**budget.configuration,
            'terminal_memory': {'schema': TERMINAL_WORKSPACE, 'resident_bytes': resident_bytes}},
            profile=replace(budget.profile, requests={**budget.profile.requests, 'memory_bytes': resident_bytes}),
            codec_window=None)
    def unfused(request):
        policy, bounds = resolve(request)
        return replace(policy, fusion=False), bounds
    monkeypatch.setattr(dataflow_compile, 'terminal_budget', terminal)
    monkeypatch.setattr(services, 'resolve_action_runtime', unfused)


def fixed_write_worker(monkeypatch, resident_bytes):
    """Keep the original pre-publication codec grant on its current WriteOp."""
    from demiflow.planning import dataflow_compile
    original = dataflow_compile.compile_write
    def compile_write(*args, **kwargs):
        kernel = original(*args, **kwargs)
        from demiflow.execution.contracts.dataflow import thaw_json
        return replace(kernel, configuration=thaw_json(kernel.configuration), profile=replace(kernel.profile,
            requests={**kernel.profile.requests, 'memory_bytes': resident_bytes}))
    monkeypatch.setattr(dataflow_compile, 'compile_write', compile_write)


def fixed_publication(monkeypatch, resident_bytes):
    """Seal the original native conversion window on the current write node."""
    from demiflow.planning import dataflow_compile
    from demiflow.execution.scheduler.dataflow_publication_budget import with_publication_workspace
    original = dataflow_compile.compile_write
    def compile_write(*args, **kwargs):
        return with_publication_workspace(original(*args, **kwargs), resident_bytes)
    monkeypatch.setattr(dataflow_compile, 'compile_write', compile_write)
