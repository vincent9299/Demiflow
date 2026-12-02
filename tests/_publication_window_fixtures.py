"""Original business windows with independently funded real control transport.

The run floor is derived in terminal_replay_admission from the current raw
carrier, seven independent reply workspaces, framing, tail and finite metadata.
These helpers only tighten an actual consumer or seal an actual worker profile;
no runtime grant, ACK, publication fact or transport result is fabricated.
"""
from dataclasses import replace
from test_runtime_v3_terminal_replay_admission import EXECUTION_BYTES, CONTROL_MINIMUM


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
