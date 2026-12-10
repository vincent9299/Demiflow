"""Explicit local deployment facts for test-owned connector factories."""
from contextlib import contextmanager


@contextmanager
def local_source_access(dataset, root):
    from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileAction, CompileInputs
    from demiflow.planning.dataflow_compile import capture_graph
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.hosts.capacity import local_capacity_domain
    _, bounds = resolve_runtime_policy({}, {}, provider='local')
    graph = capture_graph(CompileAction(kind='run', source=dataset._source,
        plan=dataset._plan, arguments={}, action_id='action-1'),
        bounds=bounds, inputs=CompileInputs()).graph
    domain, hosts = 'test-original-local-source', ['local']
    bindings = {source: dict(domain_id=domain, host_ids=hosts,
        binding_digest=identity([source, domain, hosts])) for source in graph.sources}
    with local_capacity_domain(str(root.resolve()), source_access_bindings=bindings):
        yield
