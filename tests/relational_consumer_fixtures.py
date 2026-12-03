"""Exact component snapshot persistence and confirmed public write facts."""
from demiflow.execution.compiler_support.dataflow_compile_inputs import CompileInputs
from demiflow.execution.kernels.operator import IMAGE_MEDIA_TYPE


def persisted_snapshot(kernel, services):
    """Persist actual kernel bytes before invoking its ArtifactRef restore port."""
    raw = kernel.snapshot()
    assert type(raw) is bytes
    return services.store.put(iter((raw,)), max_bytes=len(raw), media_type=IMAGE_MEDIA_TYPE)


def sole_write_receipt(result):
    """Select the original sole WriteOp ACK, without fabricating a legacy receipt."""
    receipt, = result.write_receipts.values()
    assert receipt['status'] == 'committed'
    # Whole WriteOp projects the original target receipt directly. Batch
    # scopes retain their explicit native receipt envelope.
    return receipt['data']['native'] if 'native' in receipt['data'] else receipt


def run_stats(dataset, **options):
    """Use the public RunResult and the original driver observation callback."""
    observed = []
    after = options.pop('on_drain', None)
    def drain(stats):
        observed.append(stats)
        if after is not None:
            return after(stats)
    result = dataset.run(on_drain=drain, **options)
    assert result.completion == 'source_exhausted'
    assert len(observed) == 1 and observed[0].emitted == result.committed_output_rows
    return observed[0]


def run_lance_write(dataset, target):
    """Compose the graph write barrier and original confirmed native receipt."""
    from demiflow.lance.model import LanceWriteReceipt
    native = sole_write_receipt(dataset.write(target, mode=target.mode).run())
    assert native['status'] == 'committed'
    return LanceWriteReceipt.from_dict(native['data'])


def execution_memory(original, *, graph_metadata_bytes=1 << 20, raw_window_bytes=65536 + 4):
    """Fund control separately; callers preserve explicit row/batch/state windows.

    Process bootstrap holds three 64KiB+4 raw carrier copies, seven 64KiB
    replies, 20KiB framing and the existing 64KiB optional tail. These small
    graphs retain at most the declared 1MiB metadata allowance above bootstrap.
    The unchanged planner reserves one eighth of total memory for this owner.
    This is a finite fixture grant, not a promise that every graph fits it.
    """
    control = 3 * raw_window_bytes + 7 * 65536 + 20 * 1024 + 64 * 1024
    needed = 8 * (control + graph_metadata_bytes)
    rounded = ((needed + (1 << 20) - 1) // (1 << 20)) * (1 << 20)
    return max(original, rounded)


def funded_graph_memory(dataset, original, limits):
    """Fund unchanged declared business profiles beside the control fraction.

    Query the passive graph only: no source opens, actor instances, seal or run.
    Sum every original minimum conservatively; this fixture does not depend on
    optional planner slack or shrink the original row/batch/state ceilings.
    """
    from demiflow.planning.dataflow_policy import resolve_runtime_policy
    from demiflow.planning.dataflow_compile import lower_action
    from test_runtime_v3_codec_profile_groups import request
    base = execution_memory(original)
    _, bounds = resolve_runtime_policy({}, {**limits, 'memory_bytes': base}, provider='local')
    graph = lower_action(request(dataset), bounds=bounds, inputs=CompileInputs()).graph
    business = sum(node.kernel.profile.requests.get('memory_bytes', 0) for node in graph.nodes)
    total = max(base, (8 * business + 6) // 7)
    return ((total + (1 << 20) - 1) // (1 << 20)) * (1 << 20)


def whole_write_facts(run, action_id='action-1'):
    """Read the real child scopes declared by this original sealed graph."""
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    from demiflow.execution.journal.dataflow_stage_facts import iter_graph_write_facts
    bundle = load_execution_plan(run.directory, action_id)
    scopes = {node.occurrence_id: node.kernel.configuration['commit_scope']
              for node in bundle['graph'].nodes if node.kernel.kind == 'WriteOp'}
    assert scopes and set(scopes.values()) == {'whole'}
    return list(iter_graph_write_facts(run.journal, action_id, scopes, bounds=bundle['physical'].bounds))


def read_recovery_image(run, fact):
    from demiflow.execution.storage.state_artifacts import StateArtifacts
    from demiflow.execution.contracts.dataflow_codec import decode_wire_document
    from demiflow.execution.seal.sealed_plans import load_execution_plan
    bounds = load_execution_plan(run.directory, fact['action_id'])['physical'].bounds
    carrier = StateArtifacts(run).read(fact['prepared']['state']['dataflow-cut-v3'])
    return decode_wire_document(carrier['image'], type_name='RecoveryImage', bounds=bounds)
