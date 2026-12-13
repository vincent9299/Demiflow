"""Common registered-input admission; preparation remains the execution gate."""

from demiflow.forge import project_workspace as ws
from demiflow.forge.project_bindings import extract_arguments, registered_inputs, resolve_arguments


def describe(root, entry, *, params, limits=None):
    from demiflow.forge.runs.inspector import run_operation
    from demiflow.forge.runs.domain import preparation_lock

    with preparation_lock() as lease:
        return run_operation(
            "run_admission",
            root,
            entry=entry,
            params=params,
            limits=limits,
            _pass_fds=(lease,),
        )


def describe_in_worker(root, entry, *, table_resolver, params, limits=None):
    root, workspace, _ = ws.load_workspace(root)
    admitted, path = registered_inputs(root, workspace, entry, params, limits)
    parameters = ws.read_control(path) if path else params
    arguments = resolve_arguments(root, workspace, parameters, table_resolver=table_resolver)
    raw_args, _ = extract_arguments(parameters)
    pending = [raw_args]
    outputs = 0
    while pending:
        value = pending.pop()
        if type(value) is dict:
            if value.get('kind') == 'output':
                outputs += 1
            else:
                pending.extend(value.values())
        elif type(value) is list:
            pending.extend(value)
    # Never claim that discovery or this inexpensive prerequisite projection
    # replaces the checker on effective output bindings and sealed sources.
    return dict(
        format="demiflow_forge_runtime_admission_v1",
        status="requires_prepare",
        entry=entry,
        parameter_path=params if path else None,
        limits=admitted,
        execution="native_local_only",
        output_binding='explicit' if outputs else 'compiled_targets',
        queue=False,
        checks_pending=[
            "effective_native_check",
            "source_and_environment_seal",
            "fixed_inputs_and_outputs",
            "deployment_capacity",
            "write_ahead_reservations",
        ],
        resources=dict(
            scratch="active_private",
            evidence="retained_recovery",
            history="seals_journal_logs_metrics_diagnostics",
            outputs="native_committed_versions",
        ),
    )
