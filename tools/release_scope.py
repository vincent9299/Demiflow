"""The complete merge guard policy, also installed with the release hooks."""
import hashlib
import json
from pathlib import PurePosixPath

# What may cross a package or module boundary, and the inventories that record it.
GUARDS = (
    # The approved public entry and professional lazy writes replace the old
    # retired-entry assertions; default execution must never request a cut.
    'tests/test_dataset_run_entry.py',
    'tests/test_professional_write_api.py',
    'tests/test_stable_handoff_api.py',
    'tests/test_action_heartbeat.py',
    'tests/test_journal_hot_rollback.py',
    'tests/test_transport_cleanup_receipts.py',
    'tests/test_public_run_report.py',
    'tests/test_operator_checkpoint_default.py',
    'tests/test_operator_checkpoint_fused_expansion.py',
    'tests/test_operator_checkpoint_shared.py',
    'tests/test_resource_passive_mapping.py',
    'tests/test_passive_operator_identity.py',
    'tests/test_package_dependency_ratchet.py',
    'tests/test_package_cold_imports.py',
    'tests/test_workbench_engine_boundary.py',
    'tests/test_program_materials.py',
    'tests/test_workbench_plan_details.py',
    'tests/test_minimal_run_facts.py',
    'tests/test_workbench_checkpoint_graph.py',
    'tests/test_workbench_project_boundary.py',
    'tests/test_p1_*.py',
    'tests/test_p4_managed_cleanup.py',
    'tests/test_compile_contract_inventory.py',
    'tests/test_dataflow_compile_inputs.py',
    'tests/test_dataflow_configuration.py',
    'tests/test_pre_v3_retention.py',
    'tests/test_public_sdk_docstrings.py',
    'tests/test_prompt_error_table.py',
    'tests/test_handoff_documented_flows.py',
    'tests/test_engine_known_state.py',
    'tests/test_merge_gate.py',
    'tests/test_architecture_boundaries.py',
    'tests/test_native_without_optional_carriers.py',
    'tests/test_datafusion_execution.py',
    'tests/test_native_queue_retirement.py',
    'tests/test_retired_domain_contracts.py',
    'tests/test_search_request_shares.py',
    'tests/test_search_predicate_state.py',
    'tests/test_search_ordinary_kernel.py',
    'tests/test_operator_metrics.py',
    'tests/test_runtime_v3_ray_polling.py',
    'tests/test_graph_custom_write.py',
    'tests/test_forge_explicit_write_submission.py',
    'tests/test_forge_run_actor.py',
    'tests/test_driver_control_budget.py',
    'tests/test_control_frame_admission.py',
    'tests/test_allocation_program_scratch.py',
    'tests/test_driver_diagnostics_owner.py',
    'tests/test_driver_diagnostics_production.py',
    'tests/test_control_release_progress.py',
    'tests/test_direct_callback_close_boundary.py',
    'tests/test_local_delivery_pause_order.py',
    'tests/test_artifact_object_leases.py',
    'tests/test_chunk_object_reconciliation.py',
    'tests/test_chunk_scope_accounting.py',
    'tests/test_ordered_union.py',
    'tests/test_checkpoint_rpc_read_admission.py',
    'tests/test_independent_source_residency.py',
    'tests/test_source_domain_candidates.py',
    'tests/test_common_document_read.py',
    'tests/test_read_object_retirement.py',
    'tests/test_chunk_local_boundary.py',
    'tests/test_chunk_snapshot_material.py',
    'tests/test_chunk_completed_capture.py',
    'tests/test_whole_replica_targets.py',
    'tests/test_replica_target_candidates.py',
    'tests/test_incremental_suffix_capabilities.py',
    'tests/test_incremental_single_worker_capabilities.py',
    'tests/test_collect_flow_contract.py',
    'tests/test_runtime_v3_codec_profile_groups.py',
    'tests/test_stream_threads.py',
    'tests/test_unified_map_callbacks.py',
    'tests/test_unified_map_batches.py',
    'tests/test_execution_control_route.py',
    'tests/test_execution_control_sdk.py',
    'tests/test_execution_slots_runtime.py',
    'tests/test_execution_shares.py',
    'tests/test_map_fetch_local_source.py',
    'tests/test_control_response_decode.py',
    'tests/test_failure_workspace_bound.py',
    'tests/test_operator_failure_boundary.py',
    'tests/test_physical_history_projection.py',
    'tests/test_chunk_scope_custody.py',
    'tests/test_chunk_source_reader.py',
    'tests/test_chunk_control.py',
    'tests/test_chunk_input.py',
    'tests/test_chunk_assignment.py',
    'tests/test_chunk_source_runtime.py',
    'tests/test_chunk_output.py',
    'tests/test_chunk_terminal_publication.py',
    'tests/test_output_manifest_v4.py',
    'tests/test_output_schema_evolution.py',
    'tests/test_output_combine_v4.py',
    'tests/test_output_v4_closure.py',
    'tests/test_checkpoint_publication_membership.py',
    'tests/test_checkpoint_trigger_contract.py',
    'tests/test_chunk_publication_capture.py',
    'tests/test_drained_terminal_output.py',
    'tests/test_chunk_work_release.py',
    'tests/test_chunk_work_authority.py',
    'tests/test_chunk_delivery_lifetime.py',
    'tests/test_chunk_driver_handoff.py',
    'tests/test_shared_control_failure_workspace.py',
    'tests/test_write_selection_projection.py',
    'tests/test_forge_release_boundaries.py',
    'tests/test_release_gate.py',
    'tests/test_m16_contract_boundaries.py',
)

# The remaining frozen owners. The four business queue implementations were
# retired together with their SDK/driver/wire consumers by decision D15.
FROZEN = {'demiflow/execution/contracts/exchange.py': 'ef3eebd8df881b09f62e86002924fde991e276f499cd27e9b6bcf359ec0f84ce',
 'demiflow/planning/dag.py': 'be22c2dc4914e24731cc68690949ddc07481f53112b500562c8946bb7ed65728',
 # Additive passive is_plain_mapping port: returns bool, never a resource or
 # mutable backing. The guard above rejects custom mappings without hooks.
 'demiflow/resources/contracts.py': '3b31db09374f687d8c9f2090a38ff612befdc91087904e1c722406c380ee20e2'}

FAST = ('tests/test_compile_contract_inventory.py', 'tests/test_package_dependency_ratchet.py',
        'tests/test_public_sdk_docstrings.py', 'tests/test_passive_operator_identity.py',
        'tests/test_m16_contract_boundaries.py')
RETIRED = tuple('demiflow/execution/' + name + '.py'
                for name in ('queue_execution', 'queue_sinks', 'queue_source', 'raw_fetch'))
SCHEMA = 'demiflow.merge.v2'


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def roster(paths):
    """Reconstruct from Git object names, without importing candidate code."""
    paths = set(paths)
    files = []
    for pattern in GUARDS:
        found = ([pattern] if pattern in paths else
                 sorted(p for p in paths if PurePosixPath(p).match(pattern)) if '*' in pattern else [])
        if not found:
            raise ValueError('Missing guard: ' + pattern)
        files.extend(p for p in found if p not in files)
    return files


def summary(batch):
    """A passed JUnit count alone cannot prove that the requested files ran."""
    items, reports = batch['items'], batch['reports']
    by_node = {node: [] for node in items}
    if (len(by_node) != len(items) or not items or batch['collection_errors'] or batch['deselected']
            or {node.split('::', 1)[0] for node in items} != set(batch['files'])):
        raise ValueError('Incomplete or duplicate guard collection')
    subtests = {}
    for report in reports:
        if report['nodeid'] not in by_node:
            raise ValueError('Unexpected guard report')
        node = report['nodeid']
        if 'subtest' in report:
            sub = report['subtest']
            subtests[node] = subtests.get(node, 0) + 1
            if sub['schema'] != 'pytest.subtest.v1' or sub['index'] != subtests[node]:
                raise ValueError('Invalid subtest sequence for ' + node)
        by_node[node].append(report)
    if subtests != batch['subtests']:
        raise ValueError('Incomplete guard subtests')
    failed, skipped = [], 0
    for node, phases in by_node.items():
        ordinary = [p['when'] for p in phases if 'subtest' not in p]
        if any(p['outcome'] == 'failed' for p in phases):
            failed.append(node)
        elif any(p['outcome'] == 'skipped' for p in phases):
            skipped += 1
        elif (ordinary != ['setup', 'call', 'teardown']
              or any(p['outcome'] != 'passed' or p.get('wasxfail') is not None or p.get('rerun')
                     or ('subtest' in p and p['when'] != 'call') for p in phases)):
            raise ValueError('Invalid phases for ' + node)
    return dict(passed=len(items) - len(failed) - skipped, skipped=skipped, failed=failed)


def verified(batch, identity, files):
    if batch['identity'] != digest(identity) or batch['files'] != files or batch['returncode'] != 0:
        raise ValueError('Guard batch identity, roster or exit status mismatch')
    if batch['sha256'] != digest({k:v for k,v in batch.items() if k != 'sha256'}):
        raise ValueError('Guard batch evidence changed')
    counts = summary(batch)
    if counts['failed'] or counts['skipped']:
        raise ValueError('Non-passing guard batch')
    return counts['passed']


def verify_coverage(result, files, parents):
    """Used both at merge time and by the independent installed validator."""
    identity = result['identity']
    if (result['schema'] != SCHEMA or identity['parents'] != parents
            or identity['root'] != result['tree'] or not identity['env']['packages'] or not identity['env']['options']
            or identity['tree'] != result['git_tree'] or result['guard_files'] != files):
        raise ValueError('Guard candidate or roster mismatch')
    groups = identity['groups']
    if (not 1 <= len(groups) <= 3 or groups[0] != [f for f in FAST if f in files]
            or sorted(f for group in groups for f in group) != sorted(files)):
        raise ValueError('Guard schedule does not cover the full roster')
    if len(result['batches']) != len(groups):
        raise ValueError('Missing guard batch')
    total = sum(verified(batch, identity, group) for batch, group in zip(result['batches'], groups))
    tests = result['tests']
    if total != tests['passed'] or tests['returncode'] or tests['failed'] or tests['skipped']:
        raise ValueError('Guard passed count mismatch')
