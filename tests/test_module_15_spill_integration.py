"""Real 09 artifact producer audit; missing query transport is an explicit double.

M04-C04/direct-memory-spill. This success expectation remains unweakened while
09 completes v12 kernel_scope forwarding; it is separate from module contracts.
"""
from test_module_15_kernel_spill import original,worker_artifact_case


def test_actual_m09_forwards_scope_to_original_staging(original):
    worker_artifact_case(original,actual_client=True)
