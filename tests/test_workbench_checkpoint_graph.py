"""Mandatory graph compatibility checks, independent of the retired runtime fixture.

The same projection tests remain available in the D19 suite. This guard module
selects their full parameter sets without admitting that suite's intentionally
unavailable legacy execution fixture as a mandatory guard.
"""
from test_ui_d19_projection_fixes import (
    test_fit_control_node_in_v4_preview_has_no_row_traits,
    test_occurrence_scoped_endpoint_validation_remains_strict,
    test_v4_projection_rejects_invalid_step_edges,
    test_v5_graph_identity_survives_state_and_url,
)
