"""Bounded dependencies inherited from trusted input Records, never URI guesses."""
from demiflow.execution.contracts.dataflow import MAX_RECORD_MATERIAL_REFS, validate_record_material_refs
from demiflow.execution.contracts.dataflow_errors import DataflowError


def collect_material_dependencies(material_sets):
    """Union original material-reference sets within the existing Record limit."""
    materials = {}
    for references in material_sets:
        for reference in validate_record_material_refs(references):
            materials[reference] = None
            if len(materials) > MAX_RECORD_MATERIAL_REFS:
                raise DataflowError('BUDGET_EXCEEDED', 'business batch exceeds the material reference budget')
    return validate_record_material_refs(tuple(materials))
