"""Common write preparation consumes only the domain's cold target contract."""
from dataclasses import replace
from pathlib import Path

import pytest

from demiflow.collect.document_library import DocumentLibrary
from demiflow.collect.document_library_target import DocumentLibraryTarget, external_content_declarations
from demiflow.execution.contracts.dataflow import thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.outputs.sinks import write_external_content_declarations
from demiflow.objects import LocalObjectStore
from test_runtime_v3_w import kernel


def sealed_write(target):
    from demiflow import data
    from demiflow.execution.pipeline.managed_native import capture_pipeline
    captured = capture_pipeline(lambda: data.from_items([{}]).write(target, mode='append').run(), {})
    return next(node.kernel for node in captured.compiled.graph.nodes if node.kernel.kind == 'WriteOp')


def test_original_sealed_write_projection_never_constructs_domain_or_store(tmp_path, monkeypatch):
    target = DocumentLibraryTarget(DocumentLibrary(tmp_path / 'index', tmp_path / 'objects'), 'request')
    identity = target.recovery_identity()
    spec = sealed_write(target)
    expected = external_content_declarations(identity)
    def forbidden(*args, **kwargs):
        raise AssertionError('Cold common declaration constructed or resolved a domain target')
    monkeypatch.setattr(DocumentLibrary, '__post_init__', forbidden)
    monkeypatch.setattr(LocalObjectStore, '__init__', forbidden)
    monkeypatch.setattr(Path, 'resolve', forbidden)
    assert write_external_content_declarations(spec) == expected
    assert not (tmp_path / 'objects').exists()


def test_only_the_approved_material_write_projects_external_declarations(tmp_path):
    assert write_external_content_declarations(kernel()) == ()
    target = DocumentLibraryTarget(DocumentLibrary(tmp_path / 'index', tmp_path / 'objects'), 'request')
    original = sealed_write(target)
    configuration = thaw_json(original.configuration)
    spec = replace(original, configuration={**configuration,
        'target_kind': 'file', 'target': {'arbitrary': 'business data'}})
    assert write_external_content_declarations(spec) == ()
    with pytest.raises(DataflowError):
        write_external_content_declarations(replace(spec, configuration={**configuration,
            'target': {'arbitrary': 'cannot become a store grant'}}))
    with pytest.raises(DataflowError):
        write_external_content_declarations(object())
