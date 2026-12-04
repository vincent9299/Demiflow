"""Source ownership changes must retain the original semantic and recovery bytes."""
import hashlib
import json
from pathlib import Path
import pytest
from source_program_boundary_fixtures import capture

_BASE = json.loads((Path(__file__).parent / 'fixtures/source_program_boundary_15d409d7.json').read_text())

@pytest.fixture(scope='module')
def current_projections():
    return capture()

@pytest.mark.parametrize('name', sorted(_BASE['values']))
def test_source_kind_semantics_and_recovery_identity_keep_original_bytes(name, current_projections):
    assert current_projections[name] == _BASE['values'][name]


def test_source_fixture_is_the_original_pre_migration_capture():
    original = Path(__file__).with_name('source_program_boundary_fixtures.py').read_bytes()
    assert hashlib.sha256(original).hexdigest() == _BASE['fixture_sha256']
    assert _BASE['baseline_commit'].startswith('15d409d7')
