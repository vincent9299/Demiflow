"""Current original source is accepted; repinning a bypass grants nothing."""
import ast
import hashlib
from pathlib import Path

import pytest

from test_operator_static_gate import gate

ROOT = Path(__file__).resolve().parents[1]
P = gate.production
TABLES = {'sealed_loader_v1': P.LOADER_MEMBERS, **P.METADATA_KINDS}


def metadata(module, changed=None):
    path = module.replace('.', '/') + '.py'
    source = (ROOT / path).read_text() if changed is None else changed
    tree = ast.parse(source)
    definitions = gate._index_definitions(tree, module, gate.diag.Budget(), set())
    return {'module': module, 'path': path, 'tree': tree, 'definitions': definitions,
            'source_sha256': hashlib.sha256(source.encode()).hexdigest()}


def certificate(kind, changes=None):
    """Pins are freshly derived even for corrupt input, never stale-hash failures."""
    modules = {reference.partition(':')[0] for reference in TABLES[kind]}
    metas = {module: metadata(module, (changes or {}).get(module)) for module in modules}
    members = {reference: {'owner': owner, 'phase': phase,
                          'module_sha256': metas[reference.partition(':')[0]]['source_sha256'],
                          'ast_sha256': P.digest(P._node(metas[reference.partition(':')[0]], reference))}
               for reference, (owner, phase) in TABLES[kind].items()}
    cert = P.parse({'schema': P.SCHEMA, 'certificates': [
        {'kind': kind, 'members': members, 'facts': [], 'consumers': []}]})[0]
    errors = []
    for meta in metas.values():
        P.observe([cert], meta, lambda reference, path: {'module_id': members[reference]['owner']},
                  lambda *error: errors.append(error))
    return cert, errors


@pytest.mark.parametrize('kind', TABLES)
def test_current_complete_passive_members_have_actual_semantic_proof(kind):
    cert, errors = certificate(kind)
    assert not errors
    assert cert['observed'] == set(TABLES[kind])
    # This is a member/semantic receipt, not permission to omit real consumers
    # or the symbolic registry's worker/operator prerequisite certificates.
    if kind == 'symbolic_registry_v1':
        assert cert['metadata_routes']
        assert {symbol for _, _, symbol in cert['metadata_symbols']} == P.REGISTRY_SYMBOLS
        P.finish([cert], lambda *error: errors.append(error))
        assert errors and not cert['valid']


MUTATIONS = [
    ('sealed_loader_v1', P.PLAN, 'identity(code_identity) != identity(expected_pin)', 'False'),
    ('sealed_loader_v1', P.PLAN, "programs != sealed.programs or physical.constants_ref != sealed.constants_ref", 'False'),
    ('sealed_loader_v1', P.PLAN, 'set(pin["programs"]) != expected', 'False'),
    ('sealed_loader_v1', P.PLAN, "manifest.get('occurrence_id') != node.occurrence_id", 'False'),
    ('sealed_loader_v1', P.PLAN, 'if not _matches_original_program(kind, value, code_identity):', 'if False:'),
    ('sealed_loader_v1', P.PLAN, 'manifest = _verified_program_manifest(ref, expected_pin=expected_pin, store=store, bounds=bounds)',
     'manifest = unverified_manifest(ref)'),
    ('sealed_loader_v1', P.PLAN, 'node.program_ref, expected_pin=pin["programs"][node.occurrence_id]',
     'node.program_ref, expected_pin=other_pin'),
    ('sealed_loader_v1', P.PLAN, "if type(value) is not tuple or len(value) != len(binding['members']):", 'if False:'),
    ('sealed_loader_v1', P.PICKLE, 'store.read_into(ref, buffer)', 'cloudpickle.loads(buffer)\n    store.read_into(ref, buffer)'),
    ('sealed_loader_v1', P.PICKLE, 'stream.writelines(chunks)', 'stream.write(next(iter(chunks)))'),
    ('sealed_loader_v1', P.PICKLE, 'if position != maximum:', 'if False:'),
    ('sealed_loader_v1', 'demiflow.execution.storage.objects:', 'digest.hexdigest() != ref.digest', 'False'),
    ('sealed_loader_v1', 'demiflow.execution.storage.objects:',
     'for _ in self._read(ref, max_bytes=max(1, ref.size_bytes), destination=destination, root_lease=root_lease):\n                pass',
     'for _ in self._read(ref, max_bytes=max(1, ref.size_bytes), destination=destination, root_lease=root_lease):\n                break'),
    ('sealed_loader_v1', 'demiflow.execution.storage.reading:', 'size != ref.size_bytes or digest.hexdigest() != ref.digest', 'False'),
    ('sealed_loader_v1', 'demiflow.execution.storage.io_pause:', 'return function(self, *args, **kwargs)', 'return None'),
    ('public_identity_v1', 'demiflow.execution.contracts.scalar_values:', 'if remaining < 0:', 'if False:'),
    ('public_identity_v1', 'demiflow.execution.contracts.scalar_values:', 'if depth > 16 or count > 100000:', 'if False:'),
    ('public_identity_v1', 'demiflow.execution.contracts.scalar_values:', 'if node is None:', 'if False:'),
    ('symbolic_registry_v1', P.KINDS_MODULE + ':', '"native_input_view"),', '"unknown_role"),'),
    ('symbolic_registry_v1', P.KINDS_MODULE + ':', 'demiflow.planning.dataflow_models:build_model_factory', 'demiflow.unknown:resolve'),
    ('symbolic_registry_v1', P.KINDS_MODULE + ':', 'return _KINDS', 'return resolve_unknown()'),
    ('symbolic_registry_v1', P.KINDS_MODULE + ':', 'TASK_KINDS = kinds_with(\'task\')', 'TASK_KINDS = __import__("unknown")'),
    ('symbolic_registry_v1', P.REGISTRY_MODULE + ':', 'return _OPERATOR_REGISTRY', 'return dynamic_registry()'),
    ('symbolic_registry_v1', P.COMPILE_MODULE + ':', 'function = getattr(importlib.import_module(module_name), name, None)', 'function = unknown_resolver(symbol)'),
    ('symbolic_registry_v1', P.COMPILE_MODULE + ':', "declared = declaration_lowering(facts['model'])", "declared = declaration_lowering(facts['model'])\n    declared = unknown_symbol"),
    ('symbolic_registry_v1', P.COMPILE_MODULE + ':', 'definition = registry.get(kind)', 'definition = other_registry.get(kind)'),
    ('symbolic_registry_v1', P.NATIVE_MODULE + ':', 'return DECLARATION_LOWERINGS.get(variant)', 'return unknown_resolver(variant)'),
]


@pytest.mark.parametrize('kind,prefix,before,after', MUTATIONS)
def test_repinning_current_source_cannot_remove_validation_or_add_a_resolver(kind, prefix, before, after):
    module = prefix.removesuffix(':')
    original = (ROOT / (module.replace('.', '/') + '.py')).read_text()
    assert before in original
    cert, errors = certificate(kind, {module: original.replace(before, after)})
    assert errors and cert['failed'], (kind, prefix, before)


def test_missing_actual_storage_or_helper_member_cannot_claim_loader_proof():
    cert, errors = certificate('sealed_loader_v1')
    assert not errors
    for name in (P.PLAN + '_verified_program_manifest',
                 'demiflow.execution.storage.objects:RunArtifactStore._read'):
        claim = {key: cert[key] for key in ('kind', 'members', 'facts', 'consumers')}
        claim['members'] = {key: value for key, value in cert['members'].items() if key != name}
        with pytest.raises(ValueError, match='complete original chain'):
            P.parse({'schema': P.SCHEMA, 'certificates': [claim]})


def test_actual_scalar_nested_definition_is_neutral16_not_the_old_reexport():
    new = metadata('demiflow.execution.contracts.scalar_values')
    old = metadata('demiflow.data.runtime_contract')
    assert isinstance(P._node(new, new['module'] + ':check_size.visit'), ast.FunctionDef)
    with pytest.raises(ValueError, match='absent or ambiguous'):
        P._node(old, old['module'] + ':check_size.visit')


@pytest.mark.parametrize('target', [P.PLAN + 'verify_dataflow_program',
                                  P.PICKLE + 'load_payload', P.PICKLE + 'load_private_payload',
                                  P.NATIVE_MODULE + ':declaration_lowering'])
def test_new_consumer_cannot_inherit_original_loader_or_resolver(target):
    kind = 'symbolic_registry_v1' if target.startswith(P.NATIVE_MODULE + ':') else 'sealed_loader_v1'
    cert = {'kind': kind, 'valid': True, 'seen_consumers': set()}
    errors = []
    P.check_consumer([cert], 'demiflow.unknown:invoke', target, lambda *error: errors.append(error))
    assert errors and not cert['valid']
