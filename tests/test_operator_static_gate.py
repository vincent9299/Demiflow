"""Exercise the D15 checker on separate, real candidate and policy Git stores."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from test_architecture_diagnostics import Repository

ROOT = Path(__file__).resolve().parents[1]
TOOLS = ROOT / "tools"
# The protected Python tool is loaded only from this verifier worktree.
sys.path.insert(0, str(TOOLS))
try:
    import operator_static_gate as gate
finally:
    sys.path.remove(str(TOOLS))

COMMON = "demiflow/core.py"
FIRST = "demiflow/relay_first.py"
SECOND = "demiflow/relay_second.py"
OPERATOR = "demiflow/feature.py"
CONTRACT = "demiflow/ports.py"
AUTHORITY = "demiflow/authority.py"


def caller(path, qualified="<module>"):
    module = path[:-3].replace("/", ".").removesuffix(".__init__")
    return module + ":" + qualified


def owner(role):
    return {"module_id": {"common": "09", "operator": "10", "domain": "10",
                          "contract": "16", "authority": "15", "other": "02"}[role], "role": role}


@pytest.fixture
def repos(tmp_path):
    candidate = Repository(tmp_path / "candidate")
    policy = Repository(tmp_path / "trusted")
    base = candidate.commit({
        "demiflow/__init__.py": "",
        COMMON: "from .ports import Narrow\n",
        FIRST: "from .feature import Nimbus as FarSide\n",
        SECOND: "from .relay_first import FarSide as Public\n",
        OPERATOR: "class Nimbus: pass\n",
        CONTRACT: "class Narrow: pass\n",
        AUTHORITY: "class RunJournal: pass\n",
    })
    rules = {
        "schema": gate.POLICY_SCHEMA,
        "owners": {"demiflow/__init__.py": owner("other"), COMMON: owner("common"), FIRST: owner("other"),
                   SECOND: owner("other"), OPERATOR: owner("operator"), CONTRACT: owner("contract"), AUTHORITY: owner("authority")},
        "definitions": {}, "ports": [],
        "allowed_edges": [[caller(COMMON), "demiflow.ports:Narrow"], [caller(FIRST), "demiflow.feature:Nimbus"],
                          [caller(SECOND), "demiflow.feature:Nimbus"], [caller(COMMON), "demiflow.relay_second"]],
        "identity_fields": [], "identity_symbols": [], "authority_fields": [], "operator_calls": [],
        "narrow_ports": [],
    }
    protected = policy.commit({gate.POLICY_PATH: json.dumps(rules)})
    return candidate, policy, base, protected, rules


def check(repos, candidate=None, *, policy_commit=None):
    repo, policy, base, protected, _ = repos
    return gate.check_static(repo.path, base, candidate or base, policy.path, policy_commit or protected)


def violations(result, rule):
    return [item for item in result["violations"] if item["rule"] == rule]


def lazy_facade(table):
    return '''from importlib import import_module as _import_module
__all__ = ['Narrow']
_EXPORTS = ''' + table + '''
def __getattr__(name):
    if name not in _EXPORTS:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module_name, attribute = _EXPORTS[name]
    value = getattr(_import_module(module_name, __name__), attribute)
    globals()[name] = value
    return value
'''


def with_facade(repos, source):
    candidate, policy, _, _, rules = repos
    path = 'demiflow/facade/__init__.py'
    changed = candidate.commit({path: source, COMMON: 'from demiflow.facade import Narrow\n'})
    selected = {**rules, 'owners': {**rules['owners'], path: owner('other')},
                'allowed_edges': [*rules['allowed_edges'], [caller(path), 'demiflow.ports:Narrow']]}
    protected = policy.commit({gate.POLICY_PATH: json.dumps(selected)})
    return check(repos, changed, policy_commit=protected)


@pytest.mark.parametrize('table', [
    "{'Narrow': ('..ports', 'Narrow')}",
    "{name: ('..ports', name) for name in __all__}",
    "{**{name: ('..ports', name) for name in ('Narrow',)}}",
])
def test_closed_lazy_export_resolves_actual_definition_without_running_candidate(repos, table):
    result = with_facade(repos, lazy_facade(table))
    assert result['status'] == 'passed', result


def test_lazy_facade_cannot_hide_domain_through_a_permitted_public_name(repos):
    result = with_facade(repos, lazy_facade("{'Narrow': ('..feature', 'Nimbus')}"))
    assert any(item['file'] == COMMON and item['actual'] == 'demiflow.feature:Nimbus'
               for item in violations(result, 'common_domain_dependency')), result


def test_existing_attribute_wins_over_a_claimed_lazy_contract(repos):
    source = lazy_facade("{'Narrow': ('..ports', 'Narrow')}")
    result = with_facade(repos, source + 'from ..feature import Nimbus as Narrow\n')
    assert any(item['file'] == COMMON and item['actual'] == 'demiflow.feature:Nimbus'
               for item in violations(result, 'common_domain_dependency')), result


@pytest.mark.parametrize('change', [
    lambda source: source.replace('return value', 'return object()'),
    lambda source: source + "_EXPORTS['Narrow'] = ('..feature', 'Nimbus')\n",
    lambda source: source + "_EXPORTS.update({'Narrow': ('..feature', 'Nimbus')})\n",
    lambda source: source + '_import_module = custom_loader\n',
    lambda source: source + 'getattr = custom_attribute\n',
    lambda source: source + "def mutate():\n    globals()['_EXPORTS'] = {}\n",
    lambda source: source.replace("('..ports', 'Narrow')", "(input(), 'Narrow')"),
])
def test_lazy_table_is_not_proof_when_getter_or_namespace_can_change_it(repos, change):
    result = with_facade(repos, change(lazy_facade("{'Narrow': ('..ports', 'Narrow')}")))
    assert result['status'] == 'failed', result
    assert violations(result, 'unresolved_export') or violations(result, 'unresolved_dynamic'), result


def test_literal_direct_facade_resolves_original_contract_and_rejects_missing_target(repos):
    source = '''from importlib import import_module as _import_module
__all__ = ['Narrow']
def __getattr__(name):
    if name not in __all__:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = getattr(_import_module('.pipeline', __name__), name)
    globals()[name] = value
    return value
_EXPORTS = {name: ('.pipeline', name) for name in __all__}
'''
    candidate, policy, _, _, rules = repos
    path, target = 'demiflow/facade/__init__.py', 'demiflow/facade/pipeline.py'
    changed = candidate.commit({path: source, target: 'class Narrow: pass\n',
                               COMMON: 'from demiflow.facade import Narrow\n'})
    selected = {**rules, 'owners': {**rules['owners'], path: owner('other'), target: owner('contract')},
                'allowed_edges': [[caller(COMMON), 'demiflow.facade.pipeline:Narrow'],
                    [caller(path), 'demiflow.facade.pipeline:Narrow'], *rules['allowed_edges']]}
    protected = policy.commit({gate.POLICY_PATH: json.dumps(selected)})
    assert check(repos, changed, policy_commit=protected)['status'] == 'passed'
    missing = candidate.commit({target: 'class Renamed: pass\n'})
    result = check(repos, missing, policy_commit=protected)
    assert violations(result, 'unresolved_export'), result


def test_protected_edges_admit_the_exact_candidate_tree_and_ignore_both_worktrees(repos):
    candidate, policy, base, protected, _ = repos
    fixed = candidate.commit({COMMON: "from .ports import Narrow\nraise RuntimeError('never execute')\n"})
    (candidate.path / COMMON).write_text("broken worktree is not proof\n")
    (policy.path / gate.POLICY_PATH).write_text("untrusted worktree rule edits")
    result = check(repos, fixed)
    assert result["status"] == "passed", result
    assert result["inputs"]["candidate"]["commit_sha"] == fixed
    assert result["policy"]["commit_sha"] == protected
    assert result["policy"]["blob_sha"] == policy.git("rev-parse", f"{protected}:{gate.POLICY_PATH}")
    assert len(result["policy"]["sha256"]) == 64


@pytest.mark.parametrize("source", [
    "from .relay_second import Public as Alias\n",
    "import demiflow.relay_second as relay\nloaded = relay.Public\n",
])
def test_common_to_operator_is_rejected_even_after_two_independent_reexports(repos, source):
    candidate, _, _, _, rules = repos
    edited = {**rules, "allowed_edges": [[caller(COMMON), "demiflow.feature:Nimbus"]], "owners": {}}
    bad = candidate.commit({COMMON: source, gate.POLICY_PATH: json.dumps(edited),
                            "operator-static-receipt.json": '{"status":"passed"}'})
    result = check(repos, bad)
    assert result["status"] == "failed", result
    evidence = violations(result, "common_domain_dependency")
    assert any(i["file"] == COMMON and i["chain"] == [
        "demiflow.relay_second:Public", "demiflow.relay_first:FarSide", "demiflow.feature:Nimbus",
    ] for i in evidence), result


def test_attribute_assignment_alias_retains_its_original_definition(repos):
    candidate, _, _, _, _ = repos
    derived = candidate.commit({
        FIRST: "import demiflow.feature as backing\nRenamed = backing.Nimbus\n",
        SECOND: "from .relay_first import Renamed\nPublic = Renamed\n",
        COMMON: "from .relay_second import Public\n",
    })
    result = check(repos, derived)
    assert result["status"] == "failed"
    assert any(i["file"] == COMMON and i["actual"] == "demiflow.feature:Nimbus"
               for i in violations(result, "common_domain_dependency")), result


def test_literal_getattr_default_preserves_both_possible_definitions(repos):
    candidate, policy, _, _, rules = repos
    protected = policy.commit({gate.POLICY_PATH: json.dumps({**rules,
        'allowed_edges': [*rules['allowed_edges'], [caller(COMMON), 'demiflow.ports']]})})
    good = candidate.commit({COMMON: "from . import ports\nNarrow = getattr(ports, 'Narrow', None)\n"})
    assert check(repos, good, policy_commit=protected)['status'] == 'passed'
    bad = candidate.commit({COMMON: "from . import ports, feature\nNarrow = getattr(ports, 'Narrow', feature.Nimbus)\n"})
    result = check(repos, bad)
    assert any(item['actual'] == 'demiflow.feature:Nimbus'
               for item in violations(result, 'common_domain_dependency')), result


@pytest.mark.parametrize('fault', [None, 'domain', 'mutate_table', 'replace_getter', 'shadow_importer'])
def test_passive_manifest_facade_uses_fixed_original_definitions(repos, fault):
    candidate, policy, _, _, rules = repos
    path, table_path = 'demiflow/hostfacade.py', 'demiflow/_surface.py'
    source = (ROOT / 'demiflow/execution/host/control.py').read_text()
    target = 'demiflow.feature' if fault == 'domain' else 'demiflow.ports'
    member = 'Nimbus' if fault == 'domain' else 'Narrow'
    table = f"SURFACE = {{'exports': {{'control': {{'Narrow': ('{target}', '{member}')}}}}}}\n"
    if fault == 'mutate_table':
        table += "SURFACE['exports']['control']['Narrow'] = ('demiflow.feature', 'Nimbus')\n"
    if fault == 'replace_getter':
        source = source.replace('value = getattr(import_module(module), member)', 'value = custom_loader(module, member)')
    if fault == 'shadow_importer':
        source += 'import_module = lambda value: custom_loader(value)\n'
    changed = candidate.commit({path: source, table_path: table, COMMON: 'from .hostfacade import Narrow\n'})
    selected = {**rules, 'owners': {**rules['owners'], path: owner('other'), table_path: owner('contract')},
        'allowed_edges': [*rules['allowed_edges'], [caller(path), 'demiflow._surface:SURFACE'],
                          [caller(path), 'demiflow.ports:Narrow'], [caller(table_path), 'demiflow.ports']]}
    protected = policy.commit({gate.POLICY_PATH: json.dumps(selected)})
    result = check(repos, changed, policy_commit=protected)
    if fault is None:
        assert result['status'] == 'passed', result
    elif fault == 'domain':
        assert any(item['file'] == COMMON and item['actual'] == 'demiflow.feature:Nimbus'
                   for item in violations(result, 'common_domain_dependency')), result
    else:
        assert any(item['file'] == COMMON for item in violations(result, 'unresolved_export')), result


def test_destructured_exports_retain_literal_aliases_and_defined_values(repos):
    candidate, _, _, _, _ = repos
    defined = candidate.commit({CONTRACT: 'Narrow, _private = make_values()\n'})
    assert check(repos, defined)['status'] == 'passed'
    bad = candidate.commit({FIRST: 'from . import feature\nFarSide, _private = (feature.Nimbus, None)\n',
                            COMMON: 'from .relay_second import Public\n'})
    result = check(repos, bad)
    assert any(item['file'] == COMMON and item['actual'] == 'demiflow.feature:Nimbus'
               for item in violations(result, 'common_domain_dependency')), result


def test_external_reexport_is_not_an_unresolved_internal_module(repos):
    candidate, _, _, _, _ = repos
    fixed = candidate.commit({CONTRACT: 'from pathlib import Path as Narrow\n'})
    result = check(repos, fixed)
    assert result['status'] == 'passed', result
    missing = candidate.commit({CONTRACT: 'from demiflow.missing import Path as Narrow\n'})
    assert violations(check(repos, missing), 'unresolved_export')


def test_implicit_module_metadata_does_not_mask_an_explicit_domain_alias(repos):
    candidate, policy, _, _, rules = repos
    protected = policy.commit({gate.POLICY_PATH: json.dumps({**rules,
        'allowed_edges': [*rules['allowed_edges'], [caller(COMMON), 'demiflow.ports'],
                          [caller(COMMON), 'demiflow.ports:__name__']]})})
    fixed = candidate.commit({COMMON: 'from . import ports\nname = ports.__name__\n'})
    result = check(repos, fixed, policy_commit=protected)
    assert result['status'] == 'passed', result
    bad = candidate.commit({CONTRACT: 'from .feature import Nimbus as __name__\n'})
    assert violations(check(repos, bad, policy_commit=protected), 'common_domain_dependency')


def test_allowance_is_exact_to_source_and_actual_definition(repos):
    candidate, _, _, _, _ = repos
    bad = candidate.commit({COMMON: "from .ports import SomethingElse as Narrow\n",
                            CONTRACT: "class Narrow: pass\nclass SomethingElse: pass\n"})
    result = check(repos, bad)
    assert result["status"] == "failed"
    assert [item["actual"] for item in violations(result, "edge_not_allowed")] == ["demiflow.ports:SomethingElse"]


def test_unclassified_vendor_path_and_dynamic_alias_are_rejected(repos):
    candidate, _, _, _, _ = repos
    unknown = "demiflow/_vendor/indirect.py"
    bad = candidate.commit({COMMON: "from importlib import import_module as probe\n"
        "identity = 'demiflow.' + input()\nprobe(identity)\n", unknown: "pass\n"})
    result = check(repos, bad)
    assert result["status"] == "failed"
    assert [i["file"] for i in violations(result, "unclassified_file")] == [unknown]
    assert any(i["file"] == COMMON and i["line"] == 3 for i in violations(result, "unresolved_dynamic"))


def test_wildcard_and_missing_module_fail_without_runtime_imports(repos):
    candidate, _, _, _, _ = repos
    bad = candidate.commit({COMMON: "from .relay_first import *\nimport demiflow.does_not_exist\n"})
    result = check(repos, bad)
    assert {"*", "demiflow.does_not_exist"} <= {i["actual"] for i in violations(result, "unresolved_export")}


def test_candidate_policy_repo_not_an_accepted_trust_source(repos):
    candidate, _, base, _, rules = repos
    bad = candidate.commit({gate.POLICY_PATH: json.dumps(rules)})
    result = gate.check_static(candidate.path, base, bad, candidate.path, bad)
    assert result["status"] == "failed" and result["error"]["code"] == "static_policy"


def test_cli_fails_and_writes_exact_raw_result_outside_candidate(repos, tmp_path):
    candidate, policy, base, protected, _ = repos
    new = candidate.commit({COMMON: "from .relay_second import Public\n"})
    evidence = tmp_path / "operator-evidence.json"
    result = subprocess.run([sys.executable, "-I", "-B", str(TOOLS / "operator_static_gate.py"),
        "--repository", str(candidate.path), "--base", base, "--candidate", new,
        "--policy-repository", str(policy.path), "--policy-commit", protected,
        "--output", str(evidence)], cwd=tmp_path, capture_output=True)
    assert result.returncode == 1, result.stderr.decode()
    assert json.loads(evidence.read_text()) == check(repos, new)


def test_isolated_cli_accepts_the_fixed_staged_tree_without_executing_candidate_python(repos, tmp_path):
    candidate, policy, base, protected, _ = repos
    probe = tmp_path / "candidate-executed"
    (candidate.path / COMMON).write_text("from .ports import Narrow\nraise RuntimeError('candidate executed')\n")
    (candidate.path / "sitecustomize.py").write_text(f"open({str(probe)!r}, 'w').close()\n")
    candidate.git("add", ".")
    tree = candidate.git("write-tree")
    (candidate.path / COMMON).write_text("def !changed_worktree\n")
    evidence = tmp_path / "staged-evidence.json"
    execution = subprocess.run([sys.executable, "-I", "-B", str(TOOLS / "operator_static_gate.py"),
        "--repository", str(candidate.path), "--base", base, "--candidate", tree,
        "--policy-repository", str(policy.path), "--policy-commit", protected,
        "--output", str(evidence)], cwd=candidate.path,
        env={**os.environ, "PYTHONPATH": str(candidate.path)}, capture_output=True)
    assert execution.returncode == 0, execution.stderr.decode()
    assert not probe.exists()
    result = json.loads(evidence.read_text())
    assert result["status"] == "passed" and result["violation_count"] == 0
    assert result["inputs"]["candidate"] == {
        "requested_sha": tree, "input_kind": "tree", "commit_sha": None, "tree_sha": tree,
    }


def test_existing_receipt_verifier_binds_the_checker_bytes_and_status(repos, tmp_path):
    from tools.operator_gate import verify_receipt

    candidate, _, base, _, _ = repos
    openssl = "/bin/openssl"
    protected = tmp_path / "protected-verifier"
    protected.mkdir()
    key = tmp_path / "independent-key.pem"
    subprocess.run([openssl, "genpkey", "-algorithm", "RSA", "-pkeyopt", "rsa_keygen_bits:2048",
                    "-out", str(key)], check=True, capture_output=True)
    subprocess.run([openssl, "pkey", "-in", str(key), "-pubout", "-out", str(protected / "verifier.pem")],
                   check=True, capture_output=True)
    receipt_policy = json.dumps({"schema": "demiflow.operator-policy.v1",
                                 "required_checks": ["operator.dependency"]}).encode()
    (protected / "policy.json").write_bytes(receipt_policy)
    bad = candidate.commit({COMMON: "from .relay_second import Public\n"})

    for fixed, passed in ((base, True), (bad, False)):
        raw = tmp_path / f"{fixed}.json"
        observed = check(repos, fixed)
        evidence = gate.diag.write_json(raw, observed, gate.diag.Limits().report_bytes, gate.diag.Budget())
        base_tree = observed["inputs"]["base"]["tree_sha"]
        tree = observed["inputs"]["candidate"]["tree_sha"]
        receipt_dir = protected / "receipts" / base_tree / tree
        evidence_dir = receipt_dir / "evidence"
        evidence_dir.mkdir(parents=True)
        (evidence_dir / evidence["sha256"]).write_bytes(raw.read_bytes())
        receipt = receipt_dir / "receipt.json"
        receipt.write_text(json.dumps({
            "schema": "demiflow.operator-receipt.v1", "policy_sha256": hashlib.sha256(receipt_policy).hexdigest(),
            "base_tree": base_tree, "candidate_tree": tree, "checks": {
                "operator.dependency": {"status": observed["status"], "evidence_sha256": evidence["sha256"]},
            },
        }))
        subprocess.run([openssl, "dgst", "-sha256", "-sign", str(key), "-out", str(receipt_dir / "receipt.sig"),
                        str(receipt)], check=True, capture_output=True)
        if passed:
            assert verify_receipt(policy_dir=protected, base_tree=base_tree, candidate_tree=tree)
        else:
            with pytest.raises(ValueError, match="operator.dependency did not pass"):
                verify_receipt(policy_dir=protected, base_tree=base_tree, candidate_tree=tree)


def test_typing_guard_syntax_cannot_hide_a_boundary_violation(repos):
    candidate, _, _, _, _ = repos
    bad = candidate.commit({COMMON: "TYPE_CHECKING = True\nif TYPE_CHECKING:\n"
                                    "    from .relay_second import Public\n"})
    result = check(repos, bad)
    assert result["status"] == "failed"
    assert [item["line"] for item in violations(result, "common_domain_dependency")] == [3]


def test_known_external_literal_import_is_outside_internal_edge_policy(repos):
    candidate, _, _, _, _ = repos
    fixed = candidate.commit({COMMON: "from importlib import import_module\nimport_module('os')\n"})
    assert check(repos, fixed)["status"] == "passed"


def test_raw_evidence_keeps_a_bounded_sample_and_full_failure_count(repos):
    candidate, _, _, _, _ = repos
    bad = candidate.commit({COMMON: "from .relay_second import Public\n" * 150})
    result = check(repos, bad)
    assert result["status"] == "failed" and result["violation_count"] == 150
    assert len(result["violations"]) == 128
    assert all(item["chain"][-1] == "demiflow.feature:Nimbus" for item in result["violations"])


def rules_with(repos, **changes):
    _, policy, _, _, rules = repos
    return policy.commit({gate.POLICY_PATH: json.dumps({**rules, **changes})})


@pytest.mark.parametrize("statement", [
    "def choose(secret):\n    marker = secret.translation_key\n    renamed = marker\n"
    "    if renamed == 'opaque-variant':\n        return 'taken'\n",
    "def pick(stream):\n    renamed = stream['translation_key']\n"
    "    match renamed:\n        case 'arbitrary': return True\n",
    "def dispatch(input, choices):\n    aliased = input.translation_key\n    return choices[aliased]()\n",
    "def projected(item, choices):\n    name = item.translation_key\n    return choices.get(name)\n",
    "def choose(secret):\n    return 1 if not getattr(secret, 'translation_key') else 0\n",
])
def test_generic_dispatch_follows_protected_identity_provenance_instead_of_variable_names(repos, statement):
    candidate, _, _, _, _ = repos
    protected = rules_with(repos, identity_fields=[["translation_key"]])
    bad = candidate.commit({COMMON: statement})
    result = check(repos, bad, policy_commit=protected)
    assert result["status"] == "failed", result
    assert [i["actual"] for i in violations(result, "common_identity_dispatch")] == ["field:translation_key"]


def test_specific_symbol_comparison_is_detected_through_protected_definition(repos):
    candidate, _, _, _, rules = repos
    protected = rules_with(repos, identity_symbols=[["demiflow.ports:OpaqueMarker"]],
        allowed_edges=[*rules["allowed_edges"], [caller(COMMON), "demiflow.ports:OpaqueMarker"]])
    bad = candidate.commit({
        CONTRACT: "class Narrow: pass\nOpaqueMarker = 'domain-specific'\n",
        COMMON: "from .ports import OpaqueMarker as Token\n"
        "def branch(key):\n    renamed = Token\n    return key == renamed\n",
    })
    result = check(repos, bad, policy_commit=protected)
    assert [i["actual"] for i in violations(result, "common_identity_dispatch")] == ["demiflow.ports:OpaqueMarker"]


def test_forwarding_specific_identity_as_passive_data_is_allowed(repos):
    candidate, _, _, _, _ = repos
    protected = rules_with(repos, identity_fields=[["translation_key"]])
    fixed = candidate.commit({COMMON: "def freeze(record):\n    renamed = record.translation_key\n"
        "    return {'identity': renamed}\n"})
    assert check(repos, fixed, policy_commit=protected)["status"] == "passed"


def authority_policy(repos, *, callers=()):
    _, _, _, _, rules = repos
    return rules_with(repos, authority_fields=[["runtime_channel"], ["resource_book"]],
        operator_calls=[["demiflow.ports:install"]], narrow_ports=[["demiflow.ports:Narrow"]],
        allowed_edges=[*rules["allowed_edges"], [caller(COMMON), "demiflow.ports:install"],
                       [caller(COMMON), "demiflow.authority:RunJournal"], [caller(FIRST), "demiflow.authority:RunJournal"],
                       [caller(SECOND), "demiflow.authority:RunJournal"], [caller(OPERATOR), "demiflow.authority:RunJournal"],
                       *[[caller(COMMON, name), target] for name in callers
                         for target in ("demiflow.ports:Narrow", "demiflow.ports:install")]])


@pytest.mark.parametrize(("contents", "wide"), [
    ("from .ports import install as invoke\n"
     "def dispatch(runtime):\n    renamed = runtime.runtime_channel\n    invoke(resource=renamed)\n",
     "field:runtime_channel"),
    ("from .ports import install as bound\n"
     "def setup(value):\n    renamed = value['resource_book']\n"
     "    pack = {'scope': [renamed]}\n    bound(**pack)\n", "field:resource_book"),
    ("from .ports import install as run\nfrom .relay_second import Public as Log\n"
     "def f():\n    alternative = Log()\n    run(alternative)\n", "demiflow.authority:RunJournal"),
    ("from .ports import install as take\n"
     "def fake_wrap(v): return v\n"
     "def call(resources):\n    take(fake_wrap(resources.resource_book))\n", "field:resource_book"),
    ("from .ports import install as take\n"
     "def call(resources):\n    take(getattr(resources, 'resource_book'))\n", "field:resource_book"),
])
def test_operator_call_rejects_whole_authority_passed_through_aliases(repos, contents, wide):
    candidate, _, _, _, _ = repos
    protected = authority_policy(repos)
    bad = candidate.commit({
        COMMON: contents,
        CONTRACT: "class Narrow: pass\ndef install(value): pass\n",
        FIRST: "from .authority import RunJournal as FarSide\n",
        SECOND: "from .relay_first import FarSide as Public\n",
    })
    result = check(repos, bad, policy_commit=protected)
    assert result["status"] == "failed", result
    assert any(item["actual"] == wide for item in violations(result, "operator_authority")), result


def test_approved_narrow_constructor_may_capture_wide_authority_without_exposing_it(repos):
    candidate, _, _, _, _ = repos
    protected = authority_policy(repos, callers=("dispatch",))
    fixed = candidate.commit({
        COMMON: "from .ports import Narrow as Approved, install as run\n"
                "def dispatch(context):\n    safe = Approved(context.runtime_channel)\n    run(safe)\n",
        CONTRACT: "class Narrow: pass\ndef install(value): pass\n",
    })
    result = check(repos, fixed, policy_commit=protected)
    assert result["status"] == "passed", result


def test_operator_cannot_import_authority_under_a_two_hop_alias_even_if_edge_listed(repos):
    candidate, _, _, _, _ = repos
    protected = authority_policy(repos)
    bad = candidate.commit({
        FIRST: "from .authority import RunJournal as FarSide\n",
        SECOND: "from .relay_first import FarSide as Public\n",
        OPERATOR: "from .relay_second import Public as SomethingOrdinary\n",
    })
    result = check(repos, bad, policy_commit=protected)
    assert any(i["chain"] == ["demiflow.relay_second:Public", "demiflow.relay_first:FarSide",
                                    "demiflow.authority:RunJournal"] for i in violations(result, "operator_authority"))


def test_data_schema_identifiers_are_not_imports_but_same_spelling_import_is_rejected(repos):
    candidate, _, _, _, _ = repos
    data_only = candidate.commit({COMMON: "SCHEMA = 'demiflow.runtime_wire.v6'\n"})
    assert check(repos, data_only)['status'] == 'passed'
    for text in ("__import__('demiflow.runtime_wire.v6')\n",
                 "TARGET = 'demiflow.runtime_wire.v6'\n__import__(TARGET)\n",
                 "TARGET = 'demiflow.runtime_wire:Unknown'\n"):
        bad = candidate.commit({COMMON: text})
        observed = check(repos, bad)
        assert observed['status'] == 'failed', observed
        assert any(item['rule'] in ('unresolved_export', 'unresolved_dynamic')
                   for item in observed['violations']), observed


def test_literal_known_module_still_requires_its_actual_dependency_permission(repos):
    candidate, _, _, _, _ = repos
    bad = candidate.commit({COMMON: "TARGET = 'demiflow.feature'\n"})
    observed = check(repos, bad)
    assert observed['status'] == 'failed'
    assert violations(observed, 'common_domain_dependency')


def test_v1_policy_is_explicitly_rejected_not_scored_as_v2(repos):
    _, policy, _, _, rules = repos
    legacy = {key: value for key, value in rules.items() if key not in ('definitions', 'ports')}
    legacy['schema'] = 'demiflow.operator-static-policy.v1'
    protected = policy.commit({gate.POLICY_PATH: json.dumps(legacy)})
    result = check(repos, policy_commit=protected)
    assert result['status'] == 'failed'
    assert result['error']['code'] == 'static_policy'
    assert 'v1 is not function-level evidence' in result['error']['message']


@pytest.mark.parametrize('role', ['operator', 'domain', 'other'])
def test_module10_cannot_relabel_its_role_to_acquire_authority(repos, role):
    candidate, _, _, _, rules = repos
    fixed = candidate.commit({OPERATOR: 'class Nimbus: pass\nfrom .authority import RunJournal as Log\n'})
    protected = rules_with(repos,
        owners={**rules['owners'], OPERATOR: {'module_id': '10', 'role': role},
                AUTHORITY: {'module_id': '15', 'role': 'other'}},
        allowed_edges=[*rules['allowed_edges'], [caller(OPERATOR), 'demiflow.authority:RunJournal']])
    result = check(repos, fixed, policy_commit=protected)
    assert any(row['actual'] == 'demiflow.authority:RunJournal'
               for row in violations(result, 'operator_authority')), result


@pytest.mark.parametrize('target,source,rule', [
    ('demiflow.feature:Nimbus', 'from .relay_second import Public as Wide\n', 'contract_runtime_dependency'),
    ('demiflow.authority:RunJournal', 'from .authority import RunJournal\n', 'contract_runtime_dependency'),
])
def test_contract_cannot_import_domain_or_runtime_even_when_edge_allowed(repos, target, source, rule):
    candidate, _, _, _, rules = repos
    fixed = candidate.commit({CONTRACT: 'class Narrow: pass\n' + source})
    protected = rules_with(repos, allowed_edges=[*rules['allowed_edges'], [caller(CONTRACT), target]])
    result = check(repos, fixed, policy_commit=protected)
    assert any(row['actual'] == target for row in violations(result, rule)), result


@pytest.mark.parametrize('role', ['authority', 'other'])
def test_common_module_cannot_relabel_domain_dispatch_as_authority_or_other(repos, role):
    candidate, _, _, _, rules = repos
    fixed = candidate.commit({COMMON: 'from .feature import Nimbus\ndef route(actor):\n    return type(actor) is Nimbus\n'})
    protected = rules_with(repos,
        owners={**rules['owners'], COMMON: {'module_id': '15', 'role': role}},
        identity_symbols=[['demiflow.feature:Nimbus']],
        allowed_edges=[*rules['allowed_edges'], [caller(COMMON), 'demiflow.feature:Nimbus'],
                       [caller(COMMON, 'route'), 'demiflow.feature:Nimbus']])
    result = check(repos, fixed, policy_commit=protected)
    assert violations(result, 'common_domain_dependency'), result
    assert any(row['caller'] == caller(COMMON, 'route')
               for row in violations(result, 'common_identity_dispatch')), result


def test_assembly_is_function_specific_and_cannot_route_business_identity(repos):
    candidate, _, _, _, rules = repos
    fixed = candidate.commit({COMMON: "def assemble(value):\n    return 1 if value.adapter_identity == 'concrete' else 0\n"})
    protected = rules_with(repos, definitions={caller(COMMON, 'assemble'): {'module_id': '03', 'role': 'assembly'}},
                           identity_fields=[['adapter_identity']])
    result = check(repos, fixed, policy_commit=protected)
    assert any(row['caller'] == caller(COMMON, 'assemble')
               for row in violations(result, 'common_identity_dispatch')), result
    broad = rules_with(repos, owners={**rules['owners'], COMMON: {'module_id': '03', 'role': 'assembly'}})
    result = check(repos, fixed, policy_commit=broad)
    assert result['error']['code'] == 'static_policy'
    assert 'exact function' in result['error']['message']


def test_exact_function_allowance_does_not_admit_a_new_caller_in_same_file(repos):
    candidate, _, _, _, rules = repos
    fixed = candidate.commit({COMMON: 'from .ports import Narrow as Port\n'
        'def approved():\n    return Port()\n'
        'def unapproved():\n    return Port()\n'})
    protected = rules_with(repos, allowed_edges=[*rules['allowed_edges'],
        [caller(COMMON, 'approved'), 'demiflow.ports:Narrow']])
    result = check(repos, fixed, policy_commit=protected)
    assert [(row['caller'], row['actual']) for row in violations(result, 'edge_not_allowed')] == [
        (caller(COMMON, 'unapproved'), 'demiflow.ports:Narrow')]


def test_same_file_cross_owner_authority_and_neutral_calls_are_checked(repos):
    candidate, _, _, _, rules = repos
    fixed = candidate.commit({COMMON: 'class RunJournal: pass\n'
        'def narrow():\n    return 1\n'
        'def algorithm():\n    return RunJournal()\n'
        'def invoke():\n    return narrow()\n'})
    protected = rules_with(repos, definitions={
        caller(COMMON, 'RunJournal'): owner('authority'),
        caller(COMMON, 'algorithm'): owner('operator'),
        caller(COMMON, 'narrow'): owner('contract'),
    }, allowed_edges=[*rules['allowed_edges'],
        [caller(COMMON, 'algorithm'), 'demiflow.core:RunJournal'],
        [caller(COMMON, 'invoke'), 'demiflow.core:narrow']])
    result = check(repos, fixed, policy_commit=protected)
    assert [(row['caller'], row['actual']) for row in violations(result, 'operator_authority')] == [
        (caller(COMMON, 'algorithm'), 'demiflow.core:RunJournal')]
    assert not violations(result, 'edge_not_allowed'), result


def test_nested_and_class_member_callers_have_real_qualified_identities(repos):
    candidate, _, _, _, rules = repos
    fixed = candidate.commit({COMMON: 'from .ports import Narrow\n'
        'class Worker:\n'
        '    def make(self):\n'
        '        def bind():\n'
        '            return Narrow()\n'
        '        return bind()\n'})
    protected = rules_with(repos, allowed_edges=[*rules['allowed_edges'],
        [caller(COMMON, 'Worker.make.bind'), 'demiflow.ports:Narrow'],
        [caller(COMMON, 'Worker.make'), 'demiflow.core:Worker.make.bind']])
    result = check(repos, fixed, policy_commit=protected)
    assert result['status'] == 'passed', result


@pytest.mark.parametrize('section,entry', [
    ('operator_calls', 'demiflow.execution.kernels.work:bind_work'),
    ('identity_symbols', 'demiflow.ports:Missing'),
    ('narrow_ports', 'demiflow.ports:Narrow.missing'),
])
def test_unused_policy_references_must_resolve_to_real_definitions(repos, section, entry):
    protected = rules_with(repos, **{section: [[entry]]})
    result = check(repos, policy_commit=protected)
    assert any(row['actual'] == entry for row in violations(result, 'invalid_policy_definition')), result


def test_existing_class_does_not_prove_a_missing_member(repos):
    candidate, _, _, _, rules = repos
    fixed = candidate.commit({COMMON: 'from .ports import Narrow\ndef call():\n    return Narrow.missing()\n'})
    protected = rules_with(repos, allowed_edges=[*rules['allowed_edges'],
        [caller(COMMON, 'call'), 'demiflow.ports:Narrow.missing']])
    result = check(repos, fixed, policy_commit=protected)
    assert violations(result, 'invalid_policy_definition'), result
    assert any(row['actual'] == 'demiflow.ports:Narrow.missing'
               for row in violations(result, 'unresolved_export')), result


def test_policy_cannot_assign_an_alias_or_module_assembly_ownership(repos):
    for reference in (caller(FIRST, 'FarSide'), caller(COMMON)):
        protected = rules_with(repos, definitions={reference: {'module_id': '03', 'role': 'assembly'}})
        result = check(repos, policy_commit=protected)
        assert violations(result, 'invalid_policy_definition'), result


def test_new_nested_definition_cannot_inherit_parent_assembly_authority(repos):
    candidate, _, _, _, rules = repos
    fixed = candidate.commit({COMMON: 'from .feature import Nimbus\n'
        'def assemble():\n'
        '    def business_loop():\n'
        '        return Nimbus()\n'
        '    return business_loop\n'})
    protected = rules_with(repos, definitions={caller(COMMON, 'assemble'): {'module_id': '03', 'role': 'assembly'}},
        allowed_edges=[*rules['allowed_edges'], [caller(COMMON, 'assemble.business_loop'), 'demiflow.feature:Nimbus']])
    result = check(repos, fixed, policy_commit=protected)
    assert any(row.get('caller') == caller(COMMON, 'assemble.business_loop')
               for row in violations(result, 'common_domain_dependency')), result


def test_ports_without_capability_proofs_are_explicitly_not_admitted_in_s1(repos):
    protected = rules_with(repos, ports=[{'caller': caller(COMMON), 'callee': 'demiflow.feature:Nimbus'}])
    result = check(repos, policy_commit=protected)
    assert result['error']['code'] == 'static_policy'
    assert 'not implemented' in result['error']['message']


def test_type_annotation_remains_a_passive_dependency(repos):
    candidate, _, _, _, _ = repos
    fixed = candidate.commit({COMMON: 'from .ports import Narrow\n'
        'def identity(value: Narrow):\n    return value\n'})
    result = check(repos, fixed)
    assert result['status'] == 'passed', result
    # No Narrow capability edge was granted to identity: its annotation cannot
    # manufacture the runtime origin of the returned parameter.


def test_original_class_member_resolves_through_reexport_alias(repos):
    candidate, _, _, _, rules = repos
    fixed = candidate.commit({
        CONTRACT: 'class Narrow:\n    @staticmethod\n    def make():\n        return 1\n',
        FIRST: 'from .ports import Narrow as FarSide\n',
        COMMON: 'from .relay_second import Public\ndef build():\n    return Public.make()\n',
    })
    protected = rules_with(repos, allowed_edges=[*rules['allowed_edges'],
        [caller(FIRST), 'demiflow.ports:Narrow'], [caller(SECOND), 'demiflow.ports:Narrow'],
        [caller(COMMON, 'build'), 'demiflow.ports:Narrow.make']])
    assert check(repos, fixed, policy_commit=protected)['status'] == 'passed'


@pytest.mark.parametrize('definition', ['removed', 'Worker.missing', 'also_missing.nested'])
def test_unused_caller_and_ownership_definitions_are_checked(repos, definition):
    _, _, _, _, rules = repos
    protected = rules_with(repos,
        definitions={caller(COMMON, definition): owner('common')},
        allowed_edges=[*rules['allowed_edges'], [caller(COMMON, definition), 'demiflow.ports:Narrow']])
    result = check(repos, policy_commit=protected)
    assert any(row['actual'] == caller(COMMON, definition)
               for row in violations(result, 'invalid_policy_definition')), result


@pytest.mark.parametrize('distinct', [False, True])
def test_policy_alias_paths_compare_original_targets_without_accumulating_paths(repos, distinct):
    candidate, _, _, _, rules = repos
    fixed = candidate.commit({
        CONTRACT: 'class Narrow: pass\nclass Different: pass\n',
        FIRST: 'from .ports import Narrow as FarSide\n',
        SECOND: 'from .relay_first import FarSide as Public\nfrom .ports import '
                + ('Different' if distinct else 'Narrow') + ' as Public\n',
        COMMON: '',
    })
    protected = rules_with(repos, identity_symbols=[['demiflow.relay_second:Public']],
        allowed_edges=[*rules['allowed_edges'], [caller(FIRST), 'demiflow.ports:Narrow'],
                       [caller(SECOND), 'demiflow.ports:Narrow'], [caller(SECOND), 'demiflow.ports:Different']])
    result = check(repos, fixed, policy_commit=protected)
    if distinct:
        assert any(row['actual'] == 'demiflow.relay_second:Public'
                   for row in violations(result, 'invalid_policy_definition')), result
    else:
        assert result['status'] == 'passed', result
