"""Exercise promotion through real Git refs and a local push, using private release evidence."""
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from tools import release_gate as gate


def save(path, value):
    path.write_text(json.dumps(value))
    return gate.ref(path)


def git(repo, *args, success=True):
    env = {k: v for k, v in os.environ.items() if not k.startswith('GIT_')}
    result = subprocess.run(['git', *args], cwd=repo, env=env, capture_output=True, text=True)
    if success:
        assert result.returncode == 0, result.stderr
    return result


def guard_receipt(repo, directory):
    policy = gate.release_scope
    files = policy.roster(gate.git(repo, 'ls-tree', '-r', '--name-only', 'HEAD').splitlines())
    tree = gate.git(repo, 'rev-parse', 'HEAD^{tree}')
    groups = [list(policy.FAST), [f for f in files if f not in policy.FAST]]
    identity = dict(root=str(repo), env=dict(packages='fixture', options='fixture'),
                    tree=tree, groups=groups, parents=gate.git(repo, 'show', '-s', '--format=%P').split(),
                    target=str((directory/'gate.json').resolve()), policy=gate.digest(Path(policy.__file__)))
    batches = []
    for group in groups:
        items = [f + '::test_example' for f in group]
        reports = [dict(nodeid=n, when=phase, outcome='passed') for n in items for phase in ('setup','call','teardown')]
        raw = dict(files=group, identity=policy.digest(identity), returncode=0, collection_errors=[],
                   deselected=[], subtests={}, items=items, reports=reports)
        batches.append(dict(raw, sha256=policy.digest(raw)))
    return dict(schema=policy.SCHEMA, tree=str(repo), state='passed', identity=identity, batches=batches,
                git_tree=tree, ok=True, tree_bound=True, frozen_differences=[], missing_guards=[],
                guard_files=files, tests=dict(passed=len(files), returncode=0, failed=[], skipped=0))


@pytest.fixture
def checkout(tmp_path):
    repo = tmp_path / 'repo'
    repo.mkdir()
    git(repo, 'init', '-q', '-b', 'main')
    git(repo, 'config', 'user.name', 'Fixture')
    git(repo, 'config', 'user.email', 'fixture@example.org')
    known = 'docs/engine-known-state/fixture.json'
    (repo / known).parent.mkdir(parents=True)
    save(repo / known, {'lanes': {'standard': {'collection': {'files': {}}}}, 'entries': []})
    (repo / 'tests').mkdir()
    for name in gate.release_scope.GUARDS:
        (repo / name.replace('*', 'fixture')).write_text('def test_example(): pass')
    for name in gate.release_scope.FROZEN:
        (repo / name).parent.mkdir(exist_ok=True, parents=True)
        (repo / name).write_bytes((Path(__file__).resolve().parents[1] / name).read_bytes())
    git(repo, 'add', 'docs', 'tests', 'demiflow')
    git(repo, 'commit', '-qm', 'base')
    base = gate.commit(repo, 'HEAD')
    git(repo, 'switch', '-qc', 'candidate')
    (repo / 'README.md').write_text('reviewed change\n')
    git(repo, 'add', 'README.md')
    git(repo, 'commit', '-qm', 'candidate')
    head = gate.commit(repo, 'HEAD')
    records = tmp_path / 'records'
    name = 'main-20260101-1'
    directory = records / name
    directory.mkdir(parents=True)
    report = directory / 'review.md'
    report.write_text('Reviewed the fixed candidate against the design and the failure cases.')
    merge = guard_receipt(repo, directory)
    pub = dict(main_tag=name, release_commit=head, tested_commit=head, previous_commit=base, known_state=known,
               gate_receipts=[save(directory / 'gate.json', merge)], lane_receipts=[], differences={}, exceptions={},
               review=dict(commit=head, architecture='passed', quality='passed', reviewer='owner', evidence=gate.ref(report)),
               scope=dict(reason='Documentation only', gate_only=True, out_of_scope='runtime suites'))
    return repo, records, directory, pub


def test_ordered_review_blocks_main_tag_and_push_until_changed_fix(checkout, tmp_path):
    repo, records, directory, pub = checkout
    head = pub['release_commit']
    remote = tmp_path / 'remote.git'
    git(tmp_path, 'init', '--bare', '-q', str(remote))
    git(repo, 'remote', 'add', 'origin', str(remote))
    git(repo, 'push', '-q', 'origin', 'main')
    save(directory / 'publication.json', pub)
    assert gate.check(repo, records, head) == head
    gate.install(repo, records)
    report = directory / 'review.md'
    rejected = gate.record_review(repo, records, head, report, 'reviewer')
    with pytest.raises(ValueError, match='changed descendant'):
        gate.record_review(repo, records, head, report, 'reviewer', rejected)
    for command in [('update-ref', 'refs/heads/main', head), ('tag', '-am', 'fixture', pub['main_tag'], head),
                    ('push', 'origin', 'candidate:main')]:
        result = git(repo, *command, success=False)
        assert result.returncode and 'Open blocking review' in result.stderr, result.stderr
    assert gate.commit(repo, 'main') == pub['previous_commit']
    assert gate.commit(remote, 'main') == pub['previous_commit']
    (repo / 'README.md').write_text('accepted correction\n')
    git(repo, 'commit', '-qam', 'address review')
    fixed = gate.commit(repo, 'HEAD')
    gate.record_review(repo, records, fixed, report, 'reviewer', rejected)
    with pytest.raises(ValueError, match='Open blocking review'):
        gate.check(repo, records, head)
    pub.update(tested_commit=fixed, release_commit=fixed)
    pub['review']['commit'] = fixed
    receipt = guard_receipt(repo, directory)
    pub['gate_receipts'] = [save(directory / 'gate.json', receipt)]
    save(directory / 'publication.json', pub)
    git(repo, 'update-ref', 'refs/heads/main', fixed)
    git(repo, 'tag', '-am', 'accepted', pub['main_tag'], fixed)
    git(repo, 'push', '--atomic', 'origin', 'main', pub['main_tag'])
    assert gate.commit(remote, 'main') == gate.commit(remote, pub['main_tag']) == fixed


def test_prepared_refs_require_independently_signed_operator_evidence(checkout, tmp_path):
    from tools import operator_gate

    repo, records, directory, pub = checkout
    save(directory / 'publication.json', pub)
    policy = tmp_path / 'protected-policy'
    policy.mkdir()
    key = tmp_path / 'independent-private.pem'
    openssl = '/bin/openssl'
    subprocess.run([openssl, 'genpkey', '-algorithm', 'RSA', '-pkeyopt', 'rsa_keygen_bits:2048',
                    '-out', str(key)], check=True, capture_output=True)
    subprocess.run([openssl, 'pkey', '-in', str(key), '-pubout', '-out', str(policy / 'verifier.pem')],
                   check=True, capture_output=True)
    receipt_policy = save(policy / 'policy.json', {
        'schema': 'demiflow.operator-policy.v1',
        'required_checks': ['operator.dependency', 'operator.runtime'],
    })
    head = pub['release_commit']
    base_tree = gate.git(repo, 'rev-parse', 'refs/heads/main^{tree}')
    candidate_tree = gate.git(repo, 'rev-parse', head + '^{tree}')
    receipt_dir = policy / 'receipts' / base_tree / candidate_tree
    evidence_dir = receipt_dir / 'evidence'
    evidence_dir.mkdir(parents=True)
    evidence_file = tmp_path / 'original-event-log.json'
    evidence = save(evidence_file, {'evidence': 'fixture output'})
    original = evidence_dir / evidence['sha256']
    original.write_bytes(evidence_file.read_bytes())
    receipt = {
        'schema': 'demiflow.operator-receipt.v1',
        'policy_sha256': receipt_policy['sha256'],
        'base_tree': base_tree,
        'candidate_tree': candidate_tree,
        'checks': {name: {'status': 'passed', 'evidence_sha256': evidence['sha256']}
                   for name in ('operator.dependency', 'operator.runtime')},
    }
    gate.install(repo, records, operator_policy=policy)

    def write_receipt(value, *, sign=True):
        path = receipt_dir / 'receipt.json'
        save(path, value)
        if sign:
            subprocess.run([openssl, 'dgst', '-sha256', '-sign', str(key),
                            '-out', str(receipt_dir / 'receipt.sig'), str(path)], check=True, capture_output=True)

    for target in ('integration', 'main'):
        missing = git(repo, 'update-ref', 'refs/heads/' + target, head, success=False)
        assert missing.returncode and 'missing evidence file receipt.json' in missing.stderr
    write_receipt(receipt, sign=False)
    with pytest.raises(ValueError, match=r'missing evidence file receipt.sig'):
        gate.check_staged(repo, policy)
    write_receipt({**receipt, 'checks': {'operator.dependency': receipt['checks']['operator.dependency']}})
    with pytest.raises(ValueError, match='signed check set differs'):
        gate.check_staged(repo, policy)
    write_receipt({**receipt, 'checks': {**receipt['checks'], 'operator.runtime': {
        'status': 'skipped', 'evidence_sha256': evidence['sha256']}}})
    with pytest.raises(ValueError, match='operator.runtime did not pass'):
        gate.check_staged(repo, policy)
    write_receipt({**receipt, 'candidate_tree': base_tree})
    with pytest.raises(ValueError, match='signed Git tree mismatch'):
        gate.check_staged(repo, policy)
    write_receipt(receipt, sign=False)
    with pytest.raises(ValueError, match='invalid independent verifier signature'):
        gate.check_staged(repo, policy)
    write_receipt(receipt)
    original.write_text('forged log')
    with pytest.raises(ValueError, match='raw evidence changed'):
        gate.check_staged(repo, policy)
    original.write_bytes(evidence_file.read_bytes())
    assert gate.check_staged(repo, policy) == operator_gate.verify_receipt(
        policy_dir=policy, base_tree=base_tree, candidate_tree=candidate_tree)
    git(repo, 'update-ref', 'refs/heads/integration', head)
    git(repo, 'update-ref', 'refs/heads/main', head)
    git(repo, 'tag', '-am', 'reviewed', pub['main_tag'], head)

    (repo / 'README.md').write_text('changed after reaching an approved tree')
    git(repo, 'commit', '-qam', 'wrong tree')
    blocked = git(repo, 'update-ref', 'refs/heads/integration', 'HEAD', success=False)
    assert blocked.returncode and 'missing evidence file receipt.json' in blocked.stderr


def test_green_counts_cannot_promote_another_tree(checkout):
    repo, records, directory, pub = checkout
    receipt = gate.read(directory / 'gate.json')
    del receipt['git_tree']
    pub['gate_receipts'] = [save(directory / 'gate.json', receipt)]
    save(directory / 'publication.json', pub)
    with pytest.raises((KeyError, ValueError)):
        gate.check(repo, records, pub['release_commit'])
    receipt['git_tree'] = gate.git(repo, 'rev-parse', 'main^{tree}')
    pub['gate_receipts'] = [save(directory / 'gate.json', receipt)]
    save(directory / 'publication.json', pub)
    with pytest.raises(ValueError, match='release tree'):
        gate.check(repo, records, pub['release_commit'])


def test_execution_receipts_must_cover_the_collected_scope(checkout):
    repo, records, directory, pub = checkout
    head = pub['release_commit']
    snap = {'head': head, 'inputs': {}}
    node = 'tests/test_example.py::test_works'
    record = dict(source_before=snap, source_after=snap, source_unchanged=True, returncode=0, reports=[],
                  collection_problems=[], deselected=[], args=[], environment={}, python=sys.executable,
                  items=[dict(file='tests/test_example.py', nodeid=node)])
    lane = dict(lane='standard', collection=save(directory / 'collection.json', dict(record, kind='collection_only')),
                executions=[])
    pub['lane_receipts'] = [lane]
    save(directory / 'publication.json', pub)
    with pytest.raises(ValueError, match='scope mismatch'):
        gate.check(repo, records, head)
    record.update(kind='execution', reports=[dict(nodeid=node, when=phase, outcome='passed') for phase in ('setup','call','teardown')])
    evidence = directory / 'execution.json'
    lane['executions'] = [save(evidence, record)]
    pub['differences'] = {'standard': {key: [] for key in gate.known_state.DIFFERENCES}}
    pub['differences']['standard']['collected_only_now'] = [node]
    save(directory / 'publication.json', pub)
    assert gate.check(repo, records, head) == head
    record['reports'][1]['outcome'] = 'skipped'
    lane['executions'] = [save(evidence, record)]
    save(directory / 'publication.json', pub)
    with pytest.raises((KeyError, ValueError)):
        gate.check(repo, records, head)


@pytest.mark.parametrize('fault', ['roster', 'omit', 'duplicate', 'legacy', 'count', 'phase', 'parent', 'other'])
def test_installed_gate_reconstructs_required_coverage(checkout, fault):
    repo, records, directory, pub = checkout
    path = directory / 'gate.json'
    report = gate.read(path)
    if fault == 'roster':
        report['guard_files'].pop()
    if fault == 'omit':
        report['batches'].pop()
    if fault == 'duplicate':
        report['batches'][1] = report['batches'][0]
    if fault == 'legacy':
        del report['schema']
    if fault == 'count':
        report['tests']['passed'] += 1
    if fault == 'phase':
        batch = report['batches'][0]
        batch['reports'].pop()
        del batch['sha256']
        batch['sha256'] = gate.release_scope.digest(batch)
    if fault == 'parent':
        report['identity']['parents'] = []
    if fault == 'other':
        path = directory / 'different.json'
    pub['gate_receipts'] = [save(path, report)]
    save(directory / 'publication.json', pub)
    with pytest.raises(ValueError):
        gate.check(repo, records, pub['release_commit'])
