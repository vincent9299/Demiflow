"""The fixed checks a merge into the integration line has to pass. Run the contract checks before the expensive files.

usage: python tests/merge_gate.py [--list | --plan] [--jobs 1|2] [--timings FILE] [--json OUT [--resume]]

Run in the candidate tree. The receipt names every file and test. The gate

  1. confirms in a child process that ``demiflow`` is imported from this tree,
  2. compares the frozen files with their recorded digests,
  3. runs every guard in a bounded number of independent pytest processes.

Exit code 0 only when all three hold. A guard file that is missing is a failure, not a skip:
a guard that was deleted no longer guards. Skipped mandatory guards do not count as passing.

Changes to the frozen inputs or guard list require a policy review of tools/release_scope.py.
"""
import argparse
import concurrent.futures
import hashlib
import json
import os
import platform
import signal
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(ROOT / 'tools'))
import release_scope as scope
from release_scope import GUARDS, FROZEN

PRIVATE_DIRECTORIES = {'DEMIFLOW_RESOURCE_ROOT': 'resources', 'DEMIFLOW_RESOURCE_HOME': 'home',
                       'DEMIFLOW_FORGE_DOMAIN': 'forge', 'DEMIFLOW_LOCATION_CACHE': 'locations'}


def guard_files(root, patterns=GUARDS):
    """The guard test files in this tree, and the patterns that match nothing."""
    files, missing = [], []
    for pattern in patterns:
        found = sorted(str(path.relative_to(root)) for path in root.glob(pattern))
        if not found:
            missing.append(pattern)
        files.extend(name for name in found if name not in files)
    return files, missing


def frozen_differences(root, frozen=FROZEN):
    """Frozen files whose content is not the recorded one: (path, recorded, found or None)."""
    differences = []
    for name, recorded in frozen.items():
        path = root / name
        found = hashlib.sha256(path.read_bytes()).hexdigest() if path.is_file() else None
        if found != recorded:
            differences.append((name, recorded, found))
    return differences


def environment(root, scratch):
    env = dict(os.environ)
    for key in ('PYTEST_ADDOPTS', 'PYTEST_PLUGINS', 'PYTEST_CURRENT_TEST', 'DEMIFLOW_DEPLOYMENT_DEVICE_INVENTORY'):
        env.pop(key, None)
    home = scratch / 'user'
    home.mkdir(parents=True)
    env.update(HOME=str(home), XDG_CACHE_HOME=str(home / '.cache'), XDG_CONFIG_HOME=str(home / '.config'),
               XDG_DATA_HOME=str(home / '.local/share'))
    temporary = scratch / 'scratch'
    temporary.mkdir(parents=True, exist_ok=True)
    env.update(PYTHONPATH=os.pathsep.join((str(root), str(root / 'tests'))), PYTHONDONTWRITEBYTECODE='1',
               TMPDIR=str(temporary), TEMP=str(temporary), TMP=str(temporary),
               OPENBLAS_NUM_THREADS='1', OMP_NUM_THREADS='1', MKL_NUM_THREADS='1')
    for key, name in PRIVATE_DIRECTORIES.items():
        (scratch / name).mkdir(parents=True, exist_ok=True)
        env[key] = str(scratch / name)
    return env


def imported_from(root, python, env):
    """Where a child process imports ``demiflow`` from, or the reason it cannot."""
    child = subprocess.run([python, '-P', '-B', '-c', 'import demiflow; print(demiflow.__file__)'],
                           cwd=root, env=env, capture_output=True, text=True)
    if child.returncode:
        return None, (child.stderr.strip().splitlines() or ['import failed'])[-1]
    return Path(child.stdout.strip()).resolve(), ''


def runtime_identity(python):
    """Ignore volatile shell state, but bind interpreter, installed packages and execution options."""
    script = ('import importlib.metadata as m, json, sys;'
              'print(json.dumps([sys.version, sorted((d.name,d.version) for d in m.distributions())]))')
    packages = subprocess.check_output([python, '-I', '-B', '-c', script])
    keys = ('PATH', 'LANG', 'LC_ALL', 'TZ', 'CUDA_VISIBLE_DEVICES', 'VIRTUAL_ENV')
    options = {k: v for k, v in os.environ.items()
               if k in keys or k.startswith(('DEMIFLOW_', 'RAY_', 'PYTHON', 'PYTEST_'))}
    return dict(python=str(python), packages=hashlib.sha256(packages).hexdigest(), uid=os.getuid(),
                platform=platform.platform(), host=platform.node(), options=scope.digest(options))


def available_jobs(requested):
    """Use a single process on small hosts and when the effective limits are unknown."""
    if requested == 1:
        return 1
    try:
        if len(os.sched_getaffinity(0)) < 4:
            return 1
        limit = Path('/sys/fs/cgroup')
        quota, period = (limit/'cpu.max').read_text().split()
        if quota != 'max' and int(quota) < 4 * int(period):
            return 1
        free = int(Path('/proc/meminfo').read_text().split('MemAvailable:')[1].split()[0]) * 1024
        cap = (limit/'memory.max').read_text().strip()
        if cap != 'max':
            stats = dict(row.split() for row in (limit/'memory.stat').read_text().splitlines())
            free = min(free, int(cap) - int((limit/'memory.current').read_text()) + int(stats['inactive_file']))
        return 2 if free >= 8 * 1024**3 else 1
    except (AttributeError, OSError, ValueError, KeyError, IndexError):
        return 1


def schedule(files, jobs, timings=None):
    """Keep whole files together. Historical durations affect placement only."""
    fast = [f for f in scope.FAST if f in files]
    remaining = [f for f in files if f not in fast]
    if jobs == 1 or len(remaining) < 2:
        return [group for group in (fast, remaining) if group]
    costs = {}
    if timings:
        prior = json.loads(Path(timings).read_bytes())
        if prior.get('schema') == scope.SCHEMA:
            for batch in prior['batches']:
                for row in batch['reports']:
                    f = row['nodeid'].split('::', 1)[0]
                    costs[f] = costs.get(f, 0.) + row['seconds']
        else:  # Older gate-cases.json uses dotted JUnit names.
            for name, row in prior.items():
                f = 'tests/' + name.split('::')[0].split('.')[1] + '.py'
                costs[f] = costs.get(f, 0.) + float(row['seconds'])
    typical = statistics.median(costs.values()) if costs else 1.
    loads = [0., 0.]
    owners = {}
    for f in sorted(remaining, key=lambda f: -costs.get(f, typical)):
        i = loads.index(min(loads))
        owners[f] = i
        loads[i] += max(.001, costs.get(f, typical))
    return ([fast] if fast else []) + [[f for f in remaining if owners[f] == i] for i in (0, 1)]


def staged_tree(root):
    """Identify a clean staged candidate without confusing its pre-merge HEAD with the result."""
    if not (root / '.git').exists():
        return None
    if subprocess.run(['git', 'diff-files', '--quiet', '--'], cwd=root).returncode:
        return None
    if subprocess.check_output(['git', 'ls-files', '--others', '--exclude-standard', '-z'], cwd=root):
        return None
    return subprocess.check_output(['git', 'write-tree'], cwd=root, text=True).strip()


def parents(root):
    if not (root / '.git').exists():
        return []
    head = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=root, text=True).strip()
    merge = subprocess.check_output(['git', 'rev-parse', '--git-path', 'MERGE_HEAD'], cwd=root, text=True).strip()
    path = root / merge
    return [head] + (path.read_text().splitlines() if path.exists() else [])


def save(path, data):
    with tempfile.NamedTemporaryFile('w', dir=path.parent, delete=False) as out:
        json.dump(data, out, ensure_ascii=False, separators=(',', ':'))
    os.replace(out.name, path)


def run_guards(root, python, files, scratch, identity, stop):
    """Each process owns its HOME, resource ledgers, caches and temporary directories."""
    env = environment(root, scratch)
    dest = scratch / 'inventory.json'
    junit = scratch / 'guards.xml'
    code = ('import sys;sys.path.append(sys.argv[1]);'
            'from runtime_v3_regression_inventory import run_guard;'
            'sys.exit(run_guard(sys.argv[2],sys.argv[3:]))')
    cmd = [python, '-P', '-B', '-c', code, str(ROOT / 'tests'), str(dest),
           '-q', '-p', 'no:cacheprovider', '--basetemp', str(scratch / 'pytest'), '--junitxml', str(junit), *files]
    start = time.monotonic()
    child = supervised(cmd, cwd=root, env=env, stop=stop)
    tail = (child.stdout + child.stderr).strip()
    raw = json.loads(dest.read_bytes()) if dest.exists() else dict(
        items=[], reports=[], collection_errors=['missing pytest report'], deselected=[])
    raw.update(stdout=child.stdout, stderr=child.stderr, junit=junit.read_text() if junit.exists() else '',
               files=files, identity=scope.digest(identity), returncode=child.returncode,
               seconds=round(time.monotonic()-start, 3), temporary=str(scratch),
               summary=tail.splitlines()[-1] if tail else '')
    if child.returncode:
        raw['diagnostic'] = tail[-8000:]
    raw['sha256'] = scope.digest(raw)
    return raw


def execute(root, python, scratch, result, output, resume):
    identity = result['identity']
    groups = identity['groups']
    completed = {}
    if resume:
        old = json.loads(output.read_bytes())
        if (old['identity'] != identity or not identity['tree'] or old['schema'] != scope.SCHEMA
                or old['git_tree'] != identity['tree'] or old['guard_files'] != result['guard_files']
                or not old['tree_bound'] or old['missing_guards'] or old['frozen_differences']
                or old['ok'] != (old['state'] == 'passed')
                or old.get('state') not in ('interrupted', 'passed')):
            raise ValueError('Cannot reuse a failed, unrelated or changed candidate')
        if old['state'] == 'passed':
            scope.verify_coverage(old, result['guard_files'], identity['parents'])
        for batch in old['batches']:
            index = groups.index(batch['files'])
            if index in completed:
                raise ValueError('Duplicate batch')
            scope.verified(batch, identity, groups[index])
            completed[index] = batch
    result.update(state='interrupted', reused=sorted(completed), batches=[])
    print('Guard files per process:', [len(g) for g in groups], 'reused batches:', sorted(completed), flush=True)

    stop = threading.Event()

    def run(index):
        return run_guards(root, python, groups[index], scratch / str(index), identity, stop)

    def record(index, batch):
        completed[index] = batch
        result['batches'] = [completed[i] for i in sorted(completed)]
        try:
            scope.verified(batch, identity, groups[index])
        except ValueError as exc:
            result.update(state='failed', reason=str(exc))
        print('Batch', index, batch['summary'], flush=True)
        if batch.get('diagnostic'):
            print(batch['diagnostic'], flush=True)
        if output:
            save(output, result)  # A durable prefix of completed batches, never a green gate.

    fast = groups[0][0] in scope.FAST
    if fast and 0 not in completed:
        record(0, run(0))
    if result['state'] != 'failed':
        pending = [i for i in range(len(groups)) if i not in completed]
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            try:
                futures = {pool.submit(run, i): i for i in pending}
                for future in concurrent.futures.as_completed(futures):
                    record(futures[future], future.result())
            finally:
                stop.set()  # Interrupt only our pytest groups before the executor waits for them.
    result['batches'] = [completed[i] for i in sorted(completed)]
    counts = dict(passed=0, skipped=0, failed=[], returncode=0, summary='')
    for batch in result['batches']:
        counts['returncode'] = counts['returncode'] or batch['returncode']
        counts['summary'] += batch['summary'] + '\n'
        try:
            values = scope.summary(batch)
        except ValueError as exc:
            counts['failed'].append(str(exc))
        else:
            for key, value in values.items():
                counts[key] += value
    result['tests'] = counts


def gate(root=ROOT, python=sys.executable, patterns=GUARDS, frozen=FROZEN, scratch_parent='/tmp',
         *, jobs=2, timings=None, output=None, resume=False):
    start = time.monotonic()
    with tempfile.TemporaryDirectory(prefix='demiflow-gate-', dir=scratch_parent) as directory:
        scratch = Path(directory)
        before = staged_tree(root)
        files, missing = guard_files(root, patterns)
        origin, reason = imported_from(root, python, environment(root, scratch / 'check'))
        bound = origin is not None and origin.is_relative_to(root.resolve())
        result = dict(schema=scope.SCHEMA, tree=str(root), imported_from=str(origin) if origin else reason,
                      tree_bound=bound, frozen_differences=[list(item) for item in frozen_differences(root, frozen)],
                      missing_guards=missing, guard_files=files, git_tree=before, ok=False, tests=None,
                      diagnostics={'status':'not_requested'}, state='failed')
        if patterns == GUARDS:
            for f in scope.RETIRED:
                if os.path.lexists(root / f):
                    result['frozen_differences'].append([f, 'retired', 'present'])
            if before:
                names = subprocess.check_output(['git', 'ls-tree', '-r', '--name-only', 'HEAD', '--', 'tests'],
                                                cwd=root, text=True).splitlines()
                missing.extend(f for f in scope.roster(names) if f not in files and f not in missing)
        if (not bound or not files or missing or result['frozen_differences']
                or (not before and ((root / '.git').exists() or patterns == GUARDS))):
            return result
        identity = dict(root=str(root.resolve()), tree=before, parents=parents(root),
                        target=str(output.resolve()) if output else None, groups=schedule(files, jobs, timings),
                        env=runtime_identity(python), policy=hashlib.sha256(Path(scope.__file__).read_bytes()).hexdigest())
        result['identity'] = identity
        execute(root, python, scratch, result, output, resume)
        if (before != staged_tree(root) or parents(root) != identity['parents']
                or runtime_identity(python) != identity['env']):
            result.update(git_tree=None, state='failed', reason='Candidate changed during guard execution')
        if result['state'] != 'failed':
            if patterns == GUARDS:
                scope.verify_coverage(result, files, identity['parents'])
            result.update(ok=True, state='passed')
        result['seconds'] = round(time.monotonic() - start, 3)
        return result


def diagnostics_process(command):
    return supervised(command, timeout=90)


def supervised(command, *, timeout=None, stop=None, **kwargs):
    """Reap only the process group launched here, including on a gate interruption."""
    child = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                             text=True, start_new_session=True, **kwargs)
    try:
        while stop is None or not stop.is_set():
            try:
                stdout, stderr = child.communicate(timeout=timeout if stop is None else 1)
                return subprocess.CompletedProcess(command, child.returncode, stdout, stderr)
            except subprocess.TimeoutExpired:
                if stop is None:
                    raise
        raise InterruptedError('Guard execution cancelled')
    finally:
        if child.poll() is None:
            os.killpg(child.pid, signal.SIGTERM)
            try:
                child.communicate(timeout=2)
            except subprocess.TimeoutExpired:
                os.killpg(child.pid, signal.SIGKILL)
                child.communicate()


def run_diagnostics(root, python, base=None, candidate=None, output=None, *, runner=None):
    """Optional report evidence; never reads or assigns the guard result's ok field."""
    values = {'base': base, 'candidate': candidate, 'output_dir': output}
    requested = {}
    for name, value in values.items():
        if value is None:
            requested[name] = None
        else:
            text = str(value)
            maximum = 4096 if name == 'output_dir' else 64
            requested[name] = text if len(text) <= maximum else {'prefix': text[:64], 'characters': len(text)}
    if all(value is None for value in values.values()):
        return {'status': 'not_requested'}
    failed = {'status': 'failed', 'requested': requested}
    if any(value is None for value in values.values()):
        return dict(failed, error={'code': 'invalid_configuration', 'message': 'All three diagnostic options are required'})
    if any(not isinstance(v, str) or len(v) > 64 for v in (base, candidate)) or len(str(output)) > 4096:
        return dict(failed, error={'code': 'invalid_configuration', 'message': 'Diagnostic SHA/path argument exceeds input bounds'})
    try:
        command = [python, '-I', '-B', str(root / 'tools/architecture_diagnostics.py'),
                   '--repository', str(root), '--base', base, '--candidate', candidate,
                   '--output-dir', str(output)]
        child = (runner or diagnostics_process)(command)
        if len(child.stdout.encode()) > 65536 or len(child.stderr.encode()) > 65536:
            raise ValueError('Diagnostic process output exceeds 64 KiB')
        value = json.loads(child.stdout)
        if child.returncode or value.get('status') != 'complete':
            return dict(failed, error=value.get('error') or {'code': 'process_failed', 'message': f'Diagnostic exited {child.returncode}'})
        for label, expected in (('base', base), ('candidate', candidate)):
            if value['inputs'][label]['requested_sha'] != expected:
                raise ValueError('Diagnostic input binding mismatch')
        expected_names = {'scc-membership.json', 'declaration-upward-imports.json'}
        if len(value['files']) != 2 or {Path(r['path']).name for r in value['files']} != expected_names:
            raise ValueError('Missing diagnostic reports')
        for record in value['files']:
            path = Path(record['path'])
            if path.resolve() != (Path(output)/path.name).resolve() or path.is_symlink():
                raise ValueError('Diagnostic report path mismatch')
            if not 0 < path.stat().st_size <= 8*1024**2 or path.stat().st_size != record['bytes']:
                raise ValueError('Diagnostic report size mismatch')
            digest = hashlib.sha256()
            with path.open('rb') as stream:
                for chunk in iter(lambda: stream.read(65536), b''):
                    digest.update(chunk)
            if digest.hexdigest() != record['sha256']:
                raise ValueError('Diagnostic report digest mismatch')
        receipt = Path(output)/'receipt.json'
        if receipt.is_symlink() or not receipt.is_file() or receipt.stat().st_size > 65536:
            raise ValueError('Missing or oversized diagnostic receipt')
        with receipt.open('rb') as stream:
            raw = stream.read(65537)
        if len(raw) > 65536 or json.loads(raw) != value:
            raise ValueError('Diagnostic receipt mismatch')
        return dict(value, receipt_path=str(receipt.absolute()), receipt_sha256=hashlib.sha256(raw).hexdigest())
    except Exception as exc:
        return dict(failed, error={'code': 'timeout' if isinstance(exc, subprocess.TimeoutExpired) else 'diagnostic_error',
                                  'message': str(exc).encode()[:4096].decode(errors='replace')})


def describe(result):
    lines = [f"tree: {result['tree']}", f"staged Git tree: {result.get('git_tree') or 'not verified'}"]
    lines.append('demiflow is imported from this tree' if result['tree_bound']
                 else f"NOT THIS TREE: demiflow comes from {result['imported_from']}")
    for name, recorded, found in result['frozen_differences']:
        lines.append(f"FROZEN FILE CHANGED: {name} is {found or 'missing'}, recorded {recorded}")
    if not result['frozen_differences']:
        lines.append('frozen files: unchanged')
    for pattern in result['missing_guards']:
        lines.append(f'GUARD MISSING: {pattern}')
    if result.get('reason'):
        lines.append(result['reason'])
    tests = result['tests']
    if tests is None:
        lines.append('guard tests: not run')
    else:
        lines.append(f"guard tests: {tests['passed']} passed, {len(tests['failed'])} failed, "
                     f"{tests['skipped']} skipped in {len(result['guard_files'])} files")
        lines.extend(f'FAILED: {nodeid}' for nodeid in tests['failed'])
        if tests['skipped']:
            lines.append('Skipped mandatory guards do not count as passing')
        if tests['returncode'] and not tests['failed']:
            lines.append(f"pytest exited {tests['returncode']}: {tests['summary']}")
    diagnostics = result.get('diagnostics', {'status': 'not_requested'})
    lines.append('architecture diagnostics: ' + diagnostics['status']
                 + (' (not generated)' if diagnostics['status'] == 'not_requested' else ''))
    if diagnostics['status'] == 'failed':
        lines.append('DIAGNOSTIC FAILED (report only): ' + str(diagnostics.get('error', {})))
    lines.append('MERGE GATE: ' + ('passed' if result['ok'] else 'FAILED'))
    return '\n'.join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    parser.add_argument('--list', action='store_true', help='print the guard files and frozen files, run nothing')
    parser.add_argument('--json', type=Path, metavar='OUT', help='external receipt, checkpointed after each batch')
    parser.add_argument('--plan', action='store_true', help='show the complete batch plan without running tests')
    parser.add_argument('--jobs', type=int, choices=(1, 2), default=2, help='maximum parallel guard processes')
    parser.add_argument('--timings', type=Path, help='previous merge gate or gate-cases JSON, only for balancing')
    parser.add_argument('--resume', action='store_true', help='reuse successful batches from this exact invocation')
    parser.add_argument('--diagnostics-base', help='full released-main commit SHA; report only')
    parser.add_argument('--diagnostics-candidate', help='full candidate commit or staged tree SHA; report only')
    parser.add_argument('--diagnostics-dir', help='new external report directory; never overwrite')
    options = parser.parse_args(argv)
    if options.list:
        files, missing = guard_files(ROOT)
        print('\n'.join(files + [f'(missing) {pattern}' for pattern in missing] + sorted(FROZEN)))
        return 0
    jobs = available_jobs(options.jobs)
    if options.plan:
        files, missing = guard_files(ROOT)
        print(json.dumps(dict(groups=schedule(files, jobs, options.timings), missing=missing), indent=1))
        return int(bool(missing))
    if options.resume and not options.json:
        parser.error('--resume requires the original --json path')
    if options.json and options.json.resolve().is_relative_to(ROOT.resolve()):
        parser.error('Store receipts outside the candidate checkout')
    if options.json and options.json.exists() and not options.resume:
        parser.error('Use a new output path or --resume for the same interrupted invocation')
    try:
        prior_passed = options.resume and json.loads(options.json.read_bytes()).get('state') == 'passed'
        result = gate(jobs=jobs, timings=options.timings, output=options.json, resume=options.resume)
    except (ValueError, KeyError, TypeError, OSError) as exc:
        parser.error(str(exc))
    result['diagnostics'] = run_diagnostics(ROOT, sys.executable, options.diagnostics_base,
                                            options.diagnostics_candidate, options.diagnostics_dir)
    print(describe(result))
    if options.json and not prior_passed and not (options.resume and result['tests'] is None):
        save(options.json, result)
    return 0 if result['ok'] else 1


if __name__ == '__main__':
    def terminate(signum, frame):
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, terminate)
    sys.exit(main())
