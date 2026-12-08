import base64
import hashlib
import json
import os
import shlex
import shutil
from pathlib import Path
import stat
import subprocess
import sys

ROOT = Path.cwd()
EVIDENCE = ROOT.parent / 'evidence'
EVIDENCE.mkdir(exist_ok=True)
TARGET = 'TestNestedVirtualizationRunnerCombinesKernelAndNesting'
FOCUS = [
    'TestCreateReclaimsNewMountWhenPreparationFailsBeforeFirstRecord',
    TARGET,
    'TestGetVolumeMountsPreparesFilestoreVolumes',
    'TestCreateRollsBackRecordWhenNativeIDResolutionFails',
    'TestCreateRollsBackRecordWhenClearPublishedFails',
    'TestObjectStorageReplayKeepsRecordWhenNativeIDResolutionFails',
]
FILES = [
    'apps/runner/pkg/boxlite/volumes_filestore_test.go',
    'apps/runner/pkg/boxlite/nested_kernel_test.go',
    'apps/runner/README.md',
]


def git(*args):
    return subprocess.check_output(['git', *args], text=True).strip()


def save(name, value):
    (EVIDENCE / name).write_text(json.dumps(value, indent=2) + '\n')


def prepare():
    assert git('rev-parse', 'HEAD') == os.environ['SOURCE_SHA']
    patch = base64.b64decode(os.environ['PATCH_B64'], validate=True)
    assert hashlib.sha256(patch).hexdigest() == os.environ['PATCH_SHA256']
    (EVIDENCE / 'tested.patch').write_bytes(patch)
    subprocess.run(['git', 'apply', '--check', '-'], input=patch, check=True)
    subprocess.run(['git', 'apply', '-'], input=patch, check=True)
    changed = git('diff', '--name-only').splitlines()
    assert changed and set(changed) <= set(FILES), changed
    subprocess.run(['git', 'add', '--', *changed], check=True)
    capabilities = {}
    for name in ('kvm_intel', 'kvm_amd'):
        path = Path('/sys/module') / name / 'parameters/nested'
        capabilities[name] = path.read_text().strip() if path.exists() else None
    save('source.json', {
        'base_sha': git('rev-parse', 'HEAD'),
        'tree_sha': git('write-tree'),
        'patch_sha256': hashlib.sha256(patch).hexdigest(),
        'files': {name: hashlib.sha256((ROOT / name).read_bytes()).hexdigest() for name in FILES},
        'nested_host_parameters': capabilities,
        'phase': os.environ['VALIDATION_PHASE'],
    })


def run_suite(name, expression=None, require_runtime=False):
    env = os.environ.copy()
    if require_runtime:
        env['BOXLITE_REQUIRE_NESTED_RUNTIME_TESTS'] = '1'
    else:
        env.pop('BOXLITE_REQUIRE_NESTED_RUNTIME_TESTS', None)
    flags = '-json -count=1'
    if expression:
        flags += ' -run ' + shlex.quote(expression).replace('$', '$$')
    cmd = [
        'make', 'test:apps:runner', 'GO_CARGO_FEATURES=--features test-support',
        'GOTEST_RACE=-race -timeout 20m', 'GOTEST_FILTER=' + flags,
    ]
    path = EVIDENCE / (name + '.jsonl')
    with path.open('w') as output:
        result = subprocess.run(cmd, stdout=output, stderr=subprocess.STDOUT, env=env)
    events = []
    for line in path.read_text().splitlines():
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if isinstance(event, dict) and 'Action' in event:
            events.append(event)
    statuses = {e['Test']: e['Action'] for e in events if 'Test' in e and e['Action'] in ('pass', 'fail', 'skip')}
    summary = {
        'returncode': result.returncode,
        'test_status': statuses,
        'top_level': {s: sum('/' not in n and a == s for n, a in statuses.items()) for s in ('pass', 'fail', 'skip')},
        'host_nesting_enabled_messages': [e['Output'].strip() for e in events if 'host nesting enabled:' in e.get('Output', '')],
    }
    save(name + '.summary.json', summary)
    return result.returncode, events, statuses


def test():
    phase = os.environ['VALIDATION_PHASE']
    expression = '^(' + '|'.join(FOCUS) + ')$'
    code, events, statuses = run_suite('focused', expression, require_runtime=True)
    if phase == 'baseline':
        expected = {FOCUS[0], TARGET, FOCUS[2]}
        actual = {n for n, a in statuses.items() if a == 'fail' and '/' not in n}
        assert code and actual == expected, (code, actual)
        output = ''.join(e.get('Output', '') for e in events)
        assert output.count('checkpoint storage escaped test home:') >= 3
        assert 'filestore test client requires a temporary home' in output
        assert all(statuses.get(n) == 'pass' for n in FOCUS[3:]), statuses
    elif phase == 'fixed':
        assert code == 0, code
        assert all(statuses.get(n) == 'pass' for n in FOCUS), statuses
        assert all(statuses.get(TARGET + '/' + n) == 'pass' for n in ('ordinary', 'privileged')), statuses
        code, _, fixed_full = run_suite('runner-race', require_runtime=True)
        checkpoint_dir = ROOT / 'apps/runner/pkg/boxlite/work/checkpoint-operations'
        assert not checkpoint_dir.exists(), 'Fixed runner suite left checkpoint artifacts'
        if code:
            fixed_bytes = {name: (ROOT / name).read_bytes() for name in FILES}
            try:
                for name in FILES:
                    (ROOT / name).write_bytes(subprocess.check_output(['git', 'show', 'HEAD:' + name]))
                original_code, _, original_full = run_suite('original-runner-race', require_runtime=True)
                original_failures = {n for n, a in original_full.items() if a == 'fail' and '/' not in n}
                fixed_failures = {n for n, a in fixed_full.items() if a == 'fail' and '/' not in n}
                assert original_code, 'Full suite passed on original source but failed with fix'
                unmatched = fixed_failures - original_failures
                if unmatched:
                    retry_code, _, retry_statuses = run_suite('original-failure-recheck', '^(' + '|'.join(sorted(unmatched)) + ')$', require_runtime=True)
                    original_failures.update(n for n, a in retry_statuses.items() if a == 'fail')
                save('full-suite-comparison.json', {
                    'fixed_failures': sorted(fixed_failures),
                    'original_failures': sorted(original_failures),
                    'original_checkpoint_artifacts': [str(p.relative_to(ROOT)) for p in checkpoint_dir.glob('*')],
                    'fixed_checkout_artifacts': False,
                })
                assert fixed_failures <= original_failures, sorted(fixed_failures - original_failures)
            finally:
                for name, content in fixed_bytes.items():
                    (ROOT / name).write_bytes(content)
                # This is the disposable cloud checkout; archive paths above before disposal.
                shutil.rmtree(checkpoint_dir.parent, ignore_errors=True)
        kvm = Path('/dev/kvm')
        previous_mode = stat.S_IMODE(kvm.stat().st_mode)
        try:
            subprocess.run(['sudo', 'chmod', '000', str(kvm)], check=True)
            code, _, skipped = run_suite('unsupported-runtime', '^' + TARGET + '$')
            assert code == 0, code
            assert skipped.get(TARGET) == 'pass', skipped
            assert all(skipped.get(TARGET + '/' + n) == 'skip' for n in ('ordinary', 'privileged')), skipped
        finally:
            subprocess.run(['sudo', 'chmod', format(previous_mode, 'o'), str(kvm)], check=True)
        assert not (ROOT / 'apps/runner/pkg/boxlite/work/checkpoint-operations').exists()
    else:
        raise AssertionError('Unknown phase')
    expected = json.loads((EVIDENCE / 'source.json').read_text())['files']
    assert all(hashlib.sha256((ROOT / n).read_bytes()).hexdigest() == d for n, d in expected.items())
    generated = git('diff', '--name-only').splitlines()
    save('build-generated-files.json', generated)
    (EVIDENCE / 'build-generated.patch').write_text(git('diff', '--binary') + '\n')
    assert set(generated) <= {'sdks/c/include/boxlite.h', 'apps/go.work.sum'}, generated
    save('result.json', {'phase': phase, 'result': 'expected baseline failures observed' if phase == 'baseline' else 'focused and cleanup checks passed; full-suite comparison recorded'})


if __name__ == '__main__':
    if sys.argv[1:] == ['prepare']:
        prepare()
    elif sys.argv[1:] == ['test']:
        test()
    else:
        raise SystemExit('Expected prepare or test')
