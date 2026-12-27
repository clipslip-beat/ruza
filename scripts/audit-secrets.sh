#!/usr/bin/env bash
# Scans all local ref history plus the public candidate worktree; the report keeps only redacted locations.
set -euo pipefail
umask 077
cd "$(dirname "$0")/.."
repo_root="$(git rev-parse --show-toplevel)"
cd "$repo_root"
scanner="${GITLEAKS_BIN:-$repo_root/.cache/tools/gitleaks-8.24.2/gitleaks}"
if [[ ! -x "$scanner" ]]; then
  echo 'gitleaks not found; set GITLEAKS_BIN or install the verified 8.24.2 release into .cache/tools' >&2
  exit 2
fi
python3 - "$scanner" <<'PY'
import collections
import hashlib
import json
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile

scanner = str(pathlib.Path(sys.argv[1]).resolve())
root = pathlib.Path.cwd()
output = pathlib.Path(os.environ.get('RUZA_AUDIT_OUTPUT_DIR', str(root / '.cache/verification')))
output.mkdir(parents=True, exist_ok=True)
version = subprocess.check_output([scanner, 'version'], text=True).strip()
paths = sorted(set(filter(None, subprocess.check_output(
    ['git', 'ls-files', '--cached', '--others', '--exclude-standard', '-z']
).decode().split('\0'))))
# Private files are checked by name only: never open their content, never silently skip public candidates.
private = [p for p in paths if pathlib.Path(p).name == '.env'
           or pathlib.Path(p).name.startswith('.env.')
           and not pathlib.Path(p).name.endswith(('example', 'sample', 'template'))
           or pathlib.Path(p).suffix.lower() in {'.db', '.sqlite', '.sqlite3', '.p12', '.key'}]
if private:
    raise SystemExit('the candidate files include private file types; review the file list first. Scan stopped.')
commit_count = int(subprocess.check_output(['git', 'rev-list', '--all', '--count'], text=True))
summary = {'scanner': 'gitleaks', 'version': version, 'candidate_count': len(paths),
           'refs': subprocess.check_output(['git', 'for-each-ref', '--format=%(refname)'], text=True).splitlines(),
           'history_commit_count': commit_count,
           'scans': {}}
environment = os.environ.copy()
for name in ('GITLEAKS_CONFIG', 'GITLEAKS_CONFIG_TOML'):
    environment.pop(name, None)
with tempfile.TemporaryDirectory(prefix='alpha-secrets-', dir=output) as temporary:
    temporary = pathlib.Path(temporary)
    stage = temporary / 'candidates'
    stage.mkdir()
    for name in paths:
        source = root / name
        if source.is_symlink():
            # Git publishes symlink text only; never follow links to files outside the repository.
            target = stage / name
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(os.readlink(source))
            continue
        if source.is_file():
            target = stage / name
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, target)
    # Force the built-in rules; ignore user configuration and repository allowlists.
    config = temporary / 'default.toml'
    config.write_text('[extend]\nuseDefault = true\n')
    snapshot = hashlib.sha256()
    for name in paths:
        candidate = stage / name
        if candidate.is_file():
            snapshot.update(name.encode() + b'\0')
            snapshot.update(hashlib.sha256(candidate.read_bytes()).digest())
    summary['candidate_snapshot_sha256'] = snapshot.hexdigest()
    scan_targets = [('worktree', ['dir', str(stage)])]
    if commit_count > 0:
        scan_targets.insert(0, ('history', ['git', '--log-opts=--all --full-history', str(root)]))
    else:
        destination = output / 'alpha-secrets-history.json'
        destination.write_text('[]\n')
        destination.chmod(0o600)
        summary['scans']['history'] = {'exit_code': 0, 'raw_findings': 0, 'rules': {}}
    for scope, arguments in scan_targets:
        report = temporary / (scope + '.json')
        command = [scanner, *arguments, '--config', str(config),
                   '--gitleaks-ignore-path', str(temporary / 'no-ignore'),
                   '--ignore-gitleaks-allow', '--redact=100', '--no-banner', '--no-color',
                   '--max-decode-depth=3', '--report-format=json', '--report-path', str(report)]
        result = subprocess.run(command, capture_output=True, env=environment)
        if result.returncode not in (0, 1) or not report.exists():
            raise SystemExit(f'{scope} scan failed with exit code {result.returncode}; no potentially sensitive log was printed.')
        findings = json.loads(report.read_text()) or []
        # Emit allowlisted fields only; never store content, secrets, commit messages or author identities.
        sanitized = []
        for finding in findings:
            entry = {key: finding.get(key) for key in (
                'RuleID', 'StartLine', 'EndLine', 'Commit')}
            entry['File'] = str(finding.get('File', '')).removeprefix(str(stage) + '/')
            sanitized.append(entry)
        destination = output / f'alpha-secrets-{scope}.json'
        destination.write_text(json.dumps(sanitized, ensure_ascii=False, indent=2) + '\n')
        destination.chmod(0o600)
        summary['scans'][scope] = {'exit_code': result.returncode, 'raw_findings': len(findings),
                                  'rules': dict(collections.Counter(f['RuleID'] for f in findings))}
    destination = output / 'alpha-secrets-summary.json'
    destination.write_text(json.dumps(summary, ensure_ascii=False, indent=2) + '\n')
    destination.chmod(0o600)
print(json.dumps(summary, ensure_ascii=False, indent=2))
# Preserve the scanner's exit semantics: a manually triaged false positive is not a clean raw scan.
sys.exit(1 if any(scan['raw_findings'] for scan in summary['scans'].values()) else 0)
PY
