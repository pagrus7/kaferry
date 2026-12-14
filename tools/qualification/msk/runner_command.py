"""Prepare the EC2 runner and run qualification over Systems Manager."""

import shlex

REPO = 'https://github.com/pagrus7/kaferry'


def shell(run_id, phase):
    work = shlex.quote(f'/var/tmp/{run_id}')
    return f'''#!/bin/bash
set -euo pipefail
umask 077
work={work}
phase={phase}
exec 3>&1
trap 'echo "Runner stopped during $phase" >&3' ERR
'''


def bootstrap_script(receipt):
    tag = receipt['release']
    archive = receipt['archive_name']
    return shell(receipt['run_id'], 'dependencies') + f'''mkdir "$work"
cd "$work"
exec > "$work/private-bootstrap.log" 2>&1
dnf install -y git python3.11 python3.11-pip iproute
phase=harness
git init harness
git -C harness fetch --depth=1 {REPO}.git {receipt['harness_commit']}
git -C harness checkout --detach FETCH_HEAD
test "$(git -C harness rev-parse HEAD)" = {receipt['harness_commit']}
test -z "$(git -C harness status --porcelain --untracked-files=all)"
phase=release
curl -fsSL {REPO}/releases/download/{tag}/{archive} -o release.tgz
echo '{receipt['archive_sha256']}  release.tgz' | sha256sum -c -
tar -xzf release.tgz kaferry
echo '{receipt['binary_sha256']}  kaferry' | sha256sum -c -
phase=toolchain
go_version=$(awk '$1 == "go" {{print $2; exit}}' harness/go.mod)
curl -fsSL "https://go.dev/dl/go${{go_version}}.linux-amd64.tar.gz" -o go.tgz
tar -xzf go.tgz
export PATH="$work/go/bin:$PATH" GOTOOLCHAIN=local
git init release-source
git -C release-source fetch --depth=1 {REPO}.git {receipt['release_commit']}
git -C release-source checkout --detach FETCH_HEAD
test "$(git -C release-source rev-parse HEAD)" = {receipt['release_commit']}
mkdir release-source/src/worker-settings
cp harness/src/tests/qualification/worker-settings/main.go release-source/src/worker-settings/
(cd release-source && go run ./src/worker-settings) > worker-settings.json
cd harness
phase=python-setup
python3.11 -m tools.qualification.qualify setup --cloud
'''


def qualification_script(outputs, config, receipt):
    args = dict(run_id=receipt['run_id'], release=receipt['release'], harness_commit=receipt['harness_commit'],
                binary_sha256=receipt['binary_sha256'], bucket=config['evidence_bucket'],
                account=config['account'], serverless=outputs['Serverless'], standard=outputs['Standard'],
                copier_role=outputs['Copier'])
    command = ['-m', 'tools.qualification.msk.workload', '--binary', '../kaferry', '--output', '../evidence',
               '--worker-settings', '../worker-settings.json']
    for name, value in args.items():
        command.extend(('--' + name.replace('_', '-'), value))
    return shell(receipt['run_id'], 'qualification') + f'''exec > "$work/private-qualification.log" 2>&1
export PATH="$work/go/bin:$PATH" GOTOOLCHAIN=local
cd "$work/harness"
.cache/qualification/venv-3.11/bin/python {shlex.join(command)}
echo 'MSK qualification finished' >&3
'''
