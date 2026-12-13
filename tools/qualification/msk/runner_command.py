"""Bootstrap the private EC2 runner over Systems Manager."""

import shlex

REPO = 'https://github.com/pagrus7/kaferry'


def script(outputs, config, receipt):
    tag = receipt['release']
    archive = receipt['archive_name']
    args = dict(run_id=receipt['run_id'], release=tag, harness_commit=receipt['harness_commit'],
                binary_sha256=receipt['binary_sha256'], bucket=config['evidence_bucket'],
                account=config['account'], serverless=outputs['Serverless'], standard=outputs['Standard'],
                copier_role=outputs['Copier'])
    command = ['-m', 'tools.qualification.msk.workload', '--binary', '../kaferry', '--output', '../evidence']
    for name, value in args.items():
        command.extend(('--' + name.replace('_', '-'), value))
    return f'''#!/bin/bash
set -euo pipefail
umask 077
work=$(mktemp -d /var/tmp/kaferry-msk.XXXXXXXX)
cd "$work"
exec 3>&1
trap 'echo "Runner stopped during ${{phase:-setup}}" >&3' ERR
exec > "$work/private-bootstrap.log" 2>&1
phase=dependencies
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
cd harness
phase=python-setup
python3.11 -m tools.qualification.qualify setup --cloud
phase=qualification
.cache/qualification/venv-3.11/bin/python {shlex.join(command)}
echo 'MSK qualification finished' >&3
'''
