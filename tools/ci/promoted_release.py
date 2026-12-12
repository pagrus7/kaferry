"""Resolve and fetch the promoted release used for migration checks."""

import argparse
import json
import re
import subprocess


REPOSITORY = 'pagrus7/kaferry'
STABLE_VERSION = re.compile(r'v([0-9]+)\.([0-9]+)\.([0-9]+)')
CANDIDATE_VERSION = re.compile(STABLE_VERSION.pattern + r'(?:[.-][A-Za-z0-9.-]+)?')


def version_key(tag, pattern=STABLE_VERSION):
    match = pattern.fullmatch(tag)
    return tuple(map(int, match.groups())) if match else None


def catalog_contracts_below(baseline_version, catalog):
    return {tag: contract for tag, contract in catalog.items() if version_key(tag) < baseline_version}


def stable_tag(release):
    if not release['draft'] and not release['prerelease'] and release['published_at']:
        return release['tag_name']
    return ''


def published_stable_tag_below(baseline_version):
    pages = json.loads(subprocess.check_output(
        ['gh', 'api', '--paginate', '--slurp', f'repos/{REPOSITORY}/releases?per_page=100'], text=True,
    ))
    tags = (stable_tag(release) for page in pages for release in page)
    eligible = [(version, tag) for tag in tags if (version := version_key(tag)) and version < baseline_version]
    return max(eligible)[1] if eligible else None


def promoted_tag(candidate_version=''):
    releases = f'repos/{REPOSITORY}/releases'
    latest = stable_tag(json.loads(subprocess.check_output(['gh', 'api', releases + '/latest'], text=True)))
    latest_version = version_key(latest)
    if latest_version is None:
        raise ValueError(f'latest promoted release has no stable version tag: {latest!r}')
    candidate = version_key(candidate_version, CANDIDATE_VERSION)
    if candidate is None or latest_version < candidate:
        return latest

    previous = published_stable_tag_below(candidate)
    if previous is None:
        raise ValueError(f'no published stable release below {candidate_version}')
    return previous


def resolve(candidate_version=''):
    tag = promoted_tag(candidate_version)
    subprocess.run(['git', 'fetch', '--no-tags', f'https://github.com/{REPOSITORY}.git', f'refs/tags/{tag}'],
                   check=True, stdout=subprocess.PIPE)
    commit = subprocess.check_output(['git', 'rev-parse', '--verify', 'FETCH_HEAD^{commit}'], text=True).strip()
    return tag, commit


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('candidate_version', nargs='?', default='')
    args = parser.parse_args()
    try:
        print(*resolve(args.candidate_version))
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        parser.error(str(error))


if __name__ == '__main__':
    main()
