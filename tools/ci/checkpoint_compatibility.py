"""Select the migration contract from committed checkpoint break declarations."""

import argparse
import os
import re
import subprocess


NOTES = 'docs/releases/unreleased.md'
HEADING = '## Checkpoint compatibility'
FENCE = re.compile(r'^ {0,3}(`{3,}|~{3,})(.*)$')
BULLET = re.compile(r'[-+*][ \t]+[^ \t\n][^\n]*(?:\n[ \t][^\n]*)*')
MARKER = re.compile(r' checkpoint-break: (?P<id>[A-Za-z0-9][A-Za-z0-9._-]*) -->')


def section_lines(notes):
    fence = ''
    section = None
    active = False
    for line in notes.splitlines():
        if match := FENCE.match(line):
            delimiter, rest = match.groups()
            if fence:
                if delimiter.startswith(fence) and not rest.strip():
                    fence = ''
            elif delimiter[0] == '~' or '`' not in rest:
                fence = delimiter
        if not fence and re.match(r'^#{1,2}(?:[ \t]|$)', line):
            active = line.rstrip() == HEADING
            if active:
                if section is not None:
                    raise ValueError(f'duplicate heading {HEADING}')
                section = []
        elif active and line.strip():
            section.append(line)
    return section or []


def declarations(notes):
    lines = section_lines(notes)
    if not lines:
        return {}
    breaks = {}
    for bullet in re.split(r'\n(?=[-+*][ \t]+)', '\n'.join(lines)):
        prose, _, marker = bullet.rstrip().rpartition('<!--')
        instructions = prose.rstrip()
        match = MARKER.fullmatch(marker)
        if (not match or instructions == prose or not BULLET.fullmatch(instructions)
                or re.search(r'<!--[ \t]*checkpoint-break\b', instructions)):
            raise ValueError(f'malformed checkpoint break declaration: {bullet.strip()}')
        break_id = match['id']
        if break_id in breaks:
            raise ValueError(f'duplicate checkpoint break ID {break_id!r}')
        breaks[break_id] = instructions
    return breaks


def committed_declarations(revision):
    try:
        commit = subprocess.check_output(
            ['git', 'rev-parse', '--verify', '--end-of-options', f'{revision}^{{commit}}'],
            encoding='utf-8', stderr=subprocess.PIPE,
        ).strip()
        notes = subprocess.check_output(
            ['git', 'show', f'{commit}:{NOTES}'], encoding='utf-8', stderr=subprocess.PIPE,
        )
        return declarations(notes)
    except subprocess.CalledProcessError as error:
        raise ValueError(f'{revision}: {error.stderr.strip()}') from error
    except ValueError as error:
        raise ValueError(f'{revision}:{NOTES}: {error}') from error


def contract(base_revision, candidate_revision='HEAD'):
    base = committed_declarations(base_revision)
    candidate = committed_declarations(candidate_revision)
    new_bullets = [bullet for break_id, bullet in candidate.items() if break_id not in base]
    if new_bullets and (destination := os.environ.get('GITHUB_STEP_SUMMARY')):
        with open(destination, 'a', encoding='utf-8') as summary:
            summary.write(f'\n{HEADING}\n\n' + '\n'.join(new_bullets) + '\n')
    return 'reject-progress' if new_bullets else 'resume'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('base')
    parser.add_argument('candidate', nargs='?', default='HEAD')
    args = parser.parse_args()
    try:
        print(contract(args.base, args.candidate))
    except ValueError as error:
        parser.error(str(error))


if __name__ == '__main__':
    main()
