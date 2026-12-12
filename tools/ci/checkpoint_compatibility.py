"""Select the migration contract from committed checkpoint break declarations."""

import argparse
import os
import re
import subprocess


NOTES = 'docs/releases/unreleased.md'
HEADING = '## Upgrade'
FENCE = re.compile(r'[ \t]*(`{3,}|~{3,})(.*)')
HEADING_LINE = re.compile(r' {0,3}(#{1,2})(?:[ \t]+(.*)|$)')
MARKER = re.compile(r'(?P<bullet>- .*\S) <!-- checkpoint-break: (?P<id>[A-Za-z0-9][A-Za-z0-9._-]*) -->')


def scan_lines(notes):
    fence = ''
    for index, line in enumerate(notes.splitlines()):
        match = FENCE.fullmatch(line)
        if fence:
            if match and match[1].startswith(fence) and not match[2].strip():
                fence = ''
            continue
        if match:
            fence = match[1]
            continue
        heading = ''
        if match := HEADING_LINE.fullmatch(line):
            title = re.sub(r'[ \t]+#+$', '', (match[2] or '').rstrip())
            heading = f'{match[1]} {title}'
        yield index, line, heading


def headings(notes):
    return {index: heading for index, _, heading in scan_lines(notes) if heading}


def declarations(notes):
    found = active = False
    breaks = {}
    for _, line, heading in scan_lines(notes):
        if heading:
            active = heading == HEADING
            if active and found:
                raise ValueError(f'duplicate heading {HEADING}')
            found |= active
        elif active and 'checkpoint-break' in line:
            marker = MARKER.fullmatch(line)
            if not marker or re.search(r'<!--\s*checkpoint-break\b', marker['bullet']):
                raise ValueError(f'checkpoint-break markers must end a top-level bullet line under {HEADING}: {line}')
            break_id = marker['id']
            if break_id in breaks:
                raise ValueError(f'duplicate checkpoint break ID {break_id!r}')
            breaks[break_id] = marker['bullet']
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
