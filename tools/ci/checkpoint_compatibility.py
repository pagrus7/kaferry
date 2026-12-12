"""Select the migration contract from committed checkpoint break declarations."""

import argparse
import os
import re
import subprocess
from typing import NamedTuple


NOTES = 'docs/releases/unreleased.md'
HEADING = '## Upgrade'
FENCE = re.compile(r' {0,3}(`{3,}|~{3,})(.*)$')
QUOTE = re.compile(r' {0,3}> ?')
ITEM = re.compile(r' {0,3}(?:[-+*]|[0-9]{1,9}[.)])(?: {1,4}(?=\S)| (?= {4})| *$)')
UNORDERED = re.compile(r' {0,3}[-+*](?:[ \t]|$)')
HEADING_LINE = re.compile(r' {0,3}(#{1,6})(?: +|$)(.*)')
THEMATIC_BREAK = re.compile(r' {0,3}(?:(?:- *){3,}|(?:\* *){3,}|(?:_ *){3,})$')
# Use whitespace separators to bound tokens while preserving source offsets.
BLOCK_BOUNDARY = '\v'
COMMENT_BOUNDARY = '\f'
CODE_OR_COMMENT = re.compile(
    r'(?<![\\`])(?:\\\\)*(?:\\`)?(?P<ticks>`+)(?!`)[^\v\f]*?(?<!`)(?P=ticks)(?!`)'
    r'|(?P<comment><!--[^\f]*?(?:-->|\f|\Z))'
)
BREAK_COMMENT = re.compile(r'<!--\s*checkpoint-break\b')
MARKER = re.compile(
    r'(?<=\S)[ \t]+(?P<comment><!-- checkpoint-break: (?P<id>[A-Za-z0-9][A-Za-z0-9._-]*) -->)[ \t]*\Z'
)


class MarkdownLine(NamedTuple):
    text: str
    heading: str = ''
    bullet: bool = False
    continues_item: bool = False
    direct_text: bool = False
    literal: bool = False
    separator: str = BLOCK_BOUNDARY


def markdown_lines(notes):
    # Each container consumes a list item's indentation or a blockquote marker.
    containers = []
    fence = ''
    html_comment = False
    paragraph_depth = None
    for line in notes.splitlines():
        content = line.expandtabs(4)
        depth = 0
        for indent in containers:
            if indent is None:
                if not (quote := QUOTE.match(content)):
                    break
                content = content[quote.end():]
            elif content.startswith(' ' * indent) or not content.strip():
                content = content[indent:]
            else:
                break
            depth += 1

        if fence:
            if depth == len(containers):
                closing = FENCE.match(content)
                if closing and closing[1].startswith(fence) and not closing[2].strip():
                    fence = ''
                yield MarkdownLine(line, continues_item=bool(depth), literal=True)
                continue
            fence = ''
        if html_comment and depth == len(containers):
            html_comment = '-->' not in line
            yield MarkdownLine(line, continues_item=bool(depth), separator='\n')
            continue
        separator = COMMENT_BOUNDARY if html_comment else BLOCK_BOUNDARY
        del containers[depth:]

        while not THEMATIC_BREAK.fullmatch(content):
            if quote := QUOTE.match(content):
                containers.append(None)
                content = content[quote.end():]
            elif item := ITEM.match(content):
                containers.append(item.end())
                content = content[item.end():]
            else:
                break

        bullet = bool(depth == 0 and containers and UNORDERED.match(line))
        opening = FENCE.match(content)
        fenced = opening and (opening[1][0] == '~' or '`' not in opening[2])
        indented = (content.startswith('    ')
                    and (paragraph_depth is None or len(containers) > paragraph_depth))
        if fenced or indented:
            fence = opening[1] if fenced else ''
            html_comment = False
            paragraph_depth = None
            yield MarkdownLine(line, bullet=bullet, continues_item=bool(depth), literal=True,
                               separator=separator)
            continue

        starts_comment = content.lstrip().startswith('<!--')
        html_comment = starts_comment and '-->' not in content
        heading = HEADING_LINE.match(content)
        root_heading = ''
        if heading and not containers and len(heading[1]) <= 2:
            title = re.sub(r' +#+ *$', '', heading[2]).rstrip()
            root_heading = f'{heading[1]} {title}'
        plain_text = (content.strip() and not heading and not starts_comment
                      and not THEMATIC_BREAK.fullmatch(content))
        same_paragraph = plain_text and len(containers) == depth
        continues_item = bool(depth or (paragraph_depth and same_paragraph))
        if same_paragraph and paragraph_depth is not None and separator == BLOCK_BOUNDARY:
            separator = '\n'
        if not plain_text:
            paragraph_depth = None
        elif same_paragraph:
            # A list paragraph can continue on a line without its indent.
            paragraph_depth = max(paragraph_depth or 0, len(containers))
        else:
            paragraph_depth = len(containers)
        direct_text = paragraph_depth == 1 and (bullet or continues_item)
        yield MarkdownLine(line, root_heading, bullet, continues_item, direct_text, separator=separator)


def section_bullets(notes):
    found = active = False
    lines = []
    visible = []
    bullets = []
    bullet_start = None
    bullet_end = None
    offset = 0
    for line in markdown_lines(notes):
        if not line.continues_item and bullet_start is not None:
            if bullet_end is not None:
                bullets.append((bullet_start, bullet_end))
            bullet_start = None
        if line.heading:
            active = line.heading == HEADING
            if active and found:
                raise ValueError(f'duplicate heading {HEADING}')
            found |= active
            continue
        if active:
            if line.bullet:
                bullet_start = offset
            if bullet_start is not None and line.text.strip():
                bullet_end = offset + len(line.text) if line.direct_text else None
            lines.append(line.text)
            if visible:
                visible.append(line.separator)
            visible.append(' ' * len(line.text) if line.literal else line.text)
            offset += len(line.text) + 1
    if bullet_start is not None and bullet_end is not None:
        bullets.append((bullet_start, bullet_end))
    return '\n'.join(lines), ''.join(visible), bullets


def declarations(notes):
    body, visible, bullets = section_bullets(notes)
    marked_bullets = {}
    for start, end in bullets:
        if marker := MARKER.search(visible[start:end]):
            instructions = body[start:start + marker.start()]
            if instructions.strip() not in ('-', '+', '*'):
                marked_bullets[start + marker.start('comment')] = marker['id'], instructions

    breaks = {}
    for token in CODE_OR_COMMENT.finditer(visible):
        comment = token['comment']
        if not comment or not BREAK_COMMENT.match(comment):
            continue
        if token.start() not in marked_bullets:
            line = body[token.start():].split('\n', 1)[0]
            raise ValueError(f'malformed checkpoint break declaration: {line}')
        break_id, instructions = marked_bullets[token.start()]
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
