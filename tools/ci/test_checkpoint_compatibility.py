"""Exercise the PR checkpoint contract against committed release notes."""

import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from tools.ci.checkpoint_compatibility import declarations


HEADING = '## Upgrade\n'
FIRST = '- Finish the copy with the old binary. <!-- checkpoint-break: first -->\n'
SECOND = '- Start with a fresh group. <!-- checkpoint-break: second -->\n'
RESET = '# Kaferry unreleased\n\n## Changes\n'

# From docs/releases/unreleased.md at v0.14.0.
V014_UPGRADE = """## Upgrade

- Kafka copies now stop at the readable end saved for each partition. Use `FOLLOW = ON` in the source WITH to keep copying new records. Explicit START requires FOLLOW.
- Use a new group after upgrading. Previous Kafka commits and archive replay identities cannot resume under this version. A fresh group can copy records already present in the destination.
- Remove MAX_STALENESS and the worker.tip_wait setting. Schedule bounded exports after the window closes to include later arrivals. MAX_OUT_OF_ORDER defaults to OFF. It can shorten a Kafka scan when specified with an upper timestamp bound.
- Explain JSON version 3 includes `end_rule` and removes `max_staleness_ms`.
- Source installation requires Go 1.27 or newer.
- Top-level `--help` and `-h` exit 0. Explicit help prints to stdout, and command help groups short and long flag names.
- `kaferry status --json` uses version `3`. Update scripts that check `complete_within_staleness` to use `complete_within_disorder` for scans that stopped early under MAX_OUT_OF_ORDER. The `complete_within_disorder` verdict still exits 0. `meaning` is one sentence for the current verdict. Applicable caveats and suggested actions appear in the optional `notes` and `next` fields. Text output shows the current verdict's meaning. Use `kaferry help status` for the full legend.
"""


class CheckpointCompatibilityTest(unittest.TestCase):
    def setUp(self):
        self.repository = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.notes = self.repository / 'docs/releases/unreleased.md'
        self.notes.parent.mkdir(parents=True)
        self.summary = self.repository / 'summary.md'
        self.git('init', '-q')

    def git(self, *arguments):
        return subprocess.check_output(
            ['git', '-c', 'user.name=Test', '-c', 'user.email=test@example.com', *arguments],
            cwd=self.repository, text=True,
        ).strip()

    def commit(self, notes):
        self.notes.write_text(notes, encoding='utf-8')
        self.git('add', self.notes)
        self.git('commit', '-qm', 'Update notes', '--no-gpg-sign')
        return self.git('rev-parse', 'HEAD')

    def select(self, *revisions):
        return subprocess.run(
            [sys.executable, '-m', 'tools.ci.checkpoint_compatibility', *revisions],
            cwd=self.repository, capture_output=True, text=True,
            env=dict(os.environ, PYTHONPATH=str(Path(__file__).resolve().parents[2]),
                     GITHUB_STEP_SUMMARY=str(self.summary)),
        )

    def assert_contract(self, expected, *revisions):
        result = self.select(*revisions)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), expected)

    def test_first_break_reads_the_committed_head_and_reports_the_bullet(self):
        base = self.commit(RESET + '\n## Upgrade examples\n' + FIRST)
        self.commit(RESET + '\n' + HEADING + FIRST + '\n## Known issues\n' + SECOND)
        self.notes.write_text(RESET, encoding='utf-8')

        self.assert_contract('reject-progress', base)
        self.assertEqual(self.summary.read_text(encoding='utf-8'),
                         '\n' + HEADING + '\n- Finish the copy with the old binary.\n')

    def test_wording_and_order_changes_leave_the_contract_unchanged(self):
        base = self.commit(RESET + '\n' + HEADING + FIRST + SECOND)
        self.commit(RESET + '\n' + HEADING + SECOND + FIRST.replace('Finish the copy', 'Drain the copy'))

        self.assert_contract('resume', base)
        self.assertFalse(self.summary.exists())

    def test_post_tag_notes_reset_allows_resume(self):
        base = self.commit('# Kaferry v1.0.0\n\n' + HEADING + FIRST)
        reset = self.commit(RESET)
        self.commit(RESET + '\n' + HEADING + SECOND)

        self.assert_contract('resume', base, reset)
        self.assertFalse(self.summary.exists())

    def test_fenced_example_ignores_headings_and_markers(self):
        base = self.commit(RESET)
        self.commit(RESET + '\n' + HEADING + '\n````markdown\n```\n' + HEADING + FIRST + '````\n')

        self.assert_contract('resume', base)
        self.assertFalse(self.summary.exists())

    def test_container_fences_do_not_hide_real_breaks(self):
        examples = (
            '- Parent\n  - Child\n\n    ```markdown\n    ' + SECOND + '    ```\n',
            '> ~~~markdown\n> ' + SECOND + '> ~~~\n',
            '- ```markdown\n  ' + SECOND,
        )
        for example in examples:
            with self.subTest(example=example):
                self.assertEqual(declarations(HEADING + example + FIRST),
                                 {'first': '- Finish the copy with the old binary.'})

    def test_html_comment_does_not_contain_a_bullet_or_heading(self):
        self.assertEqual(declarations(HEADING + '<!--\n' + HEADING + FIRST), {})

    def test_comment_in_another_item_does_not_hide_a_break(self):
        body = '- <!-- An ordinary comment\n' + FIRST
        self.assertEqual(declarations(HEADING + body), {'first': '- Finish the copy with the old binary.'})

    def test_literal_code_does_not_declare_a_break(self):
        examples = (
            '    ' + FIRST,
            '- Review this example.\n\n      ' + FIRST,
            'This example uses `<!-- checkpoint-break: example -->`.\n',
            'This example uses `<!-- checkpoint-break: example -->\nacross a line break`.\n',
        )
        for example in examples:
            with self.subTest(example=example):
                self.assertEqual(declarations(HEADING + '\n' + example), {})

    def test_bullet_can_end_with_a_marker_after_a_fence(self):
        example = '- ```markdown\n  ' + SECOND + '  ```\n\n'
        body = example + '  Finish the copy. <!-- checkpoint-break: first -->\n'
        self.assertEqual(declarations(HEADING + body), {'first': example + '  Finish the copy.'})

    def test_upgrade_allows_prose_and_unmarked_bullets(self):
        body = 'Before upgrading, review these steps.\n\n- Read the notes.\n  - Review settings.\n\n'
        self.assertEqual(declarations(HEADING + body + ' ' + FIRST),
                         {'first': ' - Finish the copy with the old binary.'})

    def test_v014_upgrade_notes_declare_no_breaks(self):
        base = self.commit(V014_UPGRADE)
        self.commit(RESET)

        self.assertEqual(declarations(V014_UPGRADE), {})
        self.assert_contract('resume', base)
        self.assertFalse(self.summary.exists())

    def test_second_break_in_a_cycle_reports_only_the_new_bullet(self):
        base = self.commit(RESET + '\n' + HEADING + FIRST)
        self.commit(RESET + '\n' + HEADING + FIRST + SECOND.replace('fresh group.', 'fresh group\n  after the upgrade.'))

        self.assert_contract('reject-progress', base)
        self.assertEqual(self.summary.read_text(encoding='utf-8'),
                         '\n' + HEADING + '\n- Start with a fresh group\n  after the upgrade.\n')

    def test_unreadable_refs_fail(self):
        base = self.commit(RESET)
        for revisions in [('missing-base',), (base, 'missing-candidate')]:
            with self.subTest(revisions=revisions):
                result = self.select(*revisions)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(revisions[-1], result.stderr)
                self.assertEqual(result.stdout, '')

    def test_malformed_declarations_fail(self):
        for body, diagnostic in [
            ('- <!-- checkpoint-break: missing-prose -->\n', 'malformed'),
            ('- Finish first.<!-- checkpoint-break: missing-space -->\n', 'malformed'),
            ('- Finish first. <!--checkpoint-break: missing-space -->\n', 'malformed'),
            ('- Finish first. <!-- checkpoint-break: contains space -->\n', 'malformed'),
            ('Finish first. <!-- checkpoint-break: prose -->\n', 'malformed'),
            (r'A literal \` before <!-- checkpoint-break: prose --> and ` after.', 'malformed'),
            ('- Main step.\n  - Nested step. <!-- checkpoint-break: nested -->\n', 'malformed'),
            ('- Main step.\n  - Nested step.\n  Continue nested. <!-- checkpoint-break: nested -->\n', 'malformed'),
            ('- Finish first. <!--\ncheckpoint-break: multiline -->\n', 'malformed'),
            (FIRST.rstrip() + ' Extra text.\n', 'malformed'),
            (FIRST + 'Continue the same instruction.\n', 'malformed'),
            (FIRST + '\n  - Additional step.\n', 'malformed'),
            (FIRST.rstrip() + ' <!-- checkpoint-break: repeated-marker -->\n', 'malformed'),
            (FIRST + FIRST, "duplicate checkpoint break ID 'first'"),
            (FIRST + HEADING, 'duplicate heading ## Upgrade'),
        ]:
            with self.subTest(body=body), self.assertRaisesRegex(ValueError, diagnostic):
                declarations(HEADING + body)
