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

    def test_fenced_examples_ignore_headings_and_markers(self):
        for example in (
            '````markdown\n```\n' + HEADING + SECOND + '````\n',
            '    ~~~markdown\n# Example\n' + SECOND + '\t~~~\n',
        ):
            with self.subTest(example=example):
                self.assertEqual(declarations(HEADING + example + FIRST),
                                 {'first': '- Finish the copy with the old binary.'})

    def test_upgrade_allows_prose_and_unmarked_bullets(self):
        body = 'Before upgrading, review these steps.\n\n- Read the notes.\n  - Review settings.\n\n'
        instruction = '- Review the checkpoint-break declaration.'
        marker = ' <!-- checkpoint-break: example -->\n'
        self.assertEqual(declarations(HEADING + body + instruction + marker), {'example': instruction})

    def test_upgrade_ends_at_a_level_one_or_two_heading(self):
        for heading in ('# Known issues', '## Known issues'):
            with self.subTest(heading=heading):
                notes = HEADING + '### Before upgrading\n' + FIRST + heading + '\n' + SECOND
                self.assertEqual(declarations(notes), {'first': '- Finish the copy with the old binary.'})

    def test_v014_upgrade_notes_declare_no_breaks(self):
        base = self.commit(V014_UPGRADE)
        self.commit(RESET)

        self.assertEqual(declarations(V014_UPGRADE), {})
        self.assert_contract('resume', base)
        self.assertFalse(self.summary.exists())

    def test_second_break_in_a_cycle_reports_only_the_new_bullet(self):
        base = self.commit(RESET + '\n' + HEADING + FIRST)
        self.commit(RESET + '\n' + HEADING + FIRST + SECOND)

        self.assert_contract('reject-progress', base)
        self.assertEqual(self.summary.read_text(encoding='utf-8'),
                         '\n' + HEADING + '\n- Start with a fresh group.\n')

    def test_unreadable_refs_fail(self):
        base = self.commit(RESET)
        for revisions in [('missing-base',), (base, 'missing-candidate')]:
            with self.subTest(revisions=revisions):
                result = self.select(*revisions)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(revisions[-1], result.stderr)
                self.assertEqual(result.stdout, '')

    def test_malformed_declarations_fail(self):
        for body in (
            '- <!-- checkpoint-break: missing-prose -->\n',
            '- Finish first.<!-- checkpoint-break: missing-space -->\n',
            '- Finish first. <!--checkpoint-break: missing-space -->\n',
            '- Finish first. <!-- checkpoint-break: contains space -->\n',
            'Finish first. <!-- checkpoint-break: prose -->\n',
            'See `checkpoint-break` for details.\n',
            '  ' + FIRST,
            '+ ' + FIRST[2:],
            '- Main step.\n  Continue nested. <!-- checkpoint-break: nested -->\n',
            '- Finish first. <!--\ncheckpoint-break: multiline -->\n',
            FIRST.rstrip() + ' Extra text.\n',
            FIRST.rstrip() + ' <!-- checkpoint-break: repeated-marker -->\n',
        ):
            with (self.subTest(body=body),
                  self.assertRaisesRegex(ValueError, 'must end a top-level bullet line under ## Upgrade')):
                declarations(HEADING + body)

    def test_duplicate_declarations_fail(self):
        for body, diagnostic in (
            (FIRST + FIRST, "duplicate checkpoint break ID 'first'"),
            (FIRST + HEADING, 'duplicate heading ## Upgrade'),
        ):
            with self.subTest(body=body), self.assertRaisesRegex(ValueError, diagnostic):
                declarations(HEADING + body)
