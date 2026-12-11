"""Exercise the PR checkpoint contract against committed release notes."""

import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from tools.ci.checkpoint_compatibility import declarations


HEADING = '## Checkpoint compatibility\n'
FIRST = '- Finish the copy with the old binary. <!-- checkpoint-break: first -->\n'
SECOND = '- Start with a fresh group. <!-- checkpoint-break: second -->\n'
RESET = '# Kaferry unreleased\n\n## Changes\n'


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
        base = self.commit(RESET + '\n## Checkpoint compatibility examples\n' + FIRST)
        self.commit(RESET + '\n' + HEADING + FIRST + '\n## Upgrade\n\n- Upgrade instructions.\n')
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

    def test_fenced_example_does_not_create_a_compatibility_section(self):
        base = self.commit(RESET)
        self.commit(RESET + '\n## Upgrade\n\n````sh\n```\n' + HEADING + 'echo example\n````\n')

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
            ('- Missing marker\n', 'malformed'),
            ('- <!-- checkpoint-break: missing-prose -->\n', 'malformed'),
            ('- Finish first.<!-- checkpoint-break: missing-space -->\n', 'malformed'),
            ('- Finish first. <!-- checkpoint-break: contains space -->\n', 'malformed'),
            (FIRST.rstrip() + ' Extra text.\n', 'malformed'),
            (FIRST.rstrip() + ' <!-- checkpoint-break: repeated-marker -->\n', 'malformed'),
            (FIRST + FIRST, "duplicate checkpoint break ID 'first'"),
        ]:
            with self.subTest(body=body), self.assertRaisesRegex(ValueError, diagnostic):
                declarations(HEADING + body)
