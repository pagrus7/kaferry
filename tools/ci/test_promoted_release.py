"""Verify which published release supplies the migration baseline."""

import json
import subprocess
import unittest
from unittest.mock import patch

from tools.ci import promoted_release


def release(tag, **overrides):
    return dict(dict(tag_name=tag, draft=False, prerelease=False, published_at='2026-11-29T04:04:42Z'), **overrides)


class PromotedReleaseTest(unittest.TestCase):
    def test_uses_the_promoted_release_when_it_is_eligible(self):
        for candidate in ('dev', 'validation-abcdef', 'v0.15.0-rc.1'):
            with self.subTest(candidate=candidate), patch.object(subprocess, 'check_output',
                    return_value=json.dumps(release('v0.14.0'))) as gh:
                self.assertEqual('v0.14.0', promoted_release.promoted_tag(candidate))
                gh.assert_called_once_with(['gh', 'api', 'repos/pagrus7/kaferry/releases/latest'], text=True)

    def test_selects_the_highest_lower_published_stable_version_across_pages(self):
        pages = [[release('v0.15.0'), release('v0.14.0', prerelease=True), release('v0.9.0')],
                 [release('v0.14.0', draft=True), release('v0.14.0', published_at=None), release('v0.13.0')]]
        for candidate in ('v0.15.0', 'v0.15.0-rc.1', 'v0.14.1'):
            with self.subTest(candidate=candidate), patch.object(subprocess, 'check_output',
                    side_effect=[json.dumps(release('v0.15.0')), json.dumps(pages)]) as gh:
                self.assertEqual('v0.13.0', promoted_release.promoted_tag(candidate))
                gh.assert_called_with(['gh', 'api', '--paginate', '--slurp',
                                       'repos/pagrus7/kaferry/releases?per_page=100'], text=True)

    def test_published_stable_predecessor_can_be_absent(self):
        pages = [[release('v0.14.0'), release('v0.13.0-rc.1')]]
        with patch.object(subprocess, 'check_output', return_value=json.dumps(pages)):
            self.assertIsNone(promoted_release.published_stable_tag_below((0, 14, 0)))

    def test_rejects_missing_stable_baselines(self):
        with patch.object(subprocess, 'check_output', return_value=json.dumps(release('v0.14.0', prerelease=True))):
            with self.assertRaisesRegex(ValueError, 'no stable version tag'):
                promoted_release.promoted_tag()
        with patch.object(subprocess, 'check_output', side_effect=[json.dumps(release('v0.14.0')), '[[]]']):
            with self.assertRaisesRegex(ValueError, 'no published stable release below v0.14.0'):
                promoted_release.promoted_tag('v0.14.0')

    def test_fetches_the_exact_tag_and_records_its_peeled_commit(self):
        commit = 'a' * 40
        with patch.object(promoted_release, 'promoted_tag', return_value='v0.14.0'), \
             patch.object(subprocess, 'run') as fetch, \
             patch.object(subprocess, 'check_output', return_value=commit + '\n') as peel:
            self.assertEqual(('v0.14.0', commit), promoted_release.resolve())
            fetch.assert_called_once_with(['git', 'fetch', '--no-tags', 'https://github.com/pagrus7/kaferry.git',
                                           'refs/tags/v0.14.0'], check=True, stdout=subprocess.PIPE)
            peel.assert_called_once_with(['git', 'rev-parse', '--verify', 'FETCH_HEAD^{commit}'], text=True)
            fetch.side_effect = subprocess.CalledProcessError(128, 'git fetch')
            with self.assertRaises(subprocess.CalledProcessError):
                promoted_release.resolve()
            peel.assert_called_once()
