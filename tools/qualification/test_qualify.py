"""Qualification must preserve failures, missing coverage and binary identity."""

import argparse
import hashlib
from contextlib import contextmanager
import json
import os
import re
import subprocess
import threading
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from tools.ci.ci import verify_tests
from tools.qualification.fixtures import lab_lock
from tools.qualification.qualify import (
    InconclusivePrecondition, RunSpec, plan, release_contracts, released_binaries, report, run_suite,
    suite_command, valid_receipts, verify_replicated_tests, verify_run,
)
from tools.qualification.broker_probe import reconcile, records


class ReleaseQualificationTest(unittest.TestCase):
    older_catalog = {'v0.13.0': 'reject-progress', 'v0.12.0': 'reject-progress',
                     'v0.10.0': 'reject-progress', 'v0.9.0': 'reject'}

    def test_promoted_release_uses_committed_notes_and_precedes_older_catalog(self):
        with patch('tools.qualification.qualify.RELEASES', self.older_catalog), \
             patch('tools.ci.promoted_release.published_stable_tag_below', return_value='v0.13.0') as previous, \
             patch('tools.ci.checkpoint_compatibility.contract', return_value='resume') as contract:
            self.assertEqual([('v0.14.0', 'resume'), ('v0.13.0', 'reject-progress'),
                              ('v0.12.0', 'reject-progress'), ('v0.10.0', 'reject-progress'), ('v0.9.0', 'reject')],
                             list(release_contracts('v0.14.0', 'stable-sha').items()))
            previous.assert_called_once_with((0, 14, 0))
            contract.assert_called_once_with('stable-sha')

    def test_catalog_excludes_versions_newer_than_the_baseline_and_deduplicates_it(self):
        with patch('tools.qualification.qualify.RELEASES', self.older_catalog), \
             patch('tools.ci.promoted_release.published_stable_tag_below', return_value='v0.10.0'):
            self.assertEqual([('v0.12.0', 'reject-progress'), ('v0.10.0', 'reject-progress'), ('v0.9.0', 'reject')],
                             list(release_contracts('v0.12.0', 'stable-sha').items()))

    def test_releases_rejects_a_missing_previous_stable_entry_before_download(self):
        with tempfile.TemporaryDirectory() as folder:
            args = argparse.Namespace(binary=Path(folder) / 'kaferry', output=Path(folder) / 'evidence')
            with patch.object(subprocess, 'check_output', return_value='kaferry dev'), \
                 patch('tools.ci.promoted_release.resolve', return_value=('v0.14.0', 'stable-sha')), \
                 patch('tools.ci.promoted_release.published_stable_tag_below', return_value='v0.13.0'), \
                 patch('tools.qualification.qualify.RELEASES', {'v0.12.0': 'reject-progress'}), \
                 patch('tools.ci.checkpoint_compatibility.contract') as contract, \
                 patch.object(subprocess, 'run') as run:
                with self.assertRaisesRegex(ValueError, r'v0\.13\.0.*v0\.14\.0.*maintainer.*declared contract'):
                    released_binaries(args)
                run.assert_not_called()
                contract.assert_not_called()

    def test_releases_uses_the_packaged_version_to_exclude_the_candidate(self):
        latest = dict(tag_name='v0.14.0', draft=False, prerelease=False, published_at='2026-11-29T04:04:42Z')
        older = dict(latest, tag_name='v0.13.0')
        commit = 'a' * 40
        with tempfile.TemporaryDirectory() as folder:
            candidate = Path(folder) / 'kaferry'
            args = argparse.Namespace(binary=candidate, output=Path(folder) / 'evidence')
            with patch.object(subprocess, 'check_output', side_effect=[
                    'kaferry v0.14.0 (commit candidate; go1.27.5)', json.dumps(latest), json.dumps([[latest, older]]), commit,
                 ]) as command, patch.object(subprocess, 'run'), \
                 patch('tools.qualification.qualify.release_contracts', return_value={}) as plan_releases:
                released_binaries(args)
            self.assertEqual([str(candidate.resolve()), '--version'], command.call_args_list[0].args[0])
            plan_releases.assert_called_once_with('v0.13.0', commit)
            self.assertEqual(f'v0.13.0 {commit}\n', (args.output / 'promoted-release.ref').read_text())

    def test_migration_selection_and_verification_agree_for_each_contract(self):
        progress_tests = ['TestPreviousBinaryProgressAndArchiveCompatibility',
                          'TestPreviousBinaryRejectsChangedCapturedEndQuery',
                          'TestPreviousBinaryDestinationProgressCompatibility']
        legacy_test = 'TestPreviousBinaryRejectsUnsupportedCaptureState'
        for contract, required in [('resume', progress_tests), ('reject-progress', progress_tests), ('reject', [legacy_test])]:
            with self.subTest(contract=contract), tempfile.TemporaryDirectory() as folder:
                directory = Path(folder)
                previous = directory / 'previous'
                previous.touch()
                args = argparse.Namespace(suite='migration', state_contract=contract, previous_binary=previous, output=directory)
                env = {}
                command, expected = suite_command(args, env)
                self.assertEqual(contract, env['KAFERRY_PREVIOUS_STATE'])
                pattern = command[command.index('-run') + 1]
                self.assertEqual(required, [name for name in [*progress_tests, legacy_test] if re.fullmatch(pattern, name)])
                log = directory / 'suite.log'
                events = [json.dumps(dict(Action='pass', Test=name)) for name in required]
                spec = RunSpec(command, expected, env, [], 600)
                log.write_text('\n'.join(events))
                verify_run(args, spec, {})
                log.write_text('\n'.join(events[:-1]))
                with self.assertRaisesRegex(ValueError, required[-1]):
                    verify_run(args, spec, {})


class MatrixTest(unittest.TestCase):
    def setUp(self):
        identity = patch('tools.qualification.qualify.identity_platforms', return_value={
            'binary_platform': 'linux-amd64', 'execution_platform': 'linux-amd64'})
        identity.start()
        self.addCleanup(identity.stop)
        images = patch('tools.qualification.fixtures.fixture_images', return_value='fixture')
        images.start()
        self.addCleanup(images.stop)

    def test_reports_reject_missing_failed_duplicate_and_mismatched_runs(self):
        for problem in ('missing', 'failed', 'digest', 'commit', 'duplicate', None):
            with self.subTest(problem=problem), tempfile.TemporaryDirectory() as temporary:
                directory = Path(temporary)
                cases = plan('pr')
                for index, case in enumerate(cases):
                    if problem == 'missing' and index == 0:
                        continue
                    row = dict(case, schema=1, status='failed' if problem == 'failed' and index == 0 else 'passed',
                               binary_sha256='other' if problem == 'digest' and index == 0 else 'a' * 64,
                               source_commit='other' if problem == 'commit' and index == 0 else 'b' * 40,
                               elapsed_seconds=1, requested_seconds=case.get('duration', 120) if case['suite'] == 'capture' else None)
                    folder = directory / str(index)
                    folder.mkdir()
                    (folder / 'manifest.json').write_text(json.dumps(row))
                if problem == 'duplicate':
                    folder = directory / 'duplicate'; folder.mkdir()
                    (folder / 'manifest.json').write_text(json.dumps(row))
                    with self.assertRaisesRegex(ValueError, 'duplicate'):
                        report(directory, 'pr')
                else:
                    self.assertEqual(0 if problem is None else 1, report(directory, 'pr'))
                    self.assertEqual('passed' if problem is None else 'incomplete',
                                     json.loads((directory / 'qualification.json').read_text())['status'])

    def test_release_identity_requires_clean_explicit_source(self):
        rows = [dict(case, status='passed', source_commit='b'*40, binary_sha256='a'*64,
                     working_tree_dirty=False) for case in plan('full')]
        self.assertTrue(valid_receipts(rows, 'full', 'b'*40, 'a'*64))
        rows[0].pop('working_tree_dirty')
        self.assertFalse(valid_receipts(rows, 'full', 'b'*40, 'a'*64))

    def test_replicated_precondition_reruns_once_and_keeps_each_attempt_under_one_lease(self):
        selected = 'ownership/zombie-worker'
        test = 'TestReplicatedZombieWorker'
        scenarios = [(['inconclusive', 'passed'], 'passed', None), (['passed-dirty'], 'passed', None),
                     (['inconclusive', 'inconclusive'], 'inconclusive', InconclusivePrecondition),
                     (['product'], 'failed', RuntimeError), (['cancel'], 'interrupted', InterruptedError),
                     (['cleanup'], 'failed', RuntimeError), (['safety'], 'failed', ValueError),
                     (['other-fail'], 'failed', ValueError), (['identity'], 'failed', ValueError),
                     (['cancel-after-precondition'], 'interrupted', InterruptedError), (['dirty-source'], 'failed', ValueError),
                     (['untracked-added'], 'failed', ValueError), (['untracked-before'], 'failed', ValueError),
                     (['passed-untracked'], 'passed', None)]
        for outcomes, expected_status, error in scenarios:
            with self.subTest(outcomes=outcomes), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                binary = root / 'candidate'
                binary.write_bytes(b'fixture')
                args = argparse.Namespace(suite='fault-replicated', source='4.4.0', destination='4.4.0',
                                          output=root / 'evidence', binary=str(binary), config=None,
                                          duration=60, case=selected)
                sequence, runs = [], []
                cancelled = threading.Event()
                checkout = root/'checkout'
                checkout.mkdir()
                tracked_source, untracked_source = checkout/'fixture.go', checkout/'extra_test.go'
                tracked_source.write_text('first fixture')
                for command in (['git', 'init', '-q'], ['git', 'add', 'fixture.go'],
                                ['git', '-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid', 'commit', '-qm', 'fixture']):
                    subprocess.run(command, cwd=checkout, check=True, capture_output=True)
                if outcomes[0] in ('dirty-source', 'passed-dirty'):
                    tracked_source.write_text('dirty fixture')
                if outcomes[0] in ('untracked-before', 'passed-untracked'):
                    untracked_source.write_text('first fixture')
                def capture(command):
                    if command[0] == 'git':
                        return subprocess.check_output(command, cwd=checkout, text=True).strip()
                    return 'fixture'
                @contextmanager
                def fixture(attempt, spec, receipt, cancelled, *, lease_held):
                    self.assertTrue(lease_held)
                    with self.assertRaisesRegex(ValueError, 'owns this host'):
                        with lab_lock():
                            pass
                    number = len(runs)
                    sequence.append(('start', attempt.output.name))
                    try:
                        yield
                    finally:
                        sequence.append(('cleanup', attempt.output.name))
                        if outcomes[number] == 'cancel-after-precondition':
                            cancelled.set()
                        if outcomes[number] == 'cleanup':
                            raise RuntimeError('writer shutdown failed')
                def command(command, output, label, env, **kwargs):
                    number = len(runs)
                    runs.append((output, env.copy()))
                    outcome = outcomes[number]
                    action = 'pass' if outcome in ('passed', 'passed-dirty', 'passed-untracked') else 'skip'
                    events = [dict(Action=action, Test=test), dict(Action='pass')]
                    if outcome == 'other-fail':
                        events.append(dict(Action='fail', Test='UnrelatedCleanup'))
                    (output/'suite.log').write_text(''.join(json.dumps(event)+'\n' for event in events))
                    if outcome in ('untracked-added', 'untracked-before'):
                        untracked_source.write_text('changed fixture')
                    if outcome == 'dirty-source':
                        tracked_source.write_text('changed fixture')
                    if outcome == 'identity':
                        Path(args.binary).write_bytes(b'changed candidate')
                    if outcome == 'product':
                        raise RuntimeError('product assertion failed')
                    if outcome == 'cancel':
                        raise InterruptedError('cancelled')
                def collect(*unused):
                    if outcomes[len(runs)-1] == 'safety':
                        raise ValueError('unsafe saved prefix')
                    return [dict(id=selected, status='passed' if outcomes[len(runs)-1] in ('passed', 'passed-dirty', 'passed-untracked') else 'inconclusive')]
                # Given a proved pre-fault zombie attempt or an independent failure,
                # when qualification finishes, then only the former can retry.
                with patch('tools.qualification.fixtures.LAB_LOCK', root/'host.lock'), \
                     patch('tools.qualification.qualify.capture', side_effect=capture), \
                     patch('tools.qualification.fault_results.configure', side_effect=lambda env: env.update(KAFERRY_ORACLE_RUN=os.urandom(4).hex())), \
                     patch('tools.qualification.fixtures.broker_fixture', side_effect=fixture), \
                     patch('tools.qualification.run_io.logged', side_effect=command), \
                     patch('tools.qualification.replicated_results.collect', side_effect=collect):
                    if error:
                        with self.assertRaises(error):
                            run_suite(args, cancelled=cancelled)
                    else:
                        run_suite(args, cancelled=cancelled)
                receipt = json.loads((args.output/'manifest.json').read_text())
                self.assertEqual(expected_status, receipt['status'])
                self.assertEqual(len(outcomes), len(runs))
                self.assertEqual([item for number in range(1, len(runs)+1) for item in
                                  [('start', f'attempt-{number}'), ('cleanup', f'attempt-{number}')]], sequence)
                self.assertEqual(len(runs), len({env['KAFERRY_REPLICATED_RUN_ID'] for _, env in runs}))
                for number, (output, env) in enumerate(runs, 1):
                    attempt = json.loads((output/'manifest.json').read_text())
                    self.assertEqual(f'attempt-{number}', output.name)
                    self.assertEqual(attempt['status'], receipt['attempts'][number-1]['status'])
                    self.assertEqual(hashlib.sha256(b'fixture').hexdigest(), attempt['binary_sha256'])
                    self.assertEqual(outcomes[0] in ('dirty-source', 'passed-dirty', 'untracked-before', 'passed-untracked'), attempt['working_tree_dirty'])
                    self.assertTrue((output/'suite.log').is_file())
                if outcomes[0] in ('dirty-source', 'untracked-added', 'untracked-before'):
                    # Then changed tracked or untracked source with the same HEAD
                    # cannot start a second fixture or erase the first receipt.
                    first, second = receipt['attempts']
                    changed_source = tracked_source if outcomes == ['dirty-source'] else untracked_source
                    self.assertEqual('changed fixture', changed_source.read_text())
                    self.assertEqual(first['source_commit'], second['source_commit'])
                    self.assertEqual(outcomes != ['untracked-added'], first['working_tree_dirty'])
                    self.assertTrue(second['working_tree_dirty'])
                    self.assertEqual(('inconclusive', 'failed'), (first['status'], second['status']))
                    self.assertIn('requires a clean unchanged checkout', receipt['error'])
                if len(runs) == 2:
                    self.assertEqual('inconclusive', receipt['attempts'][0]['status'])
                    self.assertIn('"Action": "skip"', (runs[0][0]/'suite.log').read_text())

    def test_network_skips_need_exact_typed_proof_and_no_other_go_failures(self):
        test = 'TestReplicatedNetworkFaults/latency'
        proof = [dict(id='network/latency', status='inconclusive')]
        skipped = '\n'.join(json.dumps(event) for event in [dict(Action='skip', Test=test),
                                                         dict(Action='pass', Test='TestReplicatedNetworkFaults')])
        # Given a typed no-fault outcome, when a different test failed or the
        # selected leaf did not skip, then no marker can turn it into a retry.
        with patch('tools.qualification.qualify.verify_tests') as verify:
            self.assertEqual('inconclusive', verify_replicated_tests(skipped, [test], proof))
            verify.assert_not_called()
        with self.assertRaisesRegex(ValueError, 'Required tests did not pass: OtherCase'):
            verify_replicated_tests(skipped, [test, 'OtherCase'], proof)
        passed = json.dumps(dict(Action='pass', Test=test))
        with patch('tools.qualification.qualify.verify_tests', wraps=verify_tests) as verify:
            self.assertEqual('passed', verify_replicated_tests(passed, [test], []))
            verify.assert_called_once_with(passed, [test], suite='fault-replicated')
        for log, cases in [(skipped, []), ('', proof), (skipped+'\n'+json.dumps(dict(Action='fail', Test='Cleanup')), proof),
                           (passed, proof), (json.dumps(dict(Action='skip', Test=test)), proof),
                           (skipped+'\n'+json.dumps(dict(Action='skip', Test='Unexpected')), proof),
                           (skipped+'\n'+json.dumps(dict(Action='skip', Package='unexpected/package')), proof),
                           (skipped+'\n'+json.dumps(dict(Action='skip')), proof),
                           (skipped, proof*2)]:
            with self.subTest(log=log), self.assertRaises(ValueError):
                verify_replicated_tests(log, [test], cases)


class Message:
    def __init__(self, record): self.record = record
    def headers(self): return self.record['headers']
    def key(self): return self.record['key']
    def value(self): return self.record['value']
    def timestamp(self): return 1, self.record['timestamp_ms']
    def partition(self): return self.record['partition']


class ReconciliationTest(unittest.TestCase):
    def test_partial_phase_requires_exact_count_and_source_prefixes(self):
        expected = records(24)
        self.assertEqual(7, reconcile([Message(r) for r in expected[:7]], expected, True, 7)['verified'])
        with self.assertRaisesRegex(ValueError, 'expected 7'):
            reconcile([Message(r) for r in expected], expected, True, 7)
        with self.assertRaisesRegex(ValueError, 'prefix'):
            reconcile([Message(r) for r in expected[4:11]], expected, True, 7)


if __name__ == '__main__':
    unittest.main()
