"""Only complete, compatible workload results are reported as ratios."""

from contextlib import chdir, redirect_stdout
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from tools.qualification.performance import CASES, check_calibration, execute


class PerformanceTest(unittest.TestCase):
    def test_execution_records_complete_pairs_or_an_explicit_unavailable_result(self):
        # Given successful warmups or a baseline/head failure, including after one complete workload.
        for failure in (None, 'base', 'later-base', 'head', 'storage'):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as name, chdir(name):
                def workload(harness, binary, case, directory, counts, digest):
                    self.assertEqual(digest, str(binary))
                    if binary == Path('base') and (failure == 'base' or failure == 'later-base' and case == 'file'):
                        raise ValueError('baseline rejects current SQL')
                    if binary == Path('head') and failure == 'head':
                        raise OSError('head failed')
                    return {'records_per_second': 100}
                Path('harness').write_bytes(b'fixed')
                storage = dict(temp_filesystem='ext4', filesystem_block_bytes=4096)
                with patch('tools.qualification.performance.temporary_storage', return_value=storage) as probe, \
                        patch('tools.qualification.performance.harness_binary', return_value=Path('harness')), \
                        patch.dict(os.environ), patch('tools.qualification.performance.resolve', side_effect=lambda ref: ref), \
                        patch('tools.qualification.performance.command', return_value='fixture-images'), \
                        patch('tools.qualification.performance.build', side_effect=lambda ref, root: (Path(ref), {'sha256': ref})), \
                        patch('tools.qualification.performance.subprocess.run'), \
                        patch('tools.qualification.performance.measure', side_effect=workload), \
                        redirect_stdout(io.StringIO()):
                    # When executed, then no exception or rejected baseline can publish partial samples.
                    if failure is None:
                        kafka = execute('base', 'head', 2, {'kafka': 10, 'file': 10}, selection='kafka')
                        self.assertNotIn('archive_storage', kafka)
                        probe.assert_not_called()
                    if failure == 'storage':
                        execute('base', 'base', 2, {'kafka': 10, 'file': 10})
                        probe.side_effect = OSError('storage unavailable')
                    if failure in ('head', 'storage'):
                        with self.assertRaises(OSError):
                            execute('base', 'head', 2, {'kafka': 10, 'file': 10})
                    else:
                        execute('base', 'head', 2, {'kafka': 10, 'file': 10})
                report = json.loads(Path('build-results/performance.json').read_text())
                self.assertEqual(report['compatible'], failure is None)
                if failure:
                    self.assertEqual(report['workloads'], {})
                    self.assertIn('unavailable', report)
                    if failure not in ('head', 'storage'):
                        self.assertIn('baseline failed the current workload', report['unavailable'])
                else:
                    self.assertEqual(report['archive_storage'], storage)
                    self.assertEqual(set(report['workloads']), set(CASES))
                    for workload in report['workloads'].values():
                        self.assertEqual([pair['first'] for pair in workload['samples']], ['base', 'head'])
                        self.assertEqual(workload['median'], 1)

    def test_archive_calibration_requires_matching_known_storage(self):
        # Given a file copy on the same host and binary.
        report = dict(host='fixture', platform='linux', base='a', head='b', phase='comparison',
                      binaries={'a': {'sha256': 'digest'}}, counts={}, archive_payload=None, harness_sha256='harness',
                      broker_images=[{'ID': 'image'}], pairs=1, workloads={'file': {'samples': [dict(base={}, head={})]}})
        # When the filesystem differs or cannot be identified, then equal block sizes alone are insufficient.
        for previous, current in [('ext4', 'tmpfs'), ('', '')]:
            report['archive_storage'] = dict(temp_filesystem=current, filesystem_block_bytes=4096)
            calibration = dict(report, head='a', phase='calibration', compatible=True,
                               archive_storage=dict(temp_filesystem=previous, filesystem_block_bytes=4096))
            with self.assertRaisesRegex(ValueError, 'archive storage'):
                check_calibration(report, ['file'], calibration)
