"""A correct rate under a different recipe must not enter release or paired reports."""

from copy import deepcopy
import unittest

from tools.qualification.throughput import RECIPES, validate


class ThroughputTest(unittest.TestCase):
    def test_rejects_changed_workload_even_with_matching_counts_and_case_id(self):
        # Given an otherwise valid 16-partition measurement.
        row = dict(scenario=RECIPES['partitions-16'], test='TestThroughput',
                   workload=dict(name='repeated-keyed-v1', source_compression='none', value_bytes_min_max=[1024, 1024],
                                 value_entropy='repeated-byte', key_count=257, null_key_every=0, zipf_s_v=[0, 0],
                                 seed=0, header_count=3),
                   binary_sha256='digest', passed=True, skipped=False, source_partitions=16, destination_partitions=16,
                   worker_record_cap=20000, worker_byte_cap=128 << 20, peak_uncommitted_records=20000,
                   peak_uncommitted_bytes=20000*1044, elapsed_seconds=2, records=160000, records_per_second=80000,
                   measurement_method='sql_release_to_exit', verified_records=160000, logical_bytes=160000*1044,
                   sampled_peak_rss_bytes=1 << 26, child_cpu_seconds=1, save_count=9, save_seconds=.1)
        result = validate('partitions-16', deepcopy(row), 'digest')
        self.assertEqual(result['mib_per_second'], 80000*1044/(1 << 20))
        self.assertEqual(result['cpu_seconds_per_million'], 6.25)
        # When the fixture changes its keys without renaming the scenario, then reject the result.
        row['workload']['key_count'] = 1
        with self.assertRaisesRegex(ValueError, 'recipe'):
            validate('partitions-16', row, 'digest')

    def test_warmup_starvation_cannot_be_hidden_by_a_full_measured_window(self):
        from tools.qualification.throughput import window
        # Given a valid 30-second interval following the ten-second warm-up.
        item = dict(worker_record_cap=20000, elapsed_seconds=30, verified_records=50000, samples=[
            dict(seconds=i, input=[3000]*16, output=[10*i]*16, saved=[10*i]*16, owners=['one']*16)
            for i in range(1, 41)])
        self.assertEqual(window(item, RECIPES['workers-1']), 4800)
        # When the publisher started late, then reject the otherwise identical result.
        for sample in item['samples'][:5]:
            sample['input'] = [100]*16
        with self.assertRaisesRegex(ValueError, 'input-limited'):
            window(item, RECIPES['workers-1'])

    def test_changed_python_recipe_cannot_calibrate_an_unchanged_go_harness(self):
        from tools.qualification.performance import assess, check_calibration, pair_summary
        # Given two self-comparison pairs from the same binary and host.
        case = 'workers-1'
        row = dict(test='TestThroughput', records_per_second=100, workload={'name': 'repeated-keyed-v1'},
                   measurement_method='destination_offsets_with_backlog', scenario=RECIPES[case])
        samples = [dict(base=deepcopy(row), head=deepcopy(row)) for _ in range(2)]
        report = dict(host='fixture', platform='linux', base='a', head='a', phase='calibration', compatible=True,
                      binaries={'a': {'sha256': 'digest'}}, workloads={case: {'samples': samples}}, pairs=2,
                      broker_images=[{'ID': 'image'}], counts={}, archive_payload=None, harness_sha256='harness')
        current = dict(report, phase='comparison', head='b')
        summary = dict(samples=deepcopy(samples), **pair_summary(samples))
        check_calibration(current, [case], report)
        assess(current, case, summary, [report])
        self.assertEqual(summary['assessment'], 'inconclusive')
        # When just one prior trial used different linger, then refuse the calibration.
        samples[1]['head']['scenario']['destination']['linger_ms'] = 0
        with self.assertRaisesRegex(ValueError, 'calibration workload'):
            check_calibration(current, [case], report)
        with self.assertRaisesRegex(ValueError, 'calibration workload'):
            assess(current, case, summary, [report])
