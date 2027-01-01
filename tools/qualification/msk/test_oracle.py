"""Protect the evidence checks against false passes."""

from datetime import datetime
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from tools.qualification.broker_probe import ArchiveMessage
from tools.qualification.msk import __main__ as controller, workload as workload_module
from tools.qualification.msk.copier import summarize_log
from tools.qualification.msk.crash import explain
from tools.qualification.msk.oracle import (
    SMOKE_COUNTS, CheckFailure, Inconclusive, affected, check_smoke, destination_write_denied,
    reconcile_stream, renewal_proof, resume_assignments, verify_live_progress, verify_progress,
)
from tools.qualification.msk.workload import SECONDS, Exposure, Input, Window, judge, row


def time_at(minute):
    return f'2026-12-01T00:{minute:02d}:00+00:00'


class Message(ArchiveMessage):
    def __init__(self, record, offset):
        super().__init__(dict(record, source={'partition': record['partition']}, headers=[
            {'key': key.encode(), 'value': value} for key, value in record['headers']]))
        self.destination_offset = offset

    def offset(self):
        return self.destination_offset


class EvidenceTests(unittest.TestCase):
    def test_smoke_rejects_self_consistent_short_counts(self):
        cases = [dict(name=name, expected=count, verified=count, missing=0, duplicates=0, corrupted=0)
                 for name, count in SMOKE_COUNTS.items()]
        probe = dict(status='passed', binary_sha256='verified', source_cluster='a', destination_cluster='b', cases=cases)
        check_smoke(probe, 'verified', ('a', 'b'))
        cases[0].update(expected=6, verified=6)
        with self.assertRaisesRegex(ValueError, 'all 15'):
            check_smoke(probe, 'verified', ('a', 'b'))

    def test_renewal_needs_the_same_process_a_reset_and_post_expiry_delivery(self):
        process = dict(pid=101, start_ticks=234)
        refresh = dict(process, generation=2, returned_at=time_at(16), expires_at=time_at(30))
        proof = [refresh], process, time_at(15), time_at(16), time_at(17), True, 1, 0
        self.assertEqual(renewal_proof(*proof), refresh)
        for index, wrong in ((1, dict(process, start_ticks=235)), (3, time_at(14)), (4, time_at(15)),
                             (5, False), (6, 0), (7, 1)):
            with self.subTest(index=index):
                candidate = list(proof)
                candidate[index] = wrong
                self.assertIsNone(renewal_proof(*candidate))

    def test_reboot_receipt_needs_an_effect_on_the_selected_replica(self):
        before = dict(leader=1, isr=[1, 2, 3], replicas=[1, 2, 3])
        self.assertFalse(affected(before, before))
        self.assertFalse(affected(before, None))
        self.assertFalse(affected(before, dict(before, isr=[1, 2])))
        self.assertTrue(affected(before, dict(before, leader=2)))
        self.assertTrue(affected(before, dict(before, isr=[2, 3])))

    def test_stream_rejects_loss_reordering_corruption_and_overcommit(self):
        expected = [dict(row(n), offset=n // 4) for n in range(8)]
        messages = [Message(record, record['offset']) for record in expected]
        ends = [2, 2, 2, 2]
        self.assertEqual(reconcile_stream(messages, expected, ends, [], {}, 2)['verified'], 8)
        for observed, committed in ((messages[1:], ends), (list(reversed(messages)), ends),
                                    (messages[:-1], ends), (messages, [3, 2, 2, 2]),
                                    ([Message(dict(expected[0], value=b'changed'), 0), *messages[1:]], ends)):
            with self.subTest(committed=committed, observed=len(observed)):
                with self.assertRaises(ValueError):
                    reconcile_stream(observed, expected, committed, [], {}, 2)

    def test_replay_needs_reassignment_between_observations(self):
        expected = [dict(row(n), offset=0) for n in range(4)]
        messages = [Message(record, 0) for record in expected] + [Message(expected[0], 1)]
        assignments = [dict(partition=0, position=0, time=time_at(1)),
                       dict(partition=0, position=0, time=time_at(3))]
        sightings = {(0, 0): time_at(2), (0, 1): time_at(4)}
        samples = [dict(committed_at=time_at(2), committed=[0]*4)]
        accepted = reconcile_stream(messages, expected, [1]*4, assignments, sightings, 2, samples)
        self.assertEqual(accepted['duplicates'], 1)
        with self.assertRaisesRegex(CheckFailure, 'unsaved replay window'):
            reconcile_stream(messages, expected, [1]*4, assignments, sightings, 0, samples)
        for committed in ([1]*4, None):
            with self.assertRaisesRegex(CheckFailure, 'unsaved replay window'):
                reconcile_stream(messages, expected, committed, assignments[:1], sightings, 2, samples)
        with self.assertRaises(Inconclusive):
            reconcile_stream(messages, expected, [1]*4, assignments, {}, 2, samples)
        samples[0]['committed'][0] = 1
        with self.assertRaisesRegex(CheckFailure, 'below independently sampled commits'):
            reconcile_stream(messages, expected, [1]*4, assignments, sightings, 2, samples)

    def test_later_output_does_not_repair_a_sampled_overcommit(self):
        records = [dict(row(0), offset=0), dict(row(4), offset=1)]
        messages = [Message(records[0], 0), Message(records[1], 1)]
        sample = dict(committed=[1, 0, 0, 0], ends=[1, 0, 0, 0])
        verify_progress(messages, records, [sample])
        self.assertEqual(sample['confirmed'], [1, 0, 0, 0])
        sample['committed'][0] = 2
        with self.assertRaisesRegex(CheckFailure, 'exceeded its independently confirmed'):
            verify_progress(messages, records, [sample])

    def test_unavailable_partition_does_not_discard_observed_overcommit(self):
        def watermark(partition, **_options):
            if partition == 3:
                raise TimeoutError
            return 0, int(partition == 0)

        lab = SimpleNamespace(positions=lambda *_args, **_options: [2, None, None, None],
                              topic_partition=lambda _topic, partition: partition,
                              kafka=SimpleNamespace(KafkaException=TimeoutError))
        stream = Exposure(lab, {'progress_samples': []}, None, None,
                          SimpleNamespace(get_watermark_offsets=watermark), 'src', 'dst', 'a', 'group', 0)
        sample = stream.sample('periodic')
        self.assertEqual(sample['ends'], [1, 0, 0, None])
        record = dict(row(0), offset=0)
        with self.assertRaisesRegex(CheckFailure, 'exceeded its independently confirmed'):
            verify_progress([Message(record, 0)], [record], stream.result['progress_samples'])

    def test_progress_cannot_skip_an_undelivered_source_offset(self):
        records = [dict(row(4 * offset), offset=offset) for offset in range(3)]
        messages = [Message(records[0], 0), Message(records[2], 1)]
        sample = dict(committed=[3, None, None, None], ends=[2, 0, 0, 0])
        with self.assertRaisesRegex(CheckFailure, 'exceeded its independently confirmed'):
            verify_progress(messages, records, [sample])

    def test_final_reconciliation_does_not_hide_a_delivery_stall(self):
        expected = [dict(row(n), offset=n // 4) for n in range(8)]
        messages = [Message(record, record['offset']) for record in expected]
        self.assertEqual(reconcile_stream(messages, expected, [2]*4, [], {}, 2)['verified'], 8)
        samples = [
            dict(committed_at=time_at(0), committed=[0]*4, ends=[0]*4),
            dict(committed_at=time_at(1), committed=[1]*4, ends=[1]*4),
            dict(committed_at=time_at(2), committed=[2]*4, ends=[2]*4),
        ]
        verify_progress(messages, expected, samples)
        self.assertEqual(verify_live_progress(samples, 60, [(time_at(0), time_at(3))]), 60)
        with self.assertRaisesRegex(Inconclusive, 'lacked confirmed progress for 120.0s'):
            verify_live_progress(samples[::2], 60, [(time_at(0), time_at(3))])

    def test_control_fails_corrupt_output_even_after_reset(self):
        record = dict(row(0), offset=0, submitted_at=time_at(2))
        message = Message(dict(record, value=b'changed'), 0)
        lab = SimpleNamespace(read=lambda *_args: [message], report={'worker_settings': {'partition_record_cap': 2}})
        workload = SimpleNamespace(acknowledged={0: record}, verify=lambda: None)
        stream = Exposure(lab, {'renewal': {}, 'progress_samples': []}, workload,
                          None, None, 'src', 'dst', 'c', 'group', 0)
        stream.process = SimpleNamespace(poll=lambda: 1)
        stream.reset_at = stream.reset_started_at = time_at(1)
        stream.reset_log_offset = 0
        stream.observed_at[(0, 0)] = time_at(2)
        with TemporaryDirectory() as directory:
            stream.log = Path(directory) / 'cli.log'
            stream.log.write_text('')
            with patch.object(stream, 'sample'), patch.object(stream, 'credentials', return_value=[]):
                with self.assertRaisesRegex(CheckFailure, 'changed bytes'):
                    stream.check_control()

    def test_load_dip_keeps_record_checks_but_cannot_pass(self):
        missed = dict(offset_seconds=10, submitted=94, expected=100)
        for dip, load in ((5, dict(status='met', missed_intervals=[])),
                          (6, dict(status='missed', missed_intervals=[missed]))):
            with self.subTest(dip=dip):
                # Given three completed copies, with one short input interval on A
                window = Window()
                streams = []
                for name in 'abc':
                    workload = Input(None, 'src')
                    workload.window, workload.rate, workload.burst = window, 10, False
                    workload.rate_buckets.update({bucket: 100 for bucket in range(SECONDS // 10)})
                    workload.rate_buckets[1] -= dip if name == 'a' else 0
                    workload.thread = Mock(is_alive=lambda: False)
                    workload.finished_at, workload.elapsed_seconds = time_at(20), SECONDS
                    workload.acknowledged = {n: row(n) for n in range(sum(workload.rate_buckets.values()))}
                    result = dict(renewal=dict(status='passed'), progress_samples=[])
                    stream = Exposure(None, result, workload, None, None, 'src', 'dst', name, 'group', 0)
                    stream.expiry = datetime.fromisoformat(time_at(15))
                    streams.append(stream)

                # When each stream finishes its record checks
                for stream in streams:
                    with patch.object(stream, 'check_control' if stream.frozen else 'drain_and_resume') as record_checks:
                        stream.run()
                    record_checks.assert_called_once_with()
                    stream.result['status'] = 'passed'
                self.assertEqual(streams[0].result['load'], load)

                # Then the short interval still makes the sustained case inconclusive
                healthy = dict(healthy=dict(at=time_at(8)))
                case = dict(reboot=dict(status='passed', request_at=time_at(3), completed_at=time_at(7),
                                        directions=dict(a=healthy, b=healthy)))
                with patch.object(workload_module, 'verify_live_progress', return_value=30):
                    if dip == 5:
                        judge(case, streams, window)
                    else:
                        with self.assertRaisesRegex(Inconclusive, 'lacked input'):
                            judge(case, streams, window)
                        self.assertIn('missed the load target', streams[0].result['reason'])
                self.assertEqual([stream.result['status'] for stream in streams],
                                 ['passed' if dip == 5 else 'inconclusive', 'passed', 'passed'])

    def test_source_authorization_does_not_count_as_denied_produce(self):
        logs = '{"msg":"copy summary","submitted":1,"confirmed":0}\n'
        error = 'TOPIC_AUTHORIZATION_FAILED: Not authorized to access topics.'
        self.assertTrue(destination_write_denied(logs + error))
        self.assertFalse(destination_write_denied(logs + 'poll source: ' + error))
        self.assertFalse(destination_write_denied(error))

    def test_copier_log_summary_keeps_kafka_errors_without_private_values(self):
        # Given a copier log with private values in event fields and in plain text
        account, bucket, work = '123456789012', 'evidence-bucket', '/var/tmp/kaferry-msk-20261201000000'
        role = f'arn:aws:iam::{account}:role/run-copier'
        # Assembled here so that secret scanners do not report the source.
        token = 'IQoJ' + 'b3JpZ2lu/' * 6
        access_key = 'ASIA' + 'EXAMPLE1' * 2
        broker = 'b-1.run.abc123.c2.kafka.us-east-1.amazonaws.com'
        serverless = 'boot-x1y2.c1.kafka-serverless.us-east-1.amazonaws.com'
        private = [account, bucket, role, 'arn:', broker, serverless, 'amazonaws', '10.20.0.15', 'fd00:12::a4',
                   'ip-10-20-0-15', access_key, token, token[:20], work, 'aws-config', 'private-topic']
        reason = 'NOT_COORDINATOR: This is not the correct coordinator.'
        warning = 'progress not saved; copying continues and the save will be retried'
        events = [dict(time=time_at(2), level='WARN', msg=warning, partitions=4, reason=text, topic='private-topic')
                  for text in (reason, f'unable to dial: dial tcp: lookup {broker} on 10.20.0.2:53: no such host',
                               'dial tcp [fd00:12::a4]:9098: i/o timeout', 'dial tcp [::ffff:10.20.0.15]:9098: EOF')]
        lines = [json.dumps(event) for event in events * 6] + [
            f'open {work}/private/a-credentials/aws-config: permission denied for {access_key}',
            f'User: arn:aws:sts::{account}:assumed-role/run-fixture/i-0abc is not authorized to perform: sts:AssumeRole on {role}',
            f'Post "https://sts.us-east-1.amazonaws.com/?Token={token}": x509 {token} from ip-10-20-0-15 in {bucket}',
            f'poll source: unable to dial: dial tcp 10.20.0.15:9098: connect: connection reset by peer ({serverless}:9098)',
            'save progress: NOT_ENOUGH_REPLICAS_AFTER_APPEND: ' + reason]

        # When the log is summarized with the values the harness knows, or by pattern alone
        for known in ([account, bucket, role, broker, work], [bucket]):
            with self.subTest(known=len(known)):
                summary = summarize_log('\n'.join(lines), known)
                receipt = json.dumps(summary)

                # Then the errors, times and counts remain without any private value
                for value in private:
                    self.assertNotIn(value, receipt)
                self.assertEqual(summary['problems']['first'][0],
                                 dict(time=time_at(2), level='WARN', msg=warning, partitions=4, reason=reason))
                self.assertEqual(summary['last_error']['first'][-1], dict(text=lines[-1]))
                self.assertIn('connect: connection reset by peer', summary['last_error']['first'][-2]['text'])
                self.assertEqual(summary['warning_counts'], {warning: 24})
                self.assertEqual(summary['problems']['dropped'], 9)
                self.assertEqual(len(summary['last_lines']), 10)

                # And a panic keeps its cause when a long trace follows it
                trace = [f'\t{work}/release-source/src/main.go:{number} +0x1d' for number in range(30)]
                panic = summarize_log('\n'.join([*lines[:24], 'panic: assignment to entry in nil map', *trace]), known)
                self.assertEqual(panic['last_error']['first'][0]['text'], 'panic: assignment to entry in nil map')
                self.assertNotIn(work, json.dumps(panic))

    def test_crash_report_keeps_the_cause_without_private_values(self):
        with TemporaryDirectory() as directory:
            # Given an unfinished receipt and output with the cause between client logs and thread stacks
            receipt, log = Path(directory, 'runner.json'), Path(directory, 'output.log')
            receipt.write_text('{"status": "running", "cases": {}}')
            log.write_text('old\n' * 50 + '%3|FAIL| b-1.example.kafka.us-east-1.amazonaws.com:9098/1: Disconnected\n'
                           "python: Assertion `eonce->refcnt > 0' failed.\nFatal Python error: Aborted\n"
                           + f'  File "{Path.cwd()}/tools/qualification/msk/workload.py", line 7 in poll\n' * 100)

            # When the runner reports that the harness was aborted
            report = explain(receipt, log, ['private-bucket'], 134)

            # Then the receipt keeps the cause and a bounded stack, and hides the broker
            output = report['workload_exit']['output']
            self.assertEqual((report['status'], report['workload_exit']['exit_code'], len(output)), ('running', 134, 60))
            self.assertIn("python: Assertion `eonce->refcnt > 0' failed.", output)
            self.assertIn('  File "msk/workload.py", line 7 in poll', output)
            self.assertNotIn('amazonaws', json.dumps(output))

            # And a receipt the harness finished stays as it is
            receipt.write_text('{"status": "failed", "finished_at": "2026-01-01T00:00:00+00:00"}')
            self.assertIsNone(explain(receipt, log, [], 1))

    def test_empty_rerun_must_assign_the_verified_positions(self):
        assignments = [dict(partition=p, position=10) for p in range(4)]
        self.assertTrue(resume_assignments(assignments, [10]*4))
        self.assertFalse(resume_assignments(assignments[:3], [10]*4))
        assignments[0]['position'] += 1
        with self.assertRaisesRegex(CheckFailure, 'different from verified progress'):
            resume_assignments(assignments, [10]*4)

    @patch.object(controller, 'aws')
    @patch.object(controller, 'stack_info', return_value=None)
    def test_missing_stack_does_not_prove_storage_cleanup(self, _stack, aws):
        aws.side_effect = [{'ClusterInfoList': []}, {'Reservations': []}, {'Volumes': [{'VolumeId': 'vol-123'}]}]
        result = controller.cleanup_state('kaferry-msk-rehearsal')
        self.assertFalse(result['cleared'])
        self.assertEqual(result['remaining_root_volumes'], 1)


if __name__ == '__main__':
    unittest.main()
