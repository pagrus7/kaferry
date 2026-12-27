"""Run the independent Kafka checks from the qualification EC2 instance."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from datetime import datetime, timedelta, timezone
from functools import partial
import gc
import hashlib
import json
import os
from pathlib import Path
import shlex
import signal
import subprocess
import sys
from threading import Event, Lock, Thread
import time
import traceback
import uuid

from tools.qualification.broker_probe import (
    client_properties, read_topic, records, sql_string, wait_topic_ready,
)
from .copier import Copier, stamp
from .credentials import kafka_sockets, process_identity, reset_connections
from .oracle import (
    PARTITIONS, CheckFailure, Inconclusive, affected, check_smoke, destination_write_denied,
    identity, log_events, reconcile_stream, renewal_proof, resume_assignments, verify_live_progress, verify_progress,
)
from .sandbox import BROKER, REGION, VERSION

RATE = 10
SECONDS = 20 * 60
WARMUP_SECONDS = 3 * 60
BURST_RATE = 1000
BURST_SECONDS = 5 * 60
FIXTURE_TIMEOUT_SECONDS = BURST_SECONDS + 60
EXPIRY_MARGIN_SECONDS = 60
POST_EXPIRY_SECONDS = 60
CONTROL_RATE = 1
DRAIN_SECONDS = 120
MAX_PROGRESS_GAP_SECONDS = 60


def eventually(check, seconds):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        observed = check()
        if observed:
            return observed
        time.sleep(0.1)
    return None


def row(number):
    return dict(id=number, partition=number % PARTITIONS,
                key=number.to_bytes(8, 'big'), value=b'msk-qualification-' + number.to_bytes(8, 'big'),
                headers=[('qualification-id', str(number).encode()), ('synthetic', b'\x00\xff')],
                timestamp_ms=time.time_ns() // 1_000_000, submitted_at=stamp())


class Window:
    def __init__(self):
        self.started = time.monotonic()
        self.ends = self.started + SECONDS
        started_at = datetime.now(timezone.utc)
        self.started_at = started_at.isoformat()
        self.ends_at = (started_at + timedelta(seconds=SECONDS)).isoformat()
        self.burst = (self.ends, self.ends)

    def start_burst(self):
        start = time.monotonic()
        self.burst = (start, min(self.ends, start + BURST_SECONDS))

    def stop_burst(self):
        start, end = self.burst
        self.burst = (start, min(end, time.monotonic()))

    def burst_overlap(self, start, end):
        burst_start, burst_end = self.burst
        return max(0, min(end, burst_end) - max(start, burst_start))


class Input:
    def __init__(self, producer, name):
        self.producer = producer
        self.name = name
        self.acknowledged = {}
        self.latest = {}
        self.errors = []
        self.rate_buckets = Counter()
        self.stop = Event()
        self.thread = Thread(target=self.run, daemon=True)

    def start(self, window, rate, burst):
        self.window, self.rate, self.burst = window, rate, burst
        self.thread.start()

    def submit(self, record):
        def delivered(error, message):
            if error:
                self.errors.append(error.code())
            else:
                ack = dict(record, offset=message.offset(), acknowledged_at=stamp())
                self.acknowledged[record['id']] = ack
                self.latest[record['partition']] = ack
        self.producer.produce(self.name, partition=record['partition'], key=record['key'], value=record['value'],
                              headers=record['headers'], timestamp=record['timestamp_ms'], on_delivery=delivered)

    def run(self):
        started = time.monotonic()
        due, number = self.window.started, 0
        try:
            while not self.stop.is_set():
                now = time.monotonic()
                if now >= self.window.ends:
                    break
                burst_start, burst_end = self.window.burst
                in_burst = self.burst and burst_start <= now < burst_end
                rate = BURST_RATE if in_burst else self.rate
                if now < due:
                    self.producer.poll(min(0.02, due - now))
                    continue
                self.submit(row(number))
                self.rate_buckets[int((now - self.window.started) // 10)] += 1
                number += 1
                due = max(due, now - 0.05) + 1 / rate
                self.producer.poll(0)
            if not self.stop.is_set() and self.producer.flush(30):
                self.errors.append('flush_timeout')
        except Exception as error:
            self.errors.append(type(error).__name__)
        finally:
            self.finished_at = stamp()
            self.elapsed_seconds = round(time.monotonic() - started, 3)

    def report(self):
        return dict(acknowledged=len(self.acknowledged), errors=self.errors,
                    by_partition=dict(Counter(record['partition'] for record in self.acknowledged.values())),
                    finished_at=self.finished_at, elapsed_seconds=self.elapsed_seconds,
                    submissions_per_10s=dict(self.rate_buckets))

    def verify(self):
        if self.errors or len(self.acknowledged) != sum(self.rate_buckets.values()):
            raise Inconclusive('fixture producer did not acknowledge all submitted input')

    def load(self):
        missed = []
        for bucket, start in enumerate(range(0, SECONDS, 10)):
            end = min(start + 10, SECONDS)
            burst = self.window.burst_overlap(self.window.started + start, self.window.started + end) if self.burst else 0
            expected = self.rate * (end - start) + (BURST_RATE - self.rate) * burst
            if abs(self.rate_buckets[bucket] - expected) > max(30 if burst else 5, expected * 0.03):
                missed.append(dict(offset_seconds=start, submitted=self.rate_buckets[bucket], expected=round(expected)))
        return dict(status='missed' if missed else 'met', missed_intervals=missed)


def judge(result, streams, window):
    a, b, control = (stream.result for stream in streams)
    renewal = result['renewal'] = dict(status='inconclusive')
    completed = result['reboot'].get('completed_at')
    expiries = [stream.expiry for stream in streams]
    if completed and all(expiries):
        cutoff = min(expiries) - timedelta(seconds=EXPIRY_MARGIN_SECONDS)
        renewal['reboot_deadline'] = cutoff.isoformat()
        renewal['reboot_completed_in_time'] = datetime.fromisoformat(completed) <= cutoff
    if renewal.get('reboot_completed_in_time') and all(
            stream['renewal']['status'] == 'passed' for stream in (a, b, control)):
        renewal['status'] = 'passed'
    outcomes = [a, b, control, result['reboot']]
    if any(case['status'] == 'failed' for case in outcomes):
        raise CheckFailure('a sustained copy, negative control or reboot check failed')
    if result['reboot']['status'] == 'passed':
        for stream in streams[:2]:
            if stream.result['status'] == 'passed':
                direction = result['reboot']['directions'][stream.name]
                try:
                    stream.result['max_healthy_progress_gap_seconds'] = verify_live_progress(
                        stream.result['progress_samples'], MAX_PROGRESS_GAP_SECONDS,
                        [(window.started_at, result['reboot']['request_at']),
                         (direction['healthy']['at'], window.ends_at)])
                except Inconclusive as error:
                    stream.result.update(status='inconclusive', reason=str(error))
    # Record checks finish first, so a load miss cannot hide a copy failure or pass as full qualification.
    for stream in (a, b, control):
        if stream['status'] == 'passed' and stream['load']['status'] != 'met':
            stream.update(status='inconclusive', reason='record checks passed, but fixture input missed the load target')
    if any(case['status'] == 'inconclusive' for case in outcomes) or renewal['status'] != 'passed':
        raise Inconclusive('the sustained run lacked input, recovery or renewal evidence')


class Lab:
    def __init__(self, args):
        import boto3
        from botocore.config import Config
        import confluent_kafka
        self.args = args
        self.kafka = confluent_kafka
        self.topic_partition = confluent_kafka.TopicPartition
        self.namespace = 'kaferry-qualification-' + uuid.uuid4().hex
        self.private = args.output / 'private'
        self.private.mkdir()
        self.cloud = dict(connect_timeout=3, read_timeout=4, retries={'total_max_attempts': 1})
        self.s3 = boto3.client('s3', region_name=REGION, config=Config(**self.cloud))
        self.msk = boto3.client('kafka', region_name=REGION, config=Config(**self.cloud))
        self.report = dict(schema=1, status='running', started_at=stamp(), run_id=args.run_id,
                           release=args.release, harness_commit=args.harness_commit, harness_dirty=False,
                           binary_sha256=args.binary_sha256, binary_platform='linux-amd64',
                           execution_platform='linux-amd64', region=REGION,
                           checker='confluent-kafka ' + confluent_kafka.__version__,
                           librdkafka=confluent_kafka.libversion()[0], cases={})
        self.receipt_lock = Lock()
        self.copiers = {}
        self.save()
        self.created = 0

    def setup(self):
        import boto3
        from botocore.config import Config
        from confluent_kafka.admin import AdminClient

        args = self.args
        caller = boto3.client('sts', region_name=REGION, config=Config(**self.cloud)).get_caller_identity()
        if caller['Account'] != args.account or f'assumed-role/{args.run_id}-fixture/' not in caller['Arn']:
            raise CheckFailure('runner must use its fixture role')
        self.connections = [{'bootstrap.servers': self.msk.get_bootstrap_brokers(ClusterArn=arn)['BootstrapBrokerStringSaslIam'],
                             'security.protocol': 'SASL_SSL', 'sasl.mechanism': 'AWS_MSK_IAM'}
                            for arn in (args.serverless, args.standard)]
        self.fixture = [client_properties(endpoint, REGION) for endpoint in self.connections]
        self.admin = [AdminClient(endpoint) for endpoint in self.fixture]
        self.cluster_ids = [admin.list_topics(timeout=20).cluster_id for admin in self.admin]
        if not all(self.cluster_ids) or self.cluster_ids[0] == self.cluster_ids[1]:
            raise Inconclusive('the independent client did not identify two distinct Kafka clusters')
        cluster = self.msk.describe_cluster_v2(ClusterArn=args.standard)['ClusterInfo']['Provisioned']
        nodes = list(self.msk.get_paginator('list_nodes').paginate(ClusterArn=args.standard).search('NodeInfoList[]'))
        brokers = [node['BrokerNodeInfo'] for node in nodes if 'BrokerNodeInfo' in node]
        self.brokers = {int(node['BrokerId']) for node in brokers}
        subnets = {node['ClientSubnet'] for node in brokers}
        if (cluster['NumberOfBrokerNodes'] != 3 or len(self.brokers) != 3 or len(subnets) != 3 or
                cluster['BrokerNodeGroupInfo']['InstanceType'] != BROKER or
                cluster['CurrentBrokerSoftwareInfo']['KafkaVersion'] != VERSION):
            raise Inconclusive('the AWS control plane did not confirm the requested three-broker cluster')
        self.report['topology'] = dict(serverless_cluster=self.cluster_ids[0],
                                      standard_cluster=self.cluster_ids[1], standard_brokers=len(self.brokers),
                                      distinct_broker_subnets=len(subnets), standard_broker_type=BROKER,
                                      standard_kafka_version=VERSION, auth='AWS_MSK_IAM over TLS')
        self.save()
        self.report['worker_settings'] = json.loads(self.args.binary.with_name('worker-settings.json').read_text())
        self.profile = self.private / 'aws-config'
        self.profile.write_text(
            f'[default]\nregion={REGION}\n[profile copier]\nregion={REGION}\n'
            f'role_arn={args.copier_role}\ncredential_source=Ec2InstanceMetadata\nduration_seconds=900\n')

    def save(self):
        with self.receipt_lock:
            self.report['copiers'] = {name: copier.report() for name, copier in self.copiers.copy().items()}
            raw = json.dumps(self.report).encode() + b'\n'
            path = self.args.output / 'runner.json'
            temporary = path.with_suffix('.tmp')
            temporary.write_bytes(raw)
            temporary.replace(path)
            self.s3.put_object(Bucket=self.args.bucket, Key=self.args.run_id + '/runner.json',
                               Body=raw, ContentType='application/json', ExpectedBucketOwner=self.args.account)

    def environment(self, profile):
        env = {name: value for name, value in os.environ.items() if not name.startswith('AWS_')}
        env.update(AWS_PROFILE=profile, AWS_CONFIG_FILE=str(self.profile), AWS_SHARED_CREDENTIALS_FILE='/dev/null')
        return env

    def smoke(self, result, reverse):
        order = [1, 0] if reverse else [0, 1]
        config = self.private / ('reverse.json' if reverse else 'forward.json')
        output = config.with_suffix('')
        config.write_text(json.dumps(dict(aws_region=REGION, source=self.connections[order[0]],
                                          destination=self.connections[order[1]], fixture_aws_profile='default')))
        # The qualifier's own watchdog stops both the probe and its CLI children.
        probe = 'from tools.qualification.qualify import cli; raise SystemExit(cli(cloud_timeout=360))'
        with config.with_suffix('.log').open('w') as log:
            status = subprocess.run([sys.executable, '-c', probe, 'run', 'cloud',
                                     '--binary', self.args.binary, '--config', config, '--output', output],
                                    stdout=log, stderr=subprocess.STDOUT, env=self.environment('copier')).returncode
        result['cli_exit'] = status
        if not (output / 'reconciliation.json').exists():
            raise Inconclusive('the cloud probe did not save a reconciliation result')
        probe = json.loads((output / 'reconciliation.json').read_text())
        result.update({name: probe[name] for name in ('archive_checker', 'cases')})
        if status:
            raise CheckFailure('cloud probe command failed')
        manifest = json.loads((output / 'manifest.json').read_text())
        if (manifest['source_commit'] != self.args.harness_commit or manifest['working_tree_dirty'] or
                manifest['binary_platform'] != 'linux-amd64' or manifest['execution_platform'] != 'linux-amd64'):
            raise CheckFailure('cloud probe harness or platform identity changed')
        check_smoke(probe, self.args.binary_sha256, [self.cluster_ids[i] for i in order])

    def make_topic(self, side, suffix, observed=None):
        from confluent_kafka.admin import ConfigResource, NewTopic

        name = self.namespace + '-' + suffix
        config = {'min.insync.replicas': '2'} if side == 1 else {}
        topic = NewTopic(name, num_partitions=PARTITIONS, replication_factor=3 if side == 1 else -1,
                         config=config)
        self.admin[side].create_topics([topic], request_timeout=20)[name].result(timeout=25)
        self.created += 1
        readiness = []
        try:
            wait_topic_ready(self.admin[side], name, PARTITIONS, side == 1, readiness)
            if observed is not None:
                metadata = self.admin[side].list_topics(name, timeout=5).topics[name]
                observed['replication_factor'] = [len(metadata.partitions[p].replicas) for p in range(PARTITIONS)]
                resource = ConfigResource(ConfigResource.Type.TOPIC, name)
                configs = self.admin[side].describe_configs([resource], request_timeout=5)[resource].result(timeout=5)
                minimum = configs.get('min.insync.replicas')
                observed['min_insync_replicas'] = int(minimum.value) if minimum and minimum.value else None
                if side == 1 and (observed['min_insync_replicas'] != 2 or
                                  any(len(part.isrs) != 3 for part in metadata.partitions.values())):
                    raise Inconclusive('Standard topic did not show three in-sync replicas and minimum ISR 2')
        except (self.kafka.KafkaException, KeyError, ValueError) as error:
            raise Inconclusive('topic replica or configuration readiness was not confirmed') from error
        return name

    def producer(self, side):
        return self.kafka.Producer(dict(self.fixture[side], **{
            'enable.idempotence': True, 'message.timeout.ms': FIXTURE_TIMEOUT_SECONDS * 1000,
            'queue.buffering.max.messages': BURST_RATE * FIXTURE_TIMEOUT_SECONDS}))

    @contextmanager
    def consumer(self, side, group):
        consumer = self.kafka.Consumer(dict(self.fixture[side], **{
            'group.id': group, 'enable.auto.commit': False, 'isolation.level': 'read_committed'}))
        try:
            yield consumer
        finally:
            consumer.close()

    def positions(self, observer, topic, timeout=5):
        positions = observer.committed([self.topic_partition(topic, p) for p in range(PARTITIONS)], timeout=timeout)
        if ({position.partition for position in positions} != set(range(PARTITIONS)) or
                any(position.error for position in positions)):
            raise Inconclusive('independent observer could not read group offsets')
        return [position.offset if position.offset >= 0 else None
                for position in sorted(positions, key=lambda pos: pos.partition)]

    def wait_positions(self, observer, topic):
        def sample():
            try:
                return self.positions(observer, topic)
            except self.kafka.KafkaException:
                return None

        positions = eventually(sample, 20)
        if positions is None:
            raise Inconclusive('independent observer could not reach the group coordinator')
        return positions

    def read(self, side, topic):
        try:
            return list(read_topic(self.kafka.Consumer, self.topic_partition, self.fixture[side], topic, PARTITIONS))
        except (self.kafka.KafkaException, ValueError) as error:
            raise Inconclusive('independent reader did not confirm the captured destination ends') from error

    @contextmanager
    def copier(self, name, src, dst, group, follow, side=0, frozen=False):
        query = self.private / (name + '.sql')
        conf = self.private / (name + '.toml')
        log_path = self.private / (name + '.cli.log')
        rule = 'FOLLOW=ON' if follow else 'FOLLOW=OFF'
        query.write_text(f"INSERT INTO TOPIC {sql_string(dst + '@destination')} WITH (PARTITIONING=PRESERVE) "
                         f"SELECT * FROM TOPIC {sql_string(src + '@source')} WITH (GROUP={sql_string(group)}, {rule})"
                         + (';' if follow else ' WHERE RECORD_OFFSET < LATEST;'))
        conf.write_text(''.join('[connections.' + alias + ']\n' + ''.join(
            json.dumps(key) + '=' + json.dumps(value) + '\n' for key, value in connection.items())
            for alias, connection in zip(('source', 'destination'),
                                         (self.connections[side], self.connections[1-side]))))
        credentials = self.private / (name + '-credentials')
        credentials.mkdir()
        profile = credentials / 'aws-config'
        helper = [sys.executable, '-m', 'tools.qualification.msk.credentials',
                  str(credentials), self.args.copier_role, self.args.run_id + '-' + name]
        if frozen:
            helper.append('--no-refresh')
        command = shlex.join(helper)
        profile.write_text(f'[profile renewal]\nregion={REGION}\ncredential_process=exec {command}\n')
        env = dict(self.environment('renewal'), AWS_CONFIG_FILE=str(profile), AWS_EC2_METADATA_DISABLED='true')
        args = self.args
        private = [args.account, args.bucket, args.serverless, args.standard, args.copier_role, str(args.output.parent)]
        for connection in self.connections:
            private.extend(broker.rsplit(':', 1)[0] for broker in connection['bootstrap.servers'].split(','))
        process = self.copiers[name] = Copier([str(args.binary), 'run', '-c', str(conf), '-f', str(query)],
                                              log_path, env, private, self.save)
        Thread(target=process.save_receipt, daemon=True).start()
        try:
            yield process, log_path
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
            process.gone.wait(5)

    def denied(self, result):
        src = self.make_topic(0, 'denied-in')
        dst = self.make_topic(1, 'denied')
        group = self.namespace + '-denied'
        workload = Input(self.producer(0), src)
        workload.submit(records(1)[0])
        if workload.producer.flush(25) or workload.errors or len(workload.acknowledged) != 1:
            raise Inconclusive('source was not independently seeded for the denied write')
        attempted = workload.acknowledged[0]
        with self.consumer(0, group) as observer:
            before = self.wait_positions(observer, src)
            with self.copier('denied', src, dst, group, False) as (process, path):
                try:
                    result['cli_exit'] = process.wait(timeout=90)
                except subprocess.TimeoutExpired:
                    result['cli_exit'] = 'timeout'
                result['produce_authorization_failed'] = destination_write_denied(path.read_text())
            result.update(before=before, after=self.wait_positions(observer, src),
                          destination_count=len(self.read(1, dst)), attempted_partition=attempted['partition'],
                          attempted_offset=attempted['offset'])
        if any(p is not None for p in before):
            raise Inconclusive('the denied-write group was not initially fresh')
        if (result['destination_count'] or any(
                position is not None and position > (attempted['offset'] if partition == attempted['partition'] else 0)
                for partition, position in enumerate(result['after']))):
            raise CheckFailure('denied write reached the destination or advanced source progress past the attempted record')
        if result['cli_exit'] != 1 or not result['produce_authorization_failed']:
            raise Inconclusive('the CLI did not report a destination produce authorization failure')

    def standard_partitions(self, topic):
        try:
            metadata = self.admin[1].list_topics(topic, timeout=2).topics.get(topic)
        except self.kafka.KafkaException:
            return {}
        if not metadata or metadata.error:
            return {}
        return {p: dict(leader=part.leader, replicas=sorted(part.replicas), isr=sorted(part.isrs))
                for p, part in metadata.partitions.items() if not part.error}

    def sustained(self, result):
        with ExitStack() as stack, ThreadPoolExecutor(max_workers=6) as pool:
            streams = [self.prepare_stream(stack, result, name, side) for name, side in
                       (('a', 0), ('b', 1), ('c', 0))]
            for stream in streams:
                stream.launch(stack)
            window = Window()
            result.update(window_started_at=window.started_at, requested_seconds=SECONDS, rate_per_second=RATE,
                          burst_rate_per_second=BURST_RATE, max_burst_seconds=BURST_SECONDS,
                          control_rate_per_second=CONTROL_RATE, fixture_message_timeout_seconds=FIXTURE_TIMEOUT_SECONDS)
            for stream in streams:
                stream.workload.start(window, CONTROL_RATE if stream.frozen else RATE, burst=not stream.frozen)
                stack.callback(stream.stop_input)
            background = [
                pool.submit(self.case, 'cloud-forward', lambda receipt: self.smoke(receipt, False)),
                pool.submit(self.case, 'cloud-reverse', lambda receipt: self.smoke(receipt, True)),
                pool.submit(self.case, 'denied-write', self.denied),
            ]
            copies = [pool.submit(self.check, stream.result, stream.run, stream.name) for stream in streams]
            reboot = Reboot(self, streams[:2], window, background)
            recovery = result['reboot'] = {}
            self.check(recovery, lambda: reboot.run(recovery), 'reboot')
            for task in background + copies:
                task.result()
        judge(result, streams, window)

    def prepare_stream(self, stack, result, name, side):
        report = result[name] = dict(source_cluster=self.cluster_ids[side],
                                     destination_cluster=self.cluster_ids[1-side],
                                     partitions=PARTITIONS, partitioning='PRESERVE',
                                     source={}, destination={}, renewal={'status': 'inconclusive'},
                                     progress_samples=[], drain_budget_seconds=DRAIN_SECONDS)
        src = self.make_topic(side, name + '-stream-input', report['source'])
        dst = self.make_topic(1-side, name + '-stream-output', report['destination'])
        group = self.namespace + '-' + name
        source = stack.enter_context(self.consumer(side, group))
        sink = stack.enter_context(self.consumer(1-side, 'qualification-check-' + uuid.uuid4().hex))
        sink.assign([self.topic_partition(dst, p, 0) for p in range(PARTITIONS)])
        if self.wait_positions(source, src) != [None] * PARTITIONS:
            raise Inconclusive('continuous copy group was not initially fresh')
        report['progress_samples'].append(dict(reason='fresh-group', committed_at=stamp(), committed=[None] * PARTITIONS))
        workload = Input(self.producer(side), src)
        return Exposure(self, report, workload, source, sink, src, dst, name, group, side)

    def case(self, name, check):
        result = self.report['cases'][name] = {}
        self.check(result, lambda: check(result), name)
        return result['status']

    def check(self, result, check, name):
        result.update(status='running', started_at=stamp())
        self.save()
        try:
            check()
            result['status'] = 'passed'
        except Inconclusive as error:
            result.update(status='inconclusive', reason=str(error))
        except self.kafka.KafkaException as error:
            result.update(status='inconclusive', reason='independent Kafka fixture request failed',
                          kafka_error_code=error.args[0].code())
        except CheckFailure as error:
            result.update(status='failed', reason=str(error))
        except Exception as error:
            result.update(status='failed', diagnostic_type=type(error).__name__)
            with (self.private / (name + '.error.log')).open('w') as log:
                traceback.print_exc(file=log)
        finally:
            result['finished_at'] = stamp()
            self.save()

    def run(self):
        try:
            self.case('topology', lambda _result: self.setup())
            if self.report['cases']['topology']['status'] != 'passed':
                return False
            self.case('sustained', self.sustained)
        finally:
            # The controller deletes both clusters including these run-owned topics.
            self.report['workload_topics'] = self.created
            statuses = {case['status'] for case in self.report['cases'].values()}
            self.report.update(status='failed' if 'failed' in statuses else
                               'passed' if statuses == {'passed'} and len(self.report['cases']) == 5 else 'inconclusive',
                               finished_at=stamp())
            self.save()
        return self.report['status'] == 'passed'


def stop(process, timeout, observe=None):
    if process.poll() is not None:
        raise CheckFailure('copier exited before the harness requested shutdown')
    process.send_signal(signal.SIGINT)
    if observe is not None:
        deadline = time.monotonic() + timeout
        while process.poll() is None and time.monotonic() < deadline:
            observe()
        timeout = max(0, deadline - time.monotonic())
    if process.wait(timeout=timeout) != 0:
        raise CheckFailure('copier did not exit cleanly')


def read_assignments(path):
    return [{key: event[key] for key in ('partition', 'position', 'time')}
            for event in log_events(path.read_text().splitlines()) if event.get('msg') == 'partition assigned']


class Exposure:
    def __init__(self, lab, result, workload, source, sink, src, dst, name, group, side):
        self.lab, self.result, self.workload = lab, result, workload
        self.source, self.sink, self.src, self.dst = source, sink, src, dst
        self.name, self.group, self.side = name, group, side
        self.frozen = name == 'c'
        self.last = {}
        self.first = {}
        self.observed_at = {}
        self.pre_expiry = set()
        self.expiry = None
        self.reset_at = None
        self.closed = set()
        self.last_sample = None

    def launch(self, stack):
        self.process, self.log = stack.enter_context(self.lab.copier(
            self.name, self.src, self.dst, self.group, True, self.side, self.frozen))
        self.process_id = process_identity(self.process.pid)

    def stop_input(self):
        self.workload.stop.set()
        self.workload.thread.join(35)

    def poll(self):
        for message in self.sink.consume(num_messages=2000, timeout=0.1):
            if message.error():
                if not message.error().retriable():
                    raise Inconclusive('independent destination observer returned a non-retryable error')
                continue
            instant = stamp()
            self.observed_at[(message.partition(), message.offset())] = instant
            self.last[message.partition()] = dict(id=identity(message), observed_at=instant)
            self.first.setdefault(message.partition(), self.last[message.partition()])

    def finish_sightings(self, messages):
        ends = {(message.partition(), message.offset()) for message in messages}
        deadline = time.monotonic() + 15
        while not ends.issubset(self.observed_at) and time.monotonic() < deadline:
            self.poll()

    def sample(self, reason, deadline=None):
        def budget(seconds):
            if deadline is None:
                return seconds
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise Inconclusive('progress sampling reached the deadline')
            return min(seconds, remaining)

        sample = dict(reason=reason)
        try:
            sample.update(committed=self.lab.positions(self.source, self.src, timeout=budget(5)), committed_at=stamp())
        except (self.lab.kafka.KafkaException, Inconclusive):
            sample['unavailable_at'] = stamp()
        else:
            ends = [None] * PARTITIONS
            for p in range(PARTITIONS):
                try:
                    watermark = self.sink.get_watermark_offsets(self.lab.topic_partition(self.dst, p),
                                                                timeout=budget(2), cached=False)
                except (self.lab.kafka.KafkaException, Inconclusive):
                    continue
                if watermark is not None:
                    ends[p] = watermark[1]
            sample.update(ends=ends, ends_observed_at=stamp())
            if self.complete(sample):
                self.last_sample = sample
        self.result['progress_samples'].append(sample)
        return sample

    @staticmethod
    def complete(sample):
        return 'ends' in sample and None not in sample['ends']

    def credentials(self):
        path = self.lab.private / (self.name + '-credentials') / 'credential-events.jsonl'
        if not path.exists():
            return []
        # The subprocess may still be writing the last line.
        events = [json.loads(line) for line in path.read_text().splitlines(keepends=True) if line.endswith('\n')]
        return [row for row in events if all(row[key] == value for key, value in self.process_id.items())]

    def delivered_since(self, cutoff):
        delivery = {}
        for p, event in self.last.copy().items():
            ack = self.workload.acknowledged.get(event['id'])
            if ack and ack['partition'] == p and ack['submitted_at'] > cutoff:
                delivery[p] = dict(event, submitted_at=ack['submitted_at'], source_offset=ack['offset'])
        return delivery

    def renew(self):
        result = self.result['renewal']
        events = self.credentials()
        first = next((event for event in events if event['generation'] == 1), None)
        if not first:
            return
        expiry = first['expires_at']
        self.expiry = datetime.fromisoformat(expiry)
        result.update(initial=first, process=self.process_id, initial_delivery=self.first.copy())
        now = datetime.now(timezone.utc)
        if not self.frozen and now < self.expiry:
            sockets = self.established()
            census_at = datetime.now(timezone.utc)
            if census_at < self.expiry:
                self.pre_expiry = sockets
                result['pre_expiry_sockets'] = dict(at=census_at.isoformat(), inodes=sorted(item[-2] for item in sockets))
        if len(self.first) != PARTITIONS or any(row['observed_at'] >= expiry for row in self.first.values()):
            return
        reset_delay = 0 if self.frozen else POST_EXPIRY_SECONDS
        if self.reset_at is None and now >= self.expiry + timedelta(seconds=reset_delay):
            if not self.frozen:
                surviving = self.pre_expiry & self.established()
                result['post_expiry_sockets'] = dict(at=stamp(), surviving_inodes=sorted(item[-2] for item in surviving),
                                                     continued_delivery=self.delivered_since(expiry))
            self.reset_at = self.reset_started_at = stamp()
            self.reset_log_offset = self.log.stat().st_size
            try:
                before, remaining, self.closed = reset_connections(self.process, self.process_id)
            except (OSError, subprocess.SubprocessError, ValueError):
                result['reconnect'] = 'socket-reset-unavailable'
                self.lab.save()
                return
            self.reset_at = stamp()
            result.update(reset_at=self.reset_at, sockets_before=before, surviving=remaining)
            self.lab.save()
        if self.frozen or not result.get('sockets_before') or not self.reset_at:
            return
        delivery = self.delivered_since(self.reset_at)
        if len(delivery) != PARTITIONS or process_identity(self.process.pid) != self.process_id:
            return
        fresh_socket = any(item[-2] not in self.closed for item in self.established())
        refresh = renewal_proof(events, self.process_id, expiry, self.reset_at,
                                min(row['observed_at'] for row in delivery.values()), fresh_socket,
                                result['sockets_before'], result['surviving'])
        if refresh:
            result.update(status='passed', credential_refresh=refresh, delivery=delivery, fresh_socket=True,
                          identity_after=self.process_id)
            self.lab.save()

    def established(self):
        return {item for item in kafka_sockets(self.process.pid) if item[-1] == '01'}

    def run(self):
        next_probe = time.monotonic()
        next_sample = next_probe + 15
        next_receipt = next_probe + 60
        try:
            while self.workload.thread.is_alive():
                self.poll()
                now = time.monotonic()
                if now < next_probe:
                    continue
                next_probe = now + 1
                if now >= next_sample:
                    self.sample('periodic')
                    next_sample = now + 15
                if now >= next_receipt:
                    self.result['input_checkpoint'] = dict(acknowledged=len(self.workload.acknowledged), at=stamp())
                    self.lab.save()
                    next_receipt = now + 60
                if (self.process.poll() is None and self.result['renewal']['status'] != 'passed' and
                        not (self.frozen and self.reset_at)):
                    try:
                        self.renew()
                    except FileNotFoundError:
                        if self.process.poll() is None:
                            raise
        finally:
            self.workload.thread.join()
            self.result['input'] = self.workload.report()
            self.result['load'] = self.workload.load()
        if self.frozen:
            self.check_control()
        else:
            self.workload.verify()
            self.drain_and_resume()

    def check_control(self):
        result = self.result['renewal']
        exited = self.process.poll()
        result.update(process_outcome='exited' if exited is not None else 'still-running', cli_exit=exited)
        if exited is None:
            self.process.kill()
            self.process.wait()
        if self.reset_at:
            with self.log.open() as log:
                log.seek(self.reset_log_offset)
                text = log.read()
            # Keep only known, sanitized auth diagnostics from the private log.
            result['auth_error'] = next((error for error in ('kafka AWS_MSK_IAM authentication failed',
                                                            'SASL_AUTHENTICATION_FAILED') if error in text), None)
        final = self.sample('control-stopped')
        messages = self.lab.read(1-self.side, self.dst)
        expected = self.workload.acknowledged
        self.workload.verify()
        delivered = {}
        for message in messages:
            record = expected.get(identity(message))
            if record is None:
                raise CheckFailure('negative control delivered an unknown record')
            delivered[record['id']] = record
        post_reset = sum(self.reset_at is not None and record['submitted_at'] > self.reset_at
                         for record in delivered.values())
        result['post_reset_delivered'] = post_reset
        events = self.credentials()
        stale = [event for event in events if self.reset_at and
                 event['generation'] == 1 and event['returned_at'] >= self.reset_started_at]
        result['post_reset_credentials'] = stale[0] if stale else None
        result['post_reset_credential_requests'] = len(stale)
        if exited is None and len(stale) > 1:
            result['process_outcome'] = 'retrying'
        verify_progress(messages, expected.values(), self.result['progress_samples'])
        self.finish_sightings(messages)
        result['delivered_prefix'] = reconcile_stream(
            messages, delivered.values(), None, read_assignments(self.log), self.observed_at,
            self.lab.report['worker_settings']['partition_record_cap'], self.result['progress_samples'])
        if post_reset:
            raise Inconclusive('negative control delivered input submitted after the reset')
        if (not self.complete(final) or not result.get('sockets_before') or result.get('surviving') or
                not result.get('auth_error') or not stale or any(event['generation'] != 1 for event in events) or
                {row['partition'] for row in expected.values()
                    if row['submitted_at'] > self.reset_at} != set(range(PARTITIONS))):
            raise Inconclusive('negative control lacked reset, auth rejection, input or progress evidence')
        result['status'] = 'passed'

    def drain_and_resume(self):
        result = self.result
        process = self.process
        try:
            if process.poll() is not None:
                raise CheckFailure('copier exited before input stopped')
            if len(self.first) != PARTITIONS:
                raise CheckFailure('copier did not deliver on every partition')
            expected = list(self.workload.acknowledged.values())
            ends = [self.workload.latest[p]['offset'] + 1 for p in range(PARTITIONS)]
            deadline = self.workload.window.ends + DRAIN_SECONDS
            last_progress = None

            def at_tip():
                nonlocal last_progress
                self.poll()
                sample = self.sample('drain', deadline)
                if 'committed' in sample:
                    last_progress = sample['committed']
                    if any((position or 0) > end for position, end in zip(last_progress, ends)):
                        raise CheckFailure('drain observed source progress beyond acknowledged input')
                return self.complete(sample) and last_progress == ends

            if not eventually(at_tip, max(0, deadline - time.monotonic())):
                if last_progress is None or last_progress == ends:
                    raise Inconclusive('independent progress evidence was unavailable during drain')
                raise CheckFailure('drain deadline expired before the source commits reached acknowledged ends')
            stop(process, max(0, deadline - time.monotonic()), self.poll)
            before = self.lab.read(1-self.side, self.dst)
            self.finish_sightings(before)
            assignments = read_assignments(self.log)
            self.reconcile(before, expected, assignments, 'drained')
            verify_progress(before, expected, result['progress_samples'])
        finally:
            result['initial_exit'] = process.poll()
        with self.lab.copier(self.name + '-resume', self.src, self.dst, self.group, True, self.side) as (resumed, log):
            if not eventually(lambda: resume_assignments(read_assignments(log), ends), 30):
                raise Inconclusive('the same-group rerun did not assign all partitions')
            time.sleep(5)
            stop(resumed, 35)
            resume_assignments(read_assignments(log), ends)
            after = self.lab.read(1-self.side, self.dst)
            self.reconcile(after, expected, assignments, 'rerun')
            # Independent reads can interleave partitions differently.
            if sorted((m.partition(), m.offset(), identity(m)) for m in before) != sorted(
                    (m.partition(), m.offset(), identity(m)) for m in after):
                raise CheckFailure('same-group rerun added or changed output')

    def reconcile(self, messages, expected, assignments, phase):
        positions = self.lab.positions(self.source, self.src)
        observation = dict(committed=positions, observed_by_partition=dict(Counter(m.partition() for m in messages)))
        self.result[phase] = observation
        observation.update(reconcile_stream(messages, expected, positions, assignments, self.observed_at,
                                            self.lab.report['worker_settings']['partition_record_cap'],
                                            self.result['progress_samples']))


class Reboot:
    def __init__(self, lab, streams, window, background):
        self.lab, self.streams, self.window, self.background = lab, streams, window, background
        self.topics = (streams[0].dst, streams[1].src)

    def run(self, result):
        deadline = self.window.ends
        while time.monotonic() < deadline:
            if (time.monotonic() >= self.window.started + WARMUP_SECONDS and
                    all(task.done() for task in self.background)):
                if any(task.result() != 'passed' for task in self.background):
                    raise Inconclusive('a warm-up check did not pass before the reboot')
                before = [self.lab.standard_partitions(topic) for topic in self.topics]
                target = self.select(before)
                if target:
                    break
            time.sleep(1)
        else:
            raise Inconclusive('no Standard broker led an active partition in both directions after warm-up')
        broker, partitions = target
        self.request_at = stamp()
        result.update(broker=broker, request_at=self.request_at)
        directions = result['directions'] = {}
        for stream, observed, p in zip(self.streams, before, partitions):
            directions[stream.name] = dict(partition=p, before=observed[p], before_delivery=stream.last[p],
                                           before_committed=stream.last_sample['committed'])
        self.window.start_burst()
        self.record_coordinators(result, 'at_request')
        try:
            operation = self.lab.msk.reboot_broker(ClusterArn=self.lab.args.standard,
                                                   BrokerIds=[str(broker)])['ClusterOperationArn']
            result.update(operation='REBOOT_NODE', operation_id=operation.rsplit('/', 1)[-1])
            self.lab.save()
            while time.monotonic() < deadline:
                self.observe(result, operation)
                if all('after_committed' in direction for direction in directions.values()):
                    return
                time.sleep(1)
        finally:
            self.window.stop_burst()
            burst_start, burst_end = self.window.burst
            result.update(burst_offset_seconds=round(burst_start - self.window.started, 3),
                          burst_seconds=round(burst_end - burst_start, 3))
        raise Inconclusive('reboot lacked an observed effect and verified recovery on both affected partitions')

    def record_coordinators(self, result, moment):
        # Lookups finish in the background so they cannot delay the reboot or its observations.
        def finish(stream, record, future):
            try:
                coordinator = future.result().coordinator.id
            except Exception:
                return
            # A reads from Serverless, whose broker IDs are unrelated to the rebooted Standard broker.
            record.update(status='observed', broker=coordinator,
                          rebooted=stream.side == 1 and coordinator == result['broker'])

        for stream in self.streams:
            record = dict(status='unavailable', broker=None, rebooted=None)
            result.setdefault('coordinators', {}).setdefault(stream.name, {})[moment] = record
            try:
                future = self.lab.admin[stream.side].describe_consumer_groups(
                    [stream.group], request_timeout=10)[stream.group]
                future.add_done_callback(partial(finish, stream, record))
            except Exception:
                continue

    def select(self, observations):
        candidates = []
        freshness = (datetime.now(timezone.utc) - timedelta(seconds=5)).isoformat()
        for stream, observed in zip(self.streams, observations):
            sample = stream.last_sample
            active = {}
            if sample:
                for p, partition in observed.items():
                    delivery = stream.last.get(p)
                    ack = stream.workload.latest.get(p)
                    if (delivery and delivery['observed_at'] > freshness and ack and
                            ack['acknowledged_at'] > freshness and sample['committed'][p] is not None and
                            partition['isr'] == partition['replicas'] == sorted(self.lab.brokers) and
                            partition['leader'] in partition['isr']):
                        active[partition['leader']] = p
            candidates.append(active)
        shared = candidates[0].keys() & candidates[1].keys()
        if shared:
            broker = min(shared)
            return broker, [active[broker] for active in candidates]
        return None

    def observe(self, result, operation):
        observations = [self.lab.standard_partitions(topic) for topic in self.topics]
        for stream, metadata in zip(self.streams, observations):
            direction = result['directions'][stream.name]
            observed = metadata.get(direction['partition'])
            if ('completed_at' not in result and 'effect' not in direction and affected(direction['before'], observed)):
                direction['effect'] = dict(observed, at=stamp())
                self.lab.save()
        if 'completed_at' not in result:
            operations = self.lab.msk.list_cluster_operations(ClusterArn=self.lab.args.standard)['ClusterOperationInfoList']
            state = next((row['OperationState'] for row in operations if row['OperationArn'] == operation), None)
            result['operation_state'] = state
            if state and 'FAILED' in state:
                raise CheckFailure('AWS reported a failed broker reboot')
            if state != 'REBOOT_COMPLETE':
                return
            result['completed_at'] = stamp()
            self.window.stop_burst()
            self.record_coordinators(result, 'after_completion')
            self.lab.save()
        for stream, metadata in zip(self.streams, observations):
            direction = result['directions'][stream.name]
            p = direction['partition']
            self.recovery(stream, direction, metadata.get(p))

    def recovery(self, stream, direction, observed):
        if 'effect' not in direction or 'after_committed' in direction:
            return
        if (not observed or observed['isr'] != observed['replicas'] or
                observed['replicas'] != direction['before']['replicas'] or observed['leader'] not in observed['isr']):
            return
        healthy = direction.setdefault('healthy', dict(observed, at=stamp()))
        p = direction['partition']
        delivery = stream.delivered_since(healthy['at']).get(p)
        if delivery:
            direction.setdefault('after_delivery', delivery)
        witness = direction.get('after_delivery')
        sample = stream.last_sample
        if (witness and sample and sample['committed'][p] is not None and
                sample['committed_at'] >= witness['observed_at'] and
                sample['committed'][p] > max(direction['before_committed'][p], witness['source_offset'])):
            during = sum(row['partition'] == p and self.request_at < row['submitted_at'] < healthy['at']
                         for row in stream.workload.acknowledged.copy().values())
            if during:
                direction.update(during_acknowledged=during, after_committed=sample['committed'],
                                 committed_observed_at=sample['committed_at'])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('run-id', 'release', 'harness-commit', 'binary-sha256', 'bucket',
                 'account', 'serverless', 'standard', 'copier-role'):
        parser.add_argument('--' + name, required=True)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    args.output = args.output.resolve()
    args.binary = args.binary.resolve()
    os.umask(0o077)
    args.output.mkdir()
    if (hashlib.sha256(args.binary.read_bytes()).hexdigest() != args.binary_sha256 or
            subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip() != args.harness_commit or
            subprocess.check_output(['git', 'status', '--porcelain', '--untracked-files=all'], text=True).strip()):
        raise CheckFailure('runner binary or clean checkout differs from the verified plan')
    # This process keeps every record in memory until it exits. Full collections can pause the input producers
    # long enough to miss the load target. Reference counting still frees objects that are not in cycles.
    gc.disable()
    return 0 if Lab(args).run() else 1


if __name__ == '__main__':
    sys.exit(main())
