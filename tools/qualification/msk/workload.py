"""Run the independent Kafka checks from the qualification EC2 instance."""

import argparse
from collections import Counter
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shlex
import signal
import subprocess
import sys
from threading import Event, Thread
import time
import traceback
import uuid

from tools.qualification.broker_probe import (
    client_properties, read_topic, records, sql_string, topic_ready, wait_topic_ready,
)
from .credentials import kafka_sockets, process_identity, reset_connections
from .oracle import (
    PARTITION_CAP, PARTITIONS, CheckFailure, Inconclusive, affected, check_smoke, destination_write_denied,
    identity, log_events, reconcile_stream, renewal_proof, resume_assignments, verify_progress,
)
from .sandbox import BROKER, REGION, VERSION

RATE = 10
SECONDS = 1800
DRAIN_SECONDS = 120


def stamp():
    return datetime.now(timezone.utc).isoformat()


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


class Input:
    def __init__(self, producer, name):
        self.producer = producer
        self.name = name
        self.acknowledged = {}
        self.errors = []
        self.rate_buckets = Counter()
        self.stop = Event()
        self.thread = Thread(target=self.run, daemon=True)

    def submit(self, record):
        def delivered(error, message):
            if error:
                self.errors.append(error.code())
            else:
                self.acknowledged[record['id']] = dict(record, offset=message.offset(), acknowledged_at=stamp())
        self.producer.produce(self.name, partition=record['partition'], key=record['key'], value=record['value'],
                              headers=record['headers'], timestamp=record['timestamp_ms'], on_delivery=delivered)

    def run(self):
        try:
            self.started = time.monotonic()
            self.started_at = stamp()
            for number in range(SECONDS * RATE):
                due = self.started + number / RATE
                while time.monotonic() < due:
                    if self.stop.is_set():
                        return
                    self.producer.poll(min(0.05, max(0, due - time.monotonic())))
                if self.stop.is_set():
                    return
                elapsed = time.monotonic() - self.started
                self.submit(row(number))
                self.rate_buckets[int(elapsed // 10)] += 1
            self.stop.wait(max(0, self.started + SECONDS - time.monotonic()))
            if not self.stop.is_set() and self.producer.flush(30):
                self.errors.append('flush_timeout')
        except Exception as error:
            self.errors.append(type(error).__name__)
        finally:
            self.finished_at = stamp()
            self.elapsed_seconds = round(time.monotonic() - self.started, 3)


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
        self.profile = self.private / 'aws-config'
        self.profile.write_text(
            f'[default]\nregion={REGION}\n[profile copier]\nregion={REGION}\n'
            f'role_arn={args.copier_role}\ncredential_source=Ec2InstanceMetadata\nduration_seconds=900\n')

    def save(self):
        raw = json.dumps(self.report, indent=2).encode() + b'\n'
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
        with config.with_suffix('.log').open('w') as log:
            status = subprocess.run([sys.executable, '-m', 'tools.qualification.qualify', 'run', 'cloud',
                                     '--binary', self.args.binary, '--config', config, '--output', output],
                                    stdout=log, stderr=subprocess.STDOUT, env=self.environment('copier'),
                                    timeout=360).returncode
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

    def make_topic(self, side, suffix):
        from confluent_kafka.admin import NewTopic

        name = self.namespace + '-' + suffix
        config = {'min.insync.replicas': '2'} if side == 1 else {}
        topic = NewTopic(name, num_partitions=PARTITIONS, replication_factor=3 if side == 1 else -1,
                         config=config)
        self.admin[side].create_topics([topic], request_timeout=20)[name].result(timeout=25)
        self.created += 1
        readiness = []
        try:
            wait_topic_ready(self.admin[side], name, PARTITIONS, side == 1, readiness)
        except (self.kafka.KafkaException, ValueError) as error:
            raise Inconclusive('topic replica or configuration readiness was not confirmed') from error
        return name

    def producer(self):
        return self.kafka.Producer(dict(self.fixture[0], **{'enable.idempotence': True, 'message.timeout.ms': 20000}))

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
        return list(read_topic(self.kafka.Consumer, self.topic_partition, self.fixture[side], topic, PARTITIONS))

    @contextmanager
    def copier(self, name, src, dst, group, follow):
        query = self.private / (name + '.sql')
        conf = self.private / (name + '.toml')
        log_path = self.private / (name + '.cli.log')
        rule = 'FOLLOW=ON' if follow else 'FOLLOW=OFF'
        query.write_text(f"INSERT INTO TOPIC {sql_string(dst + '@destination')} WITH (PARTITIONING=PRESERVE) "
                         f"SELECT * FROM TOPIC {sql_string(src + '@source')} WITH (GROUP={sql_string(group)}, {rule})"
                         + (';' if follow else ' WHERE RECORD_OFFSET < LATEST;'))
        conf.write_text(''.join('[connections.' + alias + ']\n' + ''.join(
            json.dumps(key) + '=' + json.dumps(value) + '\n' for key, value in connection.items())
            for alias, connection in zip(('source', 'destination'), self.connections)) +
            f'\n[worker]\npartition_record_cap={PARTITION_CAP}\nrecord_cap={4 * PARTITION_CAP}\n'
            'delivery_timeout="120s"\nshutdown_timeout="30s"\n')
        credentials = self.private / (name + '-credentials')
        credentials.mkdir()
        profile = credentials / 'aws-config'
        command = shlex.join([sys.executable, '-m', 'tools.qualification.msk.credentials',
                              str(credentials), self.args.copier_role, self.args.run_id])
        profile.write_text(f'[profile renewal]\nregion={REGION}\ncredential_process=exec {command}\n')
        env = dict(self.environment('renewal'), AWS_CONFIG_FILE=str(profile), AWS_EC2_METADATA_DISABLED='true')
        with log_path.open('w') as log:
            process = subprocess.Popen([str(self.args.binary), 'run', '-c', str(conf), '-f', str(query)],
                                       stdout=log, stderr=subprocess.STDOUT, env=env)
            try:
                yield process, log_path
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait()

    def denied(self, result):
        src = self.make_topic(0, 'denied-in')
        dst = self.make_topic(1, 'denied')
        group = self.namespace + '-denied'
        workload = Input(self.producer(), src)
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

    def partition(self, topic, index):
        metadata = self.admin[1].list_topics(topic, timeout=2).topics.get(topic)
        if not metadata or metadata.error or index not in metadata.partitions:
            return None
        part = metadata.partitions[index]
        if part.error:
            return None
        return dict(leader=part.leader, replicas=sorted(part.replicas), isr=sorted(part.isrs))

    def stream(self, result):
        src = self.make_topic(0, 'stream-input')
        dst = self.make_topic(1, 'stream-output')
        group = self.namespace + '-stream'
        result.update(partitions=PARTITIONS, rate_per_second=RATE, requested_seconds=SECONDS,
                      partitioning='PRESERVE', replication_factor=3, min_insync_replicas=2,
                      partition_record_cap=PARTITION_CAP, drain_budget_seconds=DRAIN_SECONDS,
                      renewal={'status': 'inconclusive'}, reboot={'status': 'inconclusive'}, progress_samples=[])
        workload = Input(self.producer(), src)
        try:
            with self.consumer(0, group) as source, self.consumer(1, 'qualification-check-' + uuid.uuid4().hex) as sink:
                sink.assign([self.topic_partition(dst, p, 0) for p in range(PARTITIONS)])
                if self.wait_positions(source, src) != [None] * PARTITIONS:
                    raise Inconclusive('continuous copy group was not initially fresh')
                result['progress_samples'].append(dict(reason='fresh-group', committed_at=stamp(),
                                                       committed=[None] * PARTITIONS))
                with self.copier('continuous', src, dst, group, True) as (process, log):
                    process_id = process_identity(process.pid)
                    workload.thread.start()
                    exposure = Exposure(self, result, workload, process, process_id, source, sink, src, dst)
                    exposure.observe()
                    expected = list(workload.acknowledged.values())
                    try:
                        # Allow scheduling jitter at the edge of ten-second buckets.
                        if (workload.errors or len(expected) != RATE * SECONDS or workload.elapsed_seconds < SECONDS or
                                any(not 98 <= workload.rate_buckets[bucket] <= 102 for bucket in range(SECONDS // 10)) or
                                not exposure.all_partitions_active()):
                            raise CheckFailure('input did not sustain the requested duration, rate and routing')
                        ends = [0] * PARTITIONS
                        for record in expected:
                            p = record['partition']
                            ends[p] = max(ends[p], record['offset'] + 1)
                        deadline = workload.started + SECONDS + DRAIN_SECONDS
                        remaining = lambda: max(0, deadline - time.monotonic())

                        last_progress = None

                        def at_tip():
                            nonlocal last_progress
                            exposure.poll()
                            sample = exposure.sample('drain', deadline)
                            if 'committed' in sample:
                                last_progress = sample['committed']
                                if any((position or 0) > end for position, end in zip(last_progress, ends)):
                                    raise CheckFailure('drain observed source progress beyond acknowledged input')
                            return 'ends' in sample and last_progress == ends

                        if not eventually(at_tip, remaining()):
                            if last_progress is None or last_progress == ends:
                                raise Inconclusive('independent progress evidence was unavailable during drain')
                            raise CheckFailure('drain deadline expired before the source commits reached acknowledged ends')
                        stop(process, remaining(), exposure.poll)
                        before = self.read(1, dst)
                        exposure.finish_sightings(before)
                        assignments = read_assignments(log)
                        self.reconcile(before, expected, self.positions(source, src), assignments, exposure,
                                       result, 'drained')
                        verify_progress(before, expected, result['progress_samples'])
                        if result['reboot']['status'] == 'observed':
                            result['reboot']['status'] = 'passed'
                    finally:
                        result['initial_exit'] = process.poll()
                with self.copier('resume', src, dst, group, True) as (resumed, resumed_log):
                    if not eventually(lambda: resume_assignments(read_assignments(resumed_log), ends), 30):
                        raise Inconclusive('the same-group rerun did not assign all partitions')
                    time.sleep(5)
                    stop(resumed, 35)
                    resume_assignments(read_assignments(resumed_log), ends)
                    after = self.read(1, dst)
                    self.reconcile(after, expected, self.positions(source, src), assignments, exposure, result, 'rerun')
                    # Independent reads can interleave partitions differently.
                    if sorted((m.partition(), m.offset(), identity(m)) for m in before) != sorted(
                            (m.partition(), m.offset(), identity(m)) for m in after):
                        raise CheckFailure('same-group rerun added or changed output')
                if any(result[case]['status'] != 'passed' for case in ('renewal', 'reboot')):
                    raise Inconclusive('continuous copy lacked renewal or reboot recovery evidence')
        finally:
            workload.stop.set()
            if workload.thread.ident is not None:
                workload.thread.join(35)
            result['input'] = dict(acknowledged=len(workload.acknowledged), errors=workload.errors,
                                   by_partition=dict(Counter(record['partition'] for record in workload.acknowledged.values())),
                                   started_at=getattr(workload, 'started_at', None),
                                   finished_at=getattr(workload, 'finished_at', None),
                                   elapsed_seconds=getattr(workload, 'elapsed_seconds', None),
                                   submissions_per_10s=dict(workload.rate_buckets))

    def reconcile(self, messages, expected, positions, assignments, exposure, result, phase):
        observation = dict(committed=positions, observed_by_partition=dict(Counter(m.partition() for m in messages)))
        result[phase] = observation
        observation.update(reconcile_stream(messages, expected, positions, assignments, exposure.observed_at,
                                            result['progress_samples']))

    def case(self, name, check):
        result = dict(status='running', started_at=stamp())
        self.report['cases'][name] = result
        self.save()
        try:
            check(result)
            result['status'] = 'passed'
        except Inconclusive as error:
            result.update(status='inconclusive', reason=str(error))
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
            self.case('cloud-forward', lambda result: self.smoke(result, False))
            self.case('cloud-reverse', lambda result: self.smoke(result, True))
            self.case('denied-write', self.denied)
            self.case('sustained', self.stream)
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
    def __init__(self, lab, result, workload, process, process_id, source, sink, src, dst):
        self.lab = lab
        self.result = result
        self.workload = workload
        self.process = process
        self.process_id = process_id
        self.source = source
        self.sink = sink
        self.src = src
        self.dst = dst
        self.last = {}
        self.first = {}
        self.observed_at = {}
        self.reset_at = None
        self.closed = set()
        self.operation = None

    def all_partitions_active(self):
        return len(self.last) == PARTITIONS

    def poll(self):
        message = self.sink.poll(0.15)
        if message is None:
            return
        if message.error():
            if not message.error().retriable():
                raise CheckFailure('independent destination observer returned a non-retryable error')
            return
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
            ends = []
            for p in range(PARTITIONS):
                watermark = self.sink.get_watermark_offsets(self.lab.topic_partition(self.dst, p),
                                                            timeout=budget(2), cached=False)
                if watermark is None:
                    raise Inconclusive('destination watermark query returned no offsets')
                ends.append(watermark[1])
            sample.update(ends=ends, ends_observed_at=stamp())
        except (self.lab.kafka.KafkaException, Inconclusive):
            sample['unavailable_at'] = stamp()
        self.result['progress_samples'].append(sample)
        return sample

    def renew(self, result):
        path = self.lab.private / 'continuous-credentials' / 'credential-events.jsonl'
        if not path.exists():
            return
        # A helper can be between opening the file and completing its final line.
        events = [json.loads(line) for line in path.read_text().splitlines(keepends=True) if line.endswith('\n')]
        events = [row for row in events if all(row[key] == value for key, value in self.process_id.items())]
        first = next((event for event in events if event['generation'] == 1), None)
        if not first:
            return
        expiry = first['expires_at']
        result.update(initial=first, process=self.process_id, initial_delivery=self.first)
        if len(self.first) != PARTITIONS or any(row['observed_at'] >= expiry for row in self.first.values()):
            return
        if self.reset_at is None and (datetime.now(timezone.utc) - datetime.fromisoformat(expiry)).total_seconds() >= 5:
            self.reset_at = stamp()
            try:
                before, remaining, self.closed = reset_connections(self.process, self.process_id)
            except (OSError, subprocess.SubprocessError, ValueError):
                result['reconnect'] = 'socket-reset-unavailable'
                self.lab.save()
                return
            self.reset_at = stamp()
            result.update(reset_at=self.reset_at, sockets_before=before, surviving=remaining)
            self.lab.save()
        if 'sockets_before' not in result or not self.all_partitions_active() or not self.reset_at:
            return
        delivery = []
        for p, event in self.last.items():
            ack = self.workload.acknowledged.get(event['id'])
            if ack and ack['partition'] == p and ack['submitted_at'] > self.reset_at:
                delivery.append(dict(event, partition=p, submitted_at=ack['submitted_at']))
        if len(delivery) != PARTITIONS or process_identity(self.process.pid) != self.process_id:
            return
        fresh_socket = any(item[-1] == '01' and item[-2] not in self.closed for item in kafka_sockets(self.process.pid))
        refresh = renewal_proof(events, self.process_id, expiry, self.reset_at,
                                min(row['observed_at'] for row in delivery), fresh_socket,
                                result['sockets_before'], result['surviving'])
        if refresh:
            result.update(status='passed', credential_refresh=refresh, delivery=delivery, fresh_socket=True,
                          identity_after=process_identity(self.process.pid))
            self.lab.save()

    def reboot(self, result):
        p = 0
        try:
            observed = self.lab.partition(self.dst, p)
        except self.lab.kafka.KafkaException:
            return
        if self.operation is None:
            if time.monotonic() >= self.workload.started + SECONDS - 60:
                return
            activity = self.last.get(p)
            if not observed or not activity or observed['replicas'] != sorted(self.lab.brokers):
                return
            if (observed['isr'] != observed['replicas'] or observed['leader'] not in observed['isr'] or
                    (datetime.now(timezone.utc) - datetime.fromisoformat(activity['observed_at'])).total_seconds() > 5):
                return
            sample = self.sample('before-reboot')
            if ('ends' not in sample or sample['committed'][p] is None or
                    (datetime.now(timezone.utc) - datetime.fromisoformat(activity['observed_at'])).total_seconds() > 5):
                return
            result.update(partition=p, before=observed, before_delivery=activity,
                          before_committed=sample['committed'], request_at=stamp())
            self.operation = self.lab.msk.reboot_broker(ClusterArn=self.lab.args.standard,
                                                        BrokerIds=[str(observed['leader'])])['ClusterOperationArn']
            result.update(operation='REBOOT_NODE', operation_id=self.operation.rsplit('/', 1)[-1],
                          broker=observed['leader'])
            self.lab.save()
            return
        if (result.get('operation_state') != 'REBOOT_COMPLETE' and not result.get('effect') and
                affected(result['before'], observed)):
            result['effect'] = dict(observed, at=stamp())
            self.lab.save()
        operations = self.lab.msk.list_cluster_operations(ClusterArn=self.lab.args.standard)['ClusterOperationInfoList']
        operation = next((row for row in operations if row['OperationArn'] == self.operation), None)
        if not operation:
            return
        result['operation_state'] = operation['OperationState']
        if 'FAILED' in result['operation_state']:
            raise CheckFailure('AWS reported a failed broker reboot')
        if (result.get('effect') and result['operation_state'] == 'REBOOT_COMPLETE' and observed and
                observed['isr'] == observed['replicas'] == result['before']['replicas'] and observed['leader'] in observed['isr']):
            if 'healthy' not in result:
                result['healthy'] = dict(observed, at=stamp())
                self.lab.save()
            latest = self.last[p]
            row = self.workload.acknowledged.get(latest['id'])
            if row and row['partition'] == p and row['submitted_at'] > result['healthy']['at']:
                sample = self.sample('after-reboot')
                if 'ends' not in sample:
                    return
                positions = sample['committed']
                during = [ack['id'] for ack in self.workload.acknowledged.copy().values()
                          if ack['partition'] == p and result['request_at'] < ack['submitted_at'] < result['healthy']['at']]
                if (during and positions[p] is not None and
                        positions[p] > max(result['before_committed'][p], row['offset'])):
                    result.update(status='observed', during_acknowledged=len(during),
                                  after_delivery=dict(latest, source_offset=row['offset'], submitted_at=row['submitted_at']),
                                  after_committed=positions, committed_observed_at=sample['committed_at'])
                    self.lab.save()

    def observe(self):
        next_probe = time.monotonic()
        next_sample = next_probe + 15
        next_receipt = next_probe + 60
        while self.workload.thread.is_alive():
            if self.process.poll() is not None:
                raise CheckFailure('copier exited before input stopped')
            self.poll()
            if time.monotonic() < next_probe:
                continue
            next_probe = time.monotonic() + 1
            if next_probe > next_sample:
                self.sample('periodic')
                next_sample = next_probe + 15
            if next_probe > next_receipt:
                self.result['input_checkpoint'] = dict(acknowledged=len(self.workload.acknowledged), at=stamp())
                self.lab.save()
                next_receipt = next_probe + 60
            if self.result['renewal']['status'] != 'passed':
                self.renew(self.result['renewal'])
            elif self.result['reboot']['status'] == 'inconclusive':
                self.reboot(self.result['reboot'])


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
    return 0 if Lab(args).run() else 1


if __name__ == '__main__':
    sys.exit(main())
