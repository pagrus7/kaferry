#!/usr/bin/env python3
"""Independently seed and reconcile a real CLI through all four copy directions."""

import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import subprocess
import time
import tempfile
import uuid


def encoded(value):
    return None if value is None else base64.b64encode(value).decode('ascii')


def records(count=96):
    stamp = int(time.time() * 1000) - 60000
    result = []
    for identity in range(count):
        key = None if identity % 7 == 0 else b'' if identity % 7 == 1 else bytes([0, 255, identity])
        value = None if identity % 11 == 0 else b'' if identity % 11 == 1 else bytes(range(256)) * (256 if identity % 17 == 0 else 4)
        headers = [('qualification-id', str(identity).encode()), ('dup', None), ('dup', b''), ('binary', b'\x00\xff')]
        result.append({'id': identity, 'partition': identity % 4, 'key': key, 'value': value,
                       'headers': headers, 'timestamp_ms': stamp})
    return result


def logical(key, value, headers, timestamp):
    return {'key': encoded(key), 'value': encoded(value),
            'headers': [(name, encoded(data)) for name, data in headers], 'timestamp_ms': timestamp}


def reconcile(messages, expected, preserve, expected_count=None):
    wanted = {r['id']: r for r in expected}
    seen = set()
    for message in messages:
        headers = message.headers() or []
        ids = [value for name, value in headers if name == 'qualification-id']
        if len(ids) != 1:
            raise ValueError('record lacks its unique qualification identity')
        identity = int(ids[0])
        if identity not in wanted or identity in seen:
            raise ValueError(f'unexpected or duplicated record ID {identity}')
        record = wanted[identity]
        if logical(message.key(), message.value(), headers, message.timestamp()[1]) != logical(
                record['key'], record['value'], record['headers'], record['timestamp_ms']):
            raise ValueError(f'record ID {identity} changed bytes, headers or timestamp')
        if preserve and message.partition() != record['partition']:
            raise ValueError(f'record ID {identity} changed its preserved partition')
        seen.add(identity)
    count = len(wanted) if expected_count is None else expected_count
    if len(seen) != count:
        raise ValueError(f'expected {count} output records, observed {len(seen)}')
    if count < len(wanted):
        for partition in range(4):
            observed = sorted(i for i in seen if wanted[i]['partition'] == partition)
            if observed and observed != list(range(partition, max(observed)+1, 4)):
                raise ValueError('partial output skipped a source partition prefix')
    return {'expected': count, 'verified': len(seen), 'missing': 0, 'duplicates': 0, 'corrupted': 0}


def replicated_topology(source, destination):
    if (not source.cluster_id or not destination.cluster_id or source.cluster_id == destination.cluster_id or
            len(source.brokers) != 3 or len(destination.brokers) != 3):
        raise ValueError('replicated fixture requires two distinct three-broker clusters')
    return dict(source_brokers=3, destination_brokers=3, replication_factor=3, min_insync_replicas=2)


def topic_ready(metadata, partitions, replicated=False):
    if not metadata or metadata.error or len(metadata.partitions) != partitions:
        return False
    return all(not part.error and part.leader >= 0 and (not replicated or (
        len(set(part.replicas)) == 3 and set(part.isrs) == set(part.replicas)))
        for part in metadata.partitions.values())


def wait_topic_ready(admin, name, partitions, replicated, observations):
    from confluent_kafka import KafkaError, KafkaException
    from confluent_kafka.admin import ConfigResource

    started = time.monotonic()
    deadline = started + 30
    observed = dict(topic=name, partitions=partitions, replicated=replicated,
                    budget_seconds=30, status='failed', attempts=[])
    observations.append(observed)
    resource = ConfigResource(ConfigResource.Type.TOPIC, name) if replicated else None

    def remaining():
        seconds = deadline - time.monotonic()
        if seconds <= 0:
            raise ValueError('fixture topic metadata and required configuration did not become ready within 30s')
        return seconds

    while True:
        metadata_timeout = min(10, remaining())
        attempt = dict(number=len(observed['attempts'])+1, elapsed_seconds=time.monotonic()-started,
                       state='metadata-pending')
        observed['attempts'].append(attempt)
        metadata = admin.list_topics(name, timeout=metadata_timeout).topics.get(name)
        errors = [metadata.error, *(part.error for part in metadata.partitions.values())] if metadata else []
        for error in filter(None, errors):
            attempt.setdefault('metadata_error_codes', []).append(error.code())
            if error.code() not in (KafkaError.UNKNOWN_TOPIC_OR_PART, KafkaError.LEADER_NOT_AVAILABLE):
                raise KafkaException(error)
        ready = topic_ready(metadata, partitions, replicated)
        if ready and replicated:
            attempt['state'] = 'config-query'
            try:
                futures = admin.describe_configs([resource], request_timeout=remaining())
                described = futures[resource].result(timeout=remaining())
            except KafkaException as error:
                attempt.update(state='config-error', error_code=error.args[0].code())
                # CreateTopics success does not imply every broker has observed it.
                if error.args[0].code() != KafkaError.UNKNOWN_TOPIC_OR_PART:
                    raise
                attempt['state'] = 'config-not-visible'
                ready = False
            else:
                attempt['min_insync_replicas'] = described['min.insync.replicas'].value
                if attempt['min_insync_replicas'] != '2':
                    raise ValueError('replicated fixture topic does not require min.insync.replicas=2')
        if ready:
            remaining()
            attempt['state'] = 'ready'
            observed.update(status='ready', elapsed_seconds=time.monotonic()-started)
            return
        time.sleep(min(0.1, remaining()))


def client_properties(properties, region, aws_profile=None):
    result = dict(properties)
    if result.get('sasl.mechanism') == 'AWS_MSK_IAM':
        if not region:
            raise ValueError('AWS_MSK_IAM requires aws_region in the qualification configuration')
        try:
            from aws_msk_iam_sasl_signer import MSKAuthTokenProvider
        except ImportError:
            raise ValueError('install src/tests/qualification/requirements-cloud.txt for the independent MSK client')
        result['sasl.mechanism'] = 'OAUTHBEARER'
        def token(_):
            if aws_profile:
                value, expiration = MSKAuthTokenProvider.generate_auth_token_from_profile(region, aws_profile)
            else:
                value, expiration = MSKAuthTokenProvider.generate_auth_token(region)
            return value, expiration / 1000
        result['oauth_cb'] = token
    return result


def read_topic(consumer_type, topic_partition, properties, topic, partitions):
    consumer = consumer_type(dict(properties, **{'group.id': 'qualification-check-' + uuid.uuid4().hex,
                                                'enable.auto.commit': False, 'isolation.level': 'read_committed'}))
    try:
        ends = {p: consumer.get_watermark_offsets(topic_partition(topic, p), timeout=30)[1] for p in range(partitions)}
        positions = {p: 0 for p in ends}
        consumer.assign([topic_partition(topic, p, 0) for p in ends])
        deadline = time.monotonic() + 60
        while any(positions[p] < ends[p] for p in ends):
            if time.monotonic() > deadline:
                raise ValueError('independent reader did not reach the captured destination ends')
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise ValueError('independent consumer failed: ' + str(message.error()))
            positions[message.partition()] = message.offset() + 1
            yield message
    finally:
        consumer.close()


class ArchiveMessage:
    def __init__(self, row): self.row = row
    def key(self): return self.row['key']
    def value(self): return self.row['value']
    def headers(self): return [(h['key'].decode('utf-8'), h['value']) for h in self.row['headers']]
    def timestamp(self): return 1, self.row['timestamp_ms']
    def partition(self): return self.row['source']['partition']


def read_archive(path):
    from fastavro import reader
    files = sorted(path.rglob('*.avro'))
    if not files:
        raise ValueError('archive contains no completed Avro files')
    for filename in files:
        with filename.open('rb') as stream:
            for row in reader(stream):
                if row['timestamp_kind'] != 'create_time':
                    raise ValueError('archive changed timestamp kind')
                yield ArchiveMessage(row)


def sql_string(value):
    return "'" + str(value).replace("'", "''") + "'"


def run_probe(args):
    try:
        import confluent_kafka as kafka
        import fastavro
        import cramjam
        from confluent_kafka.admin import AdminClient, NewTopic
    except ImportError:
        raise ValueError('run python3 -m tools.qualification.qualify setup before broker/cloud qualification')
    config = json.loads(args.config.read_text()) if args.config else {}
    if args.replicated and args.config:
        raise ValueError('replicated fixture smoke does not accept external configuration')
    source = config.get('source', {'bootstrap.servers': args.source})
    destination = config.get('destination', {'bootstrap.servers': args.destination})
    fixture_auth = config.get('aws_region'), config.get('fixture_aws_profile')
    fixture_source = client_properties(config.get('fixture_source', source), *fixture_auth)
    fixture_destination = client_properties(config.get('fixture_destination', destination), *fixture_auth)
    if args.replicated:
        source = {'bootstrap.servers': args.copier_source}
        destination = {'bootstrap.servers': args.copier_destination}
    admins = [AdminClient(fixture_source), AdminClient(fixture_destination)]
    namespace = 'kaferry-qualification-' + uuid.uuid4().hex
    expected = records()
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    fd, private_path = tempfile.mkstemp(prefix='kaferry-qualification-', suffix='.toml')
    configuration = Path(private_path)
    (output / 'checkpoints').mkdir(exist_ok=True)
    with os.fdopen(fd, 'w') as private:
        private.write(''.join('[connections.' + name + ']\n' + ''.join(
        json.dumps(key) + '=' + json.dumps(value) + '\n' for key, value in properties.items())
        for name, properties in [('source', source), ('destination', destination)]) +
        '[worker]\ncheckpoint_dir=' + json.dumps(str(output / 'checkpoints')) + '\n')
    report = {'schema': 1, 'status': 'running', 'checker': 'confluent-kafka ' + kafka.__version__,
              'librdkafka': kafka.libversion()[0], 'archive_checker': 'fastavro ' + fastavro.__version__, 'binary_sha256': hashlib.sha256(args.binary.read_bytes()).hexdigest(),
              'cases': [], 'topic_readiness': []}
    created = [[], []]

    def topic(side, suffix, partitions):
        name = namespace + '-' + suffix
        factor = 3 if args.replicated else int(config.get('replication_factor', -1))
        futures = admins[side].create_topics([NewTopic(name, num_partitions=partitions, replication_factor=factor)], request_timeout=60)
        futures[name].result(timeout=70)
        created[side].append(name)
        wait_topic_ready(admins[side], name, partitions, args.replicated, report['topic_readiness'])
        return name

    def copy(label, query):
        path = output / (label + '.sql')
        path.write_text(query + ';\n')
        with (output / (label + '.cli.log')).open('w') as log:
            result = subprocess.run([str(args.binary), 'run', '-c', str(configuration), '-f', str(path)],
                                    stdout=log, stderr=subprocess.STDOUT, timeout=120)
        if result.returncode:
            raise ValueError(f'{label}: CLI exited {result.returncode}; inspect {label}.cli.log')

    def copy_resume(label, query, observe, preserve):
        for phase, count in [('partial', 7), ('resume', len(expected)), ('completed', len(expected))]:
            copy(label + '-' + phase, query + (' OPTIONS(WORKER_STOP_AFTER_RECORDS=7)' if phase == 'partial' else ''))
            counts = reconcile(observe(), expected, preserve, count)
            report['cases'].append(dict(counts, name=label + '/' + phase))
            print(label + '/' + phase + ': ' + json.dumps(counts), flush=True)

    try:
        source_metadata, destination_metadata = [admin.list_topics(timeout=30) for admin in admins]
        report['source_cluster'] = source_metadata.cluster_id
        report['destination_cluster'] = destination_metadata.cluster_id
        if args.replicated:
            report['topology'] = replicated_topology(source_metadata, destination_metadata)
        src = topic(0, 'source', 4)
        # Different librdkafka producers exercise every supported compression codec.
        for number, codec in enumerate(('none', 'gzip', 'snappy', 'lz4', 'zstd')):
            producer = kafka.Producer(dict(fixture_source, **{'compression.type': codec, 'enable.idempotence': True}))
            errors = []
            for record in expected[number * 20:min((number + 1) * 20, len(expected))]:
                producer.produce(src, partition=record['partition'], key=record['key'], value=record['value'],
                                 headers=record['headers'], timestamp=record['timestamp_ms'],
                                 on_delivery=lambda error, message: errors.append(str(error)) if error else None)
            if producer.flush(60) or errors:
                raise ValueError('independent fixture producer did not deliver its complete input')
        def source_sql(group):
            return f"FROM TOPIC {sql_string(src + '@source')} WITH (GROUP={sql_string(namespace + '-' + group)}) WHERE RECORD_OFFSET < LATEST"
        for mode, partitions in [('PRESERVE', 4), ('KEY', 5)]:
            dst = topic(1, mode.lower(), partitions)
            query = f"INSERT INTO TOPIC {sql_string(dst + '@destination')} WITH (PARTITIONING={mode}) SELECT * " + source_sql(mode)
            copy_resume('topic-' + mode.lower(), query,
                lambda: read_topic(kafka.Consumer, kafka.TopicPartition, fixture_destination, dst, partitions), mode == 'PRESERVE')
        archive, clone = output / 'captured', output / 'cloned'
        copy_resume('capture', f"INSERT INTO ARCHIVE {sql_string(archive)} SELECT * " + source_sql('capture'), lambda: read_archive(archive), True)
        copy_resume('clone', f"INSERT INTO ARCHIVE {sql_string(clone)} SELECT * FROM ARCHIVE {sql_string(archive)} WITH (GROUP='clone')", lambda: read_archive(clone), True)
        dst = topic(1, 'restored', 4)
        copy_resume('replay', f"INSERT INTO TOPIC {sql_string(dst + '@destination')} SELECT * FROM ARCHIVE {sql_string(clone)} WITH (GROUP='replay')",
            lambda: read_topic(kafka.Consumer, kafka.TopicPartition, fixture_destination, dst, 4), True)
        report['status'] = 'passed'
    except Exception:
        report['status'] = 'failed'
        raise
    finally:
        try:
            for admin, names in zip(admins, created):
                for future in admin.delete_topics(names, request_timeout=30).values() if names else []:
                    future.result(timeout=40)
        except Exception:
            report['status'] = 'failed'
            raise
        finally:
            configuration.unlink(missing_ok=True)
            (output / 'reconciliation.json').write_text(json.dumps(report, indent=2) + '\n')
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--source', default='127.0.0.1:19092')
    parser.add_argument('--destination', default='127.0.0.1:20092')
    parser.add_argument('--config', type=Path, help='private JSON containing source/destination Kafka properties')
    parser.add_argument('--replicated', action='store_true', help='require the plain RF=3/min-ISR=2 fixture')
    parser.add_argument('--copier-source', help='replicated fixture worker source route')
    parser.add_argument('--copier-destination', help='replicated fixture worker destination route')
    args = parser.parse_args()
    if (args.replicated and not (args.copier_source and args.copier_destination) or
            not args.replicated and (args.copier_source or args.copier_destination)):
        parser.error('--replicated requires both copier routes; overrides require --replicated')
    args.binary = args.binary.resolve()
    run_probe(args)


if __name__ == '__main__':
    main()
