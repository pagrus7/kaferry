"""Shared recipes and measurement checks for release and local comparisons."""

import argparse
from collections import Counter
from contextlib import contextmanager
import math
import os

from tools.qualification import fixtures, network, qualify, run_io


def kafka(partitions=16, size=1024, records=160000, workers=1, leaders=0, source_ms=0, destination_ms=0):
    return dict(version=1, source_partitions=partitions, destination_partitions=24 if leaders else 16,
                value_bytes=size, records=records, workers=workers, source_leader_brokers=leaders,
                source_response_delay_ms=source_ms, destination_response_delay_ms=destination_ms,
                routing='key', replication_factor=3 if leaders else 1, min_isr=2 if leaders else 1,
                worker=dict(record_cap=20000, byte_cap=134217728, partition_record_cap=5000, partition_byte_cap=16777216),
                source=dict(fetch_bytes=52428800, partition_fetch_bytes=1048576, queue_kib=131072),
                destination=dict(linger_ms=5, compression='none', queue_records=20000, queue_kib=131072),
                warmup_seconds=0 if records else 10, window_seconds=0 if records else 30)


def replicated(**settings):
    return kafka(partitions=24, size=128, records=0, **settings)


BOUNDED = {f'partitions-{n}': kafka(n) for n in (1, 4, 16, 64, 256)}
BOUNDED.update({'value-128': kafka(size=128), 'value-65536': kafka(size=65536, records=8192)})
BOUNDED['producer-headers'] = dict(kafka(size=128), header_sets=8)
SCALING = {f'workers-{n}': kafka(size=128, records=0, workers=n) for n in (1, 2, 4, 8)}
for workers in (4, 8):
    SCALING[f'workers-{workers}'].update(version=2, seed_per_worker=4000000)
SCALING['workers-8'].update(version=3, feed_batch_records=524288, feeders=2)
REPLICATED = {f'leaders-{n}': replicated(leaders=n) for n in (1, 3)}
for side in ('source', 'destination'):
    for delay in (5, 25):
        REPLICATED[f'{side}-delay-{delay}'] = replicated(leaders=3, **{side+'_ms': delay})
OVERLAP = {f'overlap-{blocks}': f'TestLoadArchiveOverlap/cache-{blocks}' for blocks in (8, 32)}
OVERLAP['overlap-default'] = 'TestLoadArchiveOverlap/default'
ARCHIVE = OVERLAP | {'capture': 'TestLoadArchiveCopy/capture'}
CAPTURE_PROFILE = dict(name='cyclic-v1', source_compression='none', value_bytes_min_max=[1024, 5119],
                       value_entropy='repeated-byte', key_count=257, null_key_every=7, zipf_s_v=[0, 0], seed=42,
                       header_count=3)
OVERLAP_PROFILE = dict(name='overlap-v1', source_compression='not applicable', value_bytes_min_max=[3, 6],
                       value_entropy='file:offset', key_count=0, null_key_every=1, zipf_s_v=[0, 0], seed=0,
                       header_count=0)
RECIPES = BOUNDED | SCALING | REPLICATED
SUITES = {'bounded': list(BOUNDED), 'scaling': list(SCALING), 'replicated': list(REPLICATED)}
SELECTIONS = {**SUITES,
              'accounting': list(BOUNDED)[:5],
              'handoff': ['value-128', 'partitions-16', 'value-65536', 'workers-1'],
              'fetch': ['leaders-1', 'leaders-3', 'source-delay-5', 'source-delay-25'],
              'backpressure': ['leaders-3', 'destination-delay-5', 'destination-delay-25'],
              'overlap': list(OVERLAP)}


@contextmanager
def delays(case):
    if case not in REPLICATED:
        yield
        return
    paths = []
    try:
        for side in ('source', 'destination'):
            delay = REPLICATED[case][side+'_response_delay_ms']
            for node in (1, 2, 3):
                path = f'/proxies/{side}-{node}-worker1/toxics'
                if network.request('GET', path):
                    raise ValueError('worker route already has a toxic')
                if delay:
                    network.request('POST', path, dict(name='delay', type='latency', stream='downstream',
                                                      attributes=dict(latency=delay, jitter=0)))
                    paths.append(path)
                    observed, = network.request('GET', path)
                    if (observed['stream'] != 'downstream' or observed['type'] != 'latency' or
                            observed['attributes']['latency'] != delay or observed['toxicity'] != 1):
                        raise ValueError('worker response delay was not applied')
        yield
    finally:
        for path in paths:
            network.request('DELETE', path+'/delay')


def window(item, recipe):
    samples = item['samples']
    if len(samples) != 40:
        raise ValueError('incomplete throughput window')
    before = None
    for second, sample in enumerate(samples, 1):
        if not second <= sample['seconds'] < second + .75:
            raise ValueError('missed throughput sample')
        owners = sample['owners']
        if len(set(owners)) != recipe['workers'] or not all(owners):
            raise ValueError('missing active workers')
        for key in ('input', 'saved', 'output'):
            values = sample[key]
            if len(values) != recipe['source_partitions' if key != 'output' else 'destination_partitions']:
                raise ValueError('incomplete partition sample')
            if any(type(v) is not int or v < 0 for v in values):
                raise ValueError('invalid partition offset')
            if before and any(v < prev for v, prev in zip(values, before[key], strict=True)):
                raise ValueError('partition offset decreased')
        if not before and sum(sample['input']) < recipe.get('seed_per_worker', 0) * recipe['workers']:
            raise ValueError('insufficient initial input')
        if before and owners != before['owners']:
            raise ValueError('worker assignment changed')
        backlog = Counter()
        for owner, end, saved in zip(owners, sample['input'], sample['saved'], strict=True):
            backlog[owner] += end - saved
        if min(backlog.values()) <= item['worker_record_cap']:
            raise ValueError('worker was input-limited')
        before = sample
    start, end = samples[9], samples[-1]
    if not math.isclose(item['elapsed_seconds'], end['seconds'] - start['seconds']):
        raise ValueError('inconsistent elapsed time')
    if item['verified_records'] < sum(end['output']) or item['verified_records'] + len(end['input']) < sum(end['input']):
        raise ValueError('verification did not cover the sampled backlog')
    return sum(end['output']) - sum(start['output'])


def validate(case, item, digest):
    """Recompute both rates before results can enter a comparison or release."""
    n, seconds = item['records'], item['elapsed_seconds']
    if (item['binary_sha256'] != digest or item['passed'] is not True or item['skipped'] is not False or
            type(n) is not int or n <= 0 or not math.isfinite(seconds) or seconds <= 0 or
            not math.isclose(n/seconds, item['records_per_second'])):
        raise ValueError(f'{case}: invalid measurement or executable')
    if case == 'capture':
        if (item['test'] != ARCHIVE[case] or item['source_partitions'] != 4 or item['archive_format'] != 'avro' or
                item['archive_payload'] != 'compressible' or item['workload'] != CAPTURE_PROFILE):
            raise ValueError('incorrect capture workload')
        count = 16000
        # Cyclic values, nullable keys, and three headers.
        size = sum(1024 + i % 4096 + (len(f'key-{i%257}') if i % 7 else 0) + 13 for i in range(count))
    elif case in OVERLAP:
        expected_blocks = None if case == 'overlap-default' else int(case.split('-')[1])
        if (item['test'] != OVERLAP[case] or item['archive_source_files'] != 16 or
                item.get('archive_replay_blocks') != expected_blocks or item['archive_format'] != 'avro' or
                item['workload'] != OVERLAP_PROFILE):
            raise ValueError('incorrect archive workload')
        count = 16000
        size = sum(len(f'{file}:{offset}') for file in range(16) for offset in range(1000))
    else:
        recipe = RECIPES[case]
        sets = recipe.get('header_sets', 1)
        expected = dict(name='repeated-keyed-v1', source_compression='none', value_bytes_min_max=[recipe['value_bytes']]*2,
                        value_entropy='repeated-byte', key_count=257, null_key_every=0, zipf_s_v=[0, 0], seed=0, header_count=3*sets)
        if (item['test'] != 'TestThroughput' or item['scenario'] != recipe or
                item['workload'] != expected or item.get('save_count', 0) < recipe['workers'] or
                not math.isfinite(item['save_seconds']) or item['save_seconds'] < 0 or
                any(item[k] != recipe[k] for k in ('source_partitions', 'destination_partitions'))):
            raise ValueError(f'{case}: mismatched recipe')
        count = recipe['records'] or window(item, recipe)
        # Seven key bytes and sets of three headers (trace + two value bytes, dup, dup).
        size = count * (recipe['value_bytes'] + 7 + 13*sets)
    bounded = case in ARCHIVE or RECIPES[case]['records']
    method = 'sql_release_to_exit' if bounded else 'destination_offsets_with_backlog'
    if (item['measurement_method'] != method or n != count or item['logical_bytes'] != size or
            item['verified_records'] < n or bounded and item['verified_records'] != n or
            item['worker_record_cap'] != 20000 or item['worker_byte_cap'] != 128 << 20):
        raise ValueError(f'{case}: inconsistent counts, timing or caps')
    if (not math.isfinite(item['child_cpu_seconds']) or item['child_cpu_seconds'] < 0 or
            item['sampled_peak_rss_bytes'] <= 0 or item['peak_uncommitted_records'] > item['worker_record_cap']
            or item['peak_uncommitted_bytes'] > item['worker_byte_cap']):
        raise ValueError(f'{case}: invalid worker measurements')
    item['mib_per_second'] = size / (1 << 20) / seconds
    item['cpu_seconds_per_million'] = item['child_cpu_seconds'] * 1_000_000 / item['verified_records']
    return item


@contextmanager
def lab(cases, binary, directory):
    """Use the existing replicated fixture only for leader and latency sweeps."""
    if not set(cases).intersection(REPLICATED):
        yield None
        return
    args = argparse.Namespace(suite='replicated', source=qualify.VERSIONS[-1],
                              destination=qualify.VERSIONS[-1], binary=binary, output=directory, config=None)
    receipt = {}
    spec = qualify.resolve_run(args, receipt)
    manifest = directory / 'manifest.json'
    print(f'Replicated fixture manifest: {manifest}', flush=True)
    run_io.write_json(manifest, receipt)
    try:
        with fixtures.broker_fixture(args, spec, receipt, None):
            keys = ('KAFKA_TEST_BROKERS', 'KAFKA_TEST_DEST_BROKERS',
                    'KAFERRY_WORKER1_SOURCE_BROKERS', 'KAFERRY_WORKER1_DESTINATION_BROKERS')
            previous = {k: os.environ.get(k) for k in keys}
            os.environ.update({k: spec.env[k] for k in keys})
            try:
                yield receipt['broker_images']
            finally:
                for key, value in previous.items():
                    if value is None:
                        os.environ.pop(key, None)
                    else:
                        os.environ[key] = value
    finally:
        run_io.write_json(manifest, receipt)
