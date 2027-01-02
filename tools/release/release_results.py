"""Retain release measurements as JSON and Markdown reports."""

import argparse
import hashlib
import json
import math
from pathlib import Path
import re

from tools.qualification.qualify import verify_release
from tools.qualification import throughput, fixtures
from tools.ci.suites import LOAD_PROFILES


LOAD_CASES = {
    'TestLoadBoundedKafkaCopy/default': 'Kafka → Kafka (key)',
    'TestLoadBoundedKafkaCopy/preserved_partitions': 'Kafka → Kafka (preserve)',
    'TestLoadArchiveCopy/capture': 'Kafka → archive',
    'TestLoadArchiveCopy/replay': 'Archive → Kafka',
    'TestLoadArchiveCopy/file': 'Archive → archive',
}
LOAD_CASES.update({'TestLoadBoundedKafkaCopy/' + name: 'Kafka → Kafka (' + name + ')' for name in LOAD_PROFILES})
SOAK = 'TestStreamingSoakFidelityCommitLagMemoryAndShutdown'


def recorded_workload(workload):
    """Validate versioned recipes and retain only their documented parameters."""
    common = {'name', 'source_compression', 'value_bytes_min_max', 'value_entropy',
              'key_count', 'null_key_every', 'zipf_s_v', 'seed', 'header_count'}
    defaults = {'source_compression': 'none', 'source_buffer_records': 0,
                'value_bytes_min_max': [1024, 5119], 'value_entropy': 'repeated-byte',
                'key_count': 257, 'null_key_every': 7, 'zipf_s_v': [0, 0], 'seed': 42,
                'header_count': 3, 'heavy_header_value_bytes': 0, 'tombstone_every': 0,
                'topic_max_message_bytes': 0, 'min_compaction_lag_ms': 0}
    random_entropy = 'PCG seeded by record ID and 42'
    variants = {
        'cyclic-v1': {},
        'overlap-v1': throughput.OVERLAP_PROFILE,
        'near-limit-v1': {'value_bytes_min_max': [999000, 999127],
                          'value_entropy': random_entropy, 'topic_max_message_bytes': 1000000},
        'hot-keys-v1': {'null_key_every': 0, 'zipf_s_v': [1.25, 1]},
        'headers-v1': {'header_count': 64, 'heavy_header_value_bytes': 256},
        'tombstones-v1': {'key_count': 32, 'null_key_every': 0, 'header_count': 4,
                          'tombstone_every': 5, 'min_compaction_lag_ms': 600000},
        'fixed-file-v1': {'source_compression': 'not applicable', 'value_bytes_min_max': [1024, 1024],
                          'value_entropy': 'zero bytes', 'key_count': 1, 'null_key_every': 0,
                          'seed': 0, 'header_count': 0},
        'application-24x32-v1': {'value_entropy': random_entropy},
    }
    variants.update({'source-' + codec + '-v1': {'source_compression': codec}
                     for codec in ('none', 'gzip', 'snappy', 'lz4', 'zstd')})
    if not isinstance(workload, dict) or not isinstance(workload.get('name'), str) or workload['name'] not in variants:
        raise ValueError('invalid workload identity')
    name = workload['name']
    expected = defaults | variants[name] | {'name': name}
    if name in LOAD_PROFILES:
        expected['source_buffer_records'] = 64
    required = common | {field for field, value in expected.items() if field not in common and value != 0}
    if not required <= workload.keys() or workload.keys() - expected.keys():
        raise ValueError('incomplete or unknown workload parameters')
    normalized = {}
    for field, value in workload.items():
        target = expected[field]
        allowed = [target]
        if field == 'value_entropy' and name in ('cyclic-v1', 'hot-keys-v1', 'headers-v1', 'tombstones-v1'):
            allowed.append(random_entropy)
        if field == 'source_compression' and name == 'cyclic-v1':
            allowed.append('not applicable')
        if isinstance(target, list):
            element_type = (int, float) if field == 'zipf_s_v' else (int,)
            valid_type = (isinstance(value, list) and len(value) == 2 and
                          all(type(element) in element_type and
                              (type(element) is int or math.isfinite(element)) for element in value))
        else:
            valid_type = type(value) is type(target)
        if not valid_type or value not in allowed:
            raise ValueError('invalid workload parameter type or value')
        if field in required:
            normalized[field] = value
    return normalized


def unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError('duplicate throughput measurement or field')
    return fields


def release_throughput(evidence, measurements, commit, digest):
    cases, environments = {}, {}
    for suite, expected in throughput.SUITES.items():
        path = evidence / f'qualification-throughput-{suite}' / 'throughput.json'
        report = json.loads(path.read_text(), object_pairs_hook=unique_fields)
        env = report['environment']
        if (env['commit'] != commit or env['binary_sha256'] != digest or env['working_tree_dirty'] is not False
                or env['system'] != 'Linux' or env['machine'] != 'x86_64' or set(report['cases']) != set(expected)):
            raise ValueError(f'{suite}: incomplete throughput evidence or wrong platform, commit or executable')
        fixtures.validate_fixture_images(env['broker_images'])
        environments[suite] = env
        for case in expected:
            cases[case] = throughput.validate(case, report['cases'][case], digest)
    for case, test in throughput.ARCHIVE.items():
        item, = (row for row in measurements if row['suite'] == 'load' and row['test'] == test)
        cases[case] = throughput.validate(case, item, digest)
    for case in throughput.SCALING:
        row = cases[case]
        row['speedup'] = row['records_per_second'] / cases['workers-1']['records_per_second']
        row['efficiency'] = row['speedup'] / row['scenario']['workers']
    return dict(version=1, environments=environments, cases=cases)


def collect(evidence, archive, matrix, commit, version, require_throughput=False):
    if not re.fullmatch(r'v[0-9]+\.[0-9]+\.[0-9]+(?:[.-][A-Za-z0-9.-]+)?', version):
        raise ValueError('invalid release version')
    verify_release(matrix, archive, commit)
    document = json.loads(matrix.read_text())
    if document['schema'] != 1 or document['tier'] != 'full' or document['status'] != 'passed':
        raise ValueError('a passing full compatibility matrix is required')
    digest = document['cases'][0]['binary_sha256']
    environments, measurements, seen = {}, [], set()
    recorded_workloads, unrecorded_workloads = set(), set()
    for suite in ('load', 'soak'):
        directory = evidence / f'qualification-{suite}'
        env = json.loads((directory / f'{suite}.environment.json').read_text())
        result = json.loads((directory / f'{suite}.result.json').read_text())
        if (env['commit'] != commit or env['binary_sha256'] != digest or
                env['working_tree_dirty'] is not False):
            raise ValueError(f'{suite}: source and binary evidence does not match')
        if env['system'] != 'Linux' or env['machine'] != 'x86_64':
            raise ValueError(f'{suite}: Linux AMD64 measurements are required')
        if result['exit_code'] != 0:
            raise ValueError(f'{suite}: suite did not pass')
        environments[suite] = env
        for path in sorted(directory.glob('*.metrics.json')):
            item = json.loads(path.read_text())
            key = (suite, item['test'])
            if key in seen:
                raise ValueError(f'duplicate measurement: {key}')
            seen.add(key)
            if item['binary_sha256'] != digest or not item['passed'] or item['skipped']:
                raise ValueError(f'{item["test"]}: measurement did not pass for this binary')
            if 'workload' not in item:
                unrecorded_workloads.add(key)
                workload = item['workload'] = {'name': 'not recorded'}
            else:
                recorded_workloads.add(key)
                workload = item['workload'] = recorded_workload(item['workload'])
            if 'source_compression_records' in item:
                counts = item['source_compression_records']
                if (not isinstance(counts, dict) or
                        any(codec not in ('none', 'gzip', 'snappy', 'lz4', 'zstd') or
                            type(count) is not int or count <= 0 for codec, count in counts.items())):
                    raise ValueError('invalid observed source compression counts')
            profile = item['test'].removeprefix('TestLoadBoundedKafkaCopy/')
            if profile in LOAD_PROFILES:
                codec = profile.removeprefix('source-').removesuffix('-v1') if profile.startswith('source-') else 'none'
                if (workload['name'] != profile or workload.get('source_compression') != codec or
                        item.get('source_compression_records') != {codec: item['records']}):
                    raise ValueError(f'{item["test"]}: workload or observed source compression does not match')
            for field in ('records', 'records_per_second', 'elapsed_seconds'):
                value = item[field]
                if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
                    raise ValueError(f'{item["test"]}: invalid {field}')
            measurements.append(dict(item, suite=suite))
    if recorded_workloads and unrecorded_workloads:
        raise ValueError('workload identity is missing from some measurements')
    required = {('load', test) for test in LOAD_CASES
                if recorded_workloads or test.removeprefix('TestLoadBoundedKafkaCopy/') not in LOAD_PROFILES} | {('soak', SOAK)}
    if not required <= seen or not environments['soak'].get('soak_duration'):
        raise ValueError('required load or soak measurements are missing')
    report = {'schema': 1, 'version': version, 'source_commit': commit,
            'binary_sha256': digest, 'platform': 'linux-amd64',
            'environments': environments, 'measurements': measurements,
            'compatibility': [{key: case[key] for key in
                ('id', 'suite', 'source_version', 'destination_version', 'status')}
                for case in document['cases']]}
    if require_throughput or any(evidence.glob('qualification-throughput-*')):
        report['throughput'] = release_throughput(evidence, measurements, commit, digest)
    return report


def markdown(report):
    version, commit = report['version'], report['source_commit']
    download = f'https://github.com/pagrus7/kaferry/releases/download/{version}'
    rows = [f'# Kaferry {version} release results', '',
            f'Linux AMD64 · source `{commit}` · binary SHA-256 `{report["binary_sha256"]}`', '',
            f'[Workflow run]({report["environments"]["load"]["run_url"]}) · '
            f'[Full matrix]({download}/compatibility.json) · '
            f'[Qualification]({download}/qualification.md) · '
            f'[Measurement JSON]({download}/release-results.json)', '',
            '## Compatibility', '',
            f'All {len(report["compatibility"])} broker, authentication and capture cases passed. '
            'The matrix checks correctness and compatibility; its elapsed times are not throughput benchmarks.', '',
            '## Throughput and memory', '',
            'Each row is one release-check invocation on a shared CI runner. Bounded load timing includes '
            'SQL input release through process exit. The soak uses paced input and destination stalls; '
            'its rate does not measure maximum copying capacity. These figures do not establish a performance '
            'change against another release. Use paired, interleaved runs for that comparison.', '',
            '| Suite / scenario | Workload | Records | Records/s | Sampled peak RSS MiB |',
            '| --- | --- | ---: | ---: | ---: |']
    for item in report['measurements']:
        label = LOAD_CASES.get(item['test'], item['test'])
        rows.append(f'| {item["suite"]} / {label} | {item["workload"]["name"]} | {item["records"]:,} | '
                    f'{item["records_per_second"]:,.0f} | {item["sampled_peak_rss_bytes"] / (1 << 20):.1f} |')
    if 'throughput' in report:
        rows += ['', '## Throughput by workload', '',
                 'Bounded timing runs from SQL input release through process exit. Backlogged rates cover a 30-second output window '
                 'after warm-up. CPU covers all verified records over the full process lifetime. '
                 'MiB counts keys, values and headers before compression. Speedup uses the one-worker control.', '',
                 '| Case | Timing | Records/s | MiB/s | CPU s/million | Peak sampled RSS MiB | Speedup |',
                 '| --- | --- | ---: | ---: | ---: | ---: | ---: |']
        for name, item in report['throughput']['cases'].items():
            timing = 'Backlogged' if item.get('samples') else 'Bounded'
            speedup = f"{item['speedup']:.2f}×" if 'speedup' in item else '—'
            rows.append(f"| {name} | {timing} | {item['records_per_second']:,.0f} | {item['mib_per_second']:.2f} | "
                        f"{item['cpu_seconds_per_million']:.2f} | {item['sampled_peak_rss_bytes'] / (1 << 20):.1f} | {speedup} |")
    rows += ['', '## Environments', '']
    environments = dict(report['environments'])
    if 'throughput' in report:
        rows += ['The archive capture and overlap cases ran in the load environment.', '']
        environments.update(report['throughput']['environments'])
    for suite, env in environments.items():
        rows.append(f'- {suite} ran on {env["platform"]} ({env.get("cpu_model") or "CPU unknown"}) '
                    f'with {env["go"]}, starting at {env["started_at"]}.')
    rows += ['', f'Configured soak duration: {report["environments"]["soak"]["soak_duration"]}. '
             'The JSON retains every load/soak measurement, environment, work cap, lag and shutdown field '
             'reported by these checks. Detailed CLI logs and sample streams remain in the workflow artifacts '
             'for their configured retention period.', '']
    return '\n'.join(rows)


def write_results(evidence, archive, matrix, commit, version, output, require_throughput=False):
    report = collect(evidence, archive, matrix, commit, version, require_throughput)
    contents = {'release-results.json': json.dumps(report, indent=2, sort_keys=True) + '\n',
                'release-results.md': markdown(report)}
    output.mkdir(parents=True, exist_ok=True)
    for name, content in contents.items():
        (output / name).write_text(content, encoding='utf-8')
    (output / 'release-results.SHA256SUMS').write_text(''.join(
        f'{hashlib.sha256(content.encode()).hexdigest()}  {name}\n' for name, content in sorted(contents.items())))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('evidence', type=Path)
    parser.add_argument('archive', type=Path)
    parser.add_argument('matrix', type=Path)
    parser.add_argument('commit')
    parser.add_argument('version')
    parser.add_argument('output', type=Path)
    parser.add_argument('--require-throughput', action='store_true')
    args = parser.parse_args()
    write_results(args.evidence, args.archive, args.matrix, args.commit, args.version, args.output, args.require_throughput)
