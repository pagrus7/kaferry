"""Paired measurements using the existing Kafka/file correctness workloads."""

import argparse
import atexit
from datetime import datetime, timezone
import hashlib
import io
import json
import os
from pathlib import Path
import platform
import re
import signal
import statistics
import subprocess
import tarfile
import tempfile

from tools.ci.ci import record_environment, temporary_storage
from tools.ci.history import image_ids
from tools.qualification import run_io, throughput as matrix


CASES = {'kafka': 'TestLoadBoundedKafkaCopy/default',
         'file': 'TestLoadObservability/round-0/disabled'}
ARCHIVE_CASES = {f'archive_{direction}': f'TestLoadArchiveCopy/{direction}'
                 for direction in ('capture', 'replay', 'file')}


def command(*args, **kwargs):
    return subprocess.check_output(list(args), text=True, **kwargs).strip()


def resolve(ref):
    return command('git', 'rev-parse', '--verify', '--end-of-options', ref + '^{commit}')


def build(ref, root):
    source = root / ref
    source.mkdir(parents=True, exist_ok=True)
    data = subprocess.check_output(['git', 'archive', ref])
    with tarfile.open(fileobj=io.BytesIO(data)) as archive:
        archive.extractall(source, filter='data')
    workflow = source / '.github/workflows/ci.yml'
    pin = re.search(r"go-version:\s*['\"]([0-9.]+)['\"]", workflow.read_text()) if workflow.exists() else None
    env = dict(os.environ, CGO_ENABLED='0', GOTOOLCHAIN='go' + pin[1] if pin else 'auto')
    source_root = source / 'src' if (source / 'src/cmd/kaferry').is_dir() else source
    binary = (source / 'kaferry').resolve()
    with (source / 'build.log').open('w') as log:
        subprocess.run(['go', 'build', '-buildvcs=false', '-trimpath', '-o', str(binary), str(source_root / 'cmd/kaferry')],
                       cwd=source, env=env, stdout=log, stderr=subprocess.STDOUT, check=True)
    return binary, {'sha256': hashlib.sha256(binary.read_bytes()).hexdigest(),
                    'build_info': command('go', 'version', '-m', str(binary))}


def pair_summary(pairs):
    ratios = [pair['head']['records_per_second'] / pair['base']['records_per_second'] for pair in pairs]
    summary = {}
    for side in ('base', 'head'):
        summary[side] = {key: statistics.median(p[side][key] for p in pairs)
                         for key in ('records_per_second', 'mib_per_second', 'cpu_seconds_per_million',
                                     'sampled_peak_rss_bytes') if all(key in p[side] for p in pairs)}
    return {**summary, 'head_over_base': ratios, 'median': statistics.median(ratios),
            'minimum': min(ratios), 'maximum': max(ratios)}


def recipe(sample):
    return (sample['test'], sample['workload'], sample.get('scenario'), sample['measurement_method'],
            sample.get('archive_payload'), sample.get('archive_replay_blocks'))


def check_calibration(report, cases, previous):
    if (report['phase'] != 'comparison' or not previous.get('compatible') or
            previous['phase'] != 'calibration' or previous['base'] != previous['head']):
        raise ValueError('calibration requires a successful self-comparison and two distinct comparison revisions')
    for key in ('host', 'platform', 'harness_sha256', 'counts', 'archive_payload'):
        if previous.get(key) != report[key]:
            raise ValueError(f'incompatible calibration: {key}')
    if previous['binaries'][previous['base']]['sha256'] != report['binaries'][report['base']]['sha256']:
        raise ValueError('incompatible calibration: baseline executable')
    if 'archive_storage' in report:
        storage = report['archive_storage']
        if (not storage.get('temp_filesystem') or storage.get('filesystem_block_bytes', 0) <= 0 or
                previous.get('archive_storage') != storage):
            raise ValueError('incompatible calibration: archive storage')
    images = image_ids(report['broker_images'])
    if not images or image_ids(previous['broker_images']) != images:
        raise ValueError('incompatible calibration: broker images')
    for case in cases:
        if case not in previous['workloads']:
            raise ValueError(f'missing calibration workload: {case}')
        pairs = previous['workloads'][case]['samples']
        if (len(pairs) != previous['pairs'] or not pairs or
                any(pair[side].get('scenario') != matrix.RECIPES.get(case)
                    for pair in pairs for side in ('base', 'head'))):
            raise ValueError(f'{case}: mismatched calibration workload')


def assess(report, case, summary, calibrations):
    summary['change_percent'] = (summary['median'] - 1) * 100
    summary['assessment'] = 'inconclusive'
    if report['phase'] == 'calibration':
        summary['assessment'] = 'calibration'
        return
    noise = []
    for previous in calibrations:
        pairs = previous['workloads'][case]['samples']
        expected = recipe(summary['samples'][0]['base'])
        if any(recipe(pair[side]) != expected for pair in pairs + summary['samples'] for side in ('base', 'head')):
            raise ValueError(f'{case}: mismatched calibration workload')
        noise.extend(pair_summary(pairs)['head_over_base'])
    if not noise:
        return
    summary['calibration_range'] = [min(noise), max(noise)]
    margin = max(abs(ratio - 1) for ratio in noise)
    if summary['minimum'] > 1 + margin:
        summary['assessment'] = 'above observed noise'
    elif summary['maximum'] < 1 - margin:
        summary['assessment'] = 'below observed noise'


def measure(harness, binary, case, directory, counts, digest):
    directory.mkdir(parents=True, exist_ok=False)
    os.environ.update(KAFERRY_TEST_BINARY=str(binary),
                      KAFERRY_EXPECT_BINARY_SHA256=digest,
                      KAFERRY_LOAD_KAFKA_RECORDS=str(counts['kafka']), KAFERRY_LOAD_FILE_RECORDS=str(counts['file']))
    if case == 'capture':
        os.environ.update(KAFERRY_ARCHIVE_PAYLOAD='compressible', KAFERRY_LOAD_ARCHIVE_RECORDS='16000')
    if case in ARCHIVE_CASES:
        os.environ["KAFERRY_LOAD_ARCHIVE_RECORDS"] = str(counts[case])
    os.environ.pop("KAFERRY_THROUGHPUT_CASE", None)
    if case in matrix.RECIPES:
        os.environ["KAFERRY_THROUGHPUT_CASE"] = json.dumps(matrix.RECIPES[case])
        test = 'TestThroughput'
    else:
        test = matrix.ARCHIVE.get(case) or ARCHIVE_CASES.get(case) or CASES[case]
    selector = '/'.join('^' + re.escape(part) + '$' for part in test.split('/'))
    record_environment('copy', directory)
    command = [str(harness), '-test.v', '-test.run', selector, '-test.timeout=10m']
    with matrix.delays(case):
        try:
            run_io.logged(command, directory, 'copy', os.environ)
        except RuntimeError as error:
            raise ValueError(f'{case} workload failed: {error}') from error
    # Compiled Go test binaries write verbose text, not go test -json events.
    # The report is emitted only by the selected correctness test's cleanup.
    metrics = list(directory.glob('*.metrics.json'))
    if len(metrics) != 1:
        raise ValueError(f'{case} workload failed; see {directory}')
    result = json.loads(metrics[0].read_text())
    if result.get('binary_sha256') != digest:
        raise ValueError(f'{case}: tested binary does not match the pinned digest')
    if case in matrix.RECIPES or case in matrix.ARCHIVE:
        return matrix.validate(case, result, digest)
    if result['test'] != test or not result['passed'] or result['skipped'] or result['records'] != counts[case] or result['records_per_second'] <= 0:
        raise ValueError(f'{case} workload has no valid measurement; see {directory}')
    if case != 'kafka' and result.get('archive_format') != 'avro':
        raise ValueError(f'{case} workload used the wrong archive format; see {directory}')
    return result


def harness_binary():
    cache = Path('.cache/performance').resolve()
    cache.mkdir(parents=True, exist_ok=True)
    temp = tempfile.TemporaryDirectory(dir=cache)
    atexit.register(temp.cleanup)
    harness = Path(temp.name) / 'workload'
    subprocess.run(['go', 'test', '-c', '-tags=integration,load', '-o', str(harness), './src/tests/system'],
                   env=dict(os.environ, CGO_ENABLED='0'), check=True)
    return harness


def qualify(suite):
    cases = matrix.SUITES[suite]
    directory = Path('build-results').resolve()
    directory.mkdir(exist_ok=True)
    binary = Path(os.environ['KAFERRY_TEST_BINARY']).resolve()
    digest = hashlib.sha256(binary.read_bytes()).hexdigest()
    if digest != os.environ.get('KAFERRY_EXPECT_BINARY_SHA256', digest):
        raise ValueError('packaged binary changed')
    harness = harness_binary()
    trials = Path(tempfile.mkdtemp(prefix='trials-', dir=directory))
    with matrix.lab(cases, binary, trials) as images:
        results = {case: measure(harness, binary, case, trials/case, DEFAULT_COUNTS, digest) for case in cases}
        env = json.loads((trials/cases[0]/'copy.environment.json').read_text())
        if images:
            env['broker_images'] = images
    report = dict(environment=env, cases=results)
    for path in (trials/'throughput.json', directory/'throughput.json'):
        path.write_text(json.dumps(report, indent=2)+'\n')
    for case, result in results.items():
        print(f"{case}: {result['records_per_second']:,.0f} records/s, {result['mib_per_second']:.2f} MiB/s")


def execute(base, head, pairs, counts, archives=False, archive_payload="random", selection=None, base_binary=None, calibrations=()):
    base, head = resolve(base), resolve(head)
    counts = dict(counts)
    calibration_data = [json.loads(path.read_text()) for path in calibrations]
    cases = matrix.SELECTIONS.get(selection, [selection]) if selection else dict(CASES)
    if archives:
        os.environ["KAFERRY_ARCHIVE_PAYLOAD"] = archive_payload
        cases.update(ARCHIVE_CASES)
        counts.update({case: counts['file'] for case in ARCHIVE_CASES})
    directory = Path('build-results').resolve()
    directory.mkdir(exist_ok=True)
    measurements = Path(tempfile.mkdtemp(prefix='performance-', dir=directory))
    binaries, identities = {}, {}
    report = {'base': base, 'head': head, 'phase': 'calibration' if base == head else 'comparison',
              'compatible': False, 'counts': counts, 'pairs': pairs, 'binaries': identities,
              'recorded_at': datetime.now(timezone.utc).isoformat(), 'platform': platform.platform(),
              'measurements': measurements.name,
              'archive_payload': archive_payload if archives else None, 'workloads': {}}
    try:
        if 'file' in cases or set(cases).intersection(matrix.ARCHIVE):
            report['archive_storage'] = temporary_storage()
        report['broker_images'] = command('docker', 'compose', '-f', 'src/tests/compose.yaml', '-p', 'kaferry-compat', '--profile', 'cross-cluster', 'images', '--format', 'json')
        report['harness_commit'] = command('git', 'rev-parse', 'HEAD')
        report['harness_dirty'] = bool(command('git', 'status', '--porcelain'))
        for ref in dict.fromkeys([head, base]):
            if base_binary and ref == base:
                binaries[ref] = base_binary.resolve()
                identities[ref] = {'sha256': hashlib.sha256(base_binary.read_bytes()).hexdigest(),
                                   'build_info': command('go', 'version', '-m', str(base_binary)),
                                   'source': 'supplied binary, revision specified by operator'}
            else:
                binaries[ref], identities[ref] = build(ref, Path('.cache/performance').resolve())
        harness = harness_binary()
        report['host'] = platform.node()
        report['harness_sha256'] = hashlib.sha256(harness.read_bytes()).hexdigest()
        with matrix.lab(cases, binaries[head], measurements) as images:
            if images:
                report['broker_images'] = images

            for previous in calibration_data:
                check_calibration(report, cases, previous)

            def trial(case, side, label):
                ref = head if side == 'head' else base
                return measure(harness, binaries[ref], case, measurements / f'{case}-{label}-{side}',
                               counts, identities[ref]['sha256'])

            for case in cases:
                for side in ('head', 'base'):
                    try:
                        trial(case, side, 'warmup')
                    except ValueError:
                        if side == 'base' and base != head:
                            report['unavailable'] = 'The baseline failed the current workload (incompatibility or a transient failure); comparison is unavailable. See logs.'
                            return report
                        raise
                samples = []
                for index in range(pairs):
                    order = ('base', 'head') if index % 2 == 0 else ('head', 'base')
                    pair = {'first': order[0]}
                    for side in order:
                        pair[side] = trial(case, side, index)
                    samples.append(pair)
                summary = {'samples': samples, **pair_summary(samples)}
                assess(report, case, summary, calibration_data)
                report['workloads'][case] = summary
        report['compatible'] = True
        return report
    finally:
        if not report['compatible']:
            report.setdefault('unavailable', 'Measurements are incomplete; no ratios are reported.')
            report['workloads'] = {}
        for root in (measurements, directory):
            (root / 'performance.json').write_text(json.dumps(report, indent=2) + '\n')
        rows = ['## Paired performance', '', f'Base `{base}` · Head `{head}` · {report["phase"]}', '',
                report.get('unavailable', 'Same-host measurements; ratios above 1 mean higher throughput. No regression gate.'), '',
                '| Workload | Base records/s | Head records/s | Median head/base | Pair min–max | Change | Assessment |', '| --- | ---: | ---: | ---: | ---: | ---: | --- |']
        rows += [f'| {name} | {value["base"]["records_per_second"]:,.0f} | {value["head"]["records_per_second"]:,.0f} | {value["median"]:.3f} | {value["minimum"]:.3f}–{value["maximum"]:.3f} | {value["change_percent"]:+.1f}% | {value["assessment"]} |' for name, value in report['workloads'].items()]
        print('\n'.join(rows))


DEFAULT_COUNTS = {'kafka': 160000, 'file': 200000}


if __name__ == '__main__':
    # Unwind the replicated fixture on cancellation.
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='command', required=True)
    measure_parser = sub.add_parser('run')
    measure_parser.add_argument('base')
    measure_parser.add_argument('head')
    measure_parser.add_argument('--pairs', type=int, choices=range(2, 11, 2), default=6)
    selection = measure_parser.add_mutually_exclusive_group()
    selection.add_argument('--archives', action='store_true')
    selection.add_argument('--select', choices=[*matrix.SELECTIONS, *matrix.RECIPES, *matrix.ARCHIVE])
    measure_parser.add_argument('--base-binary', type=Path)
    measure_parser.add_argument('--calibration', type=Path, action='append', default=[])
    sub.add_parser('qualify').add_argument('suite', choices=matrix.SUITES)
    measure_parser.add_argument("--archive-payload", choices=("compressible", "random"), default="random")
    args = parser.parse_args()
    if args.command == 'qualify':
        qualify(args.suite)
    else:
        execute(args.base, args.head, args.pairs, DEFAULT_COUNTS, args.archives, args.archive_payload,
                args.select, args.base_binary, args.calibration)
