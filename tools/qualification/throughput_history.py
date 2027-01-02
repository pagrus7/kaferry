"""Build a long-form history from local checksummed release reports."""

import argparse
import csv
import hashlib
import json
from pathlib import Path
import sys

from tools.ci.history import image_ids
from tools.qualification.throughput import ARCHIVE, OVERLAP


def history(paths, output):
    writer = csv.writer(output)
    writer.writerow(['version', 'commit', 'binary_sha256', 'case', 'method', 'recipe', 'platform',
                     'broker_images', 'cpu_model', 'cpu_count', 'cpu.max', 'memory.max', 'records_per_second', 'mib_per_second',
                     'cpu_seconds_per_million', 'sampled_peak_rss_bytes', 'temp_filesystem', 'filesystem_block_bytes'])
    for path in paths:
        data = path.read_bytes()
        checks = path.with_name('release-results.SHA256SUMS').read_text().splitlines()
        if f'{hashlib.sha256(data).hexdigest()}  release-results.json' not in checks:
            raise ValueError(f'{path}: checksum mismatch')
        report = json.loads(data)
        if 'throughput' not in report:
            print(f"{report['version']}: no throughput matrix", file=sys.stderr)
            continue
        matrix = report['throughput']
        if matrix['version'] != 1:
            raise ValueError('unknown throughput matrix version')
        for name, row in sorted(matrix['cases'].items()):
            if name in ARCHIVE:
                env = report['environments']['load']
                recipe = {key: row[key] for key in ('archive_format', 'records')}
                if name in OVERLAP:
                    recipe['archive_source_files'] = row['archive_source_files']
                    recipe['archive_replay_blocks'] = row.get('archive_replay_blocks', 'default')
                else:
                    recipe['source_partitions'] = row['source_partitions']
            else:
                recipe = row['scenario']
                suite = 'bounded' if recipe['records'] else 'replicated' if recipe['source_leader_brokers'] else 'scaling'
                env = matrix['environments'][suite]
            recipe = dict(recipe, workload=row['workload'])
            images = image_ids(env['broker_images'])
            writer.writerow([report['version'], report['source_commit'], report['binary_sha256'], name,
                             row['measurement_method'], json.dumps(recipe, sort_keys=True), env['platform'],
                             ' '.join(images), env.get('cpu_model', ''), env.get('cpu_count', ''),
                             env.get('cpu.max', ''), env.get('memory.max', ''), row['records_per_second'],
                             row['mib_per_second'], row['cpu_seconds_per_million'], row['sampled_peak_rss_bytes'],
                             env.get('temp_filesystem', ''), env.get('filesystem_block_bytes', '')])


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('reports', nargs='+', type=Path)
    history(parser.parse_args().reports, sys.stdout)
