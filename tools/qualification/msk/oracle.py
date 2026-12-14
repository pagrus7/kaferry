"""Evidence checks for managed-service qualification."""

from bisect import bisect_left
from collections import Counter, defaultdict
from datetime import datetime
import json

from tools.qualification.broker_probe import reconcile

PARTITIONS = 4
ROUTES = ('topic-preserve', 'topic-key', 'capture', 'clone', 'replay')
SMOKE_COUNTS = {f'{route}/{phase}': count for route in ROUTES
                for phase, count in (('partial', 7), ('resume', 96), ('completed', 96))}


class Inconclusive(ValueError):
    """The attempt lacks a required observation."""


class CheckFailure(ValueError):
    """A verified observation violated a qualification requirement."""


def check_smoke(probe, binary_sha256, clusters):
    cases = probe['cases']
    if (probe['status'] != 'passed' or probe['binary_sha256'] != binary_sha256 or
            [probe['source_cluster'], probe['destination_cluster']] != list(clusters) or
            len(cases) != len(SMOKE_COUNTS) or
            {row['name']: row['verified'] for row in cases} != SMOKE_COUNTS or
            any(row['expected'] != row['verified'] or row['missing'] or row['duplicates'] or row['corrupted']
                for row in cases)):
        raise CheckFailure('cloud probe did not verify all 15 expected cases on the pinned cluster pair')


def renewal_proof(events, identity, expired, reset_at, delivered_at, new_socket, before_count, survivors):
    if not before_count or survivors or not new_socket or not expired < reset_at < delivered_at:
        return None
    active = [event for event in events if all(event[key] == value for key, value in identity.items())
              and event['generation'] > 1 and event['returned_at'] <= delivered_at < event['expires_at']]
    return active[-1] if active else None


def affected(before, observed):
    # An error or a stale response lacking the replicas does not establish a partition effect.
    return (observed is not None and observed['replicas'] == before['replicas'] and
            (observed['leader'] != before['leader'] or before['leader'] not in observed['isr']))


def identity(message):
    ids = [value for key, value in message.headers() or [] if key == 'qualification-id']
    if len(ids) != 1:
        raise CheckFailure('record lacks one qualification ID')
    try:
        return int(ids[0])
    except (TypeError, ValueError) as error:
        raise CheckFailure('record has an invalid qualification ID') from error


def verify_records(messages, expected):
    try:
        return reconcile(messages, expected, True)
    except ValueError as error:
        # The independent reconciliation errors contain only synthetic IDs and counts.
        raise CheckFailure(str(error)) from error


def destination_write_denied(log):
    lines = log.strip().splitlines()
    if not lines or not lines[-1].startswith('TOPIC_AUTHORIZATION_FAILED:'):
        return False
    summaries = [event for event in log_events(lines) if event.get('msg') == 'copy summary']
    return bool(summaries and summaries[-1]['submitted'] == 1 and summaries[-1]['confirmed'] == 0)


def log_events(lines):
    for line in lines:
        if not line.startswith('{'):
            continue
        try:
            yield json.loads(line)
        except json.JSONDecodeError:
            continue


def resume_assignments(assignments, ends):
    if any(event['partition'] not in range(PARTITIONS) or event['position'] != ends[event['partition']]
           for event in assignments):
        raise CheckFailure('same-group rerun assigned a position different from verified progress')
    return {event['partition'] for event in assignments} == set(range(PARTITIONS))


def verify_progress(messages, expected, samples):
    # Destination offsets were captured after each commit query. An append
    # after a capture cannot extend that sample's confirmed source prefix.
    source = {record['id']: record['offset'] for record in expected}
    cuts = [[] for _ in range(PARTITIONS)]
    delivered = [set() for _ in range(PARTITIONS)]
    for message in messages:
        partition = cuts[message.partition()]
        prefix = partition[-1][1] if partition else 0
        offset = source[identity(message)]
        seen = delivered[message.partition()]
        if offset >= prefix:
            seen.add(offset)
        while prefix in seen:
            seen.remove(prefix)
            prefix += 1
        partition.append((message.offset(), prefix))
    for sample in samples:
        if 'ends' not in sample:
            continue
        confirmed = []
        for partition, (entries, end) in enumerate(zip(cuts, sample['ends'])):
            if end is None:
                confirmed.append(None)
                continue
            index = bisect_left(entries, end, key=lambda item: item[0])
            confirmed.append(entries[index-1][1] if index else 0)
            if end and (not entries or entries[-1][0] < end-1):
                raise Inconclusive('the final destination read did not include a captured observation')
            if (sample['committed'][partition] or 0) > confirmed[-1]:
                sample.update(unsafe_partition=partition, confirmed=confirmed)
                raise CheckFailure('sampled committed position exceeded its independently confirmed destination prefix')
        sample['confirmed'] = confirmed


def verify_live_progress(samples, maximum_gap, healthy_intervals):
    # A verified advancing commit also proves output at that sample's captured end.
    progress_at = [[] for _ in range(PARTITIONS)]
    previous = [0] * PARTITIONS
    for sample in samples:
        for partition, confirmed in enumerate(sample.get('confirmed', ())):
            if confirmed is None:
                continue
            position = sample['committed'][partition] or 0
            if position > previous[partition]:
                progress_at[partition].append(sample['committed_at'])
                previous[partition] = position
    observed = 0.0
    for start, end in healthy_intervals:
        for partition, times in enumerate(progress_at):
            points = [datetime.fromisoformat(at) for at in (start, *(at for at in times if start < at < end), end)]
            gap = max((right - left).total_seconds() for left, right in zip(points, points[1:]))
            if gap > maximum_gap:
                raise Inconclusive(f'partition {partition} lacked confirmed progress for {gap:.1f}s outside the reboot')
            observed = max(gap, observed)
    return round(observed, 3)


def replay_assignment(candidates, offset, end, first_seen, repeated_seen, partition, samples, partition_cap):
    starts = [event for event in candidates if event[0] == offset]
    if not starts or end - offset > partition_cap:
        raise CheckFailure('duplicate outside an observed unsaved replay window')
    if not first_seen or not repeated_seen:
        raise Inconclusive('destination observer missed a replay sighting')
    first_seen, repeated_seen = map(datetime.fromisoformat, (first_seen, repeated_seen))
    assignment = next((event for event in starts if first_seen < datetime.fromisoformat(event[1]) < repeated_seen), None)
    if assignment is None:
        if all(datetime.fromisoformat(event[1]) >= repeated_seen for event in starts):
            raise CheckFailure('duplicate observed before its replay assignment')
        raise Inconclusive('destination observer could not bracket the replay assignment')
    when = datetime.fromisoformat(assignment[1])
    floors = [sample['committed'][partition] or 0 for sample in samples
              if 'committed_at' in sample and datetime.fromisoformat(sample['committed_at']) <= when]
    if floors and offset < max(floors):
        raise CheckFailure('duplicate replayed a source offset below independently sampled commits')
    if not floors:
        raise Inconclusive('no independent source commits were sampled before the replay assignment')
    return assignment


def reconcile_stream(messages, expected, committed, assignments, observed_at, partition_cap, samples=()):
    wanted = {record['id']: record for record in expected}
    positions = [0] * PARTITIONS
    duplicates = Counter()
    replay_windows = []
    unique = []
    first_observed = {}
    # Each repeated segment needs a distinct observed reassignment at its starting offset.
    repeats = defaultdict(list)
    assigned = set()
    for event in assignments:
        partition, position = event['partition'], event['position']
        if partition in assigned:
            repeats[partition].append((position, event['time']))
        assigned.add(partition)
    replay = {}
    for message in messages:
        number = identity(message)
        if number not in wanted:
            raise CheckFailure(f'unacknowledged record {number} reached the destination')
        record = wanted[number]
        partition, offset = record['partition'], record['offset']
        observed = observed_at.get((message.partition(), message.offset()))
        if offset == positions[partition]:
            if partition in replay:
                raise CheckFailure('partition skipped offsets inside an observed replay')
            unique.append(message)
            first_observed[number] = observed
            positions[partition] += 1
        elif offset < positions[partition]:
            # Check repeated payload and routing with the same independent checker as unique output.
            verify_records([message], [record])
            if partition not in replay:
                assignment = replay_assignment(repeats[partition], offset, positions[partition],
                                               first_observed[number], observed, partition, samples, partition_cap)
                repeats[partition].remove(assignment)
                replay[partition] = offset
                replay_windows.append(dict(partition=partition, from_position=offset,
                                           to_position=positions[partition], reassigned_at=assignment[1]))
            if offset != replay[partition]:
                raise CheckFailure('repeated records are out of partition order')
            replay[partition] += 1
            if replay[partition] == positions[partition]:
                del replay[partition]
            duplicates[partition] += 1
        else:
            raise CheckFailure('destination skipped an acknowledged source offset or changed partition order')
    if replay:
        raise CheckFailure('destination ended inside an observed replay')
    counts = verify_records(unique, expected)
    ends = [0] * PARTITIONS
    for record in expected:
        p = record['partition']
        ends[p] = max(ends[p], record['offset'] + 1)
    if positions != ends or (committed is not None and committed != ends):
        raise CheckFailure('confirmed output or final commits do not match the expected source prefix')
    result = dict(counts, duplicates=sum(duplicates.values()), replayed_by_partition=dict(duplicates),
                  verified_source_ends=ends, replay_windows=replay_windows)
    if committed is not None:
        result.update(committed=committed, acknowledged_ends=ends)
    return result
