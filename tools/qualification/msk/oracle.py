"""Evidence checks for managed-service qualification."""

from collections import Counter, defaultdict
from datetime import datetime

from tools.qualification.broker_probe import reconcile

PARTITIONS = 4
PARTITION_CAP = 32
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


def reconcile_stream(messages, expected, committed, assignments, observed_at):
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
                assignment = next((event for event in repeats[partition] if event[0] == offset and
                                   first_observed[number] and observed and
                                   datetime.fromisoformat(first_observed[number]) < datetime.fromisoformat(event[1]) <
                                   datetime.fromisoformat(observed)), None)
                if not assignment or positions[partition] - offset > PARTITION_CAP:
                    raise CheckFailure('duplicate outside an observed unsaved replay window')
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
    if committed != ends or positions != ends:
        raise CheckFailure('committed source positions do not match confirmed output and acknowledged ends')
    return dict(counts, duplicates=sum(duplicates.values()), replayed_by_partition=dict(duplicates),
                committed=committed, acknowledged_ends=ends, replay_windows=replay_windows)
