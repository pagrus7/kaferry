"""AWS credential_process for the qualification copier, with a private session cache."""

import argparse
from datetime import datetime, timedelta, timezone
import fcntl
import json
import os
from pathlib import Path
import signal
import socket
import stat
import subprocess
import sys

IAM_PORT = 9098
# Copiers that renew in the last five minutes before expiry get new credentials on their first request.
REFRESH_WINDOW = timedelta(minutes=6)


def process_identity(pid):
    # comm can contain whitespace and parentheses. starttime is field 22.
    fields = Path(f'/proc/{pid}/stat').read_text().rsplit(')', 1)[1].split()
    return {'pid': pid, 'start_ticks': int(fields[19])}


def credential_process(directory, role, run, no_refresh=False):
    # The AWS SDK reads this protocol response on a pipe. Refuse an interactive
    # terminal or a file so a manual invocation cannot disclose credentials.
    if not stat.S_ISFIFO(os.fstat(1).st_mode):
        raise ValueError('credential_process requires the AWS SDK response pipe')
    # Authenticate the helper to STS using the runner's fixture instance profile.
    for name in list(os.environ):
        if name.startswith('AWS_'):
            del os.environ[name]
    os.environ.update(AWS_CONFIG_FILE='/dev/null', AWS_SHARED_CREDENTIALS_FILE='/dev/null')
    import boto3
    from botocore.config import Config

    with (directory / 'session.json').open('a+') as cache:
        fcntl.flock(cache, fcntl.LOCK_EX)
        cache.seek(0)
        session = json.loads(cache.read() or 'null')
        instant = datetime.now(timezone.utc)
        if not session or (not no_refresh and
                           datetime.fromisoformat(session['credentials']['Expiration']) <= instant + REFRESH_WINDOW):
            client = boto3.client('sts', region_name='us-east-1', config=Config(
                connect_timeout=3, read_timeout=4, retries={'total_max_attempts': 1}))
            generation = session['generation'] + 1 if session else 1
            issued = client.assume_role(RoleArn=role, RoleSessionName=f'{run}-{generation}',
                                        DurationSeconds=900)['Credentials']
            session = dict(generation=generation, observed_at=datetime.now(timezone.utc).isoformat(),
                           credentials=dict(Version=1, AccessKeyId=issued['AccessKeyId'],
                                            SecretAccessKey=issued['SecretAccessKey'], SessionToken=issued['SessionToken'],
                                            Expiration=issued['Expiration'].isoformat()))
            cache.seek(0)
            cache.truncate()
            json.dump(session, cache)
            cache.flush()
        event = dict(**process_identity(os.getppid()), generation=session['generation'],
                     issued_at=session['observed_at'], expires_at=session['credentials']['Expiration'],
                     returned_at=datetime.now(timezone.utc).isoformat())
        with (directory / 'credential-events.jsonl').open('a') as events:
            events.write(json.dumps(event) + '\n')
        with os.fdopen(os.dup(1), 'w') as response:
            json.dump(session['credentials'], response)
            response.write('\n')


def endpoint(value, family):
    address, port = value.split(':')
    # Linux emits each address word in host byte order in /proc/net/tcp*.
    octets = b''.join(int(address[i:i+8], 16).to_bytes(4, sys.byteorder)
                      for i in range(0, len(address), 8))
    return socket.inet_ntop(family, octets), int(port, 16)


def kafka_sockets(pid):
    inodes = set()
    for fd in Path(f'/proc/{pid}/fd').iterdir():
        try:
            link = os.readlink(fd)
        except FileNotFoundError:
            continue
        if link.startswith('socket:['):
            inodes.add(link[8:-1])
    found = set()
    for suffix, family in (('', socket.AF_INET), ('6', socket.AF_INET6)):
        for row in Path(f'/proc/{pid}/net/tcp{suffix}').read_text().splitlines()[1:]:
            fields = row.split()
            if fields[9] in inodes:
                remote, port = endpoint(fields[2], family)
                if port == IAM_PORT:
                    local, local_port = endpoint(fields[1], family)
                    found.add((family, local, local_port, remote, port, fields[9], fields[3]))
    return found


def reset_connections(process, identity):
    if process.poll() is not None or process_identity(process.pid) != identity:
        raise ValueError('copier process changed before reconnect')
    process.send_signal(signal.SIGSTOP)
    try:
        # Wait for all Go threads to stop before taking the socket census.
        _, status = os.waitpid(process.pid, os.WUNTRACED)
        if not os.WIFSTOPPED(status):
            raise ValueError('copier did not stop for the socket census')
        before = kafka_sockets(process.pid)
        for family, local, local_port, remote, port, *_ in before:
            subprocess.run(['ss', '-K', '-n', '-4' if family == socket.AF_INET else '-6',
                            'state', 'all', 'src', local, 'sport', '=', f':{local_port}',
                            'dst', remote, 'dport', '=', f':{port}'],
                           check=True, capture_output=True, timeout=5)
        # Destroyed sockets can still have open handles. They must no longer be live TCP connections.
        surviving = [item for item in kafka_sockets(process.pid) if item[-1] not in ('06', '07')]
        return sum(item[-1] == '01' for item in before), len(surviving), {item[-2] for item in before}
    finally:
        process.send_signal(signal.SIGCONT)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', type=Path)
    parser.add_argument('role')
    parser.add_argument('run')
    parser.add_argument('--no-refresh', action='store_true')
    args = parser.parse_args()
    credential_process(args.directory, args.role, args.run, args.no_refresh)
