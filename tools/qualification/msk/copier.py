"""Copier process whose exit, sanitized log and credential times are kept in the shareable receipt."""

from collections import Counter
from datetime import datetime, timezone
import json
import os
import re
import signal
import subprocess
from threading import Event, Thread

KEEP_LINES = 10
MAX_CHARACTERS = 1000
LOG_FIELDS = ('time', 'level', 'msg', 'reason', 'partition', 'partitions', 'position', 'saved', 'confirmed',
              'submitted', 'log_start', 'offset_gap', 'pending_entries', 'exit_code')
# Placeholder and pattern pairs, one per line. Order matters: a URL or ARN contains other private values, and an
# IPv6 address can end in an IPv4 one. Patterns cannot contain spaces; write \s. The token pattern skips Kafka
# error names, which are only capitals and underscores.
PRIVATE_PATTERNS = [(re.compile(pattern), placeholder) for placeholder, pattern in map(str.split, r'''
<url>         \w+://\S+
<arn>         (?i)\barn(?::|%3A)[^\s"',;)\]]+
<address>     \b\d{1,3}(?:\.\d{1,3}){3}(?::\d+)?\b
<address>     (?<![\w:])(?:[0-9A-Fa-f]{0,4}:){2,7}[0-9A-Fa-f]{0,4}(?:%[\w.-]+)?(?![\w:])
<host>        \bip-\d+-\d+-\d+-\d+[\w.-]*
<host>        (?<![\w.-])(?:[\w-]+\.){2,}[A-Za-z]{2,}(?::\d+)?\b
<host>        (?<![\w.-])[A-Za-z][\w.-]*:\d{2,5}\b
<host>        (?<=lookup\s)[^\s:<]+
<path>        (?<![\w<])(?:/[\w.@+-]+){2,}/?
<access-key>  \bA(?:KIA|SIA|ROA|IDA|GPA|IPA|NPA|NVA)[A-Z0-9]{12,}\b
<token>       (?<![\w+/=%-])(?![A-Z_]+(?![\w+/=%-]))[\w+/=%-]{32,}
<account>     \b\d{12}\b
'''.strip().splitlines())]


def stamp():
    return datetime.now(timezone.utc).isoformat()


def sanitize(text, private):
    for value in sorted(private, key=len, reverse=True):
        text = text.replace(value, '<private>')
    for pattern, replacement in PRIVATE_PATTERNS:
        text = pattern.sub(replacement, text)
    return text[:MAX_CHARACTERS]


def summarize_log(text, private):
    entries, problems, last_error, warnings = [], [], [], Counter()
    for line in filter(str.strip, text.splitlines()):
        if line.startswith('{'):
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue  # A running copier may still be writing this event.
            entry = {field: event[field] for field in LOG_FIELDS if field in event}
            last_error = []
            if event.get('level') == 'WARN':
                warnings[str(event.get('msg'))] += 1
            if event.get('level') in ('WARN', 'ERROR'):
                problems.append(entry)
        else:
            # The CLI prints its terminal error as plain text after its last event.
            entry = {'text': line}
            last_error.append(entry)
            problems.append(entry)
        entries.append(entry)

    def clean(entry):
        return {key: value if isinstance(value, int) else sanitize(str(value), private) for key, value in entry.items()}

    def ends(items):
        # A Go panic states its cause first and then prints a long trace.
        return dict(first=[clean(entry) for entry in items[:KEEP_LINES]],
                    dropped=max(0, len(items) - 2 * KEEP_LINES),
                    last=[clean(entry) for entry in items[KEEP_LINES:][-KEEP_LINES:]])

    return dict(last_error=ends(last_error), problems=ends(problems),
                warning_counts={sanitize(message, private): count for message, count in warnings.items()},
                last_lines=[clean(entry) for entry in entries[-KEEP_LINES:]])


def credential_events(directory):
    path = directory / 'credential-events.jsonl'
    if not path.exists():
        return []
    # The credential helper may still be writing the last line.
    return [json.loads(line) for line in path.read_text().splitlines(keepends=True) if line.endswith('\n')]


class Copier(subprocess.Popen):
    def __init__(self, command, log_path, credentials, env, private, save):
        self.log_path, self.credentials, self.private, self.save = log_path, credentials, private, save
        self.launched_at, self.exited_at, self.exit_code = stamp(), None, None
        self.harness_signals = []
        self.gone = Event()
        with log_path.open('w') as log:
            super().__init__(command, stdout=log, stderr=subprocess.STDOUT, env=env)
        Thread(target=self.watch, daemon=True).start()

    def watch(self):
        try:
            # WNOWAIT leaves the exit status for the harness code that waits for this process.
            state = os.waitid(os.P_PID, self.pid, os.WEXITED | os.WNOWAIT)
            self.exit_code = state.si_status if state.si_code == os.CLD_EXITED else -state.si_status
        except ChildProcessError:
            self.exit_code = self.wait()  # The harness collected the status first.
        self.exited_at = stamp()
        self.gone.set()
        self.save_receipt()

    def save_receipt(self):
        try:
            self.save()
        except Exception:
            pass  # The next save by the harness includes this copier.

    def send_signal(self, number):
        if self.poll() is None:
            self.harness_signals.append(dict(signal=signal.Signals(number).name, at=stamp()))
        super().send_signal(number)

    def report(self):
        # Missing evidence must not change the outcome of the case.
        try:
            log = summarize_log(self.log_path.read_text(errors='replace'), self.private)
        except Exception as error:
            log = dict(log_unavailable=type(error).__name__)
        try:
            events = [{key: event[key] for key in ('generation', 'issued_at', 'expires_at', 'returned_at')}
                      for event in credential_events(self.credentials)]
        except Exception as error:
            events = dict(unavailable=type(error).__name__)
        return dict(launched_at=self.launched_at, recorded_at=stamp(), running=self.exited_at is None,
                    exited_at=self.exited_at, exit_code=self.exit_code,
                    harness_signals=list(self.harness_signals), credential_events=events, **log)
