"""Add the workload's exit code and sanitized final output to its receipt when it stopped before finishing it."""

import json
from pathlib import Path
import sys

from .copier import sanitize, stamp
from .sandbox import REGION

KEEP_BEFORE, KEEP_AFTER = 20, 40


def final_output(text, private):
    # Report harness source files relative to tools/qualification. Other paths become placeholders.
    lines = text.replace(f'{Path.cwd()}/tools/qualification/', '').splitlines()
    # The cause is printed before this line and the stack of every thread after it.
    fatal = next((number for number, line in enumerate(lines) if line.startswith('Fatal Python error')), None)
    kept = lines[-KEEP_AFTER:] if fatal is None else lines[max(0, fatal - KEEP_BEFORE):fatal + KEEP_AFTER]
    return [sanitize(line, private) for line in kept]


def explain(receipt, log, private, exit_code):
    """Return the updated receipt, or None if the workload finished it."""
    report = json.loads(receipt.read_text())
    if 'finished_at' in report:
        return None
    report['workload_exit'] = dict(recorded_at=stamp(), exit_code=exit_code,
                                   output=final_output(log.read_text(errors='replace'), private))
    return report


def main():
    receipt, log, bucket, run_id, account, serverless, standard, role, exit_code = sys.argv[1:]
    private = [account, bucket, serverless, standard, role, str(Path.cwd().parent)]
    report = explain(Path(receipt), Path(log), private, int(exit_code))
    if report is not None:
        import boto3
        boto3.client('s3', region_name=REGION).put_object(
            Bucket=bucket, Key=run_id + '/runner.json', Body=json.dumps(report).encode() + b'\n',
            ContentType='application/json', ExpectedBucketOwner=account)


if __name__ == '__main__':
    main()
