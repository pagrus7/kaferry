# Amazon MSK qualification

This manual qualification runs a published Linux AMD64 release between private MSK Serverless and MSK Provisioned Standard clusters. One 20-minute window covers sustained input in both directions, one Standard broker reboot, IAM renewal, and parallel [cloud probes](qualification.md#managed-service-qualification) and write denial. Each attempt has its own run ID and evidence.

## Prepare the sandbox

Use a test account in `us-east-1` with a DNS-enabled VPC and three broker subnets in different AZs, excluding `use1-az3`. The private runner needs egress to Systems Manager, STS, MSK APIs, S3, GitHub, Go downloads, the Go module proxy and checksum service, Amazon Linux repositories and PyPI. Its security group allows no inbound traffic. Brokers allow IAM port 9098 from the runner. See [broker subnet restrictions](https://docs.aws.amazon.com/AWSCloudFormation/latest/TemplateReference/aws-properties-msk-cluster-brokernodegroupinfo.html).

For a sandbox with an existing internet gateway and no private outbound path, add `--runner-public-ipv4` to both `plan` and `execute`. Select a runner subnet with an active IPv4 default route to that gateway. This path requires VPC Block Public Access to be off or the selected subnet or VPC to have an existing bidirectional exclusion. The runner receives one temporary public address with the same zero inbound rules. Both clusters use private endpoints. EC2 releases the address when CloudFormation terminates the runner. See [public IPv4 lifecycle](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/using-instance-addressing.html) and [VPC Block Public Access examples](https://docs.aws.amazon.com/vpc/latest/userguide/security-vpc-bpa-example.html).

Use an existing private S3 bucket with SSE-S3 in the same account and region for sanitized evidence. Give the operator `s3:ListBucket` on the bucket and `s3:GetObject` and `s3:PutObject` on run prefixes. The fixture role can put one receipt under its own run prefix. Enable the `KaferryQualification` cost allocation tag before provisioning if you intend to compare billing by run ID.

The CloudFormation service role must be able to create, tag and delete the stack's resources: one MSK Serverless and one provisioned cluster, an EC2 instance, a launch template, two security groups, the `kaferry-msk-*` fixture and copier IAM roles, an instance profile and a wait condition. It also needs [`ec2:RunInstances` on the launch template](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/permissions-for-launch-templates.html), permission to pass the fixture role to EC2, and permission to create the MSK service-linked role if absent. The operator passes the CloudFormation and Scheduler roles, manages stacks and schedules, runs preflight and cleanup checks, sends and reads Systems Manager commands, and needs `cloudformation:DescribeStackResource` and HTTPS access to the S3 signal URL.

Use an existing Scheduler execution role trusted by `scheduler.amazonaws.com`. Set `aws:SourceAccount` to the 12-digit account ID and `aws:SourceArn` to `arn:aws:scheduler:us-east-1:ACCOUNT_ID:schedule-group/default`. Its permission is `cloudformation:DeleteStack` on `arn:aws:cloudformation:us-east-1:ACCOUNT_ID:stack/kaferry-msk-*/*`. The schedule calls CloudFormation directly using this role. CloudFormation uses the service role associated with the stack. See [Scheduler execution roles](https://docs.aws.amazon.com/scheduler/latest/UserGuide/setting-up.html#setting-up-execution-role) and [universal targets](https://docs.aws.amazon.com/scheduler/latest/UserGuide/managing-targets-universal.html).

Save the following JSON as a private file outside the checkout, replacing each placeholder with the sandbox value.

```json
{
  "account": "ACCOUNT_ID",
  "vpc": "vpc-SANDBOX",
  "broker_subnets": ["subnet-BROKER_A", "subnet-BROKER_B", "subnet-BROKER_C"],
  "runner_subnet": "subnet-RUNNER",
  "evidence_bucket": "PRIVATE_EVIDENCE_BUCKET",
  "cloudformation_role": "arn:aws:iam::ACCOUNT_ID:role/SANDBOX_CLOUDFORMATION_ROLE",
  "scheduler_role": "arn:aws:iam::ACCOUNT_ID:role/SANDBOX_SCHEDULER_ROLE"
}
```

## Plan and run

From a clean clone of the qualification revision on GitHub, use Python 3.11 or later, Git, an authenticated GitHub CLI, and AWS CLI v2 with the sandbox profile. The plan runs without AWS credentials or network access. The release check uses GitHub to verify the archive checksum and attestation scoped to the tag, commit and release workflow. It prints the executable digest. Replace `vX.Y.Z` with the published release to test.

```sh
export AWS_PROFILE=kaferry-sandbox
config="$HOME/.config/kaferry/msk-sandbox.json"
run="kaferry-msk-$(date -u +%Y%m%d%H%M%S)"
release=vX.Y.Z
python3 -m tools.qualification.msk plan --run-id "$run" --release "$release"
python3 -m tools.qualification.msk verify-release --release "$release"
```

For a paid attempt, run `execute`. It rechecks the release, checks that the checkout is clean and its commit is on GitHub, checks the selected version and AZs, and refreshes prices before provisioning. The region's Standard price entry establishes whether AWS lists `kafka.t3.small` there. Actual capacity can vary. The estimate covers 90 minutes of cluster charges, broker storage and partition-hours, plus an allowance for the `t3.medium` runner, its root volume and light traffic. The estimate is about $1.79, or $1.80 with `--runner-public-ipv4`. Execution refuses to provision above $3. Deletion delays and shared network charges can increase the bill. See [MSK pricing](https://aws.amazon.com/msk/pricing/) and [public IPv4 pricing](https://aws.amazon.com/vpc/pricing/).

```sh
python3 -m tools.qualification.msk execute --run-id "$run" --release "$release" \
  --config "$config" --output "build-results/msk/$run"
```

The controller reserves the run ID in S3 and confirms the expiry schedule before creating the stack. The runner checks out the harness, verifies release digests and reads worker defaults from the attested release source. CloudFormation creates both clusters only after the controller signals setup success within 15 minutes of runner creation. Without that signal, it rolls back. The controller starts checks with at least 30 minutes left and reserves 150 seconds for teardown. It starts teardown on completion, failure or interruption. If the controller stops before that, Scheduler still requests deletion at 90 minutes from the plan, with one-minute precision and retries. Deletion can take longer.

## Read the evidence

Collect the S3 receipts `plan.json`, `runner.json` and `controller.json` (which includes cleanup when available). A bootstrap failure can leave the runner receipt absent. Collection saves available receipts and exits 1 if the plan or runner receipt is missing. Retain failed and inconclusive attempts. Before sharing the receipts, read the copier log entries and any `workload_exit` output in `runner.json`: private values are replaced there using known values and patterns, which can miss one. Private configs, full CLI logs and cached credentials stay on the encrypted runner volume, which is deleted with the runner.

```sh
python3 -m tools.qualification.msk collect --run-id "$run" --config "$config" \
  --output "build-results/msk/$run-collected"
```

- **Warm-up.** A copies Serverless to Standard and B copies Standard to Serverless at 10 synthetic records/s each. Both use default worker settings and preserve four partitions. A, B and the 1 record/s control C each have separate topics, a group and a credential directory. The fixture role cannot write to any of their output topics. The runner records the Kafka worker settings, topic replication factors and the exposed `min.insync.replicas` values. On Standard it requires three in-sync replicas and minimum ISR 2. The copier role cannot read topic configuration, so each copier logs `topic configuration unreadable; dependent preflight checks disabled` and skips the destination size and timestamp checks. This run does not cover those checks.
- **Parallel checks.** Each cloud probe must verify 15 cases on the distinct cluster pair, with 7 records after partial copy and 96 after resume and rerun, without loss, duplicates or alterations. The denied-write check uses a fresh group and empty destination. It requires a produce authorization error, empty output and no progress past the attempted input.
- **Reboot and recover.** After about three minutes and once the parallel checks pass, reboot one Standard broker leading an actively written A destination partition and B source partition. Increase both inputs to about 1,000 records/s for up to five minutes or until the reboot completes, then return to 10/s. The fixture producers keep retrying with a six-minute message timeout. On both selected partitions, the leader must change or leave the ISR. Require AWS completion, full ISR, and delivery and saved progress for new input after recovery. If the reboot has not completed at least one minute before the first credentials expire, renewal is inconclusive. See [MSK broker reboot](https://docs.aws.amazon.com/msk/latest/developerguide/msk-reboot-broker.html).
- **Credential renewal.** A and B start with 15-minute STS sessions. About 60 seconds after expiry, record which pre-expiry Kafka connections remain established and whether delivery continued. This observation is informational. Pause each copier process briefly, close only its Kafka sockets, and verify that the same process opens a fresh connection and delivers records submitted after the reset on every partition with refreshed credentials. The credential helper for A and B issues new credentials when asked with less than six minutes left. A pass therefore covers helpers that issue credentials early, not ones that return their own cached credentials until just before expiry. C follows the same route as A but always gets its first credentials. Reset C just after expiry and record the auth error and whether it exits, with its code, or keeps retrying. Any post-reset input delivered by C makes renewal inconclusive. See [AWS STS session duration](https://docs.aws.amazon.com/STS/latest/APIReference/API_AssumeRole.html).
- **Drain and resume.** After 20 minutes, A and B have 120 seconds to commit acknowledged input and stop. An independent reader verifies payloads, headers, timestamps, preserved partition order and final commits. The harness regularly samples the saved progress of A, B and C, then reads how far each destination partition extends. If a record before the saved position was missing from the destination at that point, the case fails. For each partition in A and B, saved progress must advance at least once per minute before the reboot request and after full ISR returns. A same-group rerun must reassign all four partitions at their verified ends and add no output. Records may appear twice only when a copier was assigned the partition again between the two sightings. The repeated run must start at that assignment's position, no earlier than the highest progress sampled before it, and be no longer than the effective [`partition_record_cap`](../reference.md#worker-settings).

Fixture input errors or missing required observations make the affected case inconclusive. In `runner.json`, A, B and C each record `load` under `cases.sustained`: the 10-second intervals where submitted input differed from the requested rate by more than 3%, or by more than 5 records (30 in intervals that overlap the burst) if that is larger. Record checks still run. If they pass, a stream with such an interval is inconclusive. Observed loss, corruption, unexplained duplicates or progress past confirmed output fails qualification. Execution succeeds only when all cases pass and cleanup is verified.

To explain a copier or harness that exits or misbehaves, read these `runner.json` entries. They do not affect any result.

- `copiers` has one entry for each launch: `a`, `b`, `c`, `denied`, and the same-group reruns `a-resume` and `b-resume`. Copiers started by the cloud probes are not listed; `cases.cloud-forward` and `cases.cloud-reverse` record their `cli_exit` and results.
  - `exit_code` is negative when a signal ended the process. `exited_at` is when the harness saw it end.
  - `harness_signals` lists the signals the harness sent. It stops A, B and their reruns with `SIGINT`, uses `SIGSTOP` and `SIGCONT` around the connection reset, and sends `SIGKILL` to any copier still running when its check ends. That is normal for C.
  - `last_error` holds the plain-text lines the CLI printed after its last log event. `problems` holds all warnings, errors and plain-text lines. Each keeps the first 10 and last 10 and counts those dropped between them.
  - `warning_counts` counts warnings by message, such as `progress not saved` during the reboot. `last_lines` holds the last 10 log lines.
  - `credential_events` lists each response the credential helper prepared for the copier: which credentials (`generation`), when the helper obtained them, when they expire and when it started sending them (`returned_at`). The last response may not have reached a copier that was exiting. It never includes the credentials. If the events cannot be read, it holds `unavailable` with the error type.
  - If the runner stops before the harness finishes, an entry can still say `running`. It describes the copier at `recorded_at`, when the receipt was last saved.
- `cases.sustained.reboot.coordinators` gives the broker that coordinated each of the A and B groups when the reboot was requested (`at_request`). `rebooted` says whether it was the rebooted broker. A's group is on Serverless, so it is never marked as rebooted. A failed lookup has the status `unavailable` and null values.
- `workload_exit` appears only if the harness process itself stopped before finishing the receipt, for example after a crash. It has the process's `exit_code` and up to 60 lines of its output: the last 40, or after a fatal Python error the 20 lines before that error and 40 lines from it, which can cut off some thread stacks. Exception type names can appear as `<host>`. An exit code above 128 is 128 plus the number of the signal that ended it.

The log entries keep Kafka error text and selected event fields. In them and in `workload_exit`, broker hostnames, IP addresses, ARNs, the account ID, the bucket name, access keys, tokens and local paths become placeholders such as `<host>`.

## Tear down and check billing

`execute` normally deletes the stack itself. Run `destroy` if it stopped before teardown finished, or if `controller.json` does not show `cleared: true` under `cleanup`. These commands work from another checkout using the original run ID and sandbox config. They need the operator's AWS access and do not depend on the runner or the original local output.

```sh
python3 -m tools.qualification.msk destroy --run-id "$run" --config "$config"
mkdir -p build-results/msk
python3 -m tools.qualification.msk verify-cleanup --run-id "$run" --config "$config" \
  > "build-results/msk/$run-cleanup.json"
```

`destroy` shares a 40-minute wait between stack operations and cleanup. It requests deletion only after any other stack operation settles. Cleanup checks the stack, both clusters, run-tagged instances and root volumes. For `DELETE_FAILED`, inspect stack events, resolve the dependency and rerun `destroy`. Receipts report cluster and runner lifetimes when events are available.

When the account's bill includes the run, total its tagged charges and save the cleanup report with the comparison. Replace the example amount with the billed USD total.

```sh
python3 -m tools.qualification.msk verify-cleanup --run-id "$run" --config "$config" \
  --billed-usd 2.25 > "build-results/msk/$run-billing.json"
```
