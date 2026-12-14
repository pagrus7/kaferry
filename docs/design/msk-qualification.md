# Amazon MSK qualification

Use this manual procedure to test a published Linux AMD64 release across private MSK Serverless and MSK Provisioned Standard clusters. The generic [cloud probe](qualification.md#managed-service-qualification) exercises the five copy routes in both directions. The AWS runner also checks a continuous copy through IAM renewal, one destination broker reboot, and a denied destination write. Each attempt gets its own run ID and evidence.

## Prepare the sandbox

Use a dedicated test account or sandbox in `us-east-1`. Reuse a VPC with DNS resolution and three broker subnets in different Availability Zones. MSK excludes AZ ID `use1-az3` for this configuration. The runner needs an existing outbound path to Systems Manager, STS, MSK APIs, S3, GitHub, Go downloads, Amazon Linux repositories and PyPI. By default it uses a private address. The runner security group has zero inbound rules and the broker security group allows IAM port 9098 from the runner. See [broker subnet restrictions](https://docs.aws.amazon.com/AWSCloudFormation/latest/TemplateReference/aws-properties-msk-cluster-brokernodegroupinfo.html).

For a sandbox with an existing internet gateway and no private outbound path, add `--runner-public-ipv4` to both `plan` and `execute`. Select a runner subnet with an active IPv4 default route to that gateway. This path requires VPC Block Public Access to be off or the selected subnet or VPC to have an existing bidirectional exclusion. The runner receives one temporary public address with the same zero inbound rules. Both clusters use private endpoints. EC2 releases the address when CloudFormation terminates the runner. See [public IPv4 lifecycle](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/using-instance-addressing.html) and [VPC Block Public Access examples](https://docs.aws.amazon.com/vpc/latest/userguide/security-vpc-bpa-example.html).

Use an existing private S3 bucket with SSE-S3 in the same account and region for sanitized evidence. Give the operator `s3:ListBucket` on the bucket and `s3:GetObject` and `s3:PutObject` on run prefixes. The fixture role can put one receipt under its own run prefix. Enable the `KaferryQualification` cost allocation tag before provisioning if you intend to compare billing by run ID.

Use a CloudFormation service role that can create and delete the resources in the plan, including the two named IAM roles and instance profile. It needs to pass the fixture role to EC2 and create the MSK service-linked role if the account lacks it. The operator needs to pass the CloudFormation and Scheduler roles, manage the named stacks and schedules, list stack resources, make the read-only preflight and cleanup calls, and send and read Systems Manager commands on the runner.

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

From a clean clone of the qualification revision on GitHub, use Python 3.11 or later, Git, an authenticated GitHub CLI, and AWS CLI v2 with the sandbox profile. The plan runs without AWS credentials or network access. The release check uses GitHub to verify the archive checksum and attestation scoped to the tag, commit and release workflow. It prints the executable digest.

```sh
export AWS_PROFILE=kaferry-sandbox
config="$HOME/.config/kaferry/msk-sandbox.json"
run="kaferry-msk-$(date -u +%Y%m%d%H%M%S)"
release=v0.14.0
python3 -m tools.qualification.msk plan --run-id "$run" --release "$release"
python3 -m tools.qualification.msk verify-release --release "$release"
```

For a paid attempt, run `execute`. It rechecks the release, verifies the clean harness commit separately, checks the selected version and AZs, and refreshes prices before provisioning. The region's Standard price entry establishes whether AWS lists `kafka.t3.small` there. Actual capacity can vary. The estimate covers 90 minutes of cluster charges, broker storage and partition-hours, plus an allowance for the `t3.medium` runner, its root volume and light traffic. The estimate is about $1.79, or $1.80 with `--runner-public-ipv4`. Execution refuses to provision above $3. Deletion delays and shared network charges can increase the bill. See [MSK pricing](https://aws.amazon.com/msk/pricing/) and [public IPv4 pricing](https://aws.amazon.com/vpc/pricing/).

```sh
python3 -m tools.qualification.msk execute --run-id "$run" --release "$release" \
  --config "$config" --output "build-results/msk/$run"
```

The controller reserves the run ID in the evidence bucket, confirms the independent expiry schedule, and creates the stack. CloudFormation creates the EC2 runner before either private cluster. As soon as Systems Manager reports the runner online, the controller starts setup with the exact harness commit and checks the release digests again. The controller sends the qualification command only after setup succeeds, the stack is complete, and at least 30 minutes remain before expiry. A run sent near that cutoff can time out because it includes a 30-minute stream, other checks and a 150-second buffer before expiry. The controller starts teardown on completion, failure or interruption. The schedule targets deletion at 90 minutes from the pre-provisioning plan. Scheduler has one-minute precision and can retry failed requests even if the controller and runner disappear. CloudFormation may take longer to finish deletion.

## Read the evidence

The controller writes its stage to local `controller.json` and adds the plan after preflight. After reserving the run ID, it saves `plan.json` in S3. When it finishes, it uploads `controller.json`, including the cleanup result when available. The runner saves its latest observations in `runner.json`. A bootstrap failure can leave that file absent. Collection saves each available receipt and exits 1 if the plan or runner receipt is missing. A new attempt requires a new run ID. Keep every attempt, including failed and inconclusive ones. Share these JSON receipts only. Private endpoint configs, raw CLI output and the credential process cache stay on the runner's encrypted root volume.

```sh
python3 -m tools.qualification.msk collect --run-id "$run" --config "$config" \
  --output "build-results/msk/$run-collected"
```

- **Cross-cluster cloud probe.** Verify separate Kafka cluster IDs and all 15 cases per direction. Each independent check requires 7 records after the partial copy and 96 after resume and after the completed rerun, with zero missing, duplicated or altered records.
- **Renewal.** The fixture sends 18,000 numbered synthetic records at 10/s over 30 minutes across four partitions. The AWS SDK subprocess provider records issuance, expiry and later credential retrieval by the copier. After the first 15-minute session expires, the runner briefly stops that PID, closes only its Kafka sockets, and confirms the old connections are gone. It checks the same PID and start time, a new socket, and delivery on all four partitions of records submitted after the reset. Those new writes require a new IAM-authenticated connection because the fixture role cannot write to the stream output. See [AWS STS session duration](https://docs.aws.amazon.com/STS/latest/APIReference/API_AssumeRole.html).
- **Recovery.** The fixture checks replication factor 3, minimum ISR 2 and three in-sync replicas. After renewal, it requests a reboot of the leader of actively written partition 0. It requires a leader change or removal of that broker from the partition's ISR while input continues. It then checks AWS reboot completion, full ISR, new delivery and committed source progress on the affected partition. For each successful progress sample, the reader checks committed source positions against records below the destination ends it captured after reading the commits. Output appended after those ends cannot count toward that sample. A reboot request by itself is inconclusive. See [MSK broker reboot](https://docs.aws.amazon.com/msk/latest/developerguide/msk-reboot-broker.html).
- **Drain and resume.** After input stops, allow 120 seconds for the copier to commit through acknowledged input and stop cleanly. Independently reconcile every acknowledged ID, payload, header, timestamp, and preserved partition order. The same FOLLOW group must reassign all four partitions at the verified end positions on rerun and produce no extra records. The final committed positions must equal the ends verified at the destination. A duplicate needs an observed reassignment between sightings of the original and its replay, in a contiguous prefix starting at the new assignment position, at or above the highest independently sampled commit before reassignment, and within the configured 32-record unsaved-work cap per partition. See [worker limits](../reference.md#worker-settings).
- **Denied writes.** Require a Kafka produce authorization failure from the copier using a fresh group and empty destination. The independent reader checks that the destination is still empty and the group has not committed past the attempted input.

A missing required observation yields an inconclusive case. Observed loss, corruption, unexplained duplicates or progress beyond verified output fails the case. The command returns zero only when all cases pass and cleanup is verified.

## Tear down and check billing

These commands work from another checkout using the original run ID and sandbox config. They need the operator's AWS access and do not depend on the runner or the original local output.

```sh
python3 -m tools.qualification.msk destroy --run-id "$run" --config "$config"
mkdir -p build-results/msk
python3 -m tools.qualification.msk verify-cleanup --run-id "$run" --config "$config" \
  > "build-results/msk/$run-cleanup.json"
```

Cleanup checks the stack, both named clusters, run-tagged instances and root volumes. If CloudFormation reports `DELETE_FAILED`, inspect the stack events, resolve the listed dependency and rerun `destroy`. The sandbox VPC and evidence bucket are shared prerequisites. Cleanup receipts report the time between CloudFormation create and delete events for each cluster and the runner when those events are available.

When the account's bill includes the run, total its tagged charges and save the cleanup report with the comparison. Replace the example amount with the billed USD total.

```sh
python3 -m tools.qualification.msk verify-cleanup --run-id "$run" --config "$config" \
  --billed-usd 2.25 > "build-results/msk/$run-billing.json"
```
