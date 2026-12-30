# Kaferry v0.16.1

Kaferry v0.16.1 renews AWS credentials from a `credential_process` helper before they expire, and includes the v0.16.0 prerelease changes that keep a Kafka-source copy running when a periodic progress save is interrupted.

## Changes

- With `sasl.mechanism` set to `AWS_MSK_IAM` and a profile that gets its credentials directly from `credential_process`, Kaferry runs the helper again when a broker connection authenticates with less than five minutes left on the credentials. If the helper fails or takes more than five seconds, that connection keeps using credentials that are still valid. Previously, Kaferry requested new credentials only after the old ones had expired. [AWS MSK IAM](https://github.com/pagrus7/kaferry/blob/v0.16.1/docs/usage.md#aws-msk-iam)
- A Kafka-source copy no longer exits `1` when a periodic progress save fails because the group is rebalancing or a broker is unavailable. It logs `progress not saved` and tries again. Unsaved records count toward the worker caps, so reading pauses at a cap until a save succeeds.
- After a worker's first assignment, a Kafka-source copy keeps retrying connection attempts that are reset, unreachable or closed during negotiation, and failed DNS lookups. It logs `source unavailable`. [Retry behavior](https://github.com/pagrus7/kaferry/blob/v0.16.1/docs/reference.md#record-error-policies)
- Clarified `explain`, `status`, help text and SQL input-flag errors. `explain` no longer warns that an unsaved `LATEST` end is a preview, in text or JSON; `end_origin` still marks it as `preview`. `status` warns that rerunning a copy without saved progress can repeat or skip records.

## Upgrade

- If monitoring relies on exit `1` to detect a source outage, also alert on these warnings. `source unavailable` is logged once when reading starts to fail. `progress not saved` repeats while saves keep failing and the worker has unsaved records. With metrics enabled, `progress.saves` with `outcome=failure` or `partial` counts failed saves.

## Known issues

- In a live test of v0.16.0 with a `credential_process` helper, a long copy to Amazon MSK stopped with `TOPIC_AUTHORIZATION_FAILED` as its credentials expired. The cause is not confirmed, and early renewal has not been tested against MSK. A helper that returns its own cached credentials until just before expiry, or always takes more than five seconds, can still leave connections using nearly expired credentials. If a copy stops this way, rerun with the same group to resume from saved progress; records after the last saved position are copied again.
- A source outage can still end a worker with exit `1` in three cases: before its first assignment, including when it joins a running group during the outage; when it takes over partitions after a rebalance and cannot read or save their progress or look up offsets; and when it saves progress before exit, such as the final save of a bounded copy. Rerun with the same group to resume from saved progress; records after the last saved position are copied again.

## Downloads

Prebuilt archives are available for Linux and macOS on AMD64 and ARM64. Source installation requires Go 1.27 or newer. The release includes `SHA256SUMS`, SPDX SBOMs, attestations, and qualification results.

[Installation](https://github.com/pagrus7/kaferry/blob/v0.16.1/README.md#install) · [Changes since v0.15.0](https://github.com/pagrus7/kaferry/compare/v0.15.0...v0.16.1)
