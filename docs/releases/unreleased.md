# Kaferry v0.16.0

Kaferry v0.16.0 keeps a Kafka-source copy running when a broker outage or group rebalance interrupts a periodic progress save.

## Changes

- A Kafka-source copy no longer exits `1` when a periodic progress save fails because the group is rebalancing or a broker is unavailable. It logs `progress not saved` and tries again. Unsaved records count toward the worker caps, so reading pauses at a cap until a save succeeds.
- After a worker's first partition assignment, a Kafka-source copy keeps retrying connection attempts that are reset, unreachable or closed during negotiation, and failed DNS lookups. It logs `source unavailable`. [Retry behavior](https://github.com/pagrus7/kaferry/blob/v0.16.0/docs/reference.md#record-error-policies)
- Clarified `explain`, `status` and help text. `explain` no longer warns that an unsaved `LATEST` end is a preview, in text or JSON; `end_origin` still marks it as `preview`. `status` warns that rerunning a copy without saved progress can repeat or skip records.

## Upgrade

- If monitoring relies on exit `1` to detect a source outage, also alert on repeated `progress not saved` or `source unavailable` warnings. With metrics enabled, you can also alert when `progress.last_success` stops advancing while new input arrives.

## Known issues

- A source outage can still end a worker with exit `1` before its first partition assignment, including when it joins a running group during the outage. It can also do so when saving progress for a new assignment or before exit, such as the final save of a bounded copy. Rerun with the same group to resume from saved progress; records after the last saved position are copied again.

## Downloads

Prebuilt archives are available for Linux and macOS on AMD64 and ARM64. Source installation requires Go 1.27 or newer. The release includes `SHA256SUMS`, SPDX SBOMs, attestations, and qualification results.

[Installation](https://github.com/pagrus7/kaferry/blob/v0.16.0/README.md#install) · [Changes since v0.15.0](https://github.com/pagrus7/kaferry/compare/v0.15.0...v0.16.0)
