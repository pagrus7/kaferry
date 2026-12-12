# Kaferry v0.15.0

Kaferry v0.15.0 fixes Kafka timestamp starts and adds a limit for OpenTelemetry metric export batches.

## Changes

- Fixed Kafka timestamp starts for fresh copies. If Kafka finds no match for a positive lower timestamp bound, Kaferry starts at the readable end sampled before the lookup so a following copy can read records that become readable during positioning. A copy bounded by the readable end uses that earlier sample as its exclusive end, even when the lookup finds a match.
- Updated the Kafka client to reject requests it cannot safely encode and fix a producer stall on Kafka 3.8 and later. [franz-go v1.22.4](https://github.com/twmb/franz-go/blob/v1.22.4/CHANGELOG.md)
- Set `OTEL_METRIC_EXPORT_MAX_BATCH_SIZE` to limit data points per OTLP metrics request.

## Downloads

Prebuilt archives are available for Linux and macOS on AMD64 and ARM64. Source installation requires Go 1.27 or newer. The release includes `SHA256SUMS`, SPDX SBOMs, attestations, and qualification results.

[Installation](https://github.com/pagrus7/kaferry/blob/v0.15.0/README.md#install) · [Changes since v0.14.0](https://github.com/pagrus7/kaferry/compare/v0.14.0...v0.15.0)
