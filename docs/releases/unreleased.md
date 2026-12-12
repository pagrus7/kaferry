# Kaferry unreleased

## Changes

- Fixed Kafka timestamp starts for fresh copies. If Kafka finds no match for a positive lower timestamp bound, Kaferry starts at the readable end sampled before the lookup so a following copy can read records that become readable during positioning. A copy bounded by the readable end uses that earlier sample as its exclusive end, even when the lookup finds a match.
- Updated the Kafka client to reject requests it cannot safely encode and fix a producer stall on Kafka 3.8 and later. [franz-go v1.22.4](https://github.com/twmb/franz-go/blob/v1.22.4/CHANGELOG.md)
- Set `OTEL_METRIC_EXPORT_MAX_BATCH_SIZE` to limit data points per OTLP metrics request.
