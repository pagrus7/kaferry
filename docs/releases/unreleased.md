# Kaferry unreleased

## Changes

- Clarified CLI help, copy previews, saved status and input errors.
- Kafka-source copies keep running when a periodic progress save fails because of a rebalance or an unavailable broker. They log a warning and retry instead of exiting `1`. After the first assignment, connections reset or closed by a broker, unreachable brokers and failed DNS lookups are also retried.
