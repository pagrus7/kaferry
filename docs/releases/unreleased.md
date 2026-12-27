# Kaferry unreleased

## Changes

- Clarified CLI help, copy previews, saved status and input errors.
- Kafka-source copies keep running when a periodic progress save fails because of a rebalance or an unavailable broker. They log a warning and retry instead of exiting `1`. After a worker's first assignment, they also retry connection attempts that are reset, unreachable or closed during negotiation, and failed DNS lookups; before it these errors still exit `1`.

## Upgrade

- If you relied on exit `1` to detect a lost source broker, watch for repeated `progress not saved` or `source unavailable` warnings instead.
