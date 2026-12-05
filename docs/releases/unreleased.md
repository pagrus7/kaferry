# Kaferry unreleased

## Changes

- Fixed Kafka timestamp starts for fresh copies. If Kafka finds no match for a positive lower timestamp bound, Kaferry starts at the readable end sampled before the lookup so a following copy can read records that become readable during positioning. A copy bounded by the readable end uses that earlier sample as its exclusive end, even when the lookup finds a match.
