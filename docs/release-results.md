# Release results

The [latest release report](https://github.com/pagrus7/kaferry/releases/latest/download/release-results.md) identifies the packaged Linux AMD64 executable and tested environments. Download the [load and soak measurements](https://github.com/pagrus7/kaferry/releases/latest/download/release-results.json), [compatibility matrix](https://github.com/pagrus7/kaferry/releases/latest/download/compatibility.json) or [qualification summary](https://github.com/pagrus7/kaferry/releases/latest/download/qualification.md).

## Throughput measurements

Load rates measure the interval from releasing SQL input until process exit on a shared CI runner. The 30-minute soak includes paced input and deliberate destination stalls. Interpret rates within the recorded workload and environment. A missing workload name means profile coverage is unknown. Release assets persist. Detailed `qualification-*` workflow artifacts expire after 30 days and `matrix-*` artifacts after 14 days.

### Throughput history

The [throughput matrix](design/qualification.md#paired-performance) records 22 cases in `release-results.json`. Bounded timing runs from SQL input release through process exit. Backlogged rates measure destination output during a timed window. MiB/s counts uncompressed keys, values and header names and values. CPU seconds per million use all verified records over the worker processes' lifetimes, including warm-up and drain. Sampled memory can miss peaks. Archive measurements use temporary storage. Check the temporary filesystem type and block size in the load environment when comparing runs. Save counts and cumulative save duration come from the workers' exported histograms.

Download each tag's JSON and `release-results.SHA256SUMS` together into its own directory. Pass the JSON paths in release order from a checkout of the project.

```sh
python3 -m tools.qualification.throughput_history earlier/release-results.json later/release-results.json > history.csv
```

The command checks each file against its companion checksum and skips reports without a matrix. Compare matching recipes and environments. Rates from shared runners alone cannot establish a regression.

## Release comparisons

To compare revisions on the same host, use the [paired performance procedure](design/qualification.md#paired-performance). Its median latest/prior ratio and pair range describe those source builds and workload settings.
