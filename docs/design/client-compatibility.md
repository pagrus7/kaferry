# Client compatibility

Kafka-client and deployment constraints. See [copy examples](../usage.md#copy-between-kafka-topics), [permissions](../usage.md#permissions), [copy behavior](decisions.md), and [installation](../../README.md#install).

## Tested configurations

| Area | Tested configuration |
| --- | --- |
| Broker | Apache Kafka 3.9.2, 4.1.2, 4.2.2, 4.3.2 and 4.4.0 in KRaft mode. Full qualification tests every source and destination version pair using two single-broker clusters. |
| Runtime client | `franz-go`, pure Go ([version in go.mod](../../go.mod)) |
| Broker integration | Linux AMD64 (CI) and macOS ARM64 |
| Release builds and unit tests | Linux AMD64/ARM64 and macOS AMD64/ARM64 |
| Security | PLAIN, SCRAM-SHA-256/512, OAuth client credentials and Kerberos keytabs over TLS, plus mTLS, OAuth renewal and ACL checks. PR and nightly tiers test Kafka 4.4.0. Full qualification tests security on all five versions. |
| Failover | The security suite tests destination-leader failure with both topics in one three-broker cluster (replication factor 3, minimum ISR 2). See also [replicated fault tests](qualification.md#replicated-faults). |

AWS IAM component tests cover signing and credential rotation without contacting MSK. Test other brokers, authorizers and workloads before relying on them. Fixtures use plaintext internal broker/controller listeners; encrypted internal traffic is untested.

[CI](https://github.com/pagrus7/kaferry/actions/workflows/ci.yml) and [extended tests](https://github.com/pagrus7/kaferry/actions/workflows/qualification.yml) retain results for 30 days. [Matrix tiers](qualification.md#broker-and-security-matrix) · [Published compatibility results](../release-results.md).

## Permissions

Required grants and optional destination access are listed in the [usage guide](../usage.md#permissions). The Kafka 3.9 StandardAuthorizer fixture uses literal topic grants and a prefixed group grant. READ/WRITE include related DESCRIBE operations; see the [Kafka ACL reference](https://kafka.apache.org/39/security/authorization-and-acls/).

### Optional destination configuration

Startup attempts `DescribeConfigs` on the destination topic. Denial or failure logs a warning and disables checks that need those settings under every error policy. Client-limit checks still run.

| Setting | Use | Fallback when unreadable |
| --- | --- | --- |
| `max.message.bytes` | Set batch ceiling and queue allowance; cap an explicit client limit | Default 1,000,000 or explicit `message.max.bytes`; broker may reject oversized batches |
| `message.timestamp.type` | Known LogAppendTime lets the broker restamp records | Apply [client-safe timestamp bounds](decisions.md#kafka-output) even if the broker could restamp |
| Timestamp before/after bounds; legacy difference bound | Check CreateTime timestamps before submission, allowing record-level SKIP | Broker rejection stops the run under every policy |

Size preflight counts an uncompressed single-record batch and the client’s 4–5 byte outer framing. Compression, changed settings or clock skew can change broker acceptance. Size preflight can refuse a record up to 5 bytes below the broker limit; timestamp preflight can skip a record the broker would accept. Both refusals support SKIP.

## Kafka input timestamps

When Kaferry reads Kafka, franz-go misreads record timestamps outside roughly 1677–2262. The exact limits are ±9,223,372,036,854 Unix milliseconds.

[Kafka 4+ rejects new far-future timestamps by default](https://kafka.apache.org/40/generated/topic_config.html#topicconfigs_message.timestamp.after.max.ms); existing records, extreme past timestamps and custom settings can still expose this limitation.

## Kafka requests

[Factory.Open](../../src/internal/kafka/franz/factory.go) creates one control client per Kafka endpoint. Files create none. [Inspector](../../src/internal/kafka/franz/metadata.go) uses 10 s deadlines for startup and assignment, 2 s for input tip checks and 1 s for output partition checks.

Group descriptions retry unavailable, loading or changed coordinators within one 10 s deadline. Authorization failures, incompatible members and invalid responses still fail inspection.

`explain` uses Metadata, DescribeGroups and OffsetFetch for named source groups, ListOffsets, and optional destination DescribeConfigs. It creates no consumer or producer and sends no Fetch, group-membership or OffsetCommit requests. ONE_OFF skips group requests. It cannot verify the READ/WRITE grants needed by a later copy.

| API | Purpose / timing |
| --- | --- |
| Metadata | Startup: require existing topics, cluster identity, nonzero topic IDs and partitions; add the destination UUID to the query fingerprint. Assignment: recheck source identity. Output: refresh partition count |
| DescribeGroups | Source startup: reject incompatible active members and assigned topics |
| OffsetFetch | Startup and assignment: read and validate saved progress; only absent commits use the start rule |
| ListOffsets | Batch retained/log-end bounds, timestamp starts, and stable ends |
| Fetch | Read-committed input; separate bounded gap probes prove compacted/control-only tails without skipping retained records |
| DescribeConfigs | Optional destination size and timestamp preflight |
| OffsetCommit | Consumer member saves confirmed positions with its generation and query metadata |
| JoinGroup / SyncGroup / Heartbeat / LeaveGroup | Ordinary consumer-group membership and ownership |
| Produce / InitProducerId | Idempotent output and delivery acknowledgements |

While partitions are assigned, input checks stable ends once per second. Each check can also request 1 MiB from one partition behind its stable end, including partitions still receiving records. Kafka can return a larger first batch. These probes count against client quotas; a throttled empty reply proves no progress and retries on the next check. When writing, output checks the partition count if at least 30 s have passed since the last check.

A bounded copy fixes its exclusive end at or below the last stable offset on assignment. A stable offset alone never proves that records were consumed: gap probes parse batches and validate CRCs. Fixture administrators create, alter and delete test resources; those permissions are not CLI requirements.

## Operational limits

- If Kafka reports that this worker is no longer a group member, it exits 1; rerun to rejoin.
- Leaving the group allows up to 5 s. A failed leave exits 1, even if progress was already saved. Other workers may wait for the session timeout before receiving its partitions. Resume with the same named group.
- If a gap check reports an unknown source topic or partition, the run stops; rerun after the topic is available. Source replica reassignment is untested and may trigger this.
- A delivery timeout can occur after the broker appended the record. The failed record stays unconfirmed and can duplicate on restart; later records cannot advance that partition's saved prefix past it.

For retries, shutdown, memory and group checks, see [Errors](decisions.md#errors), [Delivery and progress](decisions.md#delivery-and-progress), [connection properties](../reference.md#connection-properties) and [Identity](decisions.md#identity).
