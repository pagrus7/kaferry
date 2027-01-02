//go:build integration && load

package compat

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type throughputCase struct {
	Feeders       int `json:"feeders"`
	FeedBatch     int `json:"feed_batch_records"`
	HeaderSets    int `json:"header_sets"`
	Source        int `json:"source_partitions"`
	Destination   int `json:"destination_partitions"`
	Workers       int `json:"workers"`
	SeedPerWorker int `json:"seed_per_worker"`
	Bytes         int `json:"value_bytes"`
	Count         int `json:"records"`
	Leaders       int `json:"source_leader_brokers"`
	Worker        struct {
		Records     int   `json:"record_cap"`
		Bytes       int64 `json:"byte_cap"`
		PartRecords int   `json:"partition_record_cap"`
		PartBytes   int64 `json:"partition_byte_cap"`
	} `json:"worker"`
	Fetch struct {
		Bytes     int `json:"fetch_bytes"`
		Partition int `json:"partition_fetch_bytes"`
		Queue     int `json:"queue_kib"`
	} `json:"source"`
	Produce struct {
		Linger      int    `json:"linger_ms"`
		Compression string `json:"compression"`
		Records     int    `json:"queue_records"`
		Queue       int    `json:"queue_kib"`
	} `json:"destination"`
}

type throughputCopy struct {
	throughputCase
	src, dst, group string
	from, to        *kadm.Client
	observer        *kgo.Client
	stamp           time.Time
	sql             string
	report          *loadReport
	keys            [][]byte
	headers         []kgo.RecordHeader
}

// TestThroughput is selected one recipe at a time by the qualification driver.
//
//kaferry:guarantee caps fidelity output.routing
func TestThroughput(t *testing.T) {
	// Given a fresh pair of topics and a fixed, versioned workload.
	recipe := os.Getenv("KAFERRY_THROUGHPUT_CASE")
	if recipe == "" {
		t.Skip("select a throughput recipe")
	}
	r := newLoadReport(t, "throughput")
	var settings throughputCase
	require.NoError(t, json.Unmarshal([]byte(recipe), &settings))
	r.Scenario = json.RawMessage(recipe)
	c := settings.prepare(t, r)
	config := c.saveReceiver(t)
	ctx, cancel := context.WithTimeout(t.Context(), 9*time.Minute)
	defer cancel()
	p := producer(t, kgo.MaxBufferedBytes(32<<20))
	// When the selected binary copies either a finite input or a sustained backlog.
	if c.Count > 0 {
		require.NoError(t, c.publish(ctx, p, 0, c.Count, 1))
		process := launchCLI(ctx, t, testBinary(t), "run", "-f", "-", "-c", config)
		measureCLI(t, r, process, c.sql)
		require.Equal(t, c.Count, r.Records)
	} else {
		c.sustain(ctx, t, p, config)
	}
	// Then verify every record and saved position outside the measured interval.
	require.LessOrEqual(t, r.PeakUncommittedRecords, r.WorkerRecordCap)
	require.LessOrEqual(t, r.PeakUncommittedBytes, r.WorkerByteCap)
	markers := 0
	if len(r.Samples) > 0 {
		markers = 1
	}
	for _, part := range committedPartitions(t, c.from, c.group, c.src, c.Source) {
		require.Equal(t, int64((c.Count+c.Source-1-int(part.Partition))/c.Source+markers), part.At)
	}
	c.reconcile(ctx, t)
}

func (c *throughputCopy) topics(t *testing.T) {
	from, to := broker(t), broker(t)
	source := fixtureClient(t, from)
	c.observer = source
	c.from = kadm.NewClient(source)
	c.to = c.from
	if c.Leaders > 0 {
		c.observer = fixtureClient(t, os.Getenv("KAFKA_TEST_DEST_BROKERS"))
		c.to = kadm.NewClient(c.observer)
		from, to = os.Getenv("KAFERRY_WORKER1_SOURCE_BROKERS"), os.Getenv("KAFERRY_WORKER1_DESTINATION_BROKERS")
		require.NotEmpty(t, from)
		require.NotEmpty(t, to)
		c.src = performanceTopic(t, source, c.from, c.Source, c.Leaders)
		c.dst = performanceTopic(t, c.observer, c.to, c.Destination, 3)
	} else {
		c.src = topic(t, c.from, c.Source)
		c.dst = topic(t, c.to, c.Destination)
	}
	c.group = c.src + "-throughput"
	follow := ""
	if c.Count == 0 {
		follow = ", FOLLOW=ON"
	}
	c.sql = fmt.Sprintf(`WITH CONNECTION default AS ('bootstrap.servers'='%s',
        'fetch.max.bytes'='%d','max.partition.fetch.bytes'='%d','queued.max.messages.kbytes'='%d'),
        CONNECTION target AS ('bootstrap.servers'='%s','linger.ms'='%d','compression.type'='%s',
        'queue.buffering.max.messages'='%d','queue.buffering.max.kbytes'='%d')
        INSERT INTO TOPIC '%s@target' WITH (PARTITIONING=KEY)
        SELECT * FROM TOPIC '%s' WITH (GROUP='%s'%s)`,
		from, c.Fetch.Bytes, c.Fetch.Partition, c.Fetch.Queue, to, c.Produce.Linger, c.Produce.Compression,
		c.Produce.Records, c.Produce.Queue, c.dst, c.src, c.group, follow)
}

// Assign replicas explicitly so varying leader fan-out leaves replication fixed.
func performanceTopic(t *testing.T, client *kgo.Client, a *kadm.Client, n, leaders int) string {
	name := fmt.Sprintf("kaferry-perf-%d", time.Now().UnixNano())
	spec := kmsg.NewCreateTopicsRequestTopic()
	spec.Topic = name
	spec.NumPartitions, spec.ReplicationFactor = -1, -1
	spec.Configs = []kmsg.CreateTopicsRequestTopicConfig{{Name: "min.insync.replicas", Value: kadm.StringPtr("2")}}
	for i := range n {
		first := i % leaders
		spec.ReplicaAssignment = append(spec.ReplicaAssignment, kmsg.CreateTopicsRequestTopicReplicaAssignment{Partition: int32(i), Replicas: []int32{int32(first + 1), int32((first+1)%3 + 1), int32((first+2)%3 + 1)}})
	}
	req := kmsg.NewPtrCreateTopicsRequest()
	req.Topics = []kmsg.CreateTopicsRequestTopic{spec}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	response, err := req.RequestWith(ctx, client)
	require.NoError(t, err)
	require.Len(t, response.Topics, 1)
	require.Zero(t, response.Topics[0].ErrorCode, "%+v", response.Topics[0])
	t.Cleanup(func() {
		cleanup, done := context.WithTimeout(context.Background(), 15*time.Second)
		defer done()
		result, err := a.DeleteTopics(cleanup, name)
		require.NoError(t, err)
		require.NoError(t, result.Error())
	})
	waitTopicReady(t, a, name, n)
	return name
}

func (c *throughputCopy) record(id int) *kgo.Record {
	value := bytes.Repeat([]byte{byte(id % 251)}, c.Bytes)
	binary.BigEndian.PutUint32(value, uint32(id))
	return &kgo.Record{Topic: c.src, Partition: int32(id % c.Source), Timestamp: c.stamp, Key: c.keys[id%len(c.keys)], Value: value, Headers: c.headers}
}

func (c *throughputCopy) publish(ctx context.Context, p *kgo.Client, start, end, stride int) error {
	errors := make(chan error, 1)
	ack := func(_ *kgo.Record, err error) {
		if err != nil {
			select {
			case errors <- err:
			default:
			}
		}
	}
	for i := start; i < end; i += stride {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		p.Produce(ctx, c.record(i), ack)
	}
	if err := p.Flush(ctx); err != nil {
		return err
	}
	select {
	case err := <-errors:
		return err
	default:
		return nil
	}
}

func (c *throughputCopy) reconcile(ctx context.Context, t *testing.T) {
	require.Equal(t, int64(c.Count), topicRecordCount(t, c.to, c.dst, c.Destination))
	client := c.observer
	assign(t, client, c.dst, c.Destination)
	routing := kgo.StickyKeyPartitioner(nil).ForTopic(c.dst)
	seen := make([]bool, c.Count)
	last := make([]int, c.Source*c.Destination)
	verified := 0
	for verified < c.Count {
		fetches := client.PollRecords(ctx, 4096)
		require.Empty(t, fetches.Errors())
		for _, r := range fetches.Records() {
			if len(r.Value) != c.Bytes {
				t.Fatal("unexpected value length")
			}
			id := int(binary.BigEndian.Uint32(r.Value))
			if id >= len(seen) || seen[id] {
				t.Fatalf("unexpected or repeated id %d", id)
			}
			seen[id] = true
			want := c.record(id)
			pair := (id%c.Source)*c.Destination + int(r.Partition)
			if last[pair] > id || !bytes.Equal(r.Key, want.Key) || !bytes.Equal(r.Value, want.Value) || !r.Timestamp.Equal(c.stamp) ||
				!slices.EqualFunc(r.Headers, c.headers, equalHeader) || int(r.Partition) != routing.Partition(r, c.Destination) {
				t.Fatalf("record %d reordered, corrupted or misrouted", id)
			}
			last[pair] = id + 1
			verified++
		}
	}
	c.report.VerifiedRecords = verified
	// All records have identical logical lengths, including duplicate header names.
	size := c.Bytes + len(c.keys[0])
	for _, h := range c.headers {
		size += len(h.Key) + len(h.Value)
	}
	c.report.LogicalBytes = int64(size) * int64(c.report.Records)
}

func equalHeader(a, b kgo.RecordHeader) bool {
	return a.Key == b.Key && (a.Value == nil) == (b.Value == nil) && bytes.Equal(a.Value, b.Value)
}

func (settings throughputCase) prepare(t *testing.T, r *loadReport) *throughputCopy {
	c := &throughputCopy{throughputCase: settings, report: r, stamp: time.Now().Truncate(time.Millisecond)}
	r.SourcePartitions, r.DestinationPartitions = c.Source, c.Destination
	r.WorkerRecordCap, r.WorkerByteCap = c.Worker.Records, c.Worker.Bytes
	r.Workload = workloadProfile{Name: "repeated-keyed-v1", SourceCompression: "none", ValueBytes: [2]int{c.Bytes, c.Bytes}, ValueEntropy: "repeated-byte", KeyCount: 257}
	headers := newStreamRecords("", c.stamp).headers
	for range max(1, c.HeaderSets) {
		c.headers = append(c.headers, headers...)
	}
	r.Workload.HeaderCount = len(c.headers)
	for i := range r.Workload.KeyCount {
		c.keys = append(c.keys, []byte(fmt.Sprintf("key-%03d", i)))
	}
	c.topics(t)
	return c
}

// TestFranzReference isolates the client path. It has no Kaferry progress
// metadata, filtering or ownership recovery and is excluded from release rates.
func TestFranzReference(t *testing.T) {
	// Given the 16-partition control with the same deterministic records.
	r := newLoadReport(t, "reference")
	c := throughputCase{Source: 16, Destination: 16, Workers: 1, Bytes: 1024, Count: 160000}.prepare(t, r)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	require.NoError(t, c.publish(ctx, producer(t), 0, c.Count, 1))
	// When consuming read-committed batches and saving only after output is acknowledged.
	start := time.Now()
	input := fixtureClient(t, broker(t), kgo.ConsumerGroup(c.group), kgo.ConsumeTopics(c.src),
		kgo.DisableAutoCommit(), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.MaxConcurrentFetches(1),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()))
	output := fixtureClient(t, broker(t), kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)), kgo.ProducerLinger(5*time.Millisecond),
		kgo.ProducerBatchCompression(kgo.NoCompression()), kgo.RequiredAcks(kgo.AllISRAcks()))
	for r.Records < c.Count {
		records := input.PollRecords(ctx, 20000)
		require.Empty(t, records.Errors())
		batch := records.Records()
		for _, rec := range batch {
			rec.Topic = c.dst
		}
		require.NoError(t, output.ProduceSync(ctx, batch...).FirstErr())
		require.NoError(t, input.CommitUncommittedOffsets(ctx))
		r.Records += len(batch)
	}
	require.NoError(t, input.LeaveGroupContext(ctx))
	r.MeasurementMethod = "franz_client_to_leave"
	r.ElapsedSeconds = time.Since(start).Seconds()
	r.RecordsPerSecond = float64(r.Records) / r.ElapsedSeconds
	// Then check committed offsets and the same complete output contract.
	offsets, err := c.from.FetchOffsets(ctx, c.group)
	require.NoError(t, err)
	require.NoError(t, offsets.Error())
	require.Len(t, offsets[c.src], c.Source)
	for _, p := range offsets[c.src] {
		require.Equal(t, int64(c.Count/c.Source), p.At)
	}
	c.reconcile(ctx, t)
	t.Logf("franz-go reference: %.0f records/s, %.2f MiB/s", r.RecordsPerSecond, float64(r.LogicalBytes)/(1<<20)/r.ElapsedSeconds)
}
