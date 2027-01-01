package franz

import (
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pagrus7/kaferry/src/internal/config"
	core "github.com/pagrus7/kaferry/src/internal/copy"
	"github.com/pagrus7/kaferry/src/internal/kafka"
	"github.com/pagrus7/kaferry/src/internal/kafka/commitmeta"
	"github.com/pagrus7/kaferry/src/internal/plan"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"
	"go.uber.org/goleak"
)

func componentFactory() *Factory {
	return NewFactory(commitmeta.NewCodec(), NewClients(), kafka.NewPositionerFactory(core.RealClock{}, quietLogger(), kafka.NewOffsetLookupFactory()), core.RealClock{}, quietLogger(), kafka.NewOffsetLookupFactory())
}
func componentPlan(t *testing.T, cluster *kfake.Cluster) plan.Plan {
	return testPlan(t, map[string]string{"bootstrap.servers": strings.Join(cluster.ListenAddrs(), ",")})
}
func componentConnection(t *testing.T, p plan.Plan) (*Factory, kafka.Connection) {
	t.Helper()
	factory := componentFactory()
	connection, err := factory.Open(t.Context(), p.Source)
	require.NoError(t, err)
	t.Cleanup(func() { _ = connection.Close(context.Background()) })
	if _, err := connection.Describe(t.Context(), false); err != nil {
		t.Fatal(err)
	}
	return factory, connection
}
func componentClient(t *testing.T, cluster *kfake.Cluster, options ...kgo.Opt) *kgo.Client {
	t.Helper()
	client, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(cluster.ListenAddrs()...)}, options...)...)
	require.NoError(t, err)
	t.Cleanup(client.CloseAllowingRebalance)
	return client
}
func componentContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestSourceReportsNativeGroupSessionNegotiationEOF(t *testing.T) {
	// Given the production source and a broker that closes every new connection during
	// negotiation once the client has discovered it, as with a wrong security setting.
	cluster := kfake.MustCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "input", "output"), kfake.MaxVersions(kversion.V4_4_0()))
	defer cluster.Close()
	p := componentPlan(t, cluster)
	_, connection := componentConnection(t, p)
	input, _, err := connection.Source(t.Context(), p, "fp", config.Defaults("").Worker, nil)
	require.NoError(t, err)
	defer input.Close()
	var discovered atomic.Bool
	cluster.ControlKey(int16(kmsg.Metadata), func(kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		discovered.Store(true)
		return nil, nil, false
	})
	cluster.ControlKey(int16(kmsg.ApiVersions), func(kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		if !discovered.Load() {
			return nil, nil, false
		}
		return nil, io.EOF, true
	})
	// When joining the group cannot negotiate a connection, poll through the real SDK's group error injection.
	ctx := componentContext(t)
	require.NoError(t, input.Start(ctx, &lifecycleMock{}, &saveObserver{}))
	for err == nil && ctx.Err() == nil {
		_, err = input.Poll(ctx, 20*time.Millisecond)
	}
	// Then the source preserves the native session wrapper, EOF type and fatal classification.
	var session *kgo.ErrGroupSession
	var negotiation *kgo.ErrFirstReadEOF
	require.ErrorAs(t, err, &session)
	require.ErrorAs(t, err, &negotiation)
	require.ErrorIs(t, err, io.EOF)
	require.NotErrorIs(t, err, core.ErrRecoverable)
}

func TestConsumerConstructionDoesNotJoinBeforeStartAndCanClose(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	// Given a real group client configured before the destination is opened.
	cluster := kfake.MustCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "input", "output"))
	defer cluster.Close()
	var joins atomic.Int64
	cluster.ControlKey(int16(kmsg.JoinGroup), func(kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		joins.Add(1)
		return nil, nil, false
	})
	p := componentPlan(t, cluster)
	factory := componentFactory()
	connection, err := factory.Open(t.Context(), p.Source)
	require.NoError(t, err)
	defer connection.Close(context.Background())
	input, _, err := connection.Source(t.Context(), p, "fp", config.Defaults("").Worker, nil)
	require.NoError(t, err)
	source := input.(*Source)
	require.NotEqual(t, "", source.topicID, "source constructed without topic identity")
	client := source.client.(protocolClient)
	closed := false
	defer func() {
		if !closed {
			_ = source.Close()
		}
	}()
	// Then the protected options are explicit and no subscription starts during construction.
	if !client.OptValue(kgo.DisableAutoCommit).(bool) || client.OptValue(kgo.FetchIsolationLevel) != int8(1) || !reflect.DeepEqual(client.OptValue(kgo.ConsumeResetOffset), kgo.NoResetOffset()) || client.OptValue(kgo.OnPartitionsLost) == nil || len(client.GetConsumeTopics()) != 0 {
		t.Fatal("unsafe consumer defaults")
	}
	balancers := client.OptValue(kgo.Balancers).([]kgo.GroupBalancer)
	if len(balancers) != 1 || balancers[0].ProtocolName() != "cooperative-sticky" {
		t.Fatal("unexpected group balancer", balancers)
	}
	// When output setup fails and cleanup runs before Start, then no group join or pump is needed.
	done := make(chan error, 1)
	go func() { done <- source.Close() }()
	select {
	case err := <-done:
		closed = true
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("close-before-start blocked")
	}
	require.Zero(t, joins.Load(), "consumer joined before the output was ready")
}

//kaferry:guarantee start
func TestCorePositioningPrecedesClientOffsetAdjustment(t *testing.T) {
	// Given timestamped records and no saved group offset, including on a v10-capable broker.
	cluster := kfake.MustCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "input", "output"))
	defer cluster.Close()
	producer := componentClient(t, cluster)
	stamp := time.Now().Add(-time.Hour).Truncate(time.Millisecond)
	for n := range 5 {
		require.NoError(t, producer.ProduceSync(componentContext(t), &kgo.Record{Topic: "input", Value: []byte(fmt.Sprint(n)), Timestamp: stamp.Add(time.Duration(n) * time.Millisecond)}).FirstErr())
	}
	p := componentPlan(t, cluster)
	p.Start = ""
	p.Window.Lower = &plan.Expression{LiteralMS: stamp.Add(2 * time.Millisecond).UnixMilli()}
	_, connection := componentConnection(t, p)
	input, _, err := connection.Source(t.Context(), p, "fp", config.Defaults("").Worker, nil)
	require.NoError(t, err)
	defer input.Close()
	life := &lifecycleMock{}
	observer := &saveObserver{}
	if err = input.Start(context.Background(), life, observer); err != nil {
		t.Fatal(err)
	}
	ctx := componentContext(t)
	var first *core.Input
	// When the core resolves the assignment before the client's adjust hook runs.
	for first == nil && ctx.Err() == nil {
		event, checkErr := input.Poll(context.Background(), 20*time.Millisecond)
		require.NoError(t, checkErr)
		first = event.Input
	}
	// Then both the first delivered record and the member's saved initial position are two.
	if first == nil || first.Cursor.Position != 2 || string(first.Record.Value) != "2" || len(life.assignments) != 1 || life.assignments[0].Cursor.Position != 2 {
		t.Fatal("client fetched before core positioning", first, life)
	}
	saved, err := kadm.NewClient(producer).FetchOffsetsForTopics(ctx, p.Group, "input")
	if err != nil || saved["input"][0].At != 2 {
		t.Fatal("initial member commit lost", saved, err)
	}
	if len(observer.saves) != 1 || observer.saves[0].Outcome != "success" {
		t.Fatal("initial save was not observed", observer.saves)
	}
	text := saved["input"][0].Metadata
	progress, err := kafka.DecodeProgress(commitmeta.NewCodec(), &text, input.(*Source).topicID)
	require.NoError(t, err, "wire metadata changed")
	require.Equal(t, "fp", progress.Fingerprint)
}

//kaferry:guarantee fidelity
func TestProductionAdaptersPreserveRawRecordsAndZeroNegativeTimestamps(t *testing.T) {
	t.Parallel()
	// Given raw records with duplicate and arbitrary byte header names.
	cluster := kfake.MustCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "input", "output"))
	defer cluster.Close()
	producer := componentClient(t, cluster)
	want := []*kgo.Record{{Topic: "input", Key: nil, Value: nil, Timestamp: time.UnixMilli(0), Headers: []kgo.RecordHeader{{Key: "a\x00b", Value: []byte{}}, {Key: string([]byte{255}), Value: nil}}}, {Topic: "input", Key: []byte{}, Value: []byte{}, Timestamp: time.UnixMilli(-2), Headers: []kgo.RecordHeader{{Key: "dup", Value: nil}, {Key: "dup", Value: []byte{}}}}}
	for _, record := range want {
		require.NoError(t, producer.ProduceSync(componentContext(t), record).FirstErr())
	}
	p := componentPlan(t, cluster)
	p.Start = ""
	p.Window.Upper = &plan.Expression{LiteralMS: time.Now().Add(-time.Minute).UnixMilli()}
	factory, sourceConnection := componentConnection(t, p)
	destination, err := factory.Open(t.Context(), p.Destination)
	require.NoError(t, err)
	defer destination.Close(context.Background())
	if _, err = destination.Describe(t.Context(), false); err != nil {
		t.Fatal(err)
	}
	limits := config.Defaults("").Worker
	source, store, err := sourceConnection.Source(t.Context(), p, "fp", limits, nil)
	require.NoError(t, err)
	defer source.Close()
	sink, err := destination.Sink(t.Context(), limits)
	require.NoError(t, err)
	defer sink.Close()
	// When the actual Source/Committer/Sink run through the shared copy engine.
	runner := core.NewRunner(source, sink, store, core.RealClock{}, quietLogger(), p, componentRunnerSettings(limits), core.NewTracker(), core.NoopStopObserver{}, nil)
	require.NoError(t, runner.Run(componentContext(t)))
	reader := componentClient(t, cluster, kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{"output": {0: kgo.NewOffset().AtStart()}}))
	ctx := componentContext(t)
	var got []*kgo.Record
	for len(got) < len(want) && ctx.Err() == nil {
		fetch := reader.PollRecords(ctx, len(want)-len(got))
		require.NoError(t, fetch.Err())
		got = append(got, fetch.Records()...)
	}
	// Then nil/empty bytes, duplicate/raw header names, and timestamps survive unchanged.
	require.Len(t, got, len(want), "missing copied records")
	for n, record := range got {
		require.Equal(t, want[n].Key, record.Key, "record %d key", n)
		require.Equal(t, want[n].Value, record.Value, "record %d value", n)
		require.Equal(t, want[n].Headers, record.Headers, "record %d headers", n)
		require.Equal(t, want[n].Timestamp.UnixMilli(), record.Timestamp.UnixMilli(), "record %d timestamp", n)
	}
}

type saveObserver struct{ saves []core.SaveResult }

func (*saveObserver) Publish(core.Snapshot)          {}
func (o *saveObserver) Saved(result core.SaveResult) { o.saves = append(o.saves, result) }

func TestKafkaSinkPreservesPartitionsUsingTheRealProducer(t *testing.T) {
	// Given a three-partition destination and records replayed through a virtual partition-zero cursor.
	cluster := kfake.MustCluster(kfake.NumBrokers(1), kfake.SeedTopics(3, "input", "output"))
	defer cluster.Close()
	p := componentPlan(t, cluster)
	p.Destination.Partitioning = plan.Preserve
	connection, err := componentFactory().Open(t.Context(), p.Destination)
	require.NoError(t, err)
	defer connection.Close(context.Background())
	require.NoError(t, connection.ValidatePartitions(t.Context(), []int32{0, 2}))
	require.ErrorContains(t, connection.ValidatePartitions(t.Context(), []int32{3}), "original partition 3")
	output, err := connection.Sink(t.Context(), config.Defaults("").Worker)
	require.NoError(t, err)
	defer output.Close()
	actual := output.(*Sink).client.(protocolClient).OptValue(kgo.RecordPartitioner).(kgo.Partitioner).ForTopic("output")
	require.True(t, actual.RequiresConsistency(&kgo.Record{}), "leaderless partitions must not renumber the layout")
	// When submitting null, empty and binary keys, then all retain the original partition 2.
	for _, key := range [][]byte{nil, {}, {0, 255}} {
		require.NoError(t, output.Submit(context.Background(), core.Record{Source: &core.Provenance{Partition: 2}, Key: key}, core.Token{Partition: 0}))
		require.NoError(t, receiveDelivery(t, output).Err)
	}
	// When the layout changes after preflight, then the manual partitioner fails rather than remapping.
	require.NoError(t, output.Submit(context.Background(), core.Record{Source: &core.Provenance{Partition: 8}}, core.Token{}))
	require.Error(t, receiveDelivery(t, output).Err)
	consumer := componentClient(t, cluster, kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{"output": {2: kgo.NewOffset().AtStart()}}))
	for _, key := range [][]byte{nil, {}, {0, 255}} {
		fetched := consumer.PollRecords(componentContext(t), 1)
		require.NoError(t, fetched.Err())
		records := fetched.Records()
		require.Len(t, records, 1)
		require.EqualValues(t, 2, records[0].Partition)
		require.Equal(t, key, records[0].Key)
	}
}

//kaferry:guarantee output.routing
func TestExplicitKeyRoutingMatchesKafkaHashVectors(t *testing.T) {
	// Given Kafka's reference Murmur2 vectors mapped to five partitions.
	cluster := kfake.MustCluster(kfake.NumBrokers(1), kfake.SeedTopics(5, "input", "output"))
	defer cluster.Close()
	p := componentPlan(t, cluster)
	p.Destination.Partitioning = plan.Key
	connection, err := componentFactory().Open(t.Context(), p.Destination)
	require.NoError(t, err)
	defer connection.Close(context.Background())
	output, err := connection.Sink(t.Context(), config.Defaults("").Worker)
	require.NoError(t, err)
	defer output.Close()
	// Expected values use Kafka UtilsTest.testMurmur2 hashes, masked positive then modulo 5.
	expected := map[string]int32{"21": 0, "foobar": 1, "abc": 2}
	for range 2 {
		for _, key := range []string{"21", "foobar", "abc"} {
			// When source partition 4 differs from every expected destination, then KEY ignores that source placement.
			require.NoError(t, output.Submit(context.Background(), core.Record{Source: &core.Provenance{Partition: 4}, Key: []byte(key)}, core.Token{}))
			require.NoError(t, receiveDelivery(t, output).Err)
		}
	}
	reader := componentClient(t, cluster, kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{"output": {0: kgo.NewOffset().AtStart(), 1: kgo.NewOffset().AtStart(), 2: kgo.NewOffset().AtStart()}}))
	ctx := componentContext(t)
	seen := map[string]int{}
	for count := 0; count < 6; {
		fetched := reader.PollRecords(ctx, 6-count)
		require.NoError(t, fetched.Err())
		require.NoError(t, ctx.Err())
		for _, record := range fetched.Records() {
			// Then the real producer sends repeated keys to their independently fixed destinations.
			want, known := expected[string(record.Key)]
			require.True(t, known)
			require.Equal(t, want, record.Partition)
			seen[string(record.Key)]++
			count++
		}
	}
	require.Equal(t, map[string]int{"21": 2, "foobar": 2, "abc": 2}, seen)
}

type rejectingConsumerClients struct {
	Clients
	client *kgo.Client
}

func (c *rejectingConsumerClients) Consumer(options ...kgo.Opt) (ConsumerClient, error) {
	var err error
	c.client, err = kgo.NewClient(options...)
	if err != nil {
		return nil, err
	}
	return nil, errors.New("injected consumer failure")
}

func TestConsumerConstructionFailureCancelsClientAndBridge(t *testing.T) {
	// Given a valid source whose consumer constructor fails after options are assembled.
	cluster := kfake.MustCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "input", "output"))
	t.Cleanup(cluster.Close)
	p := componentPlan(t, cluster)
	factory, connection := componentConnection(t, p)
	rejecting := &rejectingConsumerClients{Clients: NewClients()}
	factory.clients = rejecting

	// When source construction fails, then both the client and callback bridge are cancelled.
	_, _, err := connection.Source(t.Context(), p, "fp", config.Defaults("").Worker, nil)
	if rejecting.client != nil {
		t.Cleanup(rejecting.client.CloseAllowingRebalance)
	}
	require.ErrorContains(t, err, "invalid Kafka consumer configuration")
	require.NotNil(t, rejecting.client)
	clientCtx := rejecting.client.OptValue(kgo.WithContext).(context.Context)
	require.ErrorIs(t, clientCtx.Err(), context.Canceled)
	assigned := rejecting.client.OptValue(kgo.OnPartitionsAssigned).(func(context.Context, *kgo.Client, map[string][]int32))
	done := make(chan struct{})
	go func() {
		assigned(t.Context(), rejecting.client, map[string][]int32{"input": {0}})
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("failed consumer left its bridge callback blocked")
	}
}

func componentRunnerSettings(limits config.Worker) core.Settings {
	return core.Settings{
		PartitionRecordCap: limits.PartitionRecordCap,
		PartitionByteCap:   limits.PartitionByteCap,
		RecordCap:          limits.RecordCap,
		ByteCap:            limits.ByteCap,
		DeliveryTimeout:    limits.DeliveryTimeout.Duration,
		IdleExit:           limits.IdleExit.Duration,
		ProgressInterval:   limits.ProgressInterval.Duration,
	}
}
