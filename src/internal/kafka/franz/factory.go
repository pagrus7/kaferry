package franz

import (
	"context"
	"log/slog"
	"slices"
	"time"

	"github.com/pagrus7/kaferry/src/internal/config"
	core "github.com/pagrus7/kaferry/src/internal/copy"
	"github.com/pagrus7/kaferry/src/internal/kafka"
	"github.com/pagrus7/kaferry/src/internal/kafka/commitmeta"
	"github.com/pagrus7/kaferry/src/internal/plan"
	"github.com/twmb/franz-go/pkg/kgo"
)

type Factory struct {
	codec       commitmeta.Codec
	clients     Clients
	lookups     kafka.OffsetLookupFactory
	positioning kafka.PositionerFactory
	clock       core.Clock
	log         *slog.Logger
}

func NewFactory(codec commitmeta.Codec, clients Clients, positioning kafka.PositionerFactory, clock core.Clock, log *slog.Logger, lookups kafka.OffsetLookupFactory) *Factory {
	return &Factory{lookups: lookups, codec: codec, clients: clients, positioning: positioning, clock: clock, log: log}
}

// Validate checks both endpoints before the engine opens Kafka or file handles.
func (f *Factory) Validate(p plan.Plan, limits config.Worker) error {
	for _, endpoint := range []plan.Endpoint{p.Source, p.Destination} {
		if endpoint.Kind != plan.KindTopic {
			continue
		}
		s, err := parseSettings(endpoint.Properties)
		if err != nil {
			return err
		}
		// Topic-dependent producer limits are checked when opening its sink.
		if !s.explicitMessageBytes {
			s.messageBytes = 1000000000
		}
		if _, err = s.bounded(limits); err != nil {
			return err
		}
		if _, err = s.commonOptions(); err != nil {
			return err
		}
	}
	return nil
}
func (f *Factory) Open(ctx context.Context, endpoint plan.Endpoint) (kafka.Connection, error) {
	connection, err := f.open(ctx, endpoint)
	if err != nil {
		return nil, err
	}
	return connection, nil
}

func (f *Factory) OpenInspection(ctx context.Context, endpoint plan.Endpoint) (kafka.InspectionConnection, error) {
	connection, err := f.open(ctx, endpoint)
	if err != nil {
		return nil, err
	}
	return connection, nil
}

func (f *Factory) open(ctx context.Context, endpoint plan.Endpoint) (*connection, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s, err := parseSettings(endpoint.Properties)
	if err != nil {
		return nil, err
	}
	options, err := s.commonOptions()
	if err != nil {
		return nil, err
	}
	clientCtx, cancel := context.WithCancel(context.Background())
	client, err := f.clients.Metadata(append(options, kgo.WithContext(clientCtx))...)
	if err != nil {
		cancel()
		return nil, conflict("invalid Kafka connection configuration")
	}
	return &connection{factory: f, endpoint: endpoint, settings: s, inspector: &Inspector{codec: f.codec, client: client, topic: endpoint.Name, log: f.log}, cancel: cancel}, nil
}

type connection struct {
	factory   *Factory
	endpoint  plan.Endpoint
	settings  settings
	inspector *Inspector
	cancel    context.CancelFunc
}

func (c *connection) Partitions(ctx context.Context) ([]int32, error) {
	return c.partitions(ctx, true)
}

func (c *connection) DestinationPartitions(ctx context.Context) (int, error) {
	parts, err := c.partitions(ctx, false)
	return len(parts), err
}

func (c *connection) partitions(ctx context.Context, source bool) ([]int32, error) {
	if err := c.inspector.refresh(ctx, source); err != nil {
		return nil, err
	}
	parts := slices.Clone(c.inspector.parts)
	if len(parts) == 0 {
		return nil, conflict("topic metadata contains no partitions")
	}
	slices.Sort(parts)
	for i, id := range parts {
		if int64(id) != int64(i) {
			return nil, conflict("topic metadata contains invalid partition IDs")
		}
	}
	return parts, nil
}

func (c *connection) ValidatePartitions(ctx context.Context, ids []int32) error {
	count, err := c.DestinationPartitions(ctx)
	if err != nil {
		return err
	}
	if err := plan.CheckPartitions(ids, count); err != nil {
		return &kafka.Conflict{Err: err}
	}
	return nil
}

func (c *connection) CheckMembers(ctx context.Context, group, protocol string) error {
	return c.inspector.CheckMembers(ctx, group, protocol)
}
func (c *connection) Close(context.Context) error { c.cancel(); c.inspector.client.Close(); return nil }

func (c *connection) Source(query context.Context, p plan.Plan, fp string, limits config.Worker, routing kafka.PartitionValidator) (core.Source, core.ProgressStore, error) {
	if err := query.Err(); err != nil {
		return nil, nil, err
	}
	if c.inspector.clusterID == "" {
		if err := c.inspector.Refresh(query); err != nil {
			return nil, nil, err
		}
	}
	if _, err := p.Partitions.Select(c.inspector.parts); err != nil {
		return nil, nil, &kafka.Conflict{Err: err}
	}
	connectionSettings, err := c.settings.bounded(limits)
	if err != nil {
		return nil, nil, err
	}
	options, err := connectionSettings.commonOptions()
	if err != nil {
		return nil, nil, err
	}
	clientCtx, clientCancel := context.WithCancel(context.Background())
	bridgeCtx, bridgeCancel := context.WithCancel(context.Background())
	bridge := newRebalanceBridge(p.Source.Name)
	options = append(options, connectionSettings.consumerOptions()...)
	options = append(options, bridge.options(bridgeCtx)...)
	clientID := "kaferry-" + p.Group
	if connectionSettings.clientID != "" {
		clientID += "-" + connectionSettings.clientID
	}
	options = append(options, kgo.WithContext(clientCtx), kgo.ClientID(clientID), kgo.ConsumerGroup(p.Group), kgo.DisableAutoCommit(), kgo.ConsumeResetOffset(kgo.NoResetOffset()), kgo.FetchIsolationLevel(kgo.ReadCommitted()), kgo.FetchMaxWait(500*time.Millisecond), kgo.KeepControlRecords(), kgo.BlockRebalanceOnPoll(), kgo.Balancers(sourceBalancer(p, fp)))
	client, err := c.factory.clients.Consumer(options...)
	if err != nil {
		bridgeCancel()
		clientCancel()
		return nil, nil, conflict("invalid Kafka consumer configuration")
	}
	store := &Committer{codec: c.factory.codec, client: client, topic: p.Source.Name, group: p.Group, topicID: c.inspector.topicID, metadata: make(map[int32]kafka.Progress)}
	source := &Source{routing: routing, client: client, lookup: c.factory.lookups.New(c.inspector, c.inspector), inspector: c.inspector, positioning: c.factory.positioning, store: store, bridge: bridge, plan: p, fingerprint: fp, topicID: topicID(c.inspector.topicID), clusterID: c.inspector.clusterID, originalTopicID: c.inspector.topicID, bridgeCancel: bridgeCancel, clientCancel: clientCancel, partitions: make(map[int32]*sourcePartition), log: c.factory.log}
	source.buffer = inputBuffer{
		maxRecords: min(64, limits.RecordCap, limits.PartitionRecordCap),
		target:     min(1<<20, limits.ByteCap, limits.PartitionByteCap, connectionSettings.fetchBytes, connectionSettings.partitionBytes, connectionSettings.fetchQueueBytes),
	}
	source.gaps = &fetchGap{client: c.inspector.client, topic: p.Source.Name, topicID: source.topicID}
	return source, store, nil
}
func (c *connection) Sink(query context.Context, limits config.Worker) (core.Sink, error) {
	if err := query.Err(); err != nil {
		return nil, err
	}
	configuration := c.inspector.Config(query)
	if err := query.Err(); err != nil {
		return nil, err
	}
	connectionSettings, err := c.settings.withTopicLimit(configuration).bounded(limits)
	if err != nil {
		return nil, err
	}
	options, err := connectionSettings.commonOptions()
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	options = append(options, connectionSettings.producerOptions()...)
	if c.endpoint.PreservesPartitions() {
		options = append(options, kgo.RecordPartitioner(kgo.ManualPartitioner()))
	}
	client, err := c.factory.clients.Producer(append(options, kgo.WithContext(ctx))...)
	if err != nil {
		cancel()
		return nil, conflict("invalid Kafka producer configuration")
	}
	return &Sink{preserve: c.endpoint.PreservesPartitions(), client: client, topic: c.endpoint.Name, settings: connectionSettings, configuration: configuration, inspector: c.inspector, clock: c.factory.clock, log: c.factory.log, reports: make(chan core.Delivery, limits.RecordCap+int(connectionSettings.queueRecords)+1), cancel: cancel, partitionCount: len(c.inspector.parts), lastMetadata: c.factory.clock.Now()}, nil
}
