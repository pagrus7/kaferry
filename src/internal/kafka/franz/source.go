package franz

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	core "github.com/pagrus7/kaferry/src/internal/copy"
	"github.com/pagrus7/kaferry/src/internal/kafka"
	"github.com/pagrus7/kaferry/src/internal/plan"
	"github.com/twmb/franz-go/pkg/kgo"
)

type sourceMetadata interface {
	kafka.OffsetReader
	kafka.TimeReader
	Saved(context.Context, plan.Plan, string) (map[int32]kafka.SavedProgress, error)
}
type sourcePartition struct {
	position  int64
	paused    bool
	stopped   bool
	held      []bufferedRecord
	retention *kafka.RetentionCheck
}

type Source struct {
	buffer                             inputBuffer
	client                             ConsumerClient
	routing                            kafka.PartitionValidator
	inspector                          sourceMetadata
	lookup                             kafka.OffsetLookup
	positioning                        kafka.PositionerFactory
	store                              *Committer
	bridge                             *rebalanceBridge
	pump                               *fetchPump
	plan                               plan.Plan
	fingerprint, topicID               string
	clusterID                          string
	originalTopicID                    [16]byte
	cancel, bridgeCancel, clientCancel context.CancelFunc
	life                               core.Lifecycle
	observer                           core.Observer
	partitions                         map[int32]*sourcePartition
	readyEOF                           []core.Cursor
	gaps                               gapReader
	lastGap                            int32
	lastTip                            time.Time
	err                                error
	retrying                           bool
	assigned                           bool
	log                                *slog.Logger
}

func (s *Source) Start(ctx context.Context, life core.Lifecycle, observer core.Observer) error {
	if s.pump != nil {
		return fmt.Errorf("source already started")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.life = life
	s.observer = observer
	s.client.AddConsumeTopics(s.plan.Source.Name)
	pumpCtx, cancel := context.WithCancel(context.Background())
	s.cancel = cancel
	s.pump = newFetchPump(s.client)
	go s.pump.run(pumpCtx)
	return nil
}
func (s *Source) Poll(ctx context.Context, timeout time.Duration) (core.Event, error) {
	if s.err != nil {
		return core.Event{}, s.err
	}
	if s.pump == nil {
		return core.Event{}, fmt.Errorf("source is not started")
	}
	event, err := s.poll(ctx, timeout)
	if err != nil {
		s.err = err
	}
	return event, err
}
func (s *Source) poll(ctx context.Context, timeout time.Duration) (core.Event, error) {
	if err := s.checkTips(ctx); err != nil {
		return core.Event{}, err
	}
	for len(s.readyEOF) > 0 {
		cursor := s.readyEOF[0]
		s.readyEOF = s.readyEOF[1:]
		if p := s.partitions[cursor.Partition]; p != nil && !p.paused && p.position == cursor.Position {
			return core.Event{EOF: &cursor}, nil
		}
	}
	select {
	case event := <-s.bridge.events:
		return core.Event{}, s.lifecycle(ctx, event)
	default:
	}
	if record := s.buffer.take(); record != nil {
		return s.deliver(record)
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	limit := s.buffer.request()
	var request chan int
	if limit > 0 {
		request = s.pump.request
	}
	for {
		select {
		case request <- limit:
			request = nil
		case event := <-s.bridge.events:
			return core.Event{}, s.lifecycle(ctx, event)
		case fetched := <-s.pump.fetched:
			return s.acceptFetch(fetched)
		case <-timer.C:
			return core.Event{}, s.checkTips(ctx)
		case <-ctx.Done():
			return core.Event{}, ctx.Err()
		}
	}
}
func (s *Source) acceptFetch(fetched fetchResult) (core.Event, error) {
	defer close(fetched.done)
	if fetched.err != nil {
		if !s.transient(fetched.err) {
			return core.Event{}, fetched.err
		}
	} else {
		s.retrying = false
	}
	s.bufferRecords(fetched.records)
	if record := s.buffer.take(); record != nil {
		return s.deliver(record)
	}
	return core.Event{}, nil
}

func (s *Source) deliver(r *kgo.Record) (core.Event, error) {
	p := s.partitions[r.Partition]
	if p == nil || r.Offset < p.position {
		return core.Event{}, nil
	}
	p.position = r.Offset + 1
	cursor := core.Cursor{Partition: r.Partition, Position: r.Offset}
	if r.Attrs.IsControl() {
		cursor.Position++
		return core.Event{EOF: &cursor}, nil
	}
	record := core.Record{Key: r.Key, Value: r.Value, TimestampType: "unknown", Source: &core.Provenance{Cluster: s.clusterID, TopicID: s.originalTopicID, Topic: r.Topic, Partition: r.Partition, Offset: r.Offset}}
	if kind := r.Attrs.TimestampType(); kind >= 0 && r.Timestamp.UnixMilli() != -1 {
		ms := r.Timestamp.UnixMilli()
		record.TimestampMS = &ms
		record.TimestampType = "create_time"
		if kind == 1 {
			record.TimestampType = "log_append_time"
		}
	}
	for _, h := range r.Headers {
		record.Headers = append(record.Headers, core.Header{Name: h.Key, Value: h.Value})
	}
	s.checkRetention(r.Partition, record.TimestampMS)
	return core.Event{Input: &core.Input{Cursor: cursor, Next: r.Offset + 1, Record: record}}, nil
}
func (s *Source) checkRetention(id int32, stamp *int64) {
	p := s.partitions[id]
	check := p.retention
	if check == nil {
		return
	}
	p.retention = nil
	if stamp != nil && *stamp > check.Lower {
		s.log.Warn("requested time may precede retained data", "partition", id, "log_start", check.Low, "requested_timestamp", check.Lower, "first_timestamp", *stamp)
	}
}
func (s *Source) Pause(id int32, paused bool) error {
	s.buffer.pause(s.partitions[id], paused)
	parts := map[string][]int32{s.plan.Source.Name: {id}}
	if paused {
		s.client.PauseFetchPartitions(parts)
	} else {
		s.client.ResumeFetchPartitions(parts)
	}
	return nil
}
func (s *Source) StopPartition(id int32) error {
	p := s.partitions[id]
	p.stopped = true
	s.buffer.discard(p)
	return s.Pause(id, true)
}
func (s *Source) transient(err error) bool {
	if !errors.Is(transientFailure(err), core.ErrRecoverable) {
		return false
	}
	if !s.assigned && connectionFailed(err) && !kgo.IsRetryableBrokerErr(err) {
		return false // Joining the group for the first time: report a wrong address promptly.
	}
	if !s.retrying {
		s.log.Warn("source unavailable; Kafka client will retry")
	}
	s.retrying = true
	return true
}
func (s *Source) Close() error {
	if s.cancel != nil {
		s.cancel()
	}
	if s.bridgeCancel != nil {
		s.bridgeCancel()
	}
	force := time.AfterFunc(6*time.Second, s.clientCancel)
	defer force.Stop()
	if s.pump != nil {
		<-s.pump.done
	}
	s.client.AllowRebalance()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := s.client.LeaveGroupContext(ctx)
	s.clientCancel()
	s.client.CloseAllowingRebalance()
	s.log.Info("Kafka input buffer",
		"peak_records", s.buffer.peakRecords, "peak_estimated_bytes", s.buffer.peakBytes, "peak_overshoot_bytes", max(0, s.buffer.peakBytes-s.buffer.target))
	return err
}
