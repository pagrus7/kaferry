package franz

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestBufferedPartitionsTakeTurnsAndKeepTheirOwnOrder(t *testing.T) {
	// Given a mixed batch on two active partitions.
	s, _ := sourceFixture(t)
	s.partitions[1] = &sourcePartition{}
	done := make(chan struct{})
	s.pump.fetched <- fetchResult{records: []*kgo.Record{
		{Partition: 0, Offset: 1}, {Partition: 0, Offset: 2}, {Partition: 0, Offset: 3},
		{Partition: 1, Offset: 8}, {Partition: 1, Offset: 9},
	}, done: done}
	// When picking the first input, then ownership of the whole batch can be released.
	event, err := s.Poll(t.Context(), time.Second)
	require.NoError(t, err)
	require.Equal(t, int64(1), event.Input.Cursor.Position)
	select {
	case <-done:
	default:
		t.Fatal("waiting for the whole batch to drain before allowing a rebalance")
	}
	// Then both partitions progress in order, even after a pause.
	for i, want := range []int64{8, 2, 3, 9} {
		if i == 1 {
			require.NoError(t, s.Pause(1, true))
		}
		if i == 3 {
			require.NoError(t, s.Pause(1, false))
		}
		e, err := s.Poll(t.Context(), time.Second)
		require.NoError(t, err)
		require.Equal(t, want, e.Input.Cursor.Position)
	}
	require.Zero(t, s.buffer.bytes)
	require.Zero(t, s.buffer.records)
}

func TestPauseKeepsNextReadyPartitionInTurn(t *testing.T) {
	// Given three ready partitions with more input on the first after its turn.
	s, _ := sourceFixture(t)
	s.partitions[1] = &sourcePartition{}
	s.partitions[2] = &sourcePartition{}
	s.bufferRecords([]*kgo.Record{{Partition: 0}, {Partition: 0}, {Partition: 1}, {Partition: 2}})
	require.Equal(t, int32(0), s.buffer.take().Partition)
	// When the first partition pauses, then the next two keep their turns.
	require.NoError(t, s.Pause(0, true))
	require.Equal(t, int32(1), s.buffer.take().Partition)
	require.Equal(t, int32(2), s.buffer.take().Partition)
}

func TestWorkerBufferShrinksRequestsAndReleasesStoppedRecords(t *testing.T) {
	// Given two partitions sharing four slots and a small byte allowance.
	s, _ := sourceFixture(t)
	s.partitions[1] = &sourcePartition{}
	s.buffer = inputBuffer{maxRecords: 4, target: 1024}
	require.Equal(t, 1, s.buffer.request())
	require.NoError(t, s.Pause(0, true))
	s.bufferRecords([]*kgo.Record{{Partition: 0, Value: make([]byte, 256)}})
	require.Equal(t, 1, s.buffer.request())
	// When a larger record arrives, then further reads wait until capacity returns.
	s.bufferRecords([]*kgo.Record{{Partition: 0, Value: make([]byte, 2048)}})
	require.Zero(t, s.buffer.request())
	require.Greater(t, s.buffer.peakBytes, s.buffer.target)
	require.Equal(t, 2, s.buffer.peakRecords)
	require.NoError(t, s.StopPartition(0))
	require.Zero(t, s.buffer.bytes)
	// Then any in-flight tail for the stopped partition is ignored.
	s.bufferRecords([]*kgo.Record{{Partition: 0}, {Partition: 1}})
	require.Equal(t, 3, s.buffer.request())
	require.Equal(t, int32(1), s.buffer.take().Partition)
	require.Zero(t, s.buffer.records)
}

func TestSaturatedBufferStillServicesLoss(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Given a paused partition occupying every slot.
		s, _ := sourceFixture(t)
		s.buffer = inputBuffer{maxRecords: 1, target: 1024}
		require.NoError(t, s.Pause(0, true))
		s.bufferRecords([]*kgo.Record{{Offset: 1}})
		require.Zero(t, s.buffer.request())
		// When ownership is lost, then the old tail is discarded and no poll for zero is issued.
		s.pump.request = make(chan int, 1)
		empty, err := s.Poll(t.Context(), time.Second)
		require.NoError(t, err)
		require.Empty(t, empty)
		require.Empty(t, s.pump.request)
		s.bridge.events = make(chan lifecycleEvent, 1)
		s.bridge.events <- lifecycleEvent{revoke: true, lost: true, ids: []int32{0}, answer: make(chan lifecycleAnswer, 1)}
		event, err := s.Poll(t.Context(), time.Second)
		require.NoError(t, err)
		require.Empty(t, event)
		require.Empty(t, s.pump.request)
		require.Empty(t, s.partitions)
		require.Equal(t, 1, s.buffer.request())
		require.Zero(t, s.buffer.bytes)
	})
}

type recordingPoller struct{ limits []int }

func (*recordingPoller) AllowRebalance() {}
func (p *recordingPoller) PollRecords(_ context.Context, limit int) kgo.Fetches {
	p.limits = append(p.limits, limit)
	partition := kgo.FetchPartition{Partition: 0}
	for n := range limit {
		partition.Records = append(partition.Records, &kgo.Record{Offset: int64(len(p.limits) + n)})
	}
	return kgo.Fetches{{Topics: []kgo.FetchTopic{{Partitions: []kgo.FetchPartition{partition}}}}}
}

func TestPumpRequestsOnlyAvailableCapacity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Given a new source with space for three records.
		s, _ := sourceFixture(t)
		client := &recordingPoller{}
		s.pump = newFetchPump(client)
		s.buffer = inputBuffer{maxRecords: 3, target: 1024}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go s.pump.run(ctx)
		// When polling four records, then the second request fills the buffer.
		for pos := range int64(4) {
			event, err := s.Poll(ctx, time.Second)
			require.NoError(t, err)
			require.NotNil(t, event.Input)
			require.Equal(t, pos+1, event.Input.Cursor.Position)
		}
		synctest.Wait()
		require.Equal(t, []int{1, 3}, client.limits)
		cancel()
		synctest.Wait()
		select {
		case <-s.pump.done:
		default:
			t.Fatal("pump did not stop between requests")
		}
	})
}
