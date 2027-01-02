package copy

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// confirmingFixture runs a following copy whose writes are confirmed at once and
// interrupts it after the given time.
func confirmingFixture(t *testing.T, runFor time.Duration) (*Runner, *testSource, *testStore, *testClock, context.Context) {
	t.Helper()
	r, source, sink, store, clock := fixture(t)
	r.plan.Source.Kind = "TOPIC"
	source.assignments = []Assignment{{Cursor: Cursor{Partition: 0}}, {Cursor: Cursor{Partition: 1}}}
	sink.submit = func(_ Record, token Token) error {
		sink.reports <- Delivery{Token: token}
		return nil
	}
	r.flow.lastCommit = clock.Now()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	deadline := clock.Now().Add(runFor)
	clock.tick = func() {
		if !clock.Now().Before(deadline) {
			cancel()
		}
	}
	return r, source, store, clock, ctx
}

//kaferry:guarantee errors
func TestPeriodicSaveRetriesRecoverableFailureWithoutStoppingTheCopy(t *testing.T) {
	unavailable := MarkRecoverable(errors.New("coordinator unavailable"))
	for _, tc := range []struct {
		name    string
		request bool
		saved   int64 // Partition 1 after the failed attempt.
	}{
		{"whole request", true, 0},
		{"one partition", false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Given a record on each partition and a first periodic save that fails for partition 0.
			r, source, store, _, ctx := confirmingFixture(t, 5*time.Second)
			var logs bytes.Buffer
			r.log = slog.New(slog.NewTextHandler(&logs, nil))
			first, other, next := incoming(0, 0, 1), incoming(1, 0, 1), incoming(0, 1, 1)
			source.events = []Event{{Input: &first}, {Input: &other}}
			attempts := 0
			r.store = saveFunc(func(ctx context.Context, cursors []Cursor) (map[int32]error, error) {
				attempts++
				results, err := store.Save(ctx, cursors)
				if attempts > 1 {
					// Then failed progress stays unsaved while the successful partition is recorded.
					if attempts == 2 {
						require.Zero(t, r.tracker.Saved(0))
						require.Equal(t, tc.saved, r.tracker.Saved(1))
					}
					return results, err
				}
				source.events = []Event{{Input: &next}}
				if tc.request {
					return nil, unavailable
				}
				results[0] = unavailable
				return results, err
			})
			// When copying continues through the next save.
			err := r.Run(ctx)
			// Then the copy survives, copies the next record and saves everything on the next attempt.
			require.NoError(t, err)
			require.Equal(t, uint64(3), r.confirmed)
			require.Equal(t, int64(2), r.tracker.Saved(0))
			require.Equal(t, int64(1), r.tracker.Saved(1))
			require.Equal(t, 2, attempts)
			require.Contains(t, logs.String(), "progress not saved")
		})
	}
}

//kaferry:guarantee caps
func TestFailingSavesPauseIntakeAtTheCapWithoutSpinning(t *testing.T) {
	// Given a two-record cap, more input, and saves that take four seconds to fail.
	r, source, _, clock, ctx := confirmingFixture(t, 20*time.Second)
	r.limits.RecordCap = 2
	for n := range int64(4) {
		in := incoming(0, n, 1)
		source.events = append(source.events, Event{Input: &in})
	}
	var ended []time.Time
	r.store = saveFunc(func(_ context.Context, cursors []Cursor) (map[int32]error, error) {
		// Then unsaved work never exceeds the cap or the confirmed output.
		require.LessOrEqual(t, cursors[0].Position, int64(2))
		if len(ended) > 0 && ctx.Err() == nil { // The save before exit does not wait.
			require.GreaterOrEqual(t, clock.Now().Sub(ended[len(ended)-1]), time.Second)
		}
		clock.now = clock.now.Add(4 * time.Second)
		ended = append(ended, clock.Now())
		return nil, MarkRecoverable(errors.New("coordinator unavailable"))
	})
	// When the outage outlasts the run, then intake stays paused and the last save fails the exit.
	err := r.Run(ctx)
	require.ErrorIs(t, err, ErrRecoverable)
	require.Equal(t, 1, exitCode(err))
	require.Equal(t, uint64(2), r.submitted)
	require.Equal(t, 2, r.flow.peakRecords)
	require.Zero(t, r.tracker.Saved(0))
	require.Greater(t, len(ended), 2)
}

//kaferry:guarantee errors exit
func TestBoundedCopyDoesNotCompleteWhenItsEndCannotBeSaved(t *testing.T) {
	// Given a bounded copy whose final save fails recoverably.
	r, _, _, _, ctx := confirmingFixture(t, time.Minute)
	in, end := incoming(0, 0, 1), int64(1)
	r.source.(*testSource).assignments = []Assignment{{Cursor: Cursor{Partition: 0, End: &end}}}
	r.source.(*testSource).events = []Event{{Input: &in}}
	r.store = &requestStore{err: MarkRecoverable(errors.New("coordinator unavailable")), request: true}
	// When every record is confirmed, then the run fails instead of reporting completion.
	err := r.Run(ctx)
	require.ErrorIs(t, err, ErrRecoverable)
	require.Equal(t, 1, exitCode(err))
	require.Equal(t, uint64(1), r.confirmed)
	require.Zero(t, r.tracker.Saved(0))
}

//kaferry:guarantee caps
func TestPartialSaveResumesOnlyThePartitionWithRoom(t *testing.T) {
	// Given two partitions at their cap and an outstanding delivery on partition 0.
	r, source, sink, store, clock := fixture(t)
	r.limits.PartitionRecordCap = 2
	r.flow.lastCommit = clock.Now()
	require.NoError(t, r.Assign([]Assignment{{Cursor: Cursor{Partition: 0}}, {Cursor: Cursor{Partition: 1}}}))
	require.NoError(t, r.pause())
	for _, id := range []int32{0, 1} {
		for pos := range int64(2) {
			require.NoError(t, r.input(t.Context(), incoming(id, pos, 1)))
			if id != 0 || pos == 0 {
				sink.reports <- Delivery{Token: sink.writes[len(sink.writes)-1]}
			}
		}
	}
	require.NoError(t, r.advance(t.Context()))
	require.NoError(t, r.pause())
	require.True(t, source.paused[0])
	require.True(t, source.paused[1])

	// When only partition 1 saves, then only it can take more work.
	store.fail = map[int32]error{0: MarkRecoverable(errors.New("retry"))}
	require.NoError(t, r.checkpoint(t.Context()))
	require.NoError(t, r.pause())
	require.True(t, source.paused[0])
	require.False(t, source.paused[1])
	require.False(t, r.shouldCommit())
	clock.Sleep(time.Second)
	require.True(t, r.shouldCommit())
	count, size := r.tracker.Total()
	require.Equal(t, 2, count)
	require.Equal(t, 2*incoming(0, 0, 1).Record.Size(), size)

	// When ownership changes, then the late delivery cannot settle the replay.
	require.NoError(t, r.Revoke([]int32{0}, false))
	require.NoError(t, r.Assign([]Assignment{{Cursor: Cursor{Partition: 0}}}))
	first := incoming(0, 0, 1)
	require.NoError(t, r.input(t.Context(), first))
	sink.reports <- Delivery{Token: sink.writes[4]}
	replay := incoming(0, 1, 2)
	require.NoError(t, r.input(t.Context(), replay))
	sink.reports <- Delivery{Token: sink.writes[1]}
	require.NoError(t, r.advance(t.Context()))
	require.Equal(t, int64(1), r.tracker.Confirmed(0).Position)
	count, size = r.tracker.Total()
	require.Equal(t, 2, count)
	require.Equal(t, first.Record.Size()+replay.Record.Size(), size)
}
