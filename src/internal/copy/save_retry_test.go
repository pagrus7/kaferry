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

//kaferry:guarantee rebalance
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
			r, source, store, clock, ctx := confirmingFixture(t, 5*time.Second)
			var logs bytes.Buffer
			r.log = slog.New(slog.NewTextHandler(&logs, nil))
			first, other, next := incoming(0, 0, 1), incoming(1, 0, 1), incoming(0, 1, 1)
			source.events = []Event{{Input: &first}, {Input: &other}}
			var attempts []time.Time
			r.store = saveFunc(func(ctx context.Context, cursors []Cursor) (map[int32]error, error) {
				attempts = append(attempts, clock.Now())
				results, err := store.Save(ctx, cursors)
				if len(attempts) > 1 {
					// Then failed progress stays unsaved while the successful partition is recorded.
					if len(attempts) == 2 {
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
			// Then the copy survives, copies the next record and saves everything after a delay.
			require.NoError(t, err)
			require.Equal(t, uint64(3), r.confirmed)
			require.Equal(t, int64(2), r.tracker.Saved(0))
			require.Equal(t, int64(1), r.tracker.Saved(1))
			require.Len(t, attempts, 2)
			require.GreaterOrEqual(t, attempts[1].Sub(attempts[0]), time.Second)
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

//kaferry:guarantee exit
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
