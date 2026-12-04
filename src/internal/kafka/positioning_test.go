package kafka

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	core "github.com/pagrus7/kaferry/src/internal/copy"
	"github.com/pagrus7/kaferry/src/internal/plan"
	"github.com/pagrus7/kaferry/src/internal/sql"
	"github.com/stretchr/testify/require"
)

func quietLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }
func TestSavedMixedWindowSurvivesClockAdvanceAndAdoption(t *testing.T) {
	for _, origin := range []string{"saved", "adopted", "fresh"} {
		t.Run(origin, func(t *testing.T) {
			// Given a mixed NOW/literal window whose fresh resolution is now empty.
			hi, lo := int64(7200000), int64(3600000)
			p := &positioner{plan: plan.Plan{Window: plan.WindowSpec{Lower: &plan.Expression{Now: true, AdjustmentMS: -3600000}, Upper: &plan.Expression{LiteralMS: hi}}}, log: quietLogger()}
			saved := map[int32]SavedProgress{}
			var adopted *plan.Window
			window := plan.Window{Lower: &lo, Upper: &hi}
			if origin == "saved" {
				saved[0] = SavedProgress{Position: 42, Progress: Progress{Window: &window}}
			}
			if origin == "adopted" {
				adopted = &window
			}

			// When positioning after both the saved upper bound and its staleness.
			got, _, position, err := p.window(0, saved, adopted, time.UnixMilli(14400000))

			// Then persisted windows remain authoritative; only fresh resolution fails.
			if origin == "fresh" {
				require.Error(t, err, "empty fresh window accepted")

				return
			}
			require.NoError(t, err)
			require.Equal(t, window, got)
			if origin == "saved" {
				require.EqualValues(t, 42, position)
			}
		})
	}
}

type offsetCall struct {
	kind      OffsetKind
	committed bool
}
type offsetsStub struct {
	ctx   context.Context
	calls []offsetCall
}

func (s *offsetsStub) Offsets(ctx context.Context, _ []int32, kind OffsetKind, committed bool) (map[int32]int64, error) {
	s.ctx = ctx
	s.calls = append(s.calls, offsetCall{kind, committed})
	if kind == EarliestOffset {
		return map[int32]int64{0: 3, 2: 1}, nil
	}
	if committed {
		return map[int32]int64{0: 90, 2: 80}, nil
	}
	return map[int32]int64{0: 100, 2: 100}, nil
}

type timesStub struct {
	ctx      context.Context
	requests map[int32]int64
}

func (s *timesStub) OffsetsForTimes(ctx context.Context, requests map[int32]int64) (map[int32]int64, error) {
	s.ctx, s.requests = ctx, requests
	return map[int32]int64{0: 55, 2: -1}, nil
}

func TestPositioningBatchesTimeLookupsAndUsesCommittedEndForNoMatch(t *testing.T) {
	// Given two assigned partitions, with a time match in one and an open transaction in the other.
	offsets, times := &offsetsStub{}, &timesStub{}
	lower := int64(10)
	p := plan.Plan{Window: plan.WindowSpec{Lower: &plan.Expression{LiteralMS: lower}}}
	positioner := NewPositionerFactory(core.RealClock{}, quietLogger(), NewOffsetLookupFactory()).New(offsets, times, p, "fp", "topic-id")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// When resolving both starts through client-neutral mocked ports.
	result, err := positioner.Locate(ctx, []int32{2, 0}, nil)
	// Then the unmatched partition starts at its stable end, and all calls retain the caller context.
	require.NoError(t, err)
	require.Len(t, result.Assignments, 2)
	require.Equal(t, int32(2), result.Assignments[0].Cursor.Partition)
	require.Equal(t, int64(80), result.Assignments[0].Cursor.Position, "no time match uses committed end")
	require.Equal(t, int32(0), result.Assignments[1].Cursor.Partition)
	require.Equal(t, int64(55), result.Assignments[1].Cursor.Position)
	require.Same(t, ctx, offsets.ctx)
	require.Same(t, ctx, times.ctx)
	require.Equal(t, map[int32]int64{0: 10, 2: 10}, times.requests)
	require.Equal(t, []offsetCall{{EarliestOffset, false}, {LatestOffset, false}, {LatestOffset, true}}, offsets.calls)
}

//kaferry:guarantee start
//kaferry:guarantee completion.offset-end
func TestTimestampStartUsesReadableEndBeforeLookup(t *testing.T) {
	for _, tc := range []struct {
		name, options, offsetBound string
		match                      int64
		end                        *int64
	}{
		{name: "bounded no match", match: -1, end: new(int64(100))},
		{name: "bounded match after snapshot", match: 100, end: new(int64(100))},
		{name: "follow no match", options: " WITH (FOLLOW = ON)", match: -1},
		{name: "numeric end becomes readable", offsetBound: " AND RECORD_OFFSET < 101", match: -1, end: new(int64(101))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Given a fresh timestamp-filtered copy and a readable end of 100.
			query := "WITH CONNECTION default AS ('bootstrap.servers'='localhost:9092') " +
				"INSERT INTO TOPIC 'output' SELECT * FROM TOPIC 'input'" + tc.options +
				" WHERE RECORD_TIMESTAMP >= TIMESTAMP '1970-01-01T00:00:01Z'" + tc.offsetBound
			statement, err := sql.NewParser().Parse(query)
			require.NoError(t, err)
			p, err := plan.NewPlanner(nil).Build(statement, nil)
			require.NoError(t, err)
			offsets := &countingOffsets{high: 100, stable: 100}
			times := timeReaderFunc(func(_ context.Context, stamps map[int32]int64) (map[int32]int64, error) {
				require.Equal(t, map[int32]int64{0: 1000}, stamps)
				// A record at 100 becomes readable before the caller receives the lookup result.
				offsets.high, offsets.stable = 101, 101
				return map[int32]int64{0: tc.match}, nil
			})
			positioner := NewPositionerFactory(core.RealClock{}, quietLogger(), NewOffsetLookupFactory()).New(offsets, times, p, "fp", "id")

			// When Kaferry locates the assignment.
			located, err := positioner.Locate(t.Context(), []int32{0}, nil)

			// Then LATEST ends at the snapshot, while FOLLOW and the numeric range can read offset 100.
			require.NoError(t, err)
			require.Len(t, located.Assignments, 1)
			cursor := located.Assignments[0].Cursor
			require.EqualValues(t, 100, cursor.Position)
			require.Equal(t, tc.end, cursor.End)
		})
	}
}

type timeReaderFunc func(context.Context, map[int32]int64) (map[int32]int64, error)

func (f timeReaderFunc) OffsetsForTimes(ctx context.Context, stamps map[int32]int64) (map[int32]int64, error) {
	return f(ctx, stamps)
}

func TestReusedPositionerDoesNotRepeatAnEarlierEndLookup(t *testing.T) {
	// Given a positioner that started one assignment at its stable end.
	offsets := &offsetsStub{}
	p := NewPositionerFactory(core.RealClock{}, quietLogger(), NewOffsetLookupFactory()).New(offsets, &timesStub{}, plan.Plan{Start: "LATEST"}, "fp", "topic-id")
	if _, err := p.Locate(t.Context(), []int32{0}, nil); err != nil {
		t.Fatal(err)
	}
	// When the next assignment resumes a different partition from its saved offset.
	result, err := p.Locate(t.Context(), []int32{2}, map[int32]SavedProgress{2: {Position: 9}})
	// Then the old end lookup cannot replace the new partition's saved position.
	if err != nil || len(result.Assignments) != 1 || result.Assignments[0].Cursor.Position != 9 || len(offsets.calls) != 5 {
		t.Fatal("previous assignment affected resumed position", result, offsets.calls, err)
	}
}

type offsetReaderFunc func(context.Context, []int32, OffsetKind, bool) (map[int32]int64, error)

func (f offsetReaderFunc) Offsets(ctx context.Context, ids []int32, kind OffsetKind, committed bool) (map[int32]int64, error) {
	return f(ctx, ids, kind, committed)
}

func TestPositioningRejectsIncompleteOrInvalidOffsetResults(t *testing.T) {
	for _, stage := range []string{"earliest", "latest", "stable"} {
		for _, value := range []int64{-1, -2} {
			t.Run(stage+map[int64]string{-1: "-missing", -2: "-negative"}[value], func(t *testing.T) {
				invalidPositioningOffset(t, stage, value)
			})
		}
	}
}

func TestPositioningRestoresCapturedEndAndTerminalStops(t *testing.T) {
	for _, reason := range []string{"timestamp", "tip", "worker_record_cap"} {
		t.Run(reason, func(t *testing.T) {
			// Given saved progress with a captured end smaller than the current source end.
			p := plan.Plan{Window: plan.WindowSpec{Upper: &plan.Expression{LiteralMS: 1000}}}
			pos := NewPositionerFactory(core.RealClock{}, quietLogger(), NewOffsetLookupFactory()).New(&offsetsStub{}, &timesStub{}, p, "fp", "topic-id")
			position := int64(42)
			if reason == "tip" {
				position = 60
			}
			saved := map[int32]SavedProgress{0: {Position: position, Progress: Progress{End: new(int64(60)), Stop: &core.Stop{Reason: reason, At: position}}}}
			// When reassigned, then keep the boundary and only clear an invocation record stop.
			result, err := pos.Locate(t.Context(), []int32{0}, saved)
			require.NoError(t, err)
			require.Equal(t, int64(60), *result.Assignments[0].Cursor.End)
			if reason == "worker_record_cap" {
				require.Nil(t, result.Assignments[0].Cursor.Stop)
			} else {
				require.Equal(t, saved[0].Stop, result.Assignments[0].Cursor.Stop)
			}
		})
	}
	for _, end := range []int64{2, 101} {
		// Given a captured end outside current retained positions, when restoring, then fail closed.
		p := plan.Plan{Window: plan.WindowSpec{Upper: &plan.Expression{LiteralMS: 1000}}}
		pos := NewPositionerFactory(core.RealClock{}, quietLogger(), NewOffsetLookupFactory()).New(&offsetsStub{}, &timesStub{}, p, "fp", "topic-id")
		_, err := pos.Locate(t.Context(), []int32{0}, map[int32]SavedProgress{0: {Position: 2, Progress: Progress{End: &end}}})
		require.ErrorContains(t, err, "captured end")
	}
}

func invalidPositioningOffset(t *testing.T, stage string, value int64) {
	// Given a broker adapter that omits an offset or returns a sentinel as a real position.
	reader := offsetReaderFunc(func(_ context.Context, _ []int32, kind OffsetKind, committed bool) (map[int32]int64, error) {
		current := "latest"
		if kind == EarliestOffset {
			current = "earliest"
		}
		if committed {
			current = "stable"
		}
		if current == stage {
			if value == -1 {
				return nil, nil
			}
			return map[int32]int64{0: value}, nil
		}
		return map[int32]int64{0: 0}, nil
	})
	p := NewPositionerFactory(core.RealClock{}, quietLogger(), NewOffsetLookupFactory()).New(reader, &timesStub{}, plan.Plan{Start: "LATEST"}, "fp", "topic-id")
	// When resolving the assignment, then it fails instead of silently starting at offset zero.
	if _, err := p.Locate(t.Context(), []int32{0}, nil); err == nil {
		t.Fatal("invalid offset result accepted")
	}
}
