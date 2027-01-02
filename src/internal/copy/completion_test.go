package copy

import (
	"testing"

	"github.com/stretchr/testify/require"
)

//kaferry:guarantee completion.offset-end
func TestFixedEndWaitsForAcknowledgementAcrossGap(t *testing.T) {
	// Given a fixed end and an outstanding write below it.
	r, _, sink, store, _ := fixture(t)
	require.NoError(t, r.Assign([]Assignment{{Cursor: Cursor{End: new(int64(3))}}}))
	require.NoError(t, r.input(t.Context(), incoming(0, 0, 1)))
	// When a later record proves the gap reaches the saved end, progress still waits for acknowledgement.
	require.NoError(t, r.input(t.Context(), incoming(0, 5, 1)))
	require.NoError(t, r.advance(t.Context()))
	require.NoError(t, r.commit(r.ids()))
	require.Empty(t, store.saves)
	require.False(t, r.readyToExit())
	// Then the confirmed position and stop are saved at the original end.
	sink.reports <- Delivery{Token: sink.writes[0]}
	require.NoError(t, r.advance(t.Context()))
	require.NoError(t, r.commit(r.ids()))
	require.True(t, r.readyToExit())
	require.Equal(t, [][]Cursor{{{Position: 3, End: new(int64(3)), Stop: &Stop{Reason: "tip", At: 3}}}}, store.saves)
}

//kaferry:guarantee completion.offset-end
func TestKafkaEOFAloneReachesFixedEnd(t *testing.T) {
	// Given an active partition with a fixed end and room for more work.
	r, source, _, store, _ := fixture(t)
	r.plan.Source.Kind = "TOPIC"
	require.NoError(t, r.Assign([]Assignment{{Cursor: Cursor{End: new(int64(3))}}}))
	source.events = []Event{{EOF: &Cursor{Position: 3}}}
	// When the only evidence of the end is an EOF across a gap.
	done, err := r.step(t.Context())
	require.NoError(t, err)
	require.False(t, done)
	// Then the next step saves the stop and exits without another event.
	done, err = r.step(t.Context())
	require.NoError(t, err)
	require.True(t, done)
	require.Equal(t, [][]Cursor{{{Position: 3, End: new(int64(3)), Stop: &Stop{Reason: StopTip, At: 3}}}}, store.saves)
}

func TestOnlyCompletedPartitionReleasesBufferedInput(t *testing.T) {
	// Given two active partitions with room for one record each.
	r, source, sink, _, _ := fixture(t)
	r.limits.PartitionRecordCap = 1
	require.NoError(t, r.Assign([]Assignment{{Cursor: Cursor{End: new(int64(1))}}, {Cursor: Cursor{Partition: 1}}}))
	// When one reaches its end while the other is at capacity, only the first stops.
	for _, id := range []int32{0, 1} {
		require.NoError(t, r.input(t.Context(), incoming(id, 0, 1)))
	}
	require.NoError(t, r.advance(t.Context()))
	require.NoError(t, r.pause())
	require.True(t, source.paused[1])
	require.Equal(t, []int32{0}, source.stopped)
	// Then saving lets the other partition resume without stopping the first again.
	sink.reports <- Delivery{Token: sink.writes[1]}
	require.NoError(t, r.advance(t.Context()))
	require.NoError(t, r.commit(r.ids()))
	require.NoError(t, r.pause())
	require.False(t, source.paused[1])
	require.Equal(t, []int32{0}, source.stopped)
}
