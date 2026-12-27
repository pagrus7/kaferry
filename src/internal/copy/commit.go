package copy

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"
)

func (r *Runner) ids() []int32 {
	ids := make([]int32, 0, len(r.partitions))
	for id := range r.partitions {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

const saveRetryDelay = time.Second

// commit saves progress before the worker exits; every failure is returned.
func (r *Runner) commit(ids []int32) error { return r.save(ids, nil) }

// savePeriodically keeps copying after a recoverable failure. The unsaved work
// still counts toward the caps, and the next attempt waits for saveRetryDelay so
// that Poll can handle rebalances between attempts.
func (r *Runner) savePeriodically() error {
	unsaved := 0
	var reason error
	err := r.save(r.ids(), func(_ Cursor, failure error) {
		unsaved++
		reason = failure
	})
	if unsaved > 0 {
		r.flow.retryAt = r.clock.Now().Add(saveRetryDelay)
		r.log.Warn("progress not saved; copying continues and the save will be retried", "partitions", unsaved, "reason", reason.Error())
	}
	return err
}

// save commits confirmed progress. Recoverable failures go to unsaved instead of
// being returned; a nil unsaved returns every failure.
func (r *Runner) save(ids []int32, unsaved func(Cursor, error)) error {
	r.flow.lastCommit = r.clock.Now()
	cursors := r.confirmedCursors(ids)
	if len(cursors) == 0 {
		return nil
	}
	r.stop.Stage("saving progress")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	results, err := SaveProgress(ctx, r.store, cursors, r.observer)
	if err != nil {
		if unsaved == nil || !errors.Is(err, ErrRecoverable) {
			return fmt.Errorf("save progress: %w", err)
		}
		for _, cursor := range cursors {
			unsaved(cursor, err)
		}
		return nil
	}
	var failed error
	for _, cursor := range cursors {
		err, present := results[cursor.Partition]
		if !present {
			err = fmt.Errorf("missing commit result for partition %d", cursor.Partition)
		}
		switch {
		case err == nil:
			r.markCommitted(cursor)
		case unsaved != nil && errors.Is(err, ErrRecoverable):
			unsaved(cursor, err)
		default:
			failed = errors.Join(failed, fmt.Errorf("save progress: %w", err))
		}
	}
	return failed
}

func (r *Runner) markCommitted(cursor Cursor) {
	r.tracker.Committed(cursor)
	if cursor.Stop != nil {
		r.partitions[cursor.Partition].stopSaved = true
	}
	r.log.Debug("progress committed", "partition", cursor.Partition, "position", cursor.Position)
}

func (r *Runner) confirmedCursors(ids []int32) []Cursor {
	var cursors []Cursor
	for _, id := range ids {
		p := r.partitions[id]
		if !r.tracker.HasProgress(id) && (p.stop == nil || p.stopSaved) {
			continue
		}
		cursor := r.tracker.Confirmed(id)
		cursor.End = p.high
		stopped := p.stop != nil && cursor.Position >= p.stop.At
		if stopped {
			cursor.Stop = p.stop
		}
		if r.tracker.HasProgress(id) || stopped && !p.stopSaved {
			cursors = append(cursors, cursor)
		}
	}
	return cursors
}

func (r *Runner) released(cursor Cursor, err error) {
	r.log.Warn("revoked partition released without saving progress; the next owner replays", "partition", cursor.Partition, "saved", r.tracker.Saved(cursor.Partition), "confirmed", cursor.Position, "reason", err.Error())
}
