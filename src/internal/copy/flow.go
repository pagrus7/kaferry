package copy

import (
	"context"
	"time"
)

// workCounts is the progress information needed to enforce flow limits.
type workCounts interface {
	Total() (int, int64)
	Work(int32) (int, int64)
}

type deferredInput struct {
	input Input
	eof   *Cursor
}

// flow owns input waiting for admission, including its following EOF. Such input
// has no tracker token yet. Runner owns submissions already admitted to tracking.
type flow struct {
	// When steady, every stop is applied and no partition is at its work cap.
	// Ownership changes, stops and new work at a limit require a fresh scan.
	steady      bool
	deferred    *deferredInput
	peakRecords int
	peakBytes   int64
	lastCommit  time.Time
	retryAt     time.Time // Earliest periodic save after a recoverable failure.
}

func (f *flow) observe(work workCounts) {
	n, b := work.Total()
	f.peakRecords = max(f.peakRecords, n)
	f.peakBytes = max(f.peakBytes, b)
}

func (f *flow) revoke(id int32) {
	if f.deferred != nil && f.deferred.input.Cursor.Partition == id {
		f.deferred = nil
	}
}

func (f *flow) admits(input Input, work workCounts, limits Settings) bool {
	n, b := work.Total()
	if n == 0 {
		return true // One oversized record is admitted alone.
	}
	pn, pb := work.Work(input.Cursor.Partition)
	size := input.Record.Size()
	return n < limits.RecordCap && pn < limits.PartitionRecordCap && size <= limits.ByteCap-b && size <= limits.PartitionByteCap-pb
}

func (f *flow) full(work workCounts, limits Settings) bool {
	n, b := work.Total()
	return n >= limits.RecordCap || b >= limits.ByteCap || f.deferred != nil
}

func partitionFull(work workCounts, id int32, limits Settings) bool {
	n, b := work.Work(id)
	return n >= limits.PartitionRecordCap || b >= limits.PartitionByteCap
}

func (f *flow) commitDue(now time.Time, work workCounts, partitions map[int32]*partition, limits Settings) bool {
	if now.Before(f.retryAt) {
		return false
	}
	if f.deferred != nil || now.Sub(f.lastCommit) >= time.Second {
		return true
	}
	n, b := work.Total()
	if n >= limits.RecordCap || b >= limits.ByteCap {
		return true
	}
	if f.steady {
		return false
	}
	for id := range partitions {
		if partitionFull(work, id, limits) {
			return true
		}
	}
	return false
}

func (r *Runner) shouldCommit() bool {
	return r.flow.commitDue(r.clock.Now(), r.tracker, r.partitions, r.limits)
}

func (r *Runner) pause() error {
	full := r.pending != nil || r.flow.full(r.tracker, r.limits)
	if r.flow.steady && !full {
		return nil
	}
	r.flow.steady = !full
	for id, p := range r.partitions {
		atLimit := partitionFull(r.tracker, id, r.limits)
		paused := full || p.stop != nil || atLimit
		// A stopped partition remains paused until it is revoked. A partition
		// paused at a work limit must be checked again after a save.
		if atLimit {
			r.flow.steady = false
		}
		if err := r.applyPause(id, p, paused); err != nil {
			return err
		}
	}
	return nil
}

func (r *Runner) applyPause(id int32, p *partition, paused bool) error {
	if p.stop != nil && !p.stopSent {
		if err := r.source.StopPartition(id); err != nil {
			return err
		}
		p.stopSent, p.paused = true, true
	} else if paused != p.paused {
		if err := r.source.Pause(id, paused); err != nil {
			return err
		}
		p.paused = paused
	}
	return nil
}

func (r *Runner) admits(input Input) bool {
	return r.flow.admits(input, r.tracker, r.limits)
}

// deferEOF keeps a tip behind the input whose capacity is not yet available.
func (f *flow) deferEOF(cursor Cursor) bool {
	if f.deferred == nil || f.deferred.input.Cursor.Partition != cursor.Partition {
		return false
	}
	f.deferred.eof = &cursor
	return true
}

// takeDeferred releases input and its EOF together, only when the input fits.
func (f *flow) takeDeferred(work workCounts, limits Settings) *deferredInput {
	if f.deferred == nil || !f.admits(f.deferred.input, work, limits) {
		return nil
	}
	event := f.deferred
	f.deferred = nil
	return event
}

func (r *Runner) admitDeferred(ctx context.Context) error {
	event := r.flow.takeDeferred(r.tracker, r.limits)
	if event == nil {
		return nil
	}
	if err := r.input(ctx, event.input); err != nil {
		return err
	}
	if event.eof != nil {
		return r.eof(*event.eof)
	}
	return nil
}
