package kafka

import (
	"context"
	"log/slog"
	"slices"
	"time"

	copy "github.com/pagrus7/kaferry/src/internal/copy"
	"github.com/pagrus7/kaferry/src/internal/plan"
)

// positioner resolves one assignment, batching broker requests by offset kind.
type positioner struct {
	lookup      OffsetLookup
	plan        plan.Plan
	fingerprint string
	topicID     string
	clock       copy.Clock
	log         *slog.Logger
	low, high   map[int32]int64
	lookups     map[int32]int64
	ends        []int32
}

type Positioning struct {
	Assignments []copy.Assignment
	Progress    map[int32]Progress
	Retention   map[int32]RetentionCheck
	LogStart    map[int32]int64
	LogEnd      map[int32]int64
}
type AssignmentPositioner interface {
	Locate(context.Context, []int32, map[int32]SavedProgress) (Positioning, error)
}
type PositionerFactory interface {
	New(OffsetReader, TimeReader, plan.Plan, string, string) AssignmentPositioner
}
type positionerFactory struct {
	clock   copy.Clock
	log     *slog.Logger
	lookups OffsetLookupFactory
}

func NewPositionerFactory(clock copy.Clock, logger *slog.Logger, lookups OffsetLookupFactory) PositionerFactory {
	return &positionerFactory{clock: clock, log: logger, lookups: lookups}
}
func (f *positionerFactory) New(offsets OffsetReader, times TimeReader, p plan.Plan, fingerprint, topicID string) AssignmentPositioner {
	return &positioner{lookup: f.lookups.New(offsets, times), plan: p, fingerprint: fingerprint, topicID: topicID, clock: f.clock, log: f.log}
}

func (p *positioner) Locate(ctx context.Context, parts []int32, saved map[int32]SavedProgress) (Positioning, error) {
	p.ends = nil
	if len(parts) == 0 {
		return Positioning{}, nil
	}
	ids := slices.Clone(parts)
	if err := p.watermarks(ctx, ids); err != nil {
		return Positioning{}, err
	}
	now, adopted := p.clock.Now(), adoptedWindow(saved)
	assignments := make([]copy.Assignment, len(parts))
	progress := make(map[int32]Progress, len(parts))
	p.lookups = make(map[int32]int64)
	for n, part := range parts {
		assignment, stored, err := p.positionAssignment(part, saved, adopted, now)
		if err != nil {
			return Positioning{}, err
		}
		progress[part], assignments[n] = stored, assignment

	}
	if err := p.resolveTimes(ctx, assignments); err != nil {
		return Positioning{}, err
	}
	readable, err := p.resolveEnds(ctx, assignments)
	if err != nil {
		return Positioning{}, err
	}
	if err := p.resolveOffsetRanges(ctx, assignments, saved, readable); err != nil {
		return Positioning{}, err
	}
	retention := make(map[int32]RetentionCheck)
	for _, assignment := range assignments {
		id := assignment.Cursor.Partition
		if p.low[id] > 0 && assignment.Cursor.Position == p.low[id] && assignment.Window.Lower != nil {
			retention[id] = RetentionCheck{Low: p.low[id], Lower: *assignment.Window.Lower}
		}
	}
	return Positioning{Assignments: assignments, Progress: progress, Retention: retention, LogStart: p.low, LogEnd: p.high}, nil
}

func (p *positioner) positionAssignment(part int32, saved map[int32]SavedProgress, adopted *plan.Window, now time.Time) (copy.Assignment, Progress, error) {
	window, stored, position, err := p.window(part, saved, adopted, now)
	if err != nil {
		return copy.Assignment{}, Progress{}, err
	}
	position, err = p.start(part, position, window, len(saved) > 0)
	if err != nil {
		return copy.Assignment{}, Progress{}, err
	}
	if err := p.validateCapturedEnd(part, stored, window, position); err != nil {
		return copy.Assignment{}, Progress{}, err
	}
	cursor := copy.Cursor{Partition: part, Position: position, End: stored.End}
	if (window.Upper != nil || stored.End != nil) && stored.Stop != nil && stored.Stop.Reason != copy.StopWorkerRecordCap {
		cursor.Stop = stored.Stop
	}
	return copy.Assignment{Cursor: cursor, Window: window}, stored, nil
}

func (p *positioner) validateCapturedEnd(part int32, stored Progress, window plan.Window, position int64) error {
	if stored.End != nil && (*stored.End > p.high[part] || position > *stored.End) {
		return conflict("partition %d captured end is outside retained positions", part)
	}
	if stored.End != nil && window.Upper == nil {
		r := p.plan.OffsetRange(part)
		if r == nil || !r.HasEnd() {
			return conflict("captured end requires completion criteria")
		}
	}
	return nil
}

func (p *positioner) watermarks(ctx context.Context, ids []int32) error {
	var err error
	p.low, err = p.lookup.Earliest(ctx, ids)
	if err != nil {
		return err
	}
	p.high, err = p.lookup.ReplicatedEnd(ctx, ids)
	if err != nil {
		return err
	}
	return nil
}

func adoptedWindow(saved map[int32]SavedProgress) *plan.Window {
	var window *plan.Window
	var lowest int32
	first := true
	for id, progress := range saved {
		if first || id < lowest {
			lowest, window, first = id, progress.Window, false
		}
	}
	return window
}

func (p *positioner) window(id int32, saved map[int32]SavedProgress, adopted *plan.Window, now time.Time) (plan.Window, Progress, int64, error) {
	var window plan.Window
	progress := Progress{Fingerprint: p.fingerprint, TopicID: p.topicID}
	position, origin := int64(-1), "resolved"
	if stored, ok := saved[id]; ok {
		position, progress, origin = stored.Position, stored.Progress, "saved"
		if progress.Window != nil {
			window = *progress.Window
		}
	} else if adopted != nil && p.plan.Window.Relative() {
		window, origin = *adopted, "adopted"
	}
	if progress.Window == nil && origin != "adopted" {
		var err error
		window, err = p.plan.Window.Resolve(now)
		if err != nil {
			return window, progress, position, conflict("invalid resolved time window: %v", err)
		}
		if err := p.plan.ValidateWindow(window); err != nil {
			return window, progress, position, conflict("invalid time window: %v", err)
		}
	}

	if p.plan.Window.Relative() {
		progress.Window = &window
		p.log.Info("partition window positioned", "partition", id, "origin", origin, "window", window)
	}
	return window, progress, position, nil
}

func (p *positioner) start(id int32, position int64, window plan.Window, hasSaved bool) (int64, error) {
	if position > p.high[id] {
		return 0, conflict("partition %d committed offset %d exceeds log end %d", id, position, p.high[id])
	}
	if position >= 0 {
		if position < p.low[id] {
			p.log.Warn("expired source position", "partition", id, "saved", position, "log_start", p.low[id], "offset_gap", p.low[id]-position)
			return p.low[id], nil
		}
		return position, nil
	}
	switch {
	case window.Lower != nil && *window.Lower > 0:
		p.lookups[id] = *window.Lower
	case window.Lower != nil || window.Upper != nil || hasSaved || p.plan.Start == "EARLIEST":
		// Negative timestamps are reserved offset specs in Kafka.
		if window.Lower == nil && window.Upper == nil && hasSaved {
			p.log.Info("new partition starts at earliest retained offset", "partition", id)
		}
		return p.low[id], nil
	default:
		p.ends = append(p.ends, id)
	}
	return position, nil
}

func (p *positioner) resolveTimes(ctx context.Context, assignments []copy.Assignment) error {
	if len(p.lookups) == 0 {
		return nil
	}
	queries := make([]TimestampOffsetQuery, 0, len(p.lookups))
	for id, stamp := range p.lookups {
		queries = append(queries, TimestampOffsetQuery{Partition: id, TimestampMS: stamp})
	}
	matches, err := p.lookup.AtOrAfterTimestamp(ctx, queries)
	if err != nil {
		return err
	}
	found := make(map[int32]TimestampOffsetMatch, len(matches))
	for _, m := range matches {
		found[m.Partition] = m
	}
	for n, assignment := range assignments {
		id := assignment.Cursor.Partition
		if _, queried := p.lookups[id]; !queried {
			continue
		}
		offset := found[id]
		if !offset.Found {
			p.ends = append(p.ends, id) // No match starts at the read-committed end.
			continue
		}
		assignments[n].Cursor.Position = offset.Offset
	}
	return nil
}

func (p *positioner) resolveEnds(ctx context.Context, assignments []copy.Assignment) (map[int32]int64, error) {
	if len(p.ends) == 0 {
		return map[int32]int64{}, nil
	}
	stable, err := p.lookup.ReadableEnd(ctx, p.ends)
	if err != nil {
		return nil, err
	}
	for n, assignment := range assignments {
		if assignment.Cursor.Position < 0 {
			assignments[n].Cursor.Position = stable[assignment.Cursor.Partition]
		}
	}
	return stable, nil
}
