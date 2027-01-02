package copy

import "fmt"

type entry struct {
	next      int64
	bytes     int64
	resolved  bool
	submitted bool
	position  int64
}
type partitionProgress struct {
	generation uint64
	sequence   uint64
	committed  int64
	entries    []entry
	bytes      int64
}
type Tracker struct {
	records    int
	bytes      int64
	partitions map[int32]*partitionProgress
	generation uint64
}

func NewTracker() *Tracker { return &Tracker{partitions: make(map[int32]*partitionProgress)} }
func (t *Tracker) Assign(cursor Cursor) {
	t.Revoke(cursor.Partition)
	t.generation++
	t.partitions[cursor.Partition] = &partitionProgress{generation: t.generation, committed: cursor.Position}
}
func (t *Tracker) Revoke(partition int32) {
	if p := t.partitions[partition]; p != nil {
		t.records -= len(p.entries)
		t.bytes -= p.bytes
		delete(t.partitions, partition)
	}
}

func (t *Tracker) Observe(cursor Cursor, next, bytes int64) (Token, error) {
	return t.observe(cursor, next, bytes, false)
}

func (t *Tracker) Advance(cursor Cursor) error {
	_, err := t.observe(cursor, cursor.Position, 0, true)
	return err
}
func (t *Tracker) observe(cursor Cursor, next, bytes int64, resolved bool) (Token, error) {
	p := t.partitions[cursor.Partition]
	previous := p.committed
	if n := len(p.entries); n > 0 {
		previous = p.entries[n-1].next
	}
	if cursor.Position < previous || next < cursor.Position {
		return Token{}, fmt.Errorf("source cursor moved backwards")
	}
	if bytes == 0 && resolved && next == previous {
		return Token{}, nil
	}
	p.sequence++
	token := Token{cursor.Partition, p.generation, p.sequence}
	e := entry{next: next, bytes: bytes, resolved: resolved, position: cursor.Position}
	p.entries = append(p.entries, e)
	p.bytes += bytes
	t.records++
	t.bytes += bytes
	return token, nil
}

// Entries are consecutive sequences; commits remove only a prefix. The latest
// sequence and retained length locate a token without a second index.
func (t *Tracker) entry(token Token) *entry {
	p := t.partitions[token.Partition]
	if p == nil || p.generation != token.Generation || token.Sequence > p.sequence {
		return nil
	}
	distance := p.sequence - token.Sequence
	if distance >= uint64(len(p.entries)) {
		return nil
	}
	return &p.entries[len(p.entries)-1-int(distance)]
}
func (t *Tracker) Submitted(token Token) {
	if e := t.entry(token); e != nil {
		e.submitted = true
	}
}
func (t *Tracker) InFlight() bool {
	for _, p := range t.partitions {
		for _, e := range p.entries {
			if e.submitted && !e.resolved {
				return true
			}
		}
	}
	return false
}
func (t *Tracker) PositionOf(token Token) int64 {
	return t.entry(token).position
}
func (t *Tracker) Settle(token Token, success bool) bool {
	e := t.entry(token)
	if e == nil {
		return false
	}
	e.submitted = false
	if success {
		e.resolved = true
	}
	return true
}
func (t *Tracker) Confirmed(partition int32) Cursor {
	p := t.partitions[partition]
	position := p.committed
	for _, e := range p.entries {
		if !e.resolved {
			break
		}
		position = e.next
	}
	return Cursor{Partition: partition, Position: position}
}
func (t *Tracker) Saved(partition int32) int64 {
	return t.partitions[partition].committed
}
func (t *Tracker) HasProgress(partition int32) bool {
	p := t.partitions[partition]
	return p != nil && t.Confirmed(partition).Position > p.committed
}
func (t *Tracker) Committed(cursor Cursor) {
	p := t.partitions[cursor.Partition]
	n := 0
	for _, e := range p.entries {
		if !e.resolved || e.next > cursor.Position {
			break
		}
		p.bytes -= e.bytes
		t.bytes -= e.bytes
		n++
	}
	t.records -= n
	p.entries = p.entries[n:]
	p.committed = cursor.Position
}
func (t *Tracker) Work(partition int32) (int, int64) {
	p := t.partitions[partition]
	return len(p.entries), p.bytes
}
func (t *Tracker) Total() (int, int64) {
	return t.records, t.bytes
}
func (t *Tracker) Resolved(partition int32) bool {
	p := t.partitions[partition]
	for _, e := range p.entries {
		if !e.resolved {
			return false
		}
	}
	return true
}
