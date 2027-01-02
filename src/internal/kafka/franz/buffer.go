package franz

import (
	"slices"

	"github.com/twmb/franz-go/pkg/kgo"
)

// inputBuffer belongs to the source event loop. A single outstanding poll
// reserves the free slots until its records have been assigned.
type inputBuffer struct {
	maxRecords, records, peakRecords   int
	target, bytes, peakBytes, estimate int64
	ready                              []*sourcePartition
	turn                               int
}

func (b *inputBuffer) request() int {
	if b.records >= b.maxRecords || b.bytes >= b.target {
		return 0
	}
	if b.estimate == 0 {
		return 1
	}
	return min(b.maxRecords-b.records, int(max(1, (b.target-b.bytes)/b.estimate)))
}

type bufferedRecord struct {
	record *kgo.Record
	size   int64
}

func (s *Source) bufferRecords(records []*kgo.Record) {
	b := &s.buffer
	var largest int64
	for _, r := range records {
		p := s.partitions[r.Partition]
		if p == nil || p.stopped {
			continue
		}
		size := int64(len(r.Key) + len(r.Value) + len(r.Topic) + len(s.clusterID) + 104)
		for _, h := range r.Headers {
			size += int64(len(h.Key) + len(h.Value) + 24)
		}
		largest = max(largest, size)
		if len(p.held) == 0 && !p.paused {
			b.ready = append(b.ready, p)
		}
		p.held = append(p.held, bufferedRecord{r, size})
		b.records++
		b.bytes += size
	}
	if largest > 0 {
		b.estimate = largest
	}
	b.peakRecords = max(b.peakRecords, b.records)
	b.peakBytes = max(b.peakBytes, b.bytes)
}

func (b *inputBuffer) remove(i int) {
	b.ready = slices.Delete(b.ready, i, i+1)
	if i < b.turn {
		b.turn--
	}
	if b.turn == len(b.ready) {
		b.turn = 0
	}
}

func (b *inputBuffer) take() *kgo.Record {
	if len(b.ready) == 0 {
		return nil
	}
	p := b.ready[b.turn]
	item := p.held[0]
	p.held[0] = bufferedRecord{}
	p.held = p.held[1:]
	b.records--
	b.bytes -= item.size
	if len(p.held) == 0 {
		p.held = nil
		b.remove(b.turn)
	} else {
		b.turn = (b.turn + 1) % len(b.ready)
	}
	return item.record
}

func (b *inputBuffer) pause(p *sourcePartition, paused bool) {
	if p.paused == paused {
		return
	}
	p.paused = paused
	if len(p.held) == 0 {
		return
	}
	if paused {
		b.remove(slices.Index(b.ready, p))
	} else {
		b.ready = append(b.ready, p)
	}
}

func (b *inputBuffer) discard(p *sourcePartition) {
	if p == nil {
		return
	}
	b.pause(p, true)
	for _, item := range p.held {
		b.bytes -= item.size
	}
	b.records -= len(p.held)
	p.held = nil
}
