// Package copy runs delivery and progress logic through source and sink ports.
package copy

import (
	"errors"
	"fmt"
	"github.com/pagrus7/kaferry/src/internal/plan"
)

type Header struct {
	Name  string
	Value []byte
}
type Provenance struct {
	Cluster   string
	TopicID   [16]byte
	Topic     string
	Partition int32
	Offset    int64
}
type Record struct {
	Key           []byte
	Value         []byte
	Headers       []Header
	TimestampMS   *int64
	TimestampType string
	Source        *Provenance
}

func (r Record) Size() int64 {
	n := int64(len(r.Key) + len(r.Value) + 64)
	for _, h := range r.Headers {
		n += int64(len(h.Name) + len(h.Value) + 24)
	}
	if r.Source != nil {
		n += int64(len(r.Source.Cluster) + len(r.Source.Topic) + 40)
	}
	return n
}

// Stop reasons are used in Kafka commit metadata, archive replay checkpoints,
// the status JSON stop.reason field, and the reason attribute of kaferry.partitions.stopped.
const (
	StopTip             = "tip"
	StopTimestamp       = "timestamp"
	StopWorkerRecordCap = "worker_record_cap"
	StopEOF             = "eof"
)

// Stop records the source position where a partition reached its stopping rule.
type Stop struct {
	Reason string `json:"reason"`
	At     int64  `json:"at"`
}

// Cursor is a source's next position, independent of original record provenance.
// Kafka uses one cursor per partition; archive replay uses virtual partition zero.
type Cursor struct {
	Partition int32
	Position  int64
	Stop      *Stop
	End       *int64
}

// Input spans Cursor.Position through Next (exclusive), including source gaps.
type Input struct {
	Cursor Cursor
	Next   int64
	Record Record
}

type Assignment struct {
	Cursor Cursor
	Window plan.Window
}

// Event may carry input, a source position without a payload, both, or neither.
// Kafka EOF can report control-record progress or a tip; archive EOF marks the
// end of selected input.
type Event struct {
	Input *Input
	EOF   *Cursor
}
type Token struct {
	Partition  int32
	Generation uint64
	Sequence   uint64
}
type Delivery struct {
	Token Token
	Err   error
	Fatal bool
}

// RecordError is safe to skip: the failed input is identified and was not sent.
type RecordError struct {
	Class string
	Err   error
}

func (e *RecordError) Error() string { return e.Err.Error() }
func (e *RecordError) Unwrap() error { return e.Err }

// ErrRecoverable marks transient errors that callers may retry or replay.
var ErrRecoverable = errors.New("recoverable operation")

func MarkRecoverable(err error) error { return fmt.Errorf("%w: %w", ErrRecoverable, err) }

// Exit carries a classified CLI outcome, including an unassigned timeout (3).
// Unclassified conflicts use 2 before intake and 1 after intake.
type Exit struct {
	Err  error
	Code int
}

func (e *Exit) Error() string { return e.Err.Error() }
func (e *Exit) Unwrap() error { return e.Err }
func (e *Exit) ExitCode() int { return e.Code }

var ErrBusy = errors.New("destination queue is full")
