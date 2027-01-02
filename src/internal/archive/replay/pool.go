package replay

import (
	"errors"
	"fmt"
	"io"

	"github.com/pagrus7/kaferry/src/internal/archive/avro"
)

type Limits struct {
	OpenFiles, Blocks int
	RawBytes          int64
}

// CacheLimits lets small blocks share the raw space of eight maximum-sized
// blocks. An explicit block count replaces both automatic limits.
func CacheLimits(openFiles int, blocks *int, frameBytes int64) Limits {
	if blocks != nil {
		return Limits{OpenFiles: openFiles, Blocks: *blocks}
	}
	return Limits{OpenFiles: openFiles, Blocks: 32, RawBytes: 8 * frameBytes}
}

type handleEntry struct {
	handle  Handle
	touched uint64
}
type blockKey struct {
	file     File
	position int64
}
type blockEntry struct {
	block   *avro.Block
	index   int64
	record  avro.Record
	touched uint64
}

// Pool bounds open files and resident decoded blocks independently.
type Pool struct {
	opener   Opener
	limits   Limits
	handles  map[File]handleEntry
	blocks   map[blockKey]*blockEntry
	rawBytes int64
	sequence uint64
	failed   error
	closed   bool
}

func NewPool(opener Opener, limits Limits) (*Pool, error) {
	if limits.OpenFiles == 0 {
		limits.OpenFiles = 32
	}
	if limits.Blocks == 0 {
		limits.Blocks = 8
	}
	if limits.OpenFiles < 1 || limits.Blocks < 1 {
		return nil, errors.New("replay file and block budgets must be positive")
	}
	return &Pool{opener: opener, limits: limits, handles: make(map[File]handleEntry), blocks: make(map[blockKey]*blockEntry)}, nil
}

func (p *Pool) Read(file File, pos Position) (record avro.Record, next Position, result error) {
	if p.failed != nil {
		return record, next, p.failed
	}
	if p.closed {
		return record, next, errors.New("archive replay pool is closed")
	}
	defer func() { result = p.readResult(file, pos, result) }()
	if pos.Record < 0 {
		return record, next, errors.New("negative archive record cursor")
	}
	p.sequence++
	key := blockKey{file: file, position: pos.Block}
	entry := p.blocks[key]
	if entry == nil || pos.Record < entry.index-1 {
		var err error
		entry, err = p.load(key)
		if err != nil {
			return record, next, err
		}
	}
	entry.touched = p.sequence
	if pos.Record >= entry.block.Count {
		return record, next, errors.New("archive cursor exceeds block record count")
	}
	for entry.index <= pos.Record {
		var err error
		entry.record, err = entry.block.Next()
		if err != nil {
			return record, next, err
		}
		entry.index++
	}
	record = entry.record
	if record.Offset < pos.Previous {
		return record, next, errors.New("source offset decreased within archive file")
	}
	next = Position{Block: entry.block.Start, Record: pos.Record + 1, Previous: record.Offset}
	if next.Record == entry.block.Count {
		next.Block, next.Record = entry.block.End, 0
	}
	return record, next, nil
}

func (p *Pool) readResult(file File, pos Position, result error) error {

	if result != nil {
		if errors.Is(result, io.EOF) {
			result = io.ErrUnexpectedEOF
		}
		result = fmt.Errorf("read archive file %s at block byte %d, record %d: %w", file.name(), pos.Block, pos.Record, result)
		p.failed = result
	}
	return result
}

func (p *Pool) remove(key blockKey) {
	p.rawBytes -= p.blocks[key].block.RawBytes
	delete(p.blocks, key)
}

// reserve makes space before allocating a decoded block. Explicit block
// counts have no additional byte limit.
func (p *Pool) reserve(size int64) {
	for len(p.blocks) >= p.limits.Blocks || (len(p.blocks) > 0 && p.limits.RawBytes > 0 && p.rawBytes+size > p.limits.RawBytes) {
		var oldest blockKey
		var age = ^uint64(0)
		for key, entry := range p.blocks {
			if entry.touched < age {
				oldest, age = key, entry.touched
			}
		}
		p.remove(oldest)
	}
}

func (p *Pool) load(key blockKey) (*blockEntry, error) {
	if p.blocks[key] != nil {
		p.remove(key)
	}
	handle, err := p.handle(key.file)
	if err != nil {
		return nil, err
	}
	block, err := handle.ReadBlock(key.position, p.reserve)
	if err != nil {
		return nil, err
	}
	entry := &blockEntry{block: block, touched: p.sequence}
	p.rawBytes += block.RawBytes
	p.blocks[key] = entry
	return entry, nil
}

func (p *Pool) handle(file File) (Handle, error) {
	if entry, ok := p.handles[file]; ok {
		entry.touched = p.sequence
		p.handles[file] = entry
		return entry.handle, nil
	}
	if len(p.handles) >= p.limits.OpenFiles {
		var oldest File
		var age = ^uint64(0)
		for key, entry := range p.handles {
			if entry.touched < age {
				oldest, age = key, entry.touched
			}
		}
		entry := p.handles[oldest]
		delete(p.handles, oldest)
		if err := entry.handle.Close(); err != nil {
			return nil, err
		}
	}
	handle, err := p.opener.Open(file)
	if err != nil {
		return nil, err
	}
	p.handles[file] = handleEntry{handle: handle, touched: p.sequence}
	return handle, nil
}

func (p *Pool) Close() error {
	if p.closed {
		return nil
	}
	p.closed = true
	var err error
	for key, entry := range p.handles {
		err = errors.Join(err, entry.handle.Close())
		delete(p.handles, key)
	}
	clear(p.blocks)
	p.rawBytes = 0
	return err
}
