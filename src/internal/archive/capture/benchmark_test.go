package capture

import (
	"bytes"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pagrus7/kaferry/src/internal/archive/avro"
	"github.com/pagrus7/kaferry/src/internal/checkpoint"
	"github.com/stretchr/testify/require"
)

type timedFiles struct {
	NativeFiles
	delay     time.Duration
	syncNanos atomic.Int64
	syncCount atomic.Int64
}

type timedFile struct {
	DataFile
	owner *timedFiles
}

func (f *timedFiles) OpenFile(path string, flags int, mode os.FileMode) (DataFile, error) {
	file, err := f.NativeFiles.OpenFile(path, flags, mode)
	if err != nil {
		return nil, err
	}
	return &timedFile{file, f}, nil
}

func (f *timedFile) Sync() error {
	start := time.Now()
	time.Sleep(f.owner.delay)
	err := f.DataFile.Sync()
	f.owner.syncNanos.Add(time.Since(start).Nanoseconds())
	f.owner.syncCount.Add(1)
	return err
}

func BenchmarkCaptureCheckpoint(b *testing.B) {
	for _, parts := range []int{1, 4, 16, 64} {
		for _, size := range []int{128, 4096} {
			for _, delay := range []time.Duration{0, time.Millisecond} {
				for _, rotate := range []bool{false, true} {
					b.Run(fmt.Sprintf("partitions-%d/value-%d/delay-%s/rotate-%t", parts, size, delay, rotate), func(b *testing.B) {
						benchmarkCheckpoint(b, parts, size, delay, rotate)
					})
				}
			}
		}
	}
}

func benchmarkCheckpoint(b *testing.B, parts, size int, delay time.Duration, rotate bool) {
	root := b.TempDir()
	files := &timedFiles{delay: delay}
	store := openStore(b, root, files, checkpoint.DurableWriter{})
	clock := &testClock{}
	sink, err := New(store, clock, Policy{})
	require.NoError(b, err)
	r := testRecord(0)
	r.Value = make([]byte, size)
	const records = 1024
	var elapsed time.Duration
	files.syncNanos.Store(0)
	files.syncCount.Store(0)
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		for j := range records {
			r.Source.Partition = int32(j % parts)
			r.Offset = int64((i*records + j) / parts)
			if err := sink.Append(r); err != nil {
				b.Fatal(err)
			}
		}
		if rotate {
			clock.now = clock.now.Add(time.Hour)
		}
		start := time.Now()
		if err := sink.Flush(); err != nil {
			b.Fatal(err)
		}
		elapsed += time.Since(start)
	}
	b.StopTimer()
	b.ReportMetric(float64(records*b.N)/b.Elapsed().Seconds(), "records/s")
	b.ReportMetric(float64(files.syncCount.Load())/float64(b.N), "syncs/op")
	b.ReportMetric(float64(files.syncNanos.Load())/float64(b.N), "sync-ns/op")
	b.ReportMetric(float64(elapsed.Nanoseconds())/float64(b.N), "flush-ns/op")
	// Reopen before verification so private files must survive recovery.
	require.NoError(b, store.Close())
	openStore(b, root, NativeFiles{}, checkpoint.DurableWriter{})
	verifyBlocks(b, root, records*b.N)
}

func verifyBlocks(b *testing.B, root string, want int) {
	c := testCodec(b)
	var blocks, raw, count int64
	for _, path := range completeFiles(b, root) {
		data, err := os.ReadFile(path)
		require.NoError(b, err)
		reader, err := c.Open(bytes.NewReader(data), int64(len(data)))
		require.NoError(b, err)
		for at := reader.Start; at < int64(len(data)); {
			block, err := reader.Block(at)
			require.NoError(b, err)
			blocks++
			raw += block.RawBytes
			count += block.Count
			at = block.End
		}
	}
	require.EqualValues(b, want, count)
	b.ReportMetric(float64(raw)*100/float64(blocks*avro.BlockTarget), "block-fill-%")
}
