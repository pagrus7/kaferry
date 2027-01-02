package replay

import (
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/pagrus7/kaferry/src/internal/archive/avro"
	"github.com/stretchr/testify/require"
)

// Exercise cache eviction with overlapping source offsets, not just sequential files.
func BenchmarkReplayOverlap(b *testing.B) {
	for _, cached := range []int{2, 32} {
		b.Run(fmt.Sprintf("cached-%d", cached), func(b *testing.B) {
			benchmarkReplayCache(b, cached)
		})
	}
}

func benchmarkReplayCache(b *testing.B, cached int) {
	root := b.TempDir()
	for id := range 16 {
		values := records()
		for offset := range 1000 {
			values = append(values, record(42+int64(offset)))
		}
		writeFile(b, root, id+1, values, 0)
	}
	catalog := NewCatalog(root, codec(b), NativeFiles{})
	selection, err := catalog.Select(nil)
	require.NoError(b, err)
	progress := make([]Progress, len(selection.Files))
	for i, f := range selection.Files {
		progress[i] = Progress{File: f, Next: initial(f)}
	}
	runOverlap(b, catalog, progress, Limits{OpenFiles: 32, Blocks: cached}, 16000)
}

// BenchmarkReplayWorkingSet uses one block per file so every load after
// the first for each file measures repeated decoding of that same block.
func BenchmarkReplayWorkingSet(b *testing.B) {
	for _, shape := range []struct {
		name        string
		count, size int
		frame       int64
	}{{"small", 64, 128, 64 << 20}, {"typical", 48, 4096, 64 << 20}, {"near-limit", 2, 127 << 10, avro.BlockTarget}} {
		b.Run(shape.name, func(b *testing.B) {
			root := b.TempDir()
			c, err := avro.New(shape.frame)
			require.NoError(b, err)
			catalog := NewCatalog(root, c, NativeFiles{})
			values := make([]avro.Record, shape.count)
			for i := range values {
				values[i] = record(int64(i))
				values[i].Value = make([]byte, shape.size)
			}
			var files []Progress
			for _, n := range []int{1, 8, 16, 32, 64} {
				for len(files) < n {
					f := writeWithCodec(b, root, len(files)+1, values, 0, c)
					files = append(files, Progress{File: f, Next: initial(f)})
				}
				benchmarkCursors(b, catalog, files, shape.count, shape.frame)
			}
		})
	}
}

func benchmarkCursors(b *testing.B, catalog *Catalog, files []Progress, count int, frame int64) {
	n := len(files)
	for _, skip := range []int{0, count / 2} {
		progress := append([]Progress(nil), files...)
		for i := range progress {
			progress[i].Next.Record = int64(skip)
			progress[i].Next.Previous = int64(skip) - 1
		}
		for _, mode := range []struct {
			name   string
			blocks *int
		}{{"auto", nil}, {"8", new(8)}, {"32", new(32)}} {
			b.Run(fmt.Sprintf("files-%d/skip-%d/cache-%s", n, skip, mode.name), func(b *testing.B) {
				runOverlap(b, catalog, progress, CacheLimits(32, mode.blocks, frame), n*(count-skip))
			})
		}
	}
}

func runOverlap(b *testing.B, catalog *Catalog, progress []Progress, limits Limits, want int) {
	b.ReportAllocs()
	b.ResetTimer()
	var loads, hits, evictions, peak int64
	for range b.N {
		meter := &measuredOpener{Opener: catalog}
		pool, err := NewPool(meter, limits)
		require.NoError(b, err)
		r, err := NewReader(progress, pool)
		require.NoError(b, err)
		count := 0
		for {
			_, err := r.Next()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				b.Fatal(err)
			}
			peak = max(peak, pool.rawBytes)
			count++
		}
		require.Equal(b, want, count)
		hits += int64(pool.sequence) - int64(meter.blocks)
		evictions += int64(meter.blocks - len(pool.blocks))
		require.NoError(b, r.Close())
		loads += int64(meter.blocks)
	}
	b.ReportMetric(float64(loads)/float64(b.N), "block-loads/op")
	b.ReportMetric(float64(loads)/float64(b.N)-float64(len(progress)), "reloads/op")
	b.ReportMetric(float64(evictions)/float64(b.N), "evictions/op")
	b.ReportMetric(float64(hits)/float64(b.N), "hits/op")
	b.ReportMetric(float64(peak), "peak-raw-bytes")
	b.ReportMetric(float64(want*b.N)/b.Elapsed().Seconds(), "records/s")
}
