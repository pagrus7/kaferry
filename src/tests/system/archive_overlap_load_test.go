//go:build integration && load

package compat

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/pagrus7/kaferry/src/internal/archive/avro"
	core "github.com/pagrus7/kaferry/src/internal/copy"
	"github.com/stretchr/testify/require"
)

//kaferry:guarantee replay
func TestLoadArchiveOverlap(t *testing.T) {
	// Given sixteen files whose offset ranges fully overlap, exceeding the smaller explicit cache.
	root := t.TempDir()
	src := filepath.Join(root, "input")
	require.NoError(t, os.Mkdir(src, 0700))
	codec, err := avro.New(64 << 20)
	require.NoError(t, err)
	for id := range 16 {
		identity := avro.Identity{Version: 1, WriterID: fmt.Sprintf("%032x", id+1), FileID: fmt.Sprintf("%032x", id+1), Source: avro.Source{Cluster: "cluster", Topic: "orders", TopicID: avro.TopicID{1}}}
		f, err := os.Create(filepath.Join(src, identity.WriterID+"."+identity.FileID+".avro"))
		require.NoError(t, err)
		writer, err := codec.NewWriter(f, identity)
		require.NoError(t, err)
		for offset := range 1000 {
			require.NoError(t, writer.Append(avro.Record{Source: identity.Source, Offset: int64(offset), TimestampKind: "unknown", Value: []byte(fmt.Sprintf("%d:%d", id, offset)), Headers: []avro.Header{}}))
		}
		require.NoError(t, writer.Flush())
		require.NoError(t, f.Close())
	}
	for _, blocks := range []int{0, 8, 32} {
		name := "default"
		settings := ""
		if blocks > 0 {
			name = fmt.Sprintf("cache-%d", blocks)
			settings = fmt.Sprintf("archive_replay_blocks=%d\n", blocks)
		}
		t.Run(name, func(t *testing.T) {
			directory := t.TempDir()
			out := filepath.Join(directory, "output")
			cfg := filepath.Join(directory, "worker.toml")
			require.NoError(t, os.WriteFile(cfg, []byte(fmt.Sprintf("[worker]\ncheckpoint_dir=%q\n%s", directory, settings)), 0600))
			query := fmt.Sprintf("INSERT INTO ARCHIVE '%s' SELECT * FROM ARCHIVE '%s' WITH (GROUP='overlap') ", out, src)
			// When the engine copies the fixed snapshot, measure the bounded-cache behavior.
			report := measureArchiveCLI(t, query, cfg, 16000)
			report.Workload = workloadProfile{Name: "overlap-v1", SourceCompression: "not applicable",
				ValueBytes: [2]int{3, 6}, ValueEntropy: "file:offset", NullKeyEvery: 1}
			report.ArchivePayload = "file:offset"
			report.ArchiveSourceFiles = 16
			report.ArchiveReplayBlocks = blocks
			// Then every duplicate source offset survives, with its distinct original value.
			scanArchive(t, out, func(record core.Record) {
				file, offset := report.VerifiedRecords%16, report.VerifiedRecords/16
				require.NotNil(t, record.Source)
				require.Equal(t, int64(offset), record.Source.Offset)
				require.Equal(t, fmt.Sprintf("%d:%d", file, offset), string(record.Value))
				report.VerifiedRecords++
				report.LogicalBytes += int64(len(record.Value))
			})
			require.Equal(t, 16000, report.VerifiedRecords)
			t.Logf("%s records/s=%.0f elapsed=%.3fs cpu=%.3fs RSS=%.1fMiB", name, report.RecordsPerSecond, report.ElapsedSeconds, report.ChildCPUSeconds, float64(report.SampledPeakRSSBytes)/(1<<20))
		})
	}
}
