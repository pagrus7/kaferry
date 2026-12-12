//go:build integration && migration

package compat

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pagrus7/kaferry/src/internal/archive/replay"
	core "github.com/pagrus7/kaferry/src/internal/copy"
	"github.com/pelletier/go-toml/v2"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	migrationRecordCap      = " OPTIONS(WORKER_STOP_AFTER_RECORDS=1)"
	migrationKafkaRejection = "unsupported version of commit metadata|query fingerprint mismatch"
)

// Supply binaries built from the previous and candidate revisions.
//
//kaferry:guarantee commit-metadata
func TestPreviousBinaryProgressAndArchiveCompatibility(t *testing.T) {
	compatible := migrationMayResume(t)
	previous := os.Getenv("KAFERRY_PREVIOUS_BINARY")
	require.NotEmpty(t, previous, "set KAFERRY_PREVIOUS_BINARY for migration checks")
	candidate := testBinary(t)
	for _, direction := range []struct{ name, first, second string }{
		{"previous to candidate", previous, candidate}, {"candidate to previous", candidate, previous},
	} {
		t.Run(direction.name, func(t *testing.T) {
			// Given two records and named groups created independently by each binary.
			admin := admin(t)
			source := topic(t, admin, 1)
			producer := producer(t)
			stamp := time.Now().Add(-time.Hour).Truncate(time.Millisecond)
			for i := range 2 {
				publish(t, producer, &kgo.Record{Topic: source, Partition: 0, Key: []byte{0, byte(i)}, Value: []byte{}, Headers: []kgo.RecordHeader{{Key: "dup", Value: nil}, {Key: "dup", Value: []byte{}}}, Timestamp: stamp})
			}
			archive := filepath.Join(t.TempDir(), "archive")
			clone := filepath.Join(t.TempDir(), "clone")
			config := configuration(t, "max_frame_bytes=8192")
			group := source + "-migration"
			sql := fmt.Sprintf("INSERT INTO ARCHIVE '%s' SELECT * FROM TOPIC '%s' WITH (GROUP='%s') ", archive, source, group)
			runMigrationBinary(t, direction.first, sql+migrationRecordCap, config)
			first := archiveRecords(t, archive)
			require.Len(t, first, 1)
			require.Equal(t, []byte{0, 0}, first[0].Key)
			require.NotNil(t, first[0].Value, "empty value must remain distinct from null")
			progress := committedPartitions(t, admin, group, source, 1)[0]
			require.Equal(t, int64(1), progress.At)
			// Then compatible progress resumes, and a version boundary rejects the group before writing.
			if compatible {
				runMigrationBinary(t, direction.second, sql+migrationRecordCap, config)
			} else {
				runMigrationExpect(t, direction.second, sql+migrationRecordCap, config, 2, migrationKafkaRejection)
				require.Equal(t, first, archiveRecords(t, archive))
				require.Equal(t, progress, committedPartitions(t, admin, group, source, 1)[0])
				runMigrationBinary(t, direction.first, sql+migrationRecordCap, config)
			}
			complete := archiveRecords(t, archive)
			require.Len(t, complete, 2)
			require.Equal(t, []byte{0, 1}, complete[1].Key)
			require.EqualValues(t, 2, committedPartitions(t, admin, group, source, 1)[0].At)
			cloneSQL := fmt.Sprintf("INSERT INTO ARCHIVE '%s' SELECT * FROM ARCHIVE '%s' WITH(GROUP='file-migration')", clone, archive)
			runMigrationBinary(t, direction.first, cloneSQL+migrationRecordCap, config)
			if compatible {
				runMigrationBinary(t, direction.second, cloneSQL, config)
				require.Equal(t, complete, archiveRecords(t, clone))
			} else {
				runMigrationExpect(t, direction.second, cloneSQL, config, 2, "identity mismatch|fingerprint mismatch")
				require.Equal(t, complete[:1], archiveRecords(t, clone))
			}
			// When a fresh group reads the archive, then it sees the same full records.
			fresh := filepath.Join(t.TempDir(), "read")
			query := fmt.Sprintf("INSERT INTO ARCHIVE '%s' SELECT * FROM ARCHIVE '%s' WITH (GROUP='archive-read') ", fresh, archive)
			runMigrationBinary(t, direction.second, query, config)
			require.Equal(t, complete, archiveRecords(t, fresh))
		})
	}
}

func migrationMayResume(t *testing.T) bool {
	t.Helper()
	switch contract := os.Getenv("KAFERRY_PREVIOUS_STATE"); contract {
	case "resume":
		return true
	case "reject-progress":
		return false
	default:
		t.Fatalf("KAFERRY_PREVIOUS_STATE must be resume or reject-progress, got %q", contract)
		return false
	}
}

func runMigrationBinary(t *testing.T, binary, statement, config string) string {
	t.Helper()
	return runMigrationExpect(t, binary, statement, config, 0)
}
func runMigrationExpect(t *testing.T, binary, statement, config string, want int, diagnostic ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	process := startCLI(ctx, t, binary, "", "run", "-e", statement, "-c", config)
	err := process.wait()
	output := process.logs()
	require.NoError(t, ctx.Err(), output)
	code := 0
	if err != nil {
		var e *exec.ExitError
		if errors.As(err, &e) {
			code = e.ExitCode()
		} else {
			t.Fatal(err)
		}
	}
	require.Equal(t, want, code, "migration: %s", output)
	for _, pattern := range diagnostic {
		if pattern != "" {
			require.Regexp(t, pattern, output)
		}
	}
	return output
}

func migrationCheckpoint(t *testing.T, configuration, group string) *replay.State {
	t.Helper()
	data, err := os.ReadFile(configuration)
	require.NoError(t, err)
	var config struct {
		Worker struct {
			CheckpointDir string `toml:"checkpoint_dir"`
		}
	}
	require.NoError(t, toml.Unmarshal(data, &config))
	state, err := replay.ReadCheckpoint(config.Worker.CheckpointDir, group, replay.NativeGroupFiles{})
	require.NoError(t, err)
	require.NotNil(t, state)
	return state
}

//kaferry:guarantee commit-metadata
func TestPreviousBinaryRejectsChangedCapturedEndQuery(t *testing.T) {
	// Given a candidate bounded copy with a saved captured end.
	previous := os.Getenv("KAFERRY_PREVIOUS_BINARY")
	require.NotEmpty(t, previous)
	a := admin(t)
	source := topic(t, a, 1)
	p := producer(t)
	stamp := time.Now().Add(-time.Hour).Truncate(time.Millisecond)
	publish(t, p, &kgo.Record{Topic: source, Partition: 0, Value: []byte("bounded"), Timestamp: stamp})
	out := filepath.Join(t.TempDir(), "archive")
	group := source + "-bounded"
	config := configuration(t)
	statement := fmt.Sprintf("INSERT INTO ARCHIVE '%s' SELECT * FROM TOPIC '%s' WITH(GROUP='%s') WHERE RECORD_TIMESTAMP < TIMESTAMP '%s'", out, source, group, stamp.Add(time.Second).Format(time.RFC3339Nano))
	runMigrationBinary(t, testBinary(t), statement, config)
	progress := committedPartitions(t, a, group, source, 1)[0]
	require.True(t, strings.HasPrefix(progress.Metadata, "kaferry:4;"))
	before := archiveRecords(t, out)

	// When the other binary reads those commits with a changed query, then it rejects the format or query identity before writing.
	oldSQL := fmt.Sprintf("INSERT INTO ARCHIVE '%s' SELECT * FROM TOPIC '%s' WITH(GROUP='%s')", out, source, group)
	runMigrationExpect(t, previous, oldSQL, config, 2, migrationKafkaRejection)
	require.Equal(t, before, archiveRecords(t, out))
	require.Equal(t, progress, committedPartitions(t, a, group, source, 1)[0])
}

//kaferry:guarantee commit-metadata
func TestPreviousBinaryRejectsUnsupportedCaptureState(t *testing.T) {
	if os.Getenv("KAFERRY_PREVIOUS_STATE") != "reject" {
		t.Skip("select the explicit reject contract for an incompatible released binary")
	}
	// Given an archive readable by both binaries and writer state made by the old binary.
	previous := os.Getenv("KAFERRY_PREVIOUS_BINARY")
	require.NotEmpty(t, previous)
	input, output, fresh := filepath.Join(t.TempDir(), "input"), filepath.Join(t.TempDir(), "output"), filepath.Join(t.TempDir(), "fresh")
	seedArchive(t, input, 2)
	config := configuration(t)
	query := fmt.Sprintf("INSERT INTO ARCHIVE '%s' SELECT * FROM ARCHIVE '%s' WITH (GROUP='unsupported-release')", output, input)
	runMigrationBinary(t, previous, query+migrationRecordCap, config)
	before := archiveRecords(t, output)
	require.Len(t, before, 1)
	// When the candidate opens the same writer with a fresh source checkpoint directory,
	// then recovery must reject the writer state before it can change the archive.
	runMigrationExpect(t, testBinary(t), query, configuration(t), 1, "recover archive writer.*state JSON is not canonical")
	require.Equal(t, before, archiveRecords(t, output))
	// A fresh group can still read the completed Avro records from the old release.
	runMigrationBinary(t, testBinary(t), fmt.Sprintf("INSERT INTO ARCHIVE '%s' SELECT * FROM ARCHIVE '%s' WITH (GROUP='fresh-release')", fresh, output), config)
	require.Equal(t, before, archiveRecords(t, fresh))
}

//kaferry:guarantee commit-metadata completion.offset-end
func TestPreviousBinaryDestinationProgressCompatibility(t *testing.T) {
	compatible := migrationMayResume(t)
	previous := os.Getenv("KAFERRY_PREVIOUS_BINARY")
	require.NotEmpty(t, previous)
	candidate := testBinary(t)
	records := []core.Record{
		{Key: []byte("first-key"), Value: []byte("first-value"), TimestampType: "unknown"},
		{Key: []byte("second-key"), Value: []byte("second-value"), TimestampType: "unknown"},
	}
	for _, direction := range []struct{ name, first, second string }{
		{"previous to candidate", previous, candidate}, {"candidate to previous", candidate, previous},
	} {
		for _, kind := range []string{"TOPIC", "ARCHIVE"} {
			t.Run(kind+"/"+direction.name, func(t *testing.T) {
				testMigrationDestination(t, direction.first, direction.second, kind, compatible, records)
			})
		}
		t.Run("captured end/"+direction.name, func(t *testing.T) {
			testMigrationCapturedEnd(t, direction.first, direction.second, compatible, false, records)
		})
		t.Run("completed group/"+direction.name, func(t *testing.T) {
			testMigrationCapturedEnd(t, direction.first, direction.second, compatible, true, records)
		})
	}
}

func testMigrationDestination(t *testing.T, first, second, kind string, compatible bool, records []core.Record) {
	t.Helper()
	// Given a named group with one record copied from a two-record source.
	a := admin(t)
	destination := topic(t, a, 1)
	var source string
	if kind == "TOPIC" {
		source = topic(t, a, 1)
		p := producer(t)
		for _, record := range records {
			publish(t, p, &kgo.Record{Topic: source, Key: record.Key, Value: record.Value})
		}
	} else {
		source = filepath.Join(t.TempDir(), "input")
		writeArchiveRecords(t, source, records)
	}
	config := configuration(t)
	group := destination + "-migration"
	query := fmt.Sprintf("INSERT INTO TOPIC '%s' WITH (PARTITIONING = KEY) SELECT * FROM %s '%s' WITH(GROUP='%s')", destination, kind, source, group)
	runMigrationBinary(t, first, query+migrationRecordCap, config)
	assertMigrationDestination(t, a, destination, records[:1])
	var beforeOffset kadm.Offset
	var beforeReplay *replay.State
	if kind == "TOPIC" {
		waitMembers(t, a, group, 0, 0, nil)
		beforeOffset = committedPartitions(t, a, group, source, 1)[0]
		require.EqualValues(t, 1, beforeOffset.At)
	} else {
		beforeReplay = migrationCheckpoint(t, config, group)
		require.EqualValues(t, 1, beforeReplay.Position)
	}

	// When the other binary runs, then it continues in order or rejects with the prefix and checkpoint intact.
	if compatible {
		runMigrationBinary(t, second, query, config)
		assertMigrationDestination(t, a, destination, records)
		return
	}
	runMigrationExpect(t, second, query, config, 2, migrationKafkaRejection+"|query identity mismatch")
	assertMigrationDestination(t, a, destination, records[:1])
	if kind == "TOPIC" {
		require.Equal(t, beforeOffset, committedPartitions(t, a, group, source, 1)[0])
	} else {
		require.Equal(t, beforeReplay, migrationCheckpoint(t, config, group))
	}
}

func testMigrationCapturedEnd(t *testing.T, first, second string, compatible, completed bool, records []core.Record) {
	t.Helper()
	// Given a copy that captured the two-record source end and either paused or completed.
	a := admin(t)
	source, destination := topic(t, a, 1), topic(t, a, 1)
	p := producer(t)
	for _, record := range records {
		publish(t, p, &kgo.Record{Topic: source, Key: record.Key, Value: record.Value})
	}
	config := configuration(t)
	group := source + "-latest"
	query := fmt.Sprintf("INSERT INTO TOPIC '%s' SELECT * FROM TOPIC '%s' WITH (GROUP='%s') WHERE RECORD_OFFSET < LATEST", destination, source, group)
	firstQuery, copied := query, len(records)
	if !completed {
		firstQuery += migrationRecordCap
		copied = 1
	}
	assertMigrationSummary(t, runMigrationBinary(t, first, firstQuery, config), copied)
	waitMembers(t, a, group, 0, 0, nil)
	assertMigrationDestination(t, a, destination, records[:copied])
	before := committedPartitions(t, a, group, source, 1)[0]
	assertMigrationEnd(t, before, int64(copied), int64(len(records)), completed)
	publish(t, p, &kgo.Record{Topic: source, Key: []byte("appended-key"), Value: []byte("appended-value")})
	require.EqualValues(t, len(records)+1, topicRecordCount(t, a, source, 1))

	// When the other binary runs uncapped, then only the original selection can reach the destination.
	if !compatible {
		runMigrationExpect(t, second, query, config, 2, migrationKafkaRejection)
		assertMigrationDestination(t, a, destination, records[:copied])
		require.Equal(t, before, committedPartitions(t, a, group, source, 1)[0])
		return
	}
	assertMigrationSummary(t, runMigrationBinary(t, second, query, config), len(records)-copied)
	assertMigrationDestination(t, a, destination, records)
	after := committedPartitions(t, a, group, source, 1)[0]
	assertMigrationEnd(t, after, int64(len(records)), int64(len(records)), true)
}

func assertMigrationDestination(t *testing.T, a *kadm.Client, destination string, want []core.Record) {
	t.Helper()
	require.EqualValues(t, len(want), topicRecordCount(t, a, destination, 1))
	reader := consumer(t)
	assign(t, reader, destination, 1)
	for i, expected := range want {
		got := read(t, reader)
		require.Equal(t, expected.Key, got.Key, "destination key at offset %d", i)
		require.Equal(t, expected.Value, got.Value, "destination value at offset %d", i)
	}
}

func assertMigrationEnd(t *testing.T, offset kadm.Offset, position, end int64, completed bool) {
	t.Helper()
	require.Equal(t, position, offset.At, "saved position")
	// Released metadata versions share these fields even when their full formats differ.
	version, data, found := strings.Cut(offset.Metadata, ";")
	require.True(t, found)
	require.True(t, strings.HasPrefix(version, "kaferry:"))
	var saved struct {
		End  *int64     `json:"end"`
		Stop *core.Stop `json:"stop"`
	}
	require.NoError(t, json.Unmarshal([]byte(data), &saved))
	require.Equal(t, new(end), saved.End, "saved exclusive end")
	if completed {
		require.Equal(t, &core.Stop{Reason: core.StopTip, At: end}, saved.Stop, "saved completion")
	}
}

func assertMigrationSummary(t *testing.T, output string, want int) {
	t.Helper()
	for line := range strings.SplitSeq(output, "\n") {
		var summary struct {
			Message   string `json:"msg"`
			Submitted *int   `json:"submitted"`
			Confirmed *int   `json:"confirmed"`
		}
		if json.Unmarshal([]byte(line), &summary) == nil && summary.Message == "copy summary" {
			require.Equal(t, new(want), summary.Submitted, "submitted records in %s", line)
			require.Equal(t, new(want), summary.Confirmed, "confirmed records in %s", line)
			return
		}
	}
	t.Fatal("CLI omitted copy summary", output)
}
