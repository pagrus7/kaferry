package replay

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/pagrus7/kaferry/src/internal/archive/avro"
	"github.com/pagrus7/kaferry/src/internal/checkpoint"
	"github.com/stretchr/testify/require"
)

type measuredOpener struct {
	Opener
	active, peak, opens, blocks, closes int
	openErr, blockErr, closeErr         error
}
type measuredHandle struct {
	Handle
	owner *measuredOpener
}

func (m *measuredOpener) Open(f File) (Handle, error) {
	m.opens++
	if m.openErr != nil {
		return nil, m.openErr
	}
	h, err := m.Opener.Open(f)
	if err != nil {
		return nil, err
	}
	m.active++
	m.peak = max(m.peak, m.active)
	return &measuredHandle{Handle: h, owner: m}, nil
}
func (h *measuredHandle) ReadBlock(pos int64, reserve func(int64)) (*avro.Block, error) {
	h.owner.blocks++
	if h.owner.blockErr != nil {
		return nil, h.owner.blockErr
	}
	return h.Handle.ReadBlock(pos, reserve)
}
func (h *measuredHandle) Close() error {
	h.owner.active--
	h.owner.closes++
	actual := h.Handle.Close()
	if actual != nil {
		return actual
	}
	return h.owner.closeErr
}

//kaferry:guarantee replay
func TestMergePreservesDuplicatesFullRecordsAndPhysicalTiesWithBoundedResources(t *testing.T) {
	// Given overlapping files whose duplicate offsets must remain separate physical records.
	root := t.TempDir()
	var expected []avro.Record
	var inputs [][]avro.Record
	for id := range 20 {
		values := records(42, 42, 43, 44)
		for i := range values {
			values[i].Key = []byte{byte(id), byte(i)}
		}
		values[0].Value = nil
		values[1].Value = []byte{}
		values[2].TimestampMS = nil
		values[2].TimestampKind = "unknown"
		inputs = append(inputs, values)
		writeFile(t, root, id+1, values, 2)
	}
	expected = orderedOverlappingRecords(inputs)
	catalog := NewCatalog(root, codec(t), NativeFiles{})
	selected, err := catalog.Select(nil)
	require.NoError(t, err)
	meter := &measuredOpener{Opener: catalog}
	pool, err := NewPool(meter, Limits{OpenFiles: 2, Blocks: 2})
	require.NoError(t, err)
	progress := make([]Progress, len(selected.Files))
	for i, f := range selected.Files {
		progress[i] = Progress{File: f, Next: initial(f)}
	}
	r, err := NewReader(progress, pool)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, r.Close()) })
	// When merging beyond both cache budgets, then complete records and ties remain unchanged.
	var got []avro.Record
	for {
		entry, err := r.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		got = append(got, entry.Record)
		require.LessOrEqual(t, len(pool.blocks), 2)
	}
	require.Equal(t, expected, got)
	require.LessOrEqual(t, meter.peak, 2)
	require.Greater(t, meter.opens, 20, "the test crosses the handle budget")
	require.NoError(t, r.Close())
	require.Zero(t, meter.active)
	require.Equal(t, meter.opens, meter.closes)
}

func TestRestartUsesPhysicalCursorsAndIgnoresNewFiles(t *testing.T) {
	// Given two overlapping files, including an equal-offset duplicate in the first file.
	root, checkpoints := t.TempDir(), t.TempDir()
	a, b := records(42, 42, 43), records(42, 43)
	for i := range a {
		a[i].Key = []byte(fmt.Sprintf("a-%d", i))
	}
	for i := range b {
		b[i].Key = []byte(fmt.Sprintf("b-%d", i))
	}
	writeFile(t, root, 1, a, 0)
	writeFile(t, root, 2, b, 1)
	s := diskSession(t, root, checkpoints, query(), Limits{OpenFiles: 1, Blocks: 1})
	for range 3 {
		_, err := s.Next()
		require.NoError(t, err)
	}
	require.NoError(t, s.Checkpoint(1))
	require.NoError(t, s.Close())
	writeFile(t, root, 3, records(41), 0)
	// When restarting the same group, then only the first confirmed physical record is excluded.
	resumed := diskSession(t, root, checkpoints, query(), Limits{OpenFiles: 1, Blocks: 1})
	require.Equal(t, []avro.Record{a[1], b[0], a[2], b[1]}, drain(t, resumed))
	require.True(t, resumed.saved.Complete)
	require.NoError(t, resumed.Close())
	// A new group sees the additional completed file too.
	q := query()
	q.Group = "new-replay-group"
	fresh := diskSession(t, root, checkpoints, q, testLimits())
	got := drain(t, fresh)
	require.Len(t, got, 6)
	require.EqualValues(t, 41, got[0].Offset)
}

//kaferry:guarantee replay
func TestIncompleteRestartRejectsMissingResizedOrModifiedSelectedInput(t *testing.T) {
	for _, damage := range []string{"missing", "shortened", "same length"} {
		t.Run(damage, func(t *testing.T) {
			// Given a fully consumed file and another still pending in an incomplete group.
			root, checkpoints := t.TempDir(), t.TempDir()
			a := writeFile(t, root, 1, records(42), 0)
			later := records(50)
			later[0].Source.Partition = 1
			writeFile(t, root, 2, later, 0)
			s := diskSession(t, root, checkpoints, query(), testLimits())
			item, err := s.Next()
			require.NoError(t, err)
			require.NoError(t, s.Checkpoint(item.Next))
			require.NoError(t, s.Close())
			path := filepath.Join(root, a.name())
			switch damage {
			case "missing":
				require.NoError(t, os.Remove(path))
			case "shortened":
				require.NoError(t, os.Truncate(path, a.Size-1))
			case "same length":
				data, checkErr := os.ReadFile(path)
				require.NoError(t, checkErr)
				data[len(data)-1] ^= 1
				require.NoError(t, os.WriteFile(path, data, 0600))
			}
			// When resuming, then even the already consumed file must still match its pinned contents.
			catalog := NewCatalog(root, codec(t), NativeFiles{})
			pool, err := NewPool(catalog, testLimits())
			require.NoError(t, err)
			defer pool.Close()
			journal, err := NewJournal(checkpoints, query().Group, NativeGroupFiles{}, checkpoint.DurableWriter{})
			require.NoError(t, err)
			defer journal.Close()
			_, err = NewSession(query(), clock{}, journal, catalog, pool, 10)
			require.Error(t, err)
			require.ErrorContains(t, err, a.name())
		})
	}
}

func TestReplayWritesOnlyToExternalCheckpointDirectory(t *testing.T) {
	// Given a read-only archive and a separate writable checkpoint directory.
	root, checkpoints := t.TempDir(), t.TempDir()
	f := writeFile(t, root, 1, records(42, 43), 1)
	require.NoError(t, os.Chmod(filepath.Join(root, f.name()), 0400))
	require.NoError(t, os.Chmod(root, 0500))
	t.Cleanup(func() { require.NoError(t, os.Chmod(root, 0700)) })
	// When replaying and saving, then the input archive remains unchanged.
	s := diskSession(t, root, checkpoints, query(), testLimits())
	require.Equal(t, records(42, 43), drain(t, s))
	after, err := NewCatalog(root, codec(t), NativeFiles{}).describe(f.name(), true, nil)
	require.NoError(t, err)
	require.Equal(t, f, after)
	_, err = os.Stat(filepath.Join(root, ".kaferry"))
	require.ErrorIs(t, err, os.ErrNotExist)
	entries, err := os.ReadDir(checkpoints)
	require.NoError(t, err)
	require.Len(t, entries, 2)
}

func TestPoolFailuresAreTerminalAndCloseEveryOwnedHandle(t *testing.T) {
	for _, stage := range []string{"open", "block", "premature EOF", "evict"} {
		t.Run(stage, func(t *testing.T) {
			// Given two files and a failure while opening, reading or evicting a handle.
			root := t.TempDir()
			a := writeFile(t, root, 1, records(42), 0)
			b := writeFile(t, root, 2, records(43), 0)
			meter := &measuredOpener{Opener: NewCatalog(root, codec(t), NativeFiles{})}
			pool, err := NewPool(meter, Limits{OpenFiles: 1, Blocks: 1})
			require.NoError(t, err)
			expected := errDisk
			switch stage {
			case "open":
				meter.openErr = errDisk
			case "block":
				meter.blockErr = errDisk
			case "premature EOF":
				meter.blockErr, expected = io.EOF, io.ErrUnexpectedEOF
			case "evict":
				_, _, err = pool.Read(a, initial(a))
				require.NoError(t, err)
				meter.closeErr = errDisk
				a = b
			}
			// When the operation fails, then retry does no further I/O and Close releases remaining handles.
			_, _, err = pool.Read(a, initial(a))
			require.ErrorIs(t, err, expected)
			require.NotErrorIs(t, err, io.EOF)
			require.ErrorContains(t, err, a.name())
			require.ErrorContains(t, err, "block byte")
			before := meter.opens + meter.blocks + meter.closes
			_, _, err = pool.Read(a, initial(a))
			require.ErrorIs(t, err, expected)
			require.Equal(t, before, meter.opens+meter.blocks+meter.closes)
			meter.closeErr = nil
			require.NoError(t, pool.Close())
			require.NoError(t, pool.Close())
			require.Zero(t, meter.active)
		})
	}
}

func TestCatalogPinsOnlyCompletedRegularFilesAndReportsPrivateFiles(t *testing.T) {
	// Given completed data, a summary, private output and an unrelated file.
	root := t.TempDir()
	f := writeFile(t, root, 1, records(42), 0)
	for _, name := range []string{".busy.partial", "worker.file.summary.json", "unrelated"} {
		require.NoError(t, os.WriteFile(filepath.Join(root, name), nil, 0600))
	}
	catalog := NewCatalog(root, codec(t), NativeFiles{})
	// When selecting, then only completed data is pinned and private output is reported.
	selection, err := catalog.Select(nil)
	require.NoError(t, err)
	require.Equal(t, []File{f}, selection.Files)
	require.Equal(t, 1, selection.PrivateFiles)
	// A renamed or linked completed file cannot impersonate its embedded identity.
	require.NoError(t, os.Rename(filepath.Join(root, f.name()), filepath.Join(root, "renamed.avro")))
	_, err = catalog.Select(nil)
	require.ErrorContains(t, err, "filename")
	require.NoError(t, os.Remove(filepath.Join(root, "renamed.avro")))
	require.NoError(t, os.Symlink("missing", filepath.Join(root, f.name())))
	_, err = catalog.Select(nil)
	require.ErrorContains(t, err, "regular file")
}

func TestRestartSkipsConsumedFilesAndResumesAtNextBlock(t *testing.T) {
	// Given one consumed file and another saved after its first complete block, with read-ahead.
	root, checkpoints := t.TempDir(), t.TempDir()
	writeFile(t, root, 1, records(42), 0)
	writeFile(t, root, 2, records(43, 44, 45, 46), 2)
	s := diskSession(t, root, checkpoints, query(), testLimits())
	for range 4 {
		_, err := s.Next()
		require.NoError(t, err)
	}
	require.NoError(t, s.Checkpoint(3))
	require.NoError(t, s.Close())
	// When restarting, then only the second block is returned and the group completes.
	resumed := diskSession(t, root, checkpoints, query(), testLimits())
	require.Equal(t, records(45, 46), drain(t, resumed))
	require.True(t, resumed.saved.Complete)
}

func TestMalformedCompletedInputFailsBeforeOutputOrProgress(t *testing.T) {
	for _, damage := range []string{"missing root", "header only", "corrupt block"} {
		t.Run(damage, func(t *testing.T) {
			// Given an absent archive, a header-only file or a bad block checksum.
			root := t.TempDir()
			switch damage {
			case "missing root":
				root = filepath.Join(root, "missing")
			case "header only":
				meta := descriptor(1, records(42))
				f, err := os.Create(filepath.Join(root, meta.name()))
				require.NoError(t, err)
				_, err = codec(t).NewWriter(f, meta.Identity)
				require.NoError(t, err)
				require.NoError(t, f.Close())
			case "corrupt block":
				meta := writeFile(t, root, 1, records(42), 0)
				path := filepath.Join(root, meta.name())
				data, err := os.ReadFile(path)
				require.NoError(t, err)
				data[len(data)-17] ^= 1
				require.NoError(t, os.WriteFile(path, data, 0600))
			}
			store := &memoryCheckpoints{}
			catalog := NewCatalog(root, codec(t), NativeFiles{})
			meter := &measuredOpener{Opener: catalog}
			pool, err := NewPool(meter, testLimits())
			require.NoError(t, err)
			defer pool.Close()
			// When selecting or reading, then malformed input cannot produce records or advance progress.
			s, err := NewSession(query(), clock{}, store, catalog, pool, 10)
			if damage != "corrupt block" {
				require.Error(t, err)
				require.Empty(t, store.writes, "do not pin an incomplete selection")
				return
			}
			require.NoError(t, err)
			defer s.Close()
			_, first := s.Next()
			require.Error(t, first)
			_, second := s.Next()
			require.Equal(t, first, second)
			require.Equal(t, 1, meter.blocks, "terminal failures do not retry input")
			require.Zero(t, store.saved.Position)
		})
	}
}

func orderedOverlappingRecords(inputs [][]avro.Record) (expected []avro.Record) {
	for _, offset := range []int64{42, 43, 44} {
		for _, values := range inputs {
			for _, r := range values {
				if r.Offset == offset {
					expected = append(expected, r)
				}
			}
		}
	}
	return expected
}

func TestCatalogRejectsDuplicateFileIDsAcrossWriters(t *testing.T) {
	// Given two valid completed files with different writers but one shared file ID.
	root := t.TempDir()
	values := records(42)
	identity := descriptor(1, values).Identity
	for writer := range 2 {
		identity.WriterID = fmt.Sprintf("%032x", writer+1)
		file, err := os.Create(filepath.Join(root, (File{Identity: identity}).name()))
		require.NoError(t, err)
		encoder, err := codec(t).NewWriter(file, identity)
		require.NoError(t, err)
		require.NoError(t, encoder.Append(values[0]))
		require.NoError(t, encoder.Flush())
		require.NoError(t, file.Close())
	}
	// When selecting inputs, then reject the alias before a replay session can pin it.
	_, err := NewCatalog(root, codec(t), NativeFiles{}).Select(nil)
	require.ErrorContains(t, err, "duplicate archive file ID")
}

//kaferry:guarantee replay
func TestReplayEvictsByRawSizeAndRecency(t *testing.T) {
	// Given room for two highly compressible blocks but not three.
	root := t.TempDir()
	values := records(42, 43)
	values[0].Value = make([]byte, 4096)
	a := writeFile(t, root, 1, values, 0)
	b := writeFile(t, root, 2, values, 0)
	c := writeFile(t, root, 3, values, 0)
	meter := &measuredOpener{Opener: NewCatalog(root, codec(t), NativeFiles{})}
	pool, err := NewPool(meter, Limits{OpenFiles: 1, Blocks: 32, RawBytes: 9 << 10})
	require.NoError(t, err)
	defer pool.Close()
	read := func(file File, pos Position) Position {
		t.Helper()
		item, next, err := pool.Read(file, pos)
		require.NoError(t, err)
		require.Equal(t, values[pos.Record], item)
		return next
	}
	// When reading C after revisiting A, then only B needs a reload.
	next := read(a, initial(a))
	read(b, initial(b))
	read(a, next)
	read(c, initial(c))
	read(a, next)
	require.Equal(t, 3, meter.blocks)
	read(b, initial(b))
	require.Equal(t, 4, meter.blocks)
	// When rewinding A, then replacing its decoder still leaves room for B.
	read(a, initial(a))
	read(b, initial(b))
	require.Equal(t, 5, meter.blocks)
	require.Equal(t, 1, meter.peak)
}

//kaferry:guarantee replay
func TestReplayCacheLimitsAtCapacity(t *testing.T) {
	const frame = 64 << 10
	for _, tc := range []struct {
		name                  string
		blocks                *int
		size, files, retained int
	}{
		{"small automatic", nil, 128, 33, 32},
		{"small explicit", new(8), 128, 9, 8},
		{"large automatic", nil, 63 << 10, 9, 8},
		{"large explicit", new(32), 63 << 10, 9, 9},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Given one block per file and a single open handle.
			root := t.TempDir()
			c, err := avro.New(frame)
			require.NoError(t, err)
			meter := &measuredOpener{Opener: NewCatalog(root, c, NativeFiles{})}
			pool, err := NewPool(meter, CacheLimits(1, tc.blocks, frame))
			require.NoError(t, err)
			defer pool.Close()
			values := records(42)
			values[0].Value = make([]byte, tc.size)
			read := func(f File) {
				t.Helper()
				r, _, err := pool.Read(f, initial(f))
				require.NoError(t, err)
				require.Equal(t, values[0], r)
			}
			// When opening each file in order and revisiting the newest files first.
			files := make([]File, tc.files)
			for i := range files {
				files[i] = writeWithCodec(t, root, i+1, values, 0, c)
				read(files[i])
			}
			for i := len(files) - 1; i >= 1; i-- {
				read(files[i])
			}
			// Then only the oldest file can need a reload.
			require.Equal(t, tc.files, meter.blocks)
			read(files[0])
			require.Equal(t, tc.files+(tc.files-tc.retained), meter.blocks)
			require.Equal(t, 1, meter.peak)
		})
	}
}
