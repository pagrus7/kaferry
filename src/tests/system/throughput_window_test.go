//go:build integration && load

package compat

import (
	"context"
	"errors"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func (c *throughputCopy) sustain(ctx context.Context, t *testing.T, p *kgo.Client, config string) {
	r := c.report
	// An open transaction holds the readable end at zero while we seed a backlog.
	gate := producer(t, kgo.TransactionalID(c.group), kgo.TransactionTimeout(5*time.Minute))
	require.NoError(t, gate.BeginTransaction())
	require.NoError(t, c.publish(ctx, gate, 0, c.Source, 1))
	// A fast group can drain its lead while the feeder waits for acknowledgements.
	seed := c.SeedPerWorker
	if seed == 0 {
		seed = 800000
	}
	ahead := c.Workers * seed
	require.NoError(t, c.publish(ctx, p, c.Source, ahead, 1))
	start := time.Now()
	workers := make([]*cliProcess, c.Workers)
	path := testBinary(t)
	for i := range workers {
		workers[i] = startCLI(ctx, t, path, "", "run", "-e", c.sql, "-c", config)
	}
	r.cli = workers[0]
	waitMembers(t, c.from, c.group, c.Workers, c.Source, nil)
	committedPartitions(t, c.from, c.group, c.src, c.Source)
	owners := c.owners(ctx, t)
	r.ReadySeconds = time.Since(start).Seconds()
	// Limit the excess input to bound drain time on slow routes.
	// Group more sends between flushes when a fast worker group needs a sustained lead.
	batchSize := c.FeedBatch
	if batchSize <= 0 {
		batchSize = 65536
	}
	producers := []*kgo.Client{p}
	for len(producers) < c.Feeders {
		producers = append(producers, producer(t, kgo.MaxBufferedBytes(32<<20)))
	}
	require.Zero(t, c.Source%len(producers))
	feed, stop := context.WithCancel(ctx)
	defer stop()
	target := make(chan int, 1)
	type result struct {
		count int
		err   error
	}
	done := make(chan result, 1)
	go func() {
		count := ahead
		for {
			select {
			case <-feed.Done():
				done <- result{count, nil}
				return
			case n := <-target:
				for count < n && feed.Err() == nil {
					batch := min(batchSize, n-count)
					if err := c.feed(ctx, producers, count, count+batch); err != nil {
						done <- result{count, err}
						return
					}
					count += batch
				}
			}
		}
	}()
	require.NoError(t, gate.EndTransaction(ctx, kgo.TryCommit))
	start = time.Now()
	for second := 1; second <= 40; second++ {
		select {
		case <-time.After(time.Until(start.Add(time.Duration(second) * time.Second))):
		case failure := <-done:
			t.Fatalf("input publication stopped: %v", failure.err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		sample := c.observe(ctx, t, start, workers)
		r.Samples = append(r.Samples, sample)
		require.Equal(t, owners, sample.Owners, "assignment changed")
		require.Less(t, sample.Seconds-float64(second), 0.75, "missed sampling deadline")
		// Feed to the fastest partition so skew cannot exhaust a worker's lead.
		targetCount := int(slices.Max(sample.Saved))*c.Source + ahead
		select {
		case target <- targetCount:
		default:
		}
		c.checkBacklog(t, sample)
		r.SampledPeakRSSBytes = max(r.SampledPeakRSSBytes, sample.RSS)
		r.RSSSamples++
	}
	stop()
	finished := <-done
	require.NoError(t, finished.err)
	c.Count = finished.count
	first, last := r.Samples[9], r.Samples[len(r.Samples)-1]
	r.MeasurementMethod = "destination_offsets_with_backlog"
	r.ElapsedSeconds = last.Seconds - first.Seconds
	r.Records = sumOffsets(last.Output) - sumOffsets(first.Output)
	require.Positive(t, r.Records)
	r.RecordsPerSecond = float64(r.Records) / r.ElapsedSeconds
	c.drain(ctx, t, workers)
}

// Each partition stays with one producer because the partition count
// is divisible by the number of feeders and every batch starts on partition zero.
func (c *throughputCopy) feed(ctx context.Context, producers []*kgo.Client, start, end int) error {
	if len(producers) == 1 {
		return c.publish(ctx, producers[0], start, end, 1)
	}
	results := make(chan error, len(producers))
	for i, p := range producers {
		go func() { results <- c.publish(ctx, p, start+i, end, len(producers)) }()
	}
	var err error
	for range producers {
		err = errors.Join(err, <-results)
	}
	return err
}

func sumOffsets(values []int64) int {
	total := 0
	for _, v := range values {
		total += int(v)
	}
	return total
}

func (c *throughputCopy) owners(ctx context.Context, t *testing.T) []string {
	groups, err := c.from.DescribeGroups(ctx, c.group)
	require.NoError(t, err)
	g := groups[c.group]
	require.NoError(t, g.Err)
	require.Equal(t, "Stable", g.State)
	require.Len(t, g.Members, c.Workers)
	owners := make([]string, c.Source)
	for _, m := range g.Members {
		assignment, ok := m.Assigned.AsConsumer()
		require.True(t, ok)
		require.Len(t, assignment.Topics, 1)
		assigned := assignment.Topics[0]
		require.Equal(t, c.src, assigned.Topic)
		require.NotEmpty(t, assigned.Partitions)
		for _, id := range assigned.Partitions {
			require.Empty(t, owners[id])
			owners[id] = m.MemberID
		}
	}
	require.NotContains(t, owners, "")
	return owners
}

func checkLeaders(ctx context.Context, t *testing.T, a *kadm.Client, name string, n, leaders int) {
	topics, err := a.ListTopics(ctx, name)
	require.NoError(t, err)
	require.Len(t, topics[name].Partitions, n)
	for id, p := range topics[name].Partitions {
		require.NoError(t, p.Err)
		require.Equal(t, int32(int(id)%leaders+1), p.Leader)
		require.Len(t, p.ISR, 3)
	}
}

func (c *throughputCopy) observe(ctx context.Context, t *testing.T, start time.Time, workers []*cliProcess) throughputSample {
	ends := destinationOffsets(t, c.to, c.dst, c.Destination)
	s := throughputSample{Seconds: time.Since(start).Seconds(), Output: make([]int64, c.Destination), Input: make([]int64, c.Source), Saved: make([]int64, c.Source)}
	for id, v := range ends {
		s.Output[id] = v
	}
	for id, v := range destinationOffsets(t, c.from, c.src, c.Source) {
		s.Input[id] = v
	}
	for _, p := range committedPartitions(t, c.from, c.group, c.src, c.Source) {
		s.Saved[p.Partition] = p.At
	}
	s.Owners = c.owners(ctx, t)
	if c.Leaders > 0 {
		checkLeaders(ctx, t, c.from, c.src, c.Source, c.Leaders)
		checkLeaders(ctx, t, c.to, c.dst, c.Destination, 3)
	}
	for _, p := range workers {
		require.False(t, p.finished())
		rss, err := rssSample(p.pid())
		require.NoError(t, err)
		s.RSS += rss * 1024
	}
	return s
}

func (c *throughputCopy) checkBacklog(t *testing.T, s throughputSample) {
	lag := map[string]int64{}
	for i, owner := range s.Owners {
		lag[owner] += s.Input[i] - s.Saved[i]
	}
	for _, n := range lag {
		require.Greater(t, n, int64(c.report.WorkerRecordCap), "input-limited worker")
	}
	c.report.MaxSampledCommitLag = max(c.report.MaxSampledCommitLag, sumOffsets(s.Input)-sumOffsets(s.Saved))
}

func (c *throughputCopy) drain(ctx context.Context, t *testing.T, workers []*cliProcess) {
	start := time.Now()
	for {
		offsets := committedPartitions(t, c.from, c.group, c.src, c.Source)
		saved := 0
		for _, p := range offsets {
			saved += int(p.At)
		}
		if saved == c.Count+c.Source {
			break
		}
		for _, p := range workers {
			require.False(t, p.finished())
		}
		require.NoError(t, ctx.Err())
		time.Sleep(100 * time.Millisecond)
	}
	r := c.report
	r.DrainSeconds = time.Since(start).Seconds()
	start = time.Now()
	for _, p := range workers {
		require.NoError(t, p.signal(os.Interrupt))
	}
	total := 0
	for _, p := range workers {
		require.NoError(t, p.wait(), p.logs())
		summary := summaryFrom(t, p.logs())
		total += summary.Confirmed
		r.PeakUncommittedRecords = max(r.PeakUncommittedRecords, summary.PeakRecords)
		r.PeakUncommittedBytes = max(r.PeakUncommittedBytes, summary.PeakBytes)
		r.ChildCPUSeconds += p.cpu().Seconds()
	}
	r.ShutdownSeconds = time.Since(start).Seconds()
	require.Equal(t, c.Count, total)
}
