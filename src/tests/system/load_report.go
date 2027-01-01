//go:build integration && load

package compat

import (
	"crypto/sha256"
	"debug/buildinfo"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

type throughputSample struct {
	Seconds float64  `json:"seconds"`
	Output  []int64  `json:"output"`
	Input   []int64  `json:"input"`
	Saved   []int64  `json:"saved"`
	Owners  []string `json:"owners"`
	RSS     int64    `json:"rss_bytes"`
}

// Reports are optional build artifacts, never part of the archive or CLI API.
type loadReport struct {
	SaveCount                uint64             `json:"save_count,omitempty"`
	SaveSeconds              float64            `json:"save_seconds,omitempty"`
	Scenario                 json.RawMessage    `json:"scenario,omitempty"`
	LogicalBytes             int64              `json:"logical_bytes,omitempty"`
	VerifiedRecords          int                `json:"verified_records,omitempty"`
	Samples                  []throughputSample `json:"samples,omitempty"`
	Endurance                *enduranceEvidence `json:"endurance,omitempty"`
	Workload                 workloadProfile    `json:"workload"`
	SourceCompressionRecords map[string]int64   `json:"source_compression_records,omitempty"`

	Test                             string        `json:"test"`
	ReadySeconds                     float64       `json:"ready_seconds,omitempty"`
	ArchivePayload                   string        `json:"archive_payload,omitempty"`
	ArchiveSourceFiles               int           `json:"archive_source_files,omitempty"`
	ArchiveReplayBlocks              int           `json:"archive_replay_blocks,omitempty"`
	ArchiveFormat                    string        `json:"archive_format,omitempty"`
	Kind                             string        `json:"kind"`
	Passed                           bool          `json:"passed"`
	Skipped                          bool          `json:"skipped"`
	Platform                         string        `json:"platform"`
	Client                           string        `json:"client"`
	FixtureClient                    string        `json:"fixture_client"`
	BinarySHA256                     string        `json:"binary_sha256,omitempty"`
	Records                          int           `json:"records"`
	WorkerStopAfterRecords           int           `json:"worker_stop_after_records,omitempty"`
	MeasurementMethod                string        `json:"measurement_method,omitempty"`
	ElapsedSeconds                   float64       `json:"elapsed_seconds"`
	RecordsPerSecond                 float64       `json:"records_per_second"`
	ChildCPUSeconds                  float64       `json:"child_cpu_seconds"`
	RSSSamples                       int           `json:"rss_samples,omitempty"`
	SampledPeakRSSBytes              int64         `json:"sampled_peak_rss_bytes"`
	WarmMedianRSSBytes               int64         `json:"warm_median_rss_bytes,omitempty"`
	FinalMedianRSSBytes              int64         `json:"final_median_rss_bytes,omitempty"`
	WorkerRecordCap                  int           `json:"worker_record_cap"`
	WorkerByteCap                    int64         `json:"worker_byte_cap"`
	PeakUncommittedRecords           int           `json:"peak_uncommitted_records"`
	PeakUncommittedBytes             int64         `json:"peak_uncommitted_bytes"`
	SourcePartitions                 int           `json:"source_partitions"`
	DestinationPartitions            int           `json:"destination_partitions"`
	MaxSampledCommitLag              int           `json:"max_sampled_commit_lag,omitempty"`
	ShutdownSeconds                  float64       `json:"shutdown_seconds,omitempty"`
	Bursts                           int           `json:"bursts,omitempty"`
	DestinationStalls                int           `json:"destination_stalls,omitempty"`
	Delivery                         *soakDelivery `json:"delivery,omitempty"`
	PublishingSeconds                float64       `json:"publishing_seconds,omitempty"`
	DrainSeconds                     float64       `json:"drain_seconds,omitempty"`
	MaxSampledDestinationLag         *int          `json:"max_sampled_destination_lag,omitempty"`
	FinalDestinationLag              *int          `json:"final_destination_lag,omitempty"`
	MaxSampledDestinationConsumerLag *int64        `json:"max_sampled_destination_consumer_lag,omitempty"`
	FinalDestinationConsumerLag      *int64        `json:"final_destination_consumer_lag,omitempty"`
	cli                              *cliProcess
}

//nolint:gocognit,nestif // Grandfathered harness complexity.
func newLoadReport(t *testing.T, kind string) *loadReport {
	t.Helper()
	r := &loadReport{Test: t.Name(), Kind: kind, Platform: runtime.GOOS + "/" + runtime.GOARCH,
		FixtureClient: "franz-go", Workload: defaultWorkloadProfile()}
	if directory := os.Getenv("KAFERRY_REPORT_DIR"); directory != "" {
		// Register temporary-file removal first. Cleanup then stops processes and
		// collects their logs before removing this test's temporary directories.
		_ = t.TempDir()
		t.Cleanup(func() {
			if r.cli != nil {
				binaryPath := r.cli.command.Path
				info, err := buildinfo.ReadFile(binaryPath)
				if err != nil {
					t.Error("read tested binary build information:", err)
				} else {
					for _, dep := range info.Deps {
						if dep.Path == "github.com/twmb/franz-go" {
							r.Client = dep.Path + " " + dep.Version
						}
					}
				}
				data, err := os.ReadFile(binaryPath)
				if err != nil {
					t.Error("hash tested binary:", err)
				} else {
					r.BinarySHA256 = fmt.Sprintf("%x", sha256.Sum256(data))
				}
			}
			prefix := filepath.Join(directory, fmt.Sprintf("%s-%x", kind, sha256.Sum256([]byte(t.Name()))))
			if err := os.MkdirAll(directory, 0755); err != nil {
				t.Error("create build report directory:", err)
				return
			}
			if r.cli != nil {
				data, err := os.ReadFile(r.cli.output)
				if err != nil {
					t.Error("read CLI build log:", err)
				} else if err := os.WriteFile(prefix+".cli.log", data, 0644); err != nil {
					t.Error("write CLI build log:", err)
				}
			}
			r.Passed, r.Skipped = !t.Failed() && !t.Skipped(), t.Skipped()
			data, err := json.MarshalIndent(r, "", "  ")
			if err == nil {
				err = os.WriteFile(prefix+".metrics.json", append(data, '\n'), 0644)
			}
			if err != nil {
				t.Error("write build report:", err)
			}
		})
	}
	return r
}
