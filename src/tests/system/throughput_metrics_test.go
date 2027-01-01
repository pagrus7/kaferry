//go:build integration && load

package compat

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	collector "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	"google.golang.org/protobuf/proto"
)

// Keep the last cumulative histogram for each worker. A retry or periodic
// export must not count a progress save twice.
func (c *throughputCopy) saveReceiver(t *testing.T) string {
	r := c.report
	for _, entry := range os.Environ() {
		name, _, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(name, "OTEL_") {
			t.Setenv(name, "")
			require.NoError(t, os.Unsetenv(name))
		}
	}
	type total struct {
		count   uint64
		seconds float64
	}
	var mu sync.Mutex
	latest := map[string]total{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var batch collector.ExportMetricsServiceRequest
		data, err := io.ReadAll(http.MaxBytesReader(w, req.Body, 1<<20))
		if err != nil || proto.Unmarshal(data, &batch) != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		for _, resource := range batch.ResourceMetrics {
			id := ""
			for _, a := range resource.GetResource().GetAttributes() {
				if a.Key == "service.instance.id" {
					id = a.Value.GetStringValue()
				}
			}
			for _, scope := range resource.ScopeMetrics {
				for _, metric := range scope.Metrics {
					if id == "" || metric.Name != "kaferry.progress.save.duration" {
						continue
					}
					points := metric.GetHistogram().GetDataPoints()
					if len(points) != 1 {
						t.Errorf("expected one save duration series, got %d", len(points))
						continue
					}
					dp := points[0]
					if dp.Count > latest[id].count {
						latest[id] = total{dp.Count, dp.GetSum()}
					}
				}
			}
		}
		w.Header().Set("Content-Type", "application/x-protobuf")
	}))
	t.Cleanup(func() {
		server.Close()
		if t.Failed() {
			return
		}
		require.Len(t, latest, c.Workers, "missing progress-save histograms")
		for _, s := range latest {
			r.SaveCount += s.count
			r.SaveSeconds += s.seconds
		}
	})
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", server.URL+"/v1/metrics")
	t.Setenv("OTEL_METRIC_EXPORT_INTERVAL", "600000")
	config := filepath.Join(t.TempDir(), "worker.toml")
	settings := fmt.Sprintf(`[metrics]
enabled=true
[worker]
record_cap=%d
byte_cap=%d
partition_record_cap=%d
partition_byte_cap=%d
`, c.Worker.Records, c.Worker.Bytes, c.Worker.PartRecords, c.Worker.PartBytes)
	require.NoError(t, os.WriteFile(config, []byte(settings), 0600))
	return config
}
