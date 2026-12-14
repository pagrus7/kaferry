// Read Kafka worker defaults from the source commit of the attested release.
package main

import (
	"encoding/json"
	"log"
	"os"

	"github.com/pagrus7/kaferry/src/internal/config"
)

func main() {
	worker := config.Defaults("").Worker
	if err := worker.Validate(); err != nil {
		log.Fatal(err)
	}
	err := json.NewEncoder(os.Stdout).Encode(map[string]any{
		"partition_record_cap": worker.PartitionRecordCap,
		"partition_byte_cap":   worker.PartitionByteCap,
		"record_cap":           worker.RecordCap,
		"byte_cap":             worker.ByteCap,
		"delivery_timeout":     worker.DeliveryTimeout.String(),
		"shutdown_timeout":     worker.ShutdownTimeout.String(),
		"idle_exit":            worker.IdleExit.String(),
		"progress_interval":    worker.ProgressInterval.String(),
	})
	if err != nil {
		log.Fatal(err)
	}
}
