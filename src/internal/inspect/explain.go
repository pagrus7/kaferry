package inspect

import (
	"context"
	"time"

	"github.com/pagrus7/kaferry/src/internal/archive/io"
	"github.com/pagrus7/kaferry/src/internal/config"
	core "github.com/pagrus7/kaferry/src/internal/copy"
	"github.com/pagrus7/kaferry/src/internal/kafka"
	"github.com/pagrus7/kaferry/src/internal/plan"
	"github.com/pagrus7/kaferry/src/internal/sql"
)

type KafkaFactory interface {
	OpenInspection(context.Context, plan.Endpoint) (kafka.InspectionConnection, error)
}
type Archives interface {
	Source(plan.Plan, string, config.Worker) (archiveio.SourceInspection, error)
	Destination(string) (archiveio.ArchiveInspection, error)
}
type Explainer interface {
	Explain(context.Context, plan.Plan, config.Worker, core.StopObserver) (Report, error)
}
type Service struct {
	kafka       KafkaFactory
	archives    Archives
	positioning kafka.PositionerFactory
}

func NewExplainer(kafkaFactory KafkaFactory, archives Archives, positioning kafka.PositionerFactory) *Service {
	return &Service{kafka: kafkaFactory, archives: archives, positioning: positioning}
}

func (s *Service) Explain(ctx context.Context, p plan.Plan, limits config.Worker, stop core.StopObserver) (report Report, result error) {
	if err := ctx.Err(); err != nil {
		return report, err
	}
	report = Report{Version: 3, Group: p.Group, OneOff: p.OneOff, EndRule: endRule(p), WorkerStopAfterRecords: p.WorkerStopAfterRecords, StartRule: p.Start, RecordErrors: ErrorPolicies{p.Policies.MissingTimestamp, p.Policies.RejectedTimestamp, p.Policies.OtherRecord}, Partitions: []Partition{}, Warnings: []string{}}
	if d := p.DisorderMS(); p.TimestampStopEnabled() && p.Window.Upper != nil {
		report.MaxOutOfOrderMS = &d
	}
	report.Offsets, report.PartitionOffsets = p.Offsets, p.PartitionOffsets
	if p.OneOff {
		report.Group = "ONE_OFF"
	}
	stop.Stage("inspecting source metadata")
	source, sourceInfo, err := s.open(ctx, p.Source, false, p.Partitions, stop)
	if err != nil {
		return report, err
	}
	defer closeConnection(source, stop, &result)
	report.Source = sourceInfo
	report.Source.PartitionFilter = p.Partitions
	stop.Stage("inspecting destination metadata")
	destination, destinationInfo, err := s.open(ctx, p.Destination, true, nil, stop)
	if err != nil {
		return report, err
	}
	defer closeConnection(destination, stop, &result)
	report.Destination = destinationInfo
	report.Fingerprint, err = p.Fingerprint(sourceInfo.ClusterID, destinationInfo.ClusterID, destinationInfo.TopicID)
	if err != nil {
		return report, &kafka.Conflict{Err: err}
	}
	stop.Stage("inspecting saved progress")
	ids, err := s.source(ctx, p, limits, source, &report)
	if err != nil {
		return report, err
	}
	if p.Destination.PreservesPartitions() {
		if err = plan.CheckPartitions(ids, report.Destination.PartitionCount); err != nil {
			return report, &kafka.Conflict{Err: err}
		}
	}
	stop.Stage("inspecting destination archive")
	if p.Destination.Kind == sql.KindArchive {
		info, err := s.archives.Destination(p.Destination.Name)
		if err != nil {
			return report, err
		}
		report.Destination.File = archiveSummary(info)
	}
	addWarnings(&report)
	return report, ctx.Err()
}

func endRule(p plan.Plan) string {
	switch {
	case p.Source.Kind == sql.KindArchive:
		return "EOF"
	case p.Follow:
		return "FOLLOW"
	case len(p.PartitionOffsets) > 0 || p.Offsets != nil && p.Offsets.Upper != nil:
		return "OFFSET"
	default:
		return "LATEST"
	}
}

func (s *Service) open(ctx context.Context, endpoint plan.Endpoint, configuration bool, filter *plan.PartitionFilter, stop core.StopObserver) (kafka.InspectionConnection, Endpoint, error) {
	info := Endpoint{Kind: endpoint.Kind, Name: endpoint.Name, Format: endpoint.Format, Connection: endpoint.Alias}
	if endpoint.Kind != sql.KindTopic {
		return nil, info, nil
	}
	connection, err := s.kafka.OpenInspection(ctx, endpoint)
	if err != nil {
		return nil, info, err
	}
	topic, err := connection.Describe(ctx, configuration)
	if err == nil && filter != nil {
		if _, selectionErr := filter.Select(topic.Partitions); selectionErr != nil {
			err = &kafka.Conflict{Err: selectionErr}
		}
	}
	if err != nil {
		closeConnection(connection, stop, &err)
		return nil, info, err
	}
	if configuration {
		info.Partitioning = endpoint.Partitioning
		if endpoint.PreservesPartitions() {
			info.Partitioning = plan.Preserve
		}
	}
	info.ClusterID, info.TopicID, info.PartitionCount, info.TimestampType = topic.ClusterID, topic.TopicID, len(topic.Partitions), topic.TimestampType
	return connection, info, nil
}

func closeConnection(connection kafka.InspectionConnection, stop core.StopObserver, result *error) {
	if connection == nil {
		return
	}
	stop.Begin()
	stop.Stage("closing inspection connection")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	*result = core.CleanupResult(*result, "close inspection connection", connection.Close(ctx))
}

func archiveSummary(info archiveio.ArchiveInspection) *ArchiveSummary {
	return &ArchiveSummary{Exists: info.Exists, SizeBytes: info.Size, FileCount: info.FileCount}
}

func addWarnings(r *Report) {
	if r.Destination.Kind != sql.KindTopic {
		return
	}
	switch r.Destination.TimestampType {
	case "LogAppendTime":
		r.Warnings = append(r.Warnings, "Destination LogAppendTime replaces copied timestamps with broker time.")
	case "":
		r.Warnings = append(r.Warnings, "Destination timestamp policy is unreadable; related checks remain unavailable.")
	}
}
