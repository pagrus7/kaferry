package inspect

import (
	"context"

	"github.com/pagrus7/kaferry/src/internal/config"
	"github.com/pagrus7/kaferry/src/internal/kafka"
	"github.com/pagrus7/kaferry/src/internal/plan"
	"github.com/pagrus7/kaferry/src/internal/sql"
)

func (s *Service) source(ctx context.Context, p plan.Plan, limits config.Worker, connection kafka.InspectionConnection, report *Report) ([]int32, error) {
	if p.Source.Kind == sql.KindArchive {
		info, err := s.archives.Source(p, report.Fingerprint, limits)
		if err != nil {
			return nil, err
		}
		report.Source.File = archiveSummary(info.ArchiveInspection)
		report.Source.File.Window = &info.Window
		report.Source.File.PositionRecords = &info.Position
		report.Warnings = append(report.Warnings, info.Warnings...)
		report.Source.File.Checkpoint, report.Source.File.CheckpointExists = info.CheckpointPath, &info.Saved
		report.Source.File.WindowOrigin = windowOrigin(p.Window, info.Saved, false)
		return info.Partitions, nil
	}
	if err := s.topicSource(ctx, p, connection, report); err != nil {
		return nil, err
	}
	ids := make([]int32, len(report.Partitions))
	for i, row := range report.Partitions {
		ids[i] = row.ID
	}
	return ids, nil
}

func (s *Service) topicSource(ctx context.Context, p plan.Plan, connection kafka.InspectionConnection, report *Report) error {
	saved := map[int32]kafka.SavedProgress{}
	if !p.OneOff {
		if err := connection.CheckMembers(ctx, p.Group, kafka.GroupProtocol(p, report.Fingerprint)); err != nil {
			return err
		}
		var err error
		saved, err = connection.Saved(ctx, p, report.Fingerprint)
		if err != nil {
			return err
		}
	}
	topic, err := connection.Describe(ctx, false)
	if err != nil {
		return err
	}
	selected, err := p.Partitions.Select(topic.Partitions)
	if err != nil {
		return &kafka.Conflict{Err: err}
	}
	report.StartRule = topicStartRule(p, selected, len(saved) > 0)
	report.Source.PartitionCount = len(topic.Partitions)
	located, err := s.positioning.New(connection, connection, p, report.Fingerprint, topic.TopicID).Locate(ctx, selected, saved)
	if err != nil {
		return err
	}
	var warnings []string
	report.Partitions, warnings = partitionRows(p, located, saved)
	report.Warnings = append(report.Warnings, warnings...)
	if hasPreviewEnd(report.Partitions) {
		report.Warnings = append(report.Warnings, "Unsaved LATEST ends are previews; execution resolves and saves them independently.")
	}

	return nil
}

func hasPreviewEnd(partitions []Partition) bool {
	for _, row := range partitions {
		if row.EndOrigin == "preview" {
			return true
		}
	}
	return false
}

func topicStartRule(p plan.Plan, partitions []int32, hasSaved bool) string {
	for _, id := range partitions {
		if bounds := p.OffsetRange(id); bounds != nil && bounds.Lower != nil {
			return "OFFSET"
		}
	}
	if p.Window.Lower != nil {
		return "WINDOW"
	}
	if !hasSaved && p.Start == "LATEST" {
		return "LATEST"
	}
	return "EARLIEST"
}
