package plan

import "github.com/pagrus7/kaferry/src/internal/sql"

func (p Plan) TimestampStopEnabled() bool { return p.DisorderMS() >= 0 }

func (p Plan) Finite() bool {
	return p.Source.Kind == sql.KindArchive || p.HasOffsetEnd() || p.WorkerStopAfterRecords > 0
}
