package streams

import (
	"fmt"

	"github.com/dexadata/dexaflow/internal/domain"
)

// sinkClass is the guarantee a sink gives one load mode (ADR 0127 item 7).
type sinkClass int

// The sink classes. The zero value is no entry: the format or the mode is
// not supported.
const (
	// transactional writes data, commit id and cursor in one transaction.
	transactional sinkClass = iota + 1
	// idempotent publishes in one conditional write carrying the commit id.
	idempotent
	// atLeastOnce is neither: a superseded commit attempt can apply twice.
	atLeastOnce
)

// sinkClasses is the class of each sink format per load mode. A new sink
// adds its row here; CheckSink refuses what its class cannot guarantee.
// Parquet on object storage publishes one manifest with a create only
// precondition, so it is idempotent in every mode (ADR 0127, consequences).
var sinkClasses = map[domain.StreamFormat]map[domain.StreamMode]sinkClass{
	domain.StreamFormatParquet: {
		domain.StreamModeReplace: idempotent,
		domain.StreamModeAppend:  idempotent,
		domain.StreamModeMerge:   idempotent,
	},
}

// CheckSink refuses a stream whose sink format and mode have no class in
// sinkClasses, and, on an at least once sink, a merge or an incremental
// stream, which that class cannot keep exactly once (ADR 0127 item 7).
func CheckSink(name string, s *domain.StreamConfig) error {
	format := orDefault(s.Sink.Format, domain.StreamFormatParquet)
	mode := orDefault(s.Mode, domain.StreamModeReplace)
	class := sinkClasses[format][mode]
	switch {
	case class == 0:
		return fmt.Errorf("%w: streams.%s: there is no sink for format %q in mode %q",
			domain.ErrInvalidStream, name, format, mode)
	case class == atLeastOnce && (mode == domain.StreamModeMerge || s.CursorColumn != ""):
		return fmt.Errorf("%w: streams.%s: the %q sink is at least once, so it refuses mode merge and cursor_column (ADR 0127)",
			domain.ErrInvalidStream, name, format)
	}
	return nil
}
