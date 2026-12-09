package mysqlreport

import (
	"context"
	"fmt"
	"math"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/mysql/mysqlschema"
)

// PartitionService reports captured table partitioning. Its zero value is
// usable and safe for concurrent calls.
type PartitionService struct{}

// PartitionDefinitions returns independent omission labels and count
// metadata. The count describes captured values, never the completeness of a
// read.
func PartitionDefinitions() []schemaext.ReportDefinition {
	return []schemaext.ReportDefinition{{Kind: mysqlschema.PartitionKind, DisplayName: "MySQL table partitioning", Metrics: []schemaext.MetricDefinition{
		{Name: "mysql_table_partitions", Help: "partitions of a partitioned MySQL or MariaDB table"},
	}}}
}

// ReportValues validates the representation and returns one ordered report per
// table value, counting its partitions: the definitions it lists, or the count
// HASH and KEY state. Errors and cancellation expose no partial report. Nil
// context or invalid values wrap schemaext.ErrInvalidValue.
func (PartitionService) ReportValues(ctx context.Context, request schemaext.ReportingRequest) ([]schemaext.ValueReport, error) {
	if ctx == nil {
		return nil, fmt.Errorf("%w: reporting requires a context", schemaext.ErrInvalidValue)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	reports := make([]schemaext.ValueReport, 0, len(request.Values))
	for _, value := range request.Values {
		var partitioning mysqlschema.Partitioning
		var err error
		switch typed := value.(type) {
		case *mysqlschema.DesiredPartition:
			if request.Representation != schemaext.Desired {
				return nil, mismatchedPartition(value, request.Representation)
			}
			err, partitioning = mysqlschema.ValidateDesiredPartition(typed), mysqlschema.Partitioning(*typed)
		case *mysqlschema.ObservedPartition:
			if request.Representation != schemaext.Observed {
				return nil, mismatchedPartition(value, request.Representation)
			}
			err, partitioning = mysqlschema.ValidateObservedPartition(typed), mysqlschema.Partitioning(*typed)
		default:
			return nil, mismatchedPartition(value, request.Representation)
		}
		if err != nil {
			return nil, err
		}
		count := len(partitioning.Partitions)
		if partitioning.Count > 0 && partitioning.Count <= math.MaxInt32 {
			count = int(partitioning.Count)
		}
		reports = append(reports, schemaext.ValueReport{Kind: mysqlschema.PartitionKind,
			Counts: []schemaext.MetricCount{{Name: "mysql_table_partitions", Value: count}}})
	}
	return reports, ctx.Err()
}

func mismatchedPartition(value schemaext.Value, representation schemaext.Representation) error {
	return fmt.Errorf("%w: MySQL table partitioning report has mismatched value %T for %q", schemaext.ErrInvalidValue, value, representation)
}
