package mysqlreport

import (
	"context"
	"fmt"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/internal/ownerservice"
)

// IndexService reports captured index options. Its zero value is usable and
// safe for concurrent calls.
type IndexService struct{}

// IndexDefinitions returns independent omission labels and count metadata.
// The count describes captured values, never the completeness of a read.
func IndexDefinitions() []schemaext.ReportDefinition {
	return []schemaext.ReportDefinition{{Kind: mysqlschema.IndexKind, DisplayName: "MySQL index options", Metrics: []schemaext.MetricDefinition{
		{Name: "mysql_index_options", Help: "MySQL and MariaDB index options an index states"},
	}}}
}

// ReportValues validates the representation and returns one ordered report per
// index value, counting the options it states, as
// [TableService.ReportValues] does.
func (IndexService) ReportValues(ctx context.Context, request schemaext.ReportingRequest) ([]schemaext.ValueReport, error) {
	return ownerservice.Report(ctx, request, reportIndex)
}

func reportIndex(as schemaext.Representation, value schemaext.Value) (schemaext.ValueReport, error) {
	parser, err := reportedParser(value, as)
	if err != nil {
		return schemaext.ValueReport{}, err
	}
	count := 0
	if parser != "" {
		count = 1
	}
	return schemaext.ValueReport{Kind: mysqlschema.IndexKind,
		Counts: []schemaext.MetricCount{{Name: "mysql_index_options", Value: count}}}, nil
}

func reportedParser(value schemaext.Value, representation schemaext.Representation) (string, error) {
	switch value := value.(type) {
	case *mysqlschema.DesiredIndex:
		if representation == schemaext.Desired {
			return value.Parser, mysqlschema.ValidateDesiredIndex(value)
		}
	case *mysqlschema.ObservedIndex:
		if representation == schemaext.Observed {
			return value.Parser, mysqlschema.ValidateObservedIndex(value)
		}
	}
	return "", fmt.Errorf("%w: MySQL index options report has mismatched value %T for %q", schemaext.ErrInvalidValue, value, representation)
}
