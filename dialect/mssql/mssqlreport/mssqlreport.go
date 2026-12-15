// Package mssqlreport counts captured SQL Server security policies and
// routine options for inventory and omission reports. It reads only the
// values it is handed.
package mssqlreport

import (
	"context"
	"fmt"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/mssql/mssqlschema"
)

// Service reports security policy values. Its zero value is ready for
// concurrent use.
type Service struct{}

// Definitions returns the report definition of the security policy model.
func Definitions() []schemaext.ReportDefinition {
	return []schemaext.ReportDefinition{
		{Kind: mssqlschema.SecurityPolicyKind, DisplayName: "security policies", Metrics: []schemaext.MetricDefinition{
			{Name: "security_policies", Help: "SQL Server security policies"},
			{Name: "security_predicates", Help: "Predicates SQL Server security policies bind to tables"},
		}},
	}
}

// ReportValues counts each policy once and its predicates, in input order. A
// value of the other representation, or an invalid one, is refused.
func (Service) ReportValues(ctx context.Context, request schemaext.ReportingRequest) ([]schemaext.ValueReport, error) {
	if ctx == nil {
		return nil, fmt.Errorf("%w: reporting requires a context", schemaext.ErrInvalidValue)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	reports := make([]schemaext.ValueReport, 0, len(request.Values))
	for _, value := range request.Values {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		predicates, err := count(value, request.Representation)
		if err != nil {
			return nil, err
		}
		reports = append(reports, schemaext.ValueReport{Kind: value.Kind(), Counts: []schemaext.MetricCount{
			{Name: "security_policies", Value: 1}, {Name: "security_predicates", Value: predicates},
		}})
	}
	return reports, ctx.Err()
}

func count(value schemaext.Value, representation schemaext.Representation) (int, error) {
	switch typed := value.(type) {
	case *mssqlschema.DesiredSecurityPolicy:
		if representation == schemaext.Desired {
			return len(typed.Predicates), mssqlschema.ValidateDesiredSecurityPolicy(typed)
		}
	case *mssqlschema.ObservedSecurityPolicy:
		if representation == schemaext.Observed {
			return len(typed.Predicates), mssqlschema.ValidateObservedSecurityPolicy(typed)
		}
	}
	return 0, fmt.Errorf("%w: security policy report has mismatched value %T for %q", schemaext.ErrInvalidValue, value, representation)
}

// RoutineOptionsService reports the options a SQL Server routine's header
// writes ([mssqlschema.RoutineOptionsKind]). Its zero value is ready for
// concurrent use.
type RoutineOptionsService struct{}

// RoutineOptionsDefinitions returns the report definition of the routine
// options facet. Each call returns an independent definition.
func RoutineOptionsDefinitions() []schemaext.ReportDefinition {
	return []schemaext.ReportDefinition{
		{Kind: mssqlschema.RoutineOptionsKind, DisplayName: "routine options", Metrics: []schemaext.MetricDefinition{
			{Name: "mssql_routine_options", Help: "SQL Server routines that state EXECUTE AS a user, SCHEMABINDING, RECOMPILE or RETURNS NULL ON NULL INPUT"},
		}},
	}
}

// ReportValues counts each routine options facet once, in input order. An
// inspect hands every facet of a routine to the report batch, and a facet with
// no report refuses the whole batch: a schema-bound function, which every
// security policy needs, stopped schema inspect in every format but JSON. A
// value of the other representation, an invalid value and cancellation return
// no partial report.
func (RoutineOptionsService) ReportValues(ctx context.Context, request schemaext.ReportingRequest) ([]schemaext.ValueReport, error) {
	if ctx == nil {
		return nil, fmt.Errorf("%w: reporting requires a context", schemaext.ErrInvalidValue)
	}
	reports := make([]schemaext.ValueReport, 0, len(request.Values))
	for _, value := range request.Values {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := routineOptions(value, request.Representation); err != nil {
			return nil, err
		}
		reports = append(reports, schemaext.ValueReport{Kind: value.Kind(), Counts: []schemaext.MetricCount{{Name: "mssql_routine_options", Value: 1}}})
	}
	return reports, ctx.Err()
}

func routineOptions(value schemaext.Value, representation schemaext.Representation) error {
	switch typed := value.(type) {
	case *mssqlschema.DesiredRoutineOptions:
		if representation == schemaext.Desired {
			return mssqlschema.ValidateDesiredRoutineOptions(typed)
		}
	case *mssqlschema.ObservedRoutineOptions:
		if representation == schemaext.Observed {
			return mssqlschema.ValidateObservedRoutineOptions(typed)
		}
	}
	return fmt.Errorf("%w: routine options report has mismatched value %T for %q", schemaext.ErrInvalidValue, value, representation)
}
