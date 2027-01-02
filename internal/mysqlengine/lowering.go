package mysqlengine

import (
	"context"
	"fmt"
	"slices"

	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemapreparation"
	"ptah.run/dialect/mysql/mysqlschema"
)

// Lowering puts the common engine of a declared table among the options the
// MySQL owner compares. Its zero value is ready for concurrent use.
type Lowering struct{}

// LowerDesired returns the desired schema with the engine each table declares
// for every target in the table's [mysqlschema.DesiredTable], bound to the
// request's target, and the desired schema itself where no table needs it. The
// reader reports an engine there, so without this a comparison reads a table
// of another engine as the declared one. A table whose options name an engine
// keeps it, and so does one whose options are not the target's. An engine that
// is no name wraps [schemaext.ErrInvalidValue] and names the table.
func (Lowering) LowerDesired(ctx context.Context, request schemapreparation.LoweringRequest) (*schemamodel.Database, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !slices.Contains(mysqlschema.Targets(), request.Target) {
		return nil, fmt.Errorf("%w: MySQL table engine on %q", ptaherr.ErrUnsupportedDialect, request.Target)
	}
	var tables []schemamodel.Table
	for i, table := range request.Desired.Tables {
		facets, lowered, err := withCommonEngine(table, request.Target)
		if err != nil {
			return nil, fmt.Errorf("table %q: %w", table.QualifiedName(), err)
		}
		if !lowered {
			continue
		}
		if tables == nil {
			tables = slices.Clone(request.Desired.Tables)
		}
		tables[i].Facets = facets
	}
	if tables == nil {
		return request.Desired, nil
	}
	result := *request.Desired
	result.Tables = tables
	return &result, nil
}

// withCommonEngine returns the facets of table with its common engine among the
// MySQL options, and whether that changed them.
func withCommonEngine(table schemamodel.Table, target string) (schemaext.Facets, bool, error) {
	if table.Engine == "" {
		return table.Facets, false, nil
	}
	held, found, err := schemaext.FacetAs[*mysqlschema.DesiredTable](table.Facets, mysqlschema.TableKind)
	if err != nil {
		return schemaext.Facets{}, false, err
	}
	declared, err := Declared(table)
	switch {
	case err != nil:
		return schemaext.Facets{}, false, err
	case declared == nil || (held != nil && *declared == *held):
		return table.Facets, false, nil
	case found:
		facets, err := table.Facets.Replace(declared)
		return facets, err == nil, err
	case slices.Contains(table.Facets.DeclaredKinds(), mysqlschema.TableKind):
		return table.Facets, false, nil
	}
	facets, err := table.Facets.With(declared)
	if err != nil {
		return schemaext.Facets{}, false, err
	}
	facets, err = facets.WithTargetScope(mysqlschema.TableKind, target)
	return facets, err == nil, err
}
