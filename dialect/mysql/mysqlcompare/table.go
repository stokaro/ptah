package mysqlcompare

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/mysql/mysqlschema"
)

// TableService compares the options of MySQL and MariaDB tables. Its zero
// value is ready for concurrent use.
type TableService struct{}

// CompareFacets refuses to report agreement when a storage engine
// change would require a table rebuild that the planner cannot express.
func (TableService) CompareFacets(ctx context.Context, request schemaext.FacetComparisonRequest) (schemaext.FacetComparisonResult, error) {
	result, err := creationOptions[*mysqlschema.DesiredTable, *mysqlschema.ObservedTable]{
		name: "MySQL table options", kind: mysqlschema.TableKind, owner: objectidentity.KindTable,
	}.compare(ctx, request)
	if err != nil {
		return schemaext.FacetComparisonResult{}, err
	}
	for _, owner := range request.Owners {
		if !owner.Desired || !owner.Current || !request.Includes(mysqlschema.TableKind, owner.Subject) {
			continue
		}
		desired, _, err := schemaext.FacetAs[*mysqlschema.DesiredTable](facetsOf(request.Desired, owner.Subject), mysqlschema.TableKind)
		if err != nil {
			return schemaext.FacetComparisonResult{}, err
		}
		if desired == nil || desired.Engine == "" {
			continue
		}
		current, _, err := schemaext.FacetAs[*mysqlschema.ObservedTable](facetsOf(request.Current, owner.Subject), mysqlschema.TableKind)
		if err != nil {
			return schemaext.FacetComparisonResult{}, err
		}
		if current == nil || !strings.EqualFold(current.Engine, desired.Engine) {
			result.Undecided = append(result.Undecided, schemaext.UndecidedChange{Kind: mysqlschema.TableKind, Subject: owner.Subject, Reason: fmt.Sprintf("cannot plan a change to ENGINE=%s on an existing table", desired.Engine)})
		}
	}
	return result, ctx.Err()
}

// IndexService compares the options of MySQL and MariaDB indexes. Its zero
// value is ready for concurrent use.
type IndexService struct{}

// CompareFacets preserves parser settings for the index comparison.
func (IndexService) CompareFacets(ctx context.Context, request schemaext.FacetComparisonRequest) (schemaext.FacetComparisonResult, error) {
	return creationOptions[*mysqlschema.DesiredIndex, *mysqlschema.ObservedIndex]{
		name: "MySQL index options", kind: mysqlschema.IndexKind, owner: objectidentity.KindIndex,
	}.compare(ctx, request)
}

// creationOptions compares options a statement writes only when it creates
// their owner, D declared and O observed: it validates each value and plans
// no change.
type creationOptions[D, O schemaext.Value] struct {
	name  string
	kind  schemaext.Kind
	owner objectidentity.Kind
}

func (c creationOptions[D, O]) compare(ctx context.Context, request schemaext.FacetComparisonRequest) (schemaext.FacetComparisonResult, error) {
	if ctx == nil {
		return schemaext.FacetComparisonResult{}, fmt.Errorf("%w: comparison requires a context", schemaext.ErrInvalidValue)
	}
	if err := ctx.Err(); err != nil {
		return schemaext.FacetComparisonResult{}, err
	}
	if request.Target != platform.MySQL && request.Target != platform.MariaDB {
		return schemaext.FacetComparisonResult{}, fmt.Errorf("%w: %s comparison on %q", ptaherr.ErrUnsupportedDialect, c.name, request.Target)
	}
	if !slices.Equal(request.Kinds, []schemaext.Kind{c.kind}) {
		return schemaext.FacetComparisonResult{}, fmt.Errorf("%w: unsupported %s comparison kinds", schemaext.ErrInvalidValue, c.name)
	}
	for _, owner := range request.Owners {
		if owner.Subject.Kind != c.owner {
			return schemaext.FacetComparisonResult{}, fmt.Errorf("%w: %s attach to a %s, not %s", schemaext.ErrInvalidValue, c.name, c.owner, owner.Subject)
		}
	}
	for _, record := range request.Desired.Records {
		if _, _, err := schemaext.FacetAs[D](record.Values, c.kind); err != nil {
			return schemaext.FacetComparisonResult{}, err
		}
	}
	for _, record := range request.Current.Records {
		if _, _, err := schemaext.FacetAs[O](record.Values, c.kind); err != nil {
			return schemaext.FacetComparisonResult{}, err
		}
	}
	result := schemaext.FacetComparisonResult{Complete: true, Desired: request.Desired}
	result.Desired.Records = slices.Clone(result.Desired.Records)
	return result, ctx.Err()
}
