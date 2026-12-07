package clickhouse

import (
	"fmt"

	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
)

// ValidateMaterializedViewFacets checks the materialized view values this
// renderer consumes: a refresh schedule and a target table. An empty
// collection is valid. Any other active kind wraps ErrUnsupportedFeature; an
// observation or a malformed value wraps schemaext.ErrInvalidValue. Target
// selection happens before this call.
func ValidateMaterializedViewFacets(facets schemaext.Facets) error {
	if _, err := declaredRefresh(facets); err != nil {
		return err
	}
	_, err := declaredViewTarget(facets)
	return err
}

// refuseUnknownViewFacets refuses a facet kind the renderer does not write.
func refuseUnknownViewFacets(facets schemaext.Facets) error {
	for _, kind := range facets.Kinds() {
		if kind != chschema.RefreshKind && kind != chschema.ViewStorageKind {
			return fmt.Errorf("%w: ClickHouse materialized view facet %q is not supported", ptaherr.ErrUnsupportedFeature, kind)
		}
	}
	return nil
}

// declaredViewTarget returns the table the view sends its rows to, or nil
// when it keeps them in a table of its own.
func declaredViewTarget(facets schemaext.Facets) (*chschema.DesiredViewStorage, error) {
	if err := refuseUnknownViewFacets(facets); err != nil {
		return nil, err
	}
	value, _, err := schemaext.FacetAs[*chschema.DesiredViewStorage](facets, chschema.ViewStorageKind)
	if err != nil || value == nil {
		return nil, err
	}
	if _, err := value.Observed(); err != nil {
		return nil, err
	}
	return value, nil
}

// declaredRefresh returns the view's declared schedule, or nil when it
// declares none.
func declaredRefresh(facets schemaext.Facets) (*chschema.DesiredRefresh, error) {
	if err := refuseUnknownViewFacets(facets); err != nil {
		return nil, err
	}
	value, _, err := schemaext.FacetAs[*chschema.DesiredRefresh](facets, chschema.RefreshKind)
	if err != nil || value == nil {
		return nil, err
	}
	if err := chschema.ValidateDesiredRefresh(value); err != nil {
		return nil, err
	}
	return value, nil
}
