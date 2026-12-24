package clickhouse

import (
	"fmt"

	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/chkey"
)

// ValidateMaterializedViewFacets checks the materialized view values this
// renderer consumes: a refresh schedule and the view's storage. An empty
// collection is valid. Any other active kind wraps ErrUnsupportedFeature; an
// observation or a malformed value wraps schemaext.ErrInvalidValue. Target
// selection happens before this call.
func ValidateMaterializedViewFacets(facets schemaext.Facets) error {
	if _, err := declaredRefresh(facets); err != nil {
		return err
	}
	_, err := declaredViewStorage(facets)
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

// declaredViewStorage returns the storage the view declares, or nil when it
// declares none and keeps its rows in a table with
// [chschema.DefaultInnerStorage].
func declaredViewStorage(facets schemaext.Facets) (*chschema.DesiredViewStorage, error) {
	if err := refuseUnknownViewFacets(facets); err != nil {
		return nil, err
	}
	value, _, err := schemaext.FacetAs[*chschema.DesiredViewStorage](facets, chschema.ViewStorageKind)
	if err != nil || value == nil {
		return nil, err
	}
	if err := chschema.ValidateDesiredViewStorage(value); err != nil {
		return nil, err
	}
	return value, nil
}

// viewStorageClause is the clause between a view's name and AS that says where
// the view keeps its rows: `TO <table>`, or `ENGINE = <engine>` and the clauses
// of the view's own table. TO and ENGINE exclude each other: measured on 26.11,
// a statement with both is answered Code: 62, you can't declare both 'TO
// [db].[table]' and 'ENGINE'.
//
// The view's own storage passes the checks a table's does, because the server
// creates a table from it. Two checks of a table are left to the server, which
// refuses the statement: whether a key element is Nullable, and whether a TTL
// covers a key column, both of which take the types of columns that a view
// states only through its query. A column list the view states is written as it
// is, in front of the engine.
func (r *Renderer) viewStorageClause(view string, facets schemaext.Facets) (string, error) {
	storage, err := declaredViewStorage(facets)
	if err != nil {
		return "", fmt.Errorf("clickhouse: materialized view %q: %w", view, err)
	}
	if storage == nil {
		return chschema.DefaultInnerStorage().Clause(), nil
	}
	inner := storage.Inner
	if inner == nil {
		return storage.ViewTarget.Clause(), nil
	}
	spec := tableEngineSpec{
		engine: inner.Engine, orderBy: inner.OrderBy, primaryKey: inner.PrimaryKey, partitionBy: inner.PartitionBy,
		sampleBy: inner.SampleBy, ttl: inner.TTL, settings: inner.Settings,
	}
	owner := fmt.Sprintf("materialized view %q", view)
	if err := refuseMySQLFamilyEngine(owner, spec.engine); err != nil {
		return "", err
	}
	if spec.isMergeTreeFamily() && spec.orderBy == "" {
		return "", fmt.Errorf("clickhouse: %s uses engine %s which requires ORDER BY", owner, spec.engine)
	}
	if err := r.validateEngineSpec(owner, spec); err != nil {
		return "", err
	}
	if err := chkey.RefuseQuotedNot(r.caps, "the column list of "+owner, inner.Columns); err != nil {
		return "", err
	}
	return inner.Clause(), nil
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
