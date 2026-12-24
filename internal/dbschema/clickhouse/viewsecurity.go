package clickhouse

import (
	"context"
	"fmt"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/chviewsecurity"
	"ptah.run/internal/readscope"
)

// viewSecurities reads whose rights each view runs with from its stored CREATE
// statement, the one place every supported server keeps it: system.tables has a
// definer column on 26.3 and 26.12 and none on 24.10. statements are those of
// subjects, in the same order. The first result holds nil for a view without
// the clause; the second records each view whose clause the read cannot
// describe, as an unrepresentable subject of [chschema.ViewSecurityKind].
//
// In a database the run built itself, a definer that is the account of the
// connection is marked as such: the server writes that name into a statement
// that names no account, so the name there does not come from the source.
func (r *Reader) viewSecurities(ctx context.Context, subjects []objectidentity.ID, statements []string) ([]*chschema.ObservedViewSecurity, []schemaext.SubjectCoverage, error) {
	securities := make([]*chschema.ObservedViewSecurity, len(statements))
	var limits []schemaext.SubjectCoverage
	named := false
	for i, statement := range statements {
		security, err := chviewsecurity.Stored(statement)
		if err != nil {
			limits = append(limits, schemaext.SubjectCoverage{Kind: chschema.ViewSecurityKind, Subject: subjects[i],
				Knowledge: schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: err.Error()}})
			continue
		}
		if security == nil {
			continue
		}
		securities[i] = &chschema.ObservedViewSecurity{ViewSecurity: *security}
		named = named || security.Definer != ""
	}
	if !named || !readscope.IsBuilt(ctx) {
		return securities, limits, nil
	}
	var account string
	if err := r.db.QueryRowContext(ctx, "SELECT currentUser()").Scan(&account); err != nil {
		return nil, nil, fmt.Errorf("read the account of the connection: %w", err)
	}
	for _, security := range securities {
		if security != nil && account != "" {
			security.OwnAccount = security.Definer == account
		}
	}
	return securities, limits, nil
}

// readViewSecurity records whose rights each of views runs with, as an
// observation attached to the view. statements are the stored CREATE
// statements of views, in the same order. It returns the views whose clause the
// read cannot describe.
func (r *Reader) readViewSecurity(ctx context.Context, views []catalog.View, statements []string) ([]schemaext.SubjectCoverage, error) {
	identities := objectidentity.NewBuilder(identifier.ForDialect(platform.ClickHouse))
	subjects := make([]objectidentity.ID, len(views))
	for i, view := range views {
		subjects[i] = identities.SchemaScopedParts(objectidentity.KindView, view.Schema, view.Name)
	}
	securities, limits, err := r.viewSecurities(ctx, subjects, statements)
	if err != nil {
		return nil, err
	}
	for i, security := range securities {
		if views[i].Facets, err = withViewSecurity(views[i].Facets, security); err != nil {
			return nil, fmt.Errorf("security of view %q: %w", views[i].Name, err)
		}
	}
	return limits, nil
}

// readMaterializedViewSecurity is [Reader.readViewSecurity] for materialized
// views.
func (r *Reader) readMaterializedViewSecurity(ctx context.Context, views []catalog.MaterializedView, stored []storedView) ([]schemaext.SubjectCoverage, error) {
	identities := objectidentity.NewBuilder(identifier.ForDialect(platform.ClickHouse))
	subjects := make([]objectidentity.ID, len(views))
	statements := make([]string, len(views))
	for i, view := range views {
		subjects[i] = identities.SchemaScopedParts(objectidentity.KindMatView, view.Schema, view.Name)
		statements[i] = stored[i].statement
	}
	securities, limits, err := r.viewSecurities(ctx, subjects, statements)
	if err != nil {
		return nil, err
	}
	for i, security := range securities {
		if views[i].Facets, err = withViewSecurity(views[i].Facets, security); err != nil {
			return nil, fmt.Errorf("security of materialized view %q: %w", views[i].Name, err)
		}
	}
	return limits, nil
}

// withViewSecurity returns facets with security beside them, and facets
// themselves for a view without the clause, for which security is nil.
func withViewSecurity(facets schemaext.Facets, security *chschema.ObservedViewSecurity) (schemaext.Facets, error) {
	if security == nil {
		return facets, nil
	}
	observed, err := schemaext.NewFacets(security)
	if err != nil {
		return schemaext.Facets{}, err
	}
	if observed, err = observed.WithTargetScope(chschema.ViewSecurityKind, platform.ClickHouse); err != nil {
		return schemaext.Facets{}, err
	}
	return facets.Merge(observed)
}
