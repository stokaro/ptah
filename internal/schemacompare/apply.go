package schemacompare

import (
	"context"
	"fmt"
	"io"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/schemascope"
)

// ScopedApplyStates keeps each selected state with its own selection report and error.
type ScopedApplyStates struct {
	Current        *catalog.Database
	Desired        *schemamodel.Database
	CurrentReports atlasfilter.ScopeReports
	DesiredReports atlasfilter.ScopeReports
	CurrentErr     error
	DesiredErr     error
}

// ProjectLiveStates captures the bindings of both sides of a comparison with a
// live read and projects both through scope, once the names scope and desired
// spell are paired with current on target; see [pairedSelection]. An empty
// selection is not an error here: it stays in the result, for the caller that
// can see both sides.
func ProjectLiveStates(
	ctx context.Context,
	runtime any,
	dialect string,
	target schemascope.Target,
	current *catalog.Database,
	desired *schemamodel.Database,
	scope atlasfilter.Scope,
) (ScopedApplyStates, error) {
	selection, err := pairedSelection(ctx, target, scope, current, desired)
	if err != nil {
		return ScopedApplyStates{}, err
	}
	scope, desired = selection.scope, selection.desired
	if target.Info.WholeServer {
		if err := requireServerDatabases(desired, scope); err != nil {
			return ScopedApplyStates{}, err
		}
	}
	scope.LiveKeys = atlasfilter.KeysOf(current)
	scope.Bindings, err = ScopeBindings(ctx, runtime, dialect, selection.identifiers, scope, DatabaseSide(current), generatedSide(desired))
	if err != nil {
		return ScopedApplyStates{}, err
	}
	if scope.ForeignKeyIndexes, err = ScopeForeignKeyIndexes(runtime, dialect); err != nil {
		return ScopedApplyStates{}, err
	}
	scoped := scopeApplyStates(current, desired, scope)
	if scoped.CurrentErr != nil && !EmptySelection(scoped.CurrentErr) {
		return ScopedApplyStates{}, scoped.CurrentErr
	}
	if scoped.DesiredErr != nil && !EmptySelection(scoped.DesiredErr) {
		return ScopedApplyStates{}, scoped.DesiredErr
	}
	return scoped, nil
}

// requireServerDatabases is [schemaprep.RequireServerDatabases] for the desired
// state of a whole server that a positive selection is about to narrow. A
// selection keeps the objects of the databases it names and drops one that
// names no database without a word, so the refusal the comparison gives comes
// too late: with --schemas app, a file that forgets the database of table t is
// planned as the drop of app.t. An object the exclusion leaves out is not asked
// about.
func requireServerDatabases(desired *schemamodel.Database, scope atlasfilter.Scope) error {
	kept, _, err := atlasfilter.ExcludeGeneratedScopeReport(desired, scope)
	if err != nil {
		return err
	}
	return schemaprep.RequireServerDatabases(kept, scope.Dialect)
}

func scopeApplyStates(
	current *catalog.Database,
	desired *schemamodel.Database,
	scope atlasfilter.Scope,
) ScopedApplyStates {
	project := func(scope atlasfilter.Scope) ScopedApplyStates {
		projectedCurrent, currentReports, currentErr := ScopeDatabaseSide(current, scope, "current schema")
		projectedDesired, desiredReports, desiredErr := scopeGeneratedSide(desired, scope, "desired schema")
		pairApplySchemas(current, desired, projectedCurrent, projectedDesired)
		return ScopedApplyStates{
			Current:        projectedCurrent,
			Desired:        projectedDesired,
			CurrentReports: currentReports,
			DesiredReports: desiredReports,
			CurrentErr:     currentErr,
			DesiredErr:     desiredErr,
		}
	}

	result := project(scope)
	if result.CurrentErr != nil && !EmptySelection(result.CurrentErr) ||
		result.DesiredErr != nil && !EmptySelection(result.DesiredErr) {
		return result
	}
	supportScope, supportChanged := extensionSupportScope(
		scope,
		result.CurrentReports.Selection,
		result.DesiredReports.Selection,
	)
	pairScope, requirementsChanged := requirementScope(supportScope, result.DesiredReports.Selection, result.CurrentReports.Selection)
	if !supportChanged && !requirementsChanged {
		return result
	}
	return project(pairScope)
}

// pairApplySchemas keeps a schema on both projected sides of a comparison
// wherever one side's projection kept it and the other side has it; see
// [atlasfilter.PairSchemas].
func pairApplySchemas(
	current *catalog.Database,
	desired *schemamodel.Database,
	projectedCurrent *catalog.Database,
	projectedDesired *schemamodel.Database,
) {
	if current == nil || desired == nil || projectedCurrent == nil || projectedDesired == nil {
		return
	}
	// A desired schema declares a database through an object in it as well as
	// through a schema block, as the comparison reads it.
	currentKept, desiredKept := CatalogSchemaNames(projectedCurrent), ModelSchemaNames(schemaprep.ServerDatabases(projectedDesired))
	projectedCurrent.Schemas = atlasfilter.PairSchemas(current.Schemas, projectedCurrent.Schemas, desiredKept, CatalogSchemaName)
	projectedDesired.Schemas = atlasfilter.PairSchemas(schemaprep.ServerDatabases(desired), projectedDesired.Schemas, currentKept, modelSchemaName)
}

// CatalogSchemaName returns a catalog schema name for schema pairing.
func CatalogSchemaName(schema catalog.Schema) string { return schema.Name }

func modelSchemaName(schema schemamodel.Schema) string { return schema.Name }

// ModelSchemaNames collects schema names in model order.
func ModelSchemaNames(schemas []schemamodel.Schema) []string {
	names := make([]string, 0, len(schemas))
	for _, schema := range schemas {
		names = append(names, schema.Name)
	}
	return names
}

// CatalogSchemaNames returns the names of the schemas database holds.
func CatalogSchemaNames(database *catalog.Database) []string {
	names := make([]string, 0, len(database.Schemas))
	for _, schema := range database.Schemas {
		names = append(names, schema.Name)
	}
	return names
}

// ReportUnmanagedOwnerPrivileges writes one line for each declared object whose
// owner lacks privileges PostgreSQL gives an owner by default, which the desired
// state does not manage. Ptah plans nothing for them, and the line keeps a
// synced result from reading as if the owner held them (stokaro/ptah#5765).
func ReportUnmanagedOwnerPrivileges(diagnostics io.Writer, deviations []difftypes.OwnerPrivilegeDeviation) {
	if diagnostics == nil {
		return
	}
	for _, deviation := range deviations {
		_, _ = fmt.Fprintln(diagnostics, "UNMANAGED: "+deviation.Note())
	}
}

// ReportUnmanagedFeatures writes one line for each feature object the database
// holds that the desired state does not manage. Ptah plans nothing for them,
// and the line keeps a synced result from reading as if the schema described
// them.
func ReportUnmanagedFeatures(diagnostics io.Writer, objects []schemaext.UnmanagedObject) {
	if diagnostics == nil {
		return
	}
	for _, object := range objects {
		_, _ = fmt.Fprintln(diagnostics, "UNMANAGED: "+object.Note())
	}
}

// ReportUnvalidated writes one line when a comparison took the desired state
// without its engine's check of the declaration as a whole, because the
// engine of target offers no schema validation service; see
// [difftypes.SchemaDiff.UnvalidatedTarget]. An empty target writes nothing.
// The line keeps a plan from reading as checked by the engine when only each
// declared value was.
func ReportUnvalidated(diagnostics io.Writer, target string) {
	if diagnostics == nil || target == "" {
		return
	}
	_, _ = fmt.Fprintf(diagnostics, "warning: the %s engine offers no schema validation, so nothing checked the declaration "+
		"as a whole before planning; the engine refuses an object it cannot hold only when the plan runs\n", target)
}

// ReportUndecidedExpressions writes one line that names the generated columns
// and the indexes whose expression a comparison could not decide
// ([difftypes.SchemaDiff.UndecidedExpressions]), so that a synced result does
// not read as if the expressions agreed. Without one it writes nothing.
func ReportUndecidedExpressions(diagnostics io.Writer, objects []difftypes.UndecidedExpression) {
	if diagnostics == nil || len(objects) == 0 {
		return
	}
	names := make([]string, 0, len(objects))
	for _, object := range objects {
		names = append(names, object.String())
	}
	_, _ = fmt.Fprintf(diagnostics, "warning: expression not compared: %s; the server stores its own spelling of an expression, so the declared one "+
		"may differ from the one it holds; declare the expression as `ptah schema inspect` prints it, or, for a generated column, "+
		"give `ptah schema compare` a dev database to ask\n", strings.Join(names, ", "))
}

// ReportUnmanagedRoleMemberships writes one line for each membership between
// two declared roles whose member states no membership. Ptah plans nothing for
// them, so a role whose member_of was deleted keeps every membership it held,
// and the line says so beside a result that would otherwise read as synced.
//
// The line names both ways to state a membership, member_of and a SQL schema
// file's `GRANT role TO member`, because the comparison does not know which
// source declared the role. Only member_of can state that a role belongs to
// no role, and the line says that a SQL schema file has no statement for it.
func ReportUnmanagedRoleMemberships(diagnostics io.Writer, memberships []difftypes.RoleMembershipRef) {
	if diagnostics == nil {
		return
	}
	for _, membership := range memberships {
		_, _ = fmt.Fprintf(diagnostics,
			"UNMANAGED: role %q is a member of the declared role %q, and its declaration states no membership, "+
				"so the plan keeps the membership; to manage its memberships, state member_of on %q, "+
				"or in a SQL schema file GRANT %s TO %s; an empty member_of list revokes them all, "+
				"which a SQL schema file cannot state\n",
			membership.Member, membership.Role, membership.Member, membership.Role, membership.Member)
	}
}

// ReportUnmanagedDenies writes one line for each SQL Server DENY the database
// holds and the desired state does not declare. A comparison with a schema
// revokes no DENY, and the line says so beside a result that would otherwise
// read as synced to someone who took the DENY out of a schema file. It says
// the plan does not revoke the DENY rather than that the row stays: a DENY
// the plan adds on the whole object takes the row of a column DENY of the same
// permission, and the column stays denied through it.
func ReportUnmanagedDenies(diagnostics io.Writer, denies []difftypes.GrantRef) {
	if diagnostics == nil {
		return
	}
	for _, denied := range denies {
		_, _ = fmt.Fprintf(diagnostics,
			"UNMANAGED: the database denies %s on %s to %q, and the schema does not declare the DENY, "+
				"so the plan does not revoke it; declare it to manage it, or revoke it by hand\n",
			denied.Privilege, deniedTarget(denied), denied.Role)
	}
}

// ReportRollbackUnmanagedDenies writes one line for each SQL Server DENY the
// database holds that a rollback derived from the schema difference leaves in
// place: one the target version does not declare. The replay that builds the
// target version cannot tell which of them a rolled-back migration added, so
// the lines name every such DENY, whoever added it, and say so. The rollback
// cannot give back a grant such a DENY took the place of either, since neither
// side of the comparison holds it.
func ReportRollbackUnmanagedDenies(diagnostics io.Writer, denies []difftypes.GrantRef) {
	if diagnostics == nil {
		return
	}
	for _, denied := range denies {
		_, _ = fmt.Fprintf(diagnostics,
			"UNMANAGED: the database denies %s on %s to %q, and the target version does not declare the DENY, "+
				"so the derived rollback leaves it and cannot give back a grant it replaced; this lists every such DENY, "+
				"not only the ones the rolled-back migrations added, so revoke it by hand if one of them added it\n",
			denied.Privilege, deniedTarget(denied), denied.Role)
	}
}

// deniedTarget names the securable of a DENY in a diagnostic line: its object
// type and name, and the column in parentheses for a DENY on one.
func deniedTarget(denied difftypes.GrantRef) string {
	target := denied.ObjectType + " " + denied.ObjectName
	if denied.Column != "" {
		target += " (" + denied.Column + ")"
	}
	return target
}

// ReportSkipped writes the reason each feature object was left out.
func ReportSkipped(diagnostics io.Writer, skipped []schemaext.SkippedObject) {
	if diagnostics == nil {
		return
	}
	for _, object := range skipped {
		_, _ = fmt.Fprintln(diagnostics, strings.ToUpper(object.Target)+": "+object.Note())
	}
}

// ReportUnmanagedWithDenies reports unmanaged privileges and memberships with a caller-selected denial report.
func ReportUnmanagedWithDenies(out io.Writer, diff *difftypes.SchemaDiff, reportDenies func(io.Writer, []difftypes.GrantRef)) {
	if reportDenies == nil {
		reportDenies = ReportUnmanagedDenies
	}
	ReportUnmanagedOwnerPrivileges(out, diff.UnmanagedOwnerPrivileges)
	ReportUnmanagedRoleMemberships(out, diff.UnmanagedRoleMemberships)
	reportDenies(out, diff.UnmanagedDenies)
	ReportUnmanagedFeatures(out, diff.UnmanagedFeatures)
}
