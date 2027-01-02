package clickhouse

import (
	"context"
	"fmt"
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/dbreset"
	"ptah.run/internal/readscope"
)

// defaultDatabaseEngine is the engine CREATE DATABASE gives a database whose
// statement names none, on every line Ptah supports.
const defaultDatabaseEngine = "Atomic"

const userDatabases = "name NOT IN ('system', 'information_schema', 'INFORMATION_SCHEMA', '_temporary_and_external_tables')"

// ScopeCatalog supplies the schema selection and clean checks with the
// same database list as the reader.
func (*Writer) ScopeCatalog() dbreset.ScopeCatalog { return scopeCatalog{} }

type scopeCatalog struct{}

const tablesQuery = "SELECT database, name FROM system.tables WHERE is_temporary = 0 AND engine NOT IN ('View', 'MaterializedView', 'LiveView', 'WindowView', 'Dictionary') AND NOT startsWith(name, '.inner')"

func (scopeCatalog) Tables(ctx context.Context, q dbreset.Querier, _ capability.Capabilities, schema string) ([]dbreset.ScopeTable, error) {
	return dbreset.QueryScopeTables(ctx, q, tablesQuery+" AND database = ? ORDER BY name", schema)
}
func (scopeCatalog) Realm(ctx context.Context, q dbreset.Querier, _ capability.Capabilities) ([]dbreset.ScopeTable, error) {
	return dbreset.QueryScopeTables(ctx, q, "SELECT d.name, ifNull(t.name, '') FROM system.databases d LEFT JOIN ("+tablesQuery+") t ON t.database = d.name WHERE d."+userDatabases+" ORDER BY d.name, t.name")
}
func (scopeCatalog) RealmSchemas(ctx context.Context, q dbreset.Querier, _ capability.Capabilities) ([]string, error) {
	return dbreset.QueryNames(ctx, q, "SELECT name FROM system.databases WHERE "+userDatabases+" ORDER BY name")
}

// ReadServer selects server scope for a connection without a database.
func (r *Reader) ReadServer() { r.wholeServer = true }

// SetSchemas narrows a server read to the requested databases.
func (r *Reader) SetSchemas(names []string) { r.databases = slices.Clone(names) }

func (r *Reader) readServer(ctx context.Context) (*catalog.Database, error) {
	names, err := (scopeCatalog{}).RealmSchemas(ctx, r.db, r.caps)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: list databases: %w", err)
	}
	server := &catalog.Database{}
	var selected []string
	for _, name := range names {
		if len(r.databases) > 0 && !slices.Contains(r.databases, name) {
			continue
		}
		child := *r
		child.schema = name
		child.wholeServer = false
		child.qualified = true
		part, err := child.ReadSchemaContext(ctx)
		if err != nil {
			return nil, fmt.Errorf("clickhouse: read database %q: %w", name, err)
		}
		if err := addDatabase(server, name, part); err != nil {
			return nil, fmt.Errorf("clickhouse: combine database %q: %w", name, err)
		}
		selected = append(selected, name)
	}
	if err := r.readLambdas(ctx, server); err != nil {
		return nil, err
	}
	if readscope.Needs(ctx, readscope.Owned(chschema.WorkloadEntityKind)) {
		if err := r.readWorkloadEntityState(ctx, server); err != nil {
			return nil, err
		}
	}
	if err := r.readServerWideObjects(ctx, server); err != nil {
		return nil, err
	}
	if r.caps.Has(capability.RoleManagement) {
		if err := r.readDatabasePrivileges(ctx, selected, server); err != nil {
			if !isAccessDenied(err) {
				return nil, err
			}
			server.NotDescribed = server.NotDescribed.With(coverage.Refused(coverage.Role), coverage.Refused(coverage.RoleMembership))
		}
	}
	if readscope.IsSnapshot(ctx) {
		if err := snapshotRefusal(ctx, server, nil); err != nil {
			return nil, err
		}
	}
	return server, nil
}

func addDatabase(server *catalog.Database, name string, part *catalog.Database) error {
	database := catalog.Schema{Name: name}
	if part.ConnectedSchema != nil {
		database = *part.ConnectedSchema
	}
	// A description leaves out the engine every database has unless it is
	// created with another.
	if database.Engine == defaultDatabaseEngine {
		database.Engine = ""
	}
	server.Schemas = append(server.Schemas, database)
	for i := range part.Tables {
		part.Tables[i].Schema = name
	}
	for i := range part.Indexes {
		part.Indexes[i].Schema = name
	}
	for i := range part.Constraints {
		part.Constraints[i].Schema = name
	}
	for i := range part.Views {
		part.Views[i].Schema = name
	}
	for i := range part.MatViews {
		part.MatViews[i].Schema = name
	}
	for i := range part.Dictionaries {
		part.Dictionaries[i].Schema = name
	}
	server.Dictionaries = append(server.Dictionaries, part.Dictionaries...)
	for i := range part.UnmodeledObjects {
		part.UnmodeledObjects[i].Schema = name
	}
	server.Tables = append(server.Tables, part.Tables...)
	server.Indexes = append(server.Indexes, part.Indexes...)
	server.Constraints = append(server.Constraints, part.Constraints...)
	server.Views = append(server.Views, part.Views...)
	server.MatViews = append(server.MatViews, part.MatViews...)
	server.UnmodeledObjects = append(server.UnmodeledObjects, part.UnmodeledObjects...)
	server.UnreadTables = append(server.UnreadTables, part.UnreadTables...)
	server.NotDescribed = server.NotDescribed.Merge(part.NotDescribed)
	var err error
	if server.FeatureObjects, err = server.FeatureObjects.Merge(part.FeatureObjects); err != nil {
		return err
	}
	if server.PlanningContextObjects, err = server.PlanningContextObjects.Merge(part.PlanningContextObjects); err != nil {
		return err
	}
	claims := part.FeatureCoverage
	if claims.IsZero() {
		return nil
	}
	subjects := claims.SubjectRecords()
	owner := objectidentity.NewBuilder(identifier.ForDialect(platform.ClickHouse)).TableParts(name, "").Schema
	for i := range subjects {
		if subjects[i].Subject.Schema.Empty() {
			subjects[i].Subject.Schema = owner
		}
	}
	kinds, err := schemaext.NewCoverage(claims.Representation(), claims.KindRecords(), nil)
	if err != nil {
		return err
	}
	if !server.FeatureCoverage.IsZero() {
		// The two parts read different databases, so what one knows of its own
		// tables holds whatever the other read: only what they say of a whole
		// kind is intersected. Intersected with the tables, every table of the
		// server reads as not inspected, because neither part inspected the
		// tables of the other.
		held, err := schemaext.NewCoverage(claims.Representation(), server.FeatureCoverage.KindRecords(), nil)
		if err != nil {
			return err
		}
		if kinds, err = held.Merge(kinds); err != nil {
			return err
		}
		subjects = slices.Concat(server.FeatureCoverage.SubjectRecords(), subjects)
	}
	server.FeatureCoverage, err = schemaext.NewCoverage(claims.Representation(), kinds.KindRecords(), subjects)
	return err
}
