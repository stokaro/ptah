package builtin

import (
	"slices"
	"sync"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/renderer"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/cockroachdb/crdbrender"
	"ptah.run/dialect/mysql/mysqlrender"
	"ptah.run/dialect/postgres/pgrolerender"
	"ptah.run/dialect/postgres/pgtablerender"
	"ptah.run/dialect/timescaledb/tsrender"
	"ptah.run/engine/builtin/internal/dialects/clickhouse"
	"ptah.run/engine/builtin/internal/dialects/postgres"
	"ptah.run/feature/pgaggregate"
	"ptah.run/feature/pgdefaultprivilege/privilegerender"
	"ptah.run/feature/pgextension/extensionrender"
	"ptah.run/feature/pgpolicy/policyrender"
	"ptah.run/feature/pgpublication/publicationrender"
	"ptah.run/feature/pgtype/typerender"
	"ptah.run/internal/pgobjects"
	"ptah.run/internal/pgsettings"
)

// The PostgreSQL-family registries are built once. A registry holds nothing a
// render changes, and the renderer is built per statement, so building it per
// renderer built the same handlers for every statement of a plan.
var (
	postgresRegistry = sync.OnceValues(func() (renderer.Extensions, error) {
		return renderer.NewExtensions(postgresFamilyHandlers(slices.Concat(pgtablerender.Handlers(), pgrolerender.Handlers(), pgobjects.Handlers(), pgsettings.Handlers())...)...)
	})
	postgresFamilyRegistry = sync.OnceValues(func() (renderer.Extensions, error) {
		return renderer.NewExtensions(postgresFamilyHandlers(slices.Concat(pgtablerender.DeleteColumnsHandlers(), pgtablerender.PartitionMoveHandlers())...)...)
	})
	cockroachDBRegistry = sync.OnceValues(func() (renderer.Extensions, error) {
		return renderer.NewExtensions(postgresFamilyHandlers(crdbrender.Handlers()...)...)
	})
)

// postgresFamilyHandlers is the owners every PostgreSQL-family target
// composes, including access control, extensions and user types, followed by
// the target's own.
func postgresFamilyHandlers(own ...renderer.ExtensionHandler) []renderer.ExtensionHandler {
	return slices.Concat(tsrender.Handlers(), policyrender.Handlers(), extensionrender.Handlers(), typerender.Handlers(), privilegerender.Handlers(), publicationrender.Handlers(), pgaggregate.Handlers(), own)
}

// lowerPostgresFamilyFacets lowers the table facets of the owners every
// PostgreSQL-family target composes: the create_hypertable call first, then
// the row-security switches.
func lowerPostgresFamilyFacets(node *ast.CreateTableNode) ([]ast.ExtensionPayload, schemaext.Facets, error) {
	hypertable, rest, err := tsrender.LowerTable(node)
	if err != nil {
		return nil, schemaext.Facets{}, err
	}
	security, rest, err := policyrender.LowerTableFacets(node.Name, rest)
	if err != nil {
		return nil, schemaext.Facets{}, err
	}
	return append(hypertable, security...), rest, nil
}

// renderOwners is what a target's feature owners contribute to rendering it,
// selected in [ownersFor], the one place at this composition boundary that
// names them.
type renderOwners struct {
	// tableConstraints renders unresolved source syntax within CREATE TABLE.
	tableConstraints func(target string, caps capability.Capabilities, table string, constraints []*ast.OwnedIndexConstraint) ([]string, []string, error)
	// tableObjects creates each named child after CREATE TABLE.
	tableObjects func(target string, caps capability.Capabilities, table string, objects schemaext.Objects) ([]string, error)
	// tablePrefix renders and consumes facets written before TABLE.
	tablePrefix func(target string, caps capability.Capabilities, table string, facets schemaext.Facets) (string, schemaext.Facets, error)
	// extensions builds the owners' handler registry; nil means none.
	extensions func() (renderer.Extensions, error)
	// tableDefinition renders the clause a facet writes in place of a column
	// list; nil means none.
	tableDefinition func(target string, caps capability.Capabilities, table string, facets schemaext.Facets) (string, error)
	// tableStorage renders the clause owned facets add to a CREATE TABLE;
	// nil means none.
	tableStorage func(target string, caps capability.Capabilities, table string, facets schemaext.Facets) (string, error)
	// lowerTableFacets turns the owned facets a CREATE TABLE cannot carry into
	// the statements after it; nil means none.
	lowerTableFacets func(node *ast.CreateTableNode) ([]ast.ExtensionPayload, schemaext.Facets, error)
	// lowerRoleFacets turns the owned facets a CREATE ROLE cannot carry into
	// the statements after it; nil means none.
	lowerRoleFacets func(role string, facets schemaext.Facets) ([]ast.ExtensionPayload, schemaext.Facets, error)
}

// ownersFor selects a target's feature owners. Neutral contracts and
// non-owning backends know no payload types. TimescaleDB and row security are
// owners on every PostgreSQL-family target, and their renderers refuse or skip
// what a target without the capability cannot hold; role settings are
// PostgreSQL's alone, row-level TTL CockroachDB's, and the security policy
// and the extended property SQL Server's. The synonym owner serves SQL
// Server and Oracle, and the MySQL owner's index replacement MySQL and
// MariaDB.
func ownersFor(dialect string) renderOwners {
	switch platform.NormalizeDialect(dialect) {
	case platform.ClickHouse:
		return renderOwners{extensions: clickhouse.Registry}
	case platform.SQLServer:
		return renderOwners{extensions: mssqlRegistry}
	case platform.Oracle:
		return renderOwners{extensions: oracleRegistry}
	case platform.CockroachDB:
		return renderOwners{extensions: cockroachDBRegistry, tableStorage: crdbrender.CreateTableClause,
			lowerTableFacets: lowerPostgresFamilyFacets}
	case platform.Postgres:
		return renderOwners{extensions: postgresRegistry, tableConstraints: pgtablerender.SourceExclusions, tableObjects: pgtablerender.CreateTableExclusionStatements, tableStorage: pgtablerender.CreateTablePartition,
			tableDefinition: pgtablerender.CreateTablePartitionOf, tablePrefix: pgtablerender.CreateTablePrefix, lowerTableFacets: lowerPostgresFamilyFacets,
			lowerRoleFacets: pgrolerender.LowerRoleFacets}
	case platform.YugabyteDB:
		return renderOwners{extensions: postgresFamilyRegistry, tableStorage: pgtablerender.CreateTablePartition, tableDefinition: pgtablerender.CreateTablePartitionOf,
			lowerTableFacets: lowerPostgresFamilyFacets}
	case platform.MySQL, platform.MariaDB:
		return renderOwners{extensions: mysqlrender.Registry}
	default:
		return renderOwners{}
	}
}

// extensionsFor is the handler registry of a target's owners.
func extensionsFor(dialect string) (renderer.Extensions, error) {
	owners := ownersFor(dialect)
	if owners.extensions == nil {
		return renderer.Extensions{}, nil
	}
	return owners.extensions()
}

// postgresOwners is what a PostgreSQL-wire target's owners hand the shared
// renderer, which consumes it without naming any owner.
func postgresOwners(dialect string) (postgres.Owners, error) {
	registry, err := extensionsFor(dialect)
	if err != nil {
		return postgres.Owners{}, err
	}
	owners := ownersFor(dialect)
	return postgres.Owners{
		Extensions: registry, TableObjects: owners.tableObjects,
		TableConstraints: owners.tableConstraints, TableStorage: owners.tableStorage, TableDefinition: owners.tableDefinition,
		ForeignKeyDelete: pgtablerender.DeleteColumnsSuffix,
		TablePrefix:      owners.tablePrefix, LowerTableFacets: owners.lowerTableFacets, LowerRoleFacets: owners.lowerRoleFacets,
	}, nil
}

func prepareExtensionStatement(dialect string, caps capability.Capabilities, node *ast.ExtensionStatement) (ast.Node, error) {
	registry, err := extensionsFor(dialect)
	if err != nil {
		return nil, err
	}
	payload, err := registry.Prepare(renderer.ExtensionContext{Target: dialect, Capabilities: caps}, ast.StatementExtension, node.Payload)
	if err != nil {
		return nil, err
	}
	return &ast.ExtensionStatement{Payload: payload}, nil
}

func prepareExtensionAlter(dialect string, caps capability.Capabilities, parent *ast.AlterTableNode, node *ast.ExtensionAlterOperation) (ast.AlterOperation, error) {
	if node == nil {
		return nil, nilNodeError(dialect, "extension alter-table operation")
	}
	registry, err := extensionsFor(dialect)
	if err != nil {
		return nil, err
	}
	payload, err := registry.Prepare(renderer.ExtensionContext{Target: dialect, Capabilities: caps, Parent: parent}, ast.AlterExtension, node.Payload)
	if err != nil {
		return nil, err
	}
	return &ast.ExtensionAlterOperation{Payload: payload}, nil
}
