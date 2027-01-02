package migrator

import (
	"context"
	"fmt"
	"strings"

	"ptah.run/core/sqlutil"
	"ptah.run/internal/migratorext"
	"ptah.run/internal/migratorext/builtin"
	"ptah.run/internal/revisiontable"
)

func (m *Migrator) migrationsTableExists(ctx context.Context) (bool, error) {
	return m.metadataTableExists(ctx, m.migrationsTableName())
}

// MetadataPresent reports whether the revision table this migrator is
// configured for already exists.
//
// It is the one revision-state question that can be asked without Initialize,
// and asking it that way is the point. Initialize creates the table when it is
// absent AND alters an existing one into the current layout, so a caller that
// only wants to know what is there -- an adoption preflight deciding whether
// native Ptah may take over a history ptah-compat wrote -- would rewrite the
// state it came to inspect (stokaro/ptah#1215).
//
// The answer is scoped by WithMigrationsTable and WithRevisionTableFormat, so
// two migrators differing only in format answer for their own two tables.
func (m *Migrator) MetadataPresent(ctx context.Context) (bool, error) {
	if err := m.validateMetadataInputs(); err != nil {
		return false, err
	}
	store, err := m.conn.HistoryStore()
	if err != nil {
		return false, err
	}
	if store != nil {
		snapshot, err := store.Read(ctx, m.providerHistoryTable())
		return snapshot.Exists, err
	}
	return m.migrationsTableExists(ctx)
}

// validateMetadataInputs resolves what this migrator reads from the
// environment, before a public entry point queries anything.
//
// [Migrator.Initialize] is not the only way into the metadata: an adoption
// preflight asks [Migrator.MetadataPresent] and [Migrator.RevisionLayoutBase]
// first, and each runs a statement. A malformed override left for Initialize
// to catch would reach the database before the value that was already wrong
// was read at all.
func (m *Migrator) validateMetadataInputs() error {
	if err := m.validateRunSettings(); err != nil {
		return err
	}
	if _, err := allowForeignMetadataTableVar.Resolve(); err != nil {
		return err
	}
	return m.refuseUnaddressableMetadata()
}

// RevisionLayoutBase reports whether an existing native revision table carries
// only the base columns -- version, description and applied_at -- rather than
// the full set the current layout writes.
//
// It matters to a caller deciding whether native Ptah may take over a history,
// because the first native write UPGRADES such a table with ALTER TABLE, and
// several reads decline to run against it: the applied-checksum rule returns
// without verifying anything, so a preflight that did not ask this question
// would print a clean checksum result for a table whose checksums it never
// looked at (stokaro/ptah#1215).
//
// The answer is meaningful only for the native layout. The Atlas-compatible
// layout has one shape, and this reports false for it.
func (m *Migrator) RevisionLayoutBase(ctx context.Context) (bool, error) {
	if err := m.validateMetadataInputs(); err != nil {
		return false, err
	}
	if err := m.locateHistory(ctx); err != nil {
		return false, err
	}
	store, err := m.conn.HistoryStore()
	if err != nil {
		return false, err
	}
	if store != nil {
		_, err := store.Read(ctx, m.providerHistoryTable())
		return false, err
	}
	// This one selects from the table itself rather than from the catalog, so
	// it needs the ownership refusal that Initialize performs: a foreign table
	// can carry a policy or an expression the planner evaluates, and an
	// adoption preflight reaches here without Initialize having run. It
	// creates nothing, so it asks only about a table that exists.
	if err := m.refuseForeignMetadataRead(ctx, m.migrationsTableName()); err != nil {
		return false, err
	}
	if m.revisionTableFormat.isAtlas() {
		return false, nil
	}
	return m.migrationsTableUsesLegacyRevisionLayout(ctx)
}

func (m *Migrator) migrationsTableUsesLegacyRevisionLayout(ctx context.Context) (bool, error) {
	columns, err := m.migrationsTableColumns(ctx)
	if err != nil {
		return false, err
	}
	present := make(map[string]struct{}, len(columns))
	for _, column := range columns {
		present[strings.ToLower(column)] = struct{}{}
	}
	if missing := missingMetadataColumns(present, nativeRevisionBaseColumns); len(missing) > 0 {
		return false, fmt.Errorf("%w %s", revisiontable.ErrMissingBaseColumns, strings.Join(missing, ", "))
	}
	currentColumns := []string{"state", "applied", "total", "error", "error_stmt", "execution_time_ms", "checksum"}
	missing := missingMetadataColumns(present, currentColumns)
	if len(missing) == len(currentColumns) {
		return true, nil
	}
	if len(missing) > 0 {
		return false, fmt.Errorf("incomplete migrations metadata layout: missing columns %s", strings.Join(missing, ", "))
	}
	return false, nil
}

// migrationsTableColumns returns the names of the revision table's columns.
func (m *Migrator) migrationsTableColumns(ctx context.Context) ([]string, error) {
	rows, err := m.conn.QueryContext(
		ctx,
		fmt.Sprintf("SELECT * FROM %s WHERE 1 = 0", m.qualifiedMigrationsTable()),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to inspect migrations metadata columns: %w", err)
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		return nil, fmt.Errorf("failed to read migrations metadata columns: %w", err)
	}
	// The result set is empty by construction -- `WHERE 1 = 0` -- and only the
	// column list is wanted, but the set still has to be DRIVEN before its
	// terminal error means anything: Rows.Err returns a field Rows.Next is the
	// only writer of, so reading it off an unadvanced result set answers nil
	// however the statement fared. One Next exhausts a set with no rows, which
	// also closes it, so the deferred Close becomes the no-op it should be.
	rows.Next()
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read migrations metadata columns: %w", err)
	}
	return columns, nil
}

func missingMetadataColumns(present map[string]struct{}, required []string) []string {
	missing := make([]string, 0, len(required))
	for _, column := range required {
		if _, ok := present[column]; !ok {
			missing = append(missing, column)
		}
	}
	return missing
}

// migrationTablePresenceQuery returns the statement that counts the metadata
// tables named table, as the engine's catalog service spells it, and what it
// binds. An engine with no catalog service is refused: the migrator cannot
// ask it whether its tables exist.
func migrationTablePresenceQuery(
	dialect,
	configuredSchema,
	connectionSchema,
	table string,
	quoteIdentifier func(string) string,
) (string, []any, error) {
	catalog := builtin.Lookup(dialect).Catalog
	if catalog == nil {
		return "", nil, fmt.Errorf("unsupported migration metadata dialect %q", dialect)
	}
	return catalog.PresenceQuery(migratorext.Table{
		ConfiguredSchema: configuredSchema,
		ConnectionSchema: connectionSchema,
		Name:             table,
		Quote:            quoteIdentifier,
	})
}

// createsMetadataTable reports whether the metadata table named table, and
// the schema statement before it, are to be sent. They are, except on an
// engine that checks the privilege to create before the name, where a table
// the catalog shows is left as it is: its guarded CREATE would change nothing,
// and it would refuse an account that may only read and write the table. The
// schema statement is skipped with it, since a table there means the schema
// is there too.
//
// The catalog shows a table the account holds some privilege on. One it holds
// none on is not shown, so its CREATE is sent and refused, as it is without
// the check, and a table that is really missing is created or refused.
func (m *Migrator) createsMetadataTable(ctx context.Context, table string) (bool, error) {
	if !builtin.Lookup(m.connectionDialect()).CreateChecksPrivilegeFirst {
		return true, nil
	}
	exists, err := m.metadataTableExists(ctx, table)
	if err != nil {
		return false, fmt.Errorf("inspect metadata table %s: %w", table, err)
	}
	return !exists, nil
}

// metadataTableExists reports whether the metadata table named table exists,
// asking the engine's catalog. It locates the history first
// ([Migrator.locateHistory]), as every read and write of the history does, so
// a reader that asks before anything else looks where the writers wrote: the
// connection's current schema moves to a schema a migration created under
// the role's name, and the history stays where it was.
func (m *Migrator) metadataTableExists(ctx context.Context, table string) (bool, error) {
	if err := m.locateHistory(ctx); err != nil {
		return false, err
	}
	return m.tableExistsIn(ctx, m.metadataTableSchemaName(), table)
}

// tableExistsIn reports whether schema holds the table named table, asking
// the engine's catalog.
func (m *Migrator) tableExistsIn(ctx context.Context, schema, table string) (bool, error) {
	query, args, err := migrationTablePresenceQuery(
		m.connectionDialect(),
		schema,
		m.connectionSchemaName(),
		table,
		m.quoteIdentifier,
	)
	if err != nil {
		return false, err
	}
	var count int64
	if err := m.conn.QueryRowContext(ctx, sqlutil.Rebind(query, m.connectionDialect()), args...).Scan(&count); err != nil {
		return false, err
	}
	return count > 0, nil
}

// Check before acquiring a lock as well as before an unlocked read. A wrong
// format could select an empty history and replay the whole directory.
func (m *Migrator) validateRunSettings() error {
	switch m.revisionTableFormat {
	case "", RevisionTableFormatPtah, RevisionTableFormatAtlas:
	default:
		return fmt.Errorf("invalid revision format %q: expected ptah or atlas", m.revisionTableFormat)
	}
	switch m.execOrder {
	case "", ExecOrderLinear, ExecOrderLinearSkip, ExecOrderNonLinear:
	default:
		return fmt.Errorf("invalid execution order %q: expected linear, linear-skip, or non-linear", m.execOrder)
	}
	return nil
}
