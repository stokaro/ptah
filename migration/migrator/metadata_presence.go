package migrator

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/sqlutil"
	"ptah.run/internal/lexer"
	"ptah.run/internal/migratorext"
	"ptah.run/internal/migratorext/builtin"
	"ptah.run/internal/mysqlgrants"
	"ptah.run/internal/mysqlobjects"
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

func (m *Migrator) requireTransactionalMetadataEngine(ctx context.Context) error {
	if !implicitCommitDialect(m.connectionDialect()) {
		return nil
	}
	schema := configuredOrConnectionSchema(m.metadataTableSchemaName(), m.connectionSchemaName())
	var engine string
	err := m.conn.QueryRowContext(ctx, `SELECT engine
FROM information_schema.tables
WHERE table_schema = ? AND table_name = ? AND table_type = 'BASE TABLE'`, schema, m.migrationsTableName()).Scan(&engine)
	if err != nil {
		return fmt.Errorf("failed to inspect migrations metadata storage engine: %w", err)
	}
	if !strings.EqualFold(engine, "InnoDB") {
		return fmt.Errorf(
			"migrations metadata table %s must use InnoDB to track MySQL-family implicit commits; found %s",
			m.qualifiedMigrationsTable(),
			engine,
		)
	}
	return nil
}

// refuseMySQLTemporaryMetadataShadow detects session state that would redirect
// revision reads and writes away from the permanent InnoDB witness. MySQL and
// MariaDB let a temporary table shadow a same-named permanent table even when
// the reference is schema-qualified. WithSession discards the pinned connection
// after this refusal, so the stale temporary object cannot reach a retry.
func (m *Migrator) refuseMySQLTemporaryMetadataShadow(ctx context.Context) error {
	if !implicitCommitDialect(m.connectionDialect()) {
		return nil
	}
	var table string
	var createSQL string
	if err := m.conn.QueryRowContext(ctx, "SHOW CREATE TABLE "+m.qualifiedMigrationsTable()).Scan(&table, &createSQL); err != nil {
		return fmt.Errorf("failed to inspect the pinned-session migration metadata table: %w", err)
	}
	if mysqlCreatesTemporaryTable(significantSQLTokens(createSQL, m.connectionDialect())) {
		return fmt.Errorf(
			"pinned MySQL-family session contains temporary table %s that shadows Ptah's migration metadata; retry on a clean session",
			m.qualifiedMigrationsTable(),
		)
	}
	return nil
}

// TransactionalTargetError reports that a MySQL or MariaDB database holds
// something a migration in transaction mode file cannot run beside, because
// Ptah cannot tie its effect to the migration's transaction: a session
// sql_mode that changes how statements parse, a default storage engine or a
// table that is not InnoDB, a view, a triggered table or a routine a statement
// names, or an account the catalog hides triggers from. The migrator returns
// it, possibly wrapped, before the migration's first statement, so the
// migration has not run. A migration in transaction mode none is not asked
// for any of it.
//
// A failure to read the session or the catalog is not this error: it is
// returned as it is, and says nothing about what the database holds.
type TransactionalTargetError struct {
	reason string
}

// Error returns the reason the database refuses transaction mode file.
func (e *TransactionalTargetError) Error() string {
	return e.reason
}

// transactionalTargetRefusal is a [TransactionalTargetError] with the reason
// format and args print.
func transactionalTargetRefusal(format string, args ...any) error {
	return &TransactionalTargetError{reason: fmt.Sprintf(format, args...)}
}

// requireTransactionalTarget asks, before migration's first statement, what
// the transaction witness needs of the database it runs on: the session's
// storage engines ([Migrator.requireTransactionalTargetEngines]) and the
// catalog of every database the statements name
// ([Migrator.requireTransactionalTargetIsolation]). Neither changes anything.
// What the database holds is refused with a [TransactionalTargetError], and a
// failure to read it is returned as it is.
func (m *Migrator) requireTransactionalTarget(ctx context.Context, migration *Migration) error {
	if err := m.requireTransactionalTargetEngines(ctx); err != nil {
		return err
	}
	return m.requireTransactionalTargetIsolation(ctx, migration, MigrationDirectionUp)
}

func (m *Migrator) requireTransactionalTargetEngines(ctx context.Context) error {
	if !implicitCommitDialect(m.connectionDialect()) {
		return nil
	}
	var sqlMode string
	if err := m.conn.QueryRowContext(ctx, "SELECT @@SESSION.sql_mode").Scan(&sqlMode); err != nil {
		return fmt.Errorf("failed to inspect MySQL-family session sql_mode: %w", err)
	}
	if mode, parserChanging := mysqlParserChangingSQLMode(sqlMode); parserChanging {
		return transactionalTargetRefusal(
			"tx-mode file cannot validate MySQL-family statement boundaries while session sql_mode contains parser-changing mode %s; use tx-mode none",
			mode,
		)
	}
	var defaultEngine string
	if err := m.conn.QueryRowContext(ctx, "SELECT @@SESSION.default_storage_engine").Scan(&defaultEngine); err != nil {
		return fmt.Errorf("failed to inspect MySQL-family default storage engine: %w", err)
	}
	if !strings.EqualFold(defaultEngine, "InnoDB") {
		return transactionalTargetRefusal(
			"tx-mode file requires InnoDB on MySQL-family databases; default storage engine is %s",
			defaultEngine,
		)
	}
	return m.requireInnoDBTablesIn(ctx, m.connectionSchemaName())
}

// requireInnoDBTablesIn refuses a database holding a table the witness cannot
// follow.
//
// It is per database rather than per connection because a statement may name
// another one, and a non-InnoDB table there breaks the witness exactly as it
// would here (stokaro/ptah#2975).
func (m *Migrator) requireInnoDBTablesIn(ctx context.Context, schema string) error {
	var table, engine string
	err := m.conn.QueryRowContext(ctx, `SELECT table_name, engine
FROM information_schema.tables
WHERE table_schema = ? AND table_type = 'BASE TABLE'
  AND UPPER(COALESCE(engine, '')) <> 'INNODB'
ORDER BY table_name
LIMIT 1`, schema).Scan(&table, &engine)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("failed to inspect MySQL-family target table storage engines: %w", err)
	}
	return transactionalTargetRefusal(
		"tx-mode file requires InnoDB target tables on MySQL-family databases; table %s.%s uses %s",
		schema,
		table,
		engine,
	)
}

// mysqlTransactionalCatalog holds what the witness cannot be tied to.
//
// The bare maps answer for the connected database, where a statement may name a
// relation without qualifying it. The qualified maps answer for every database
// the migration names, connected or not, and are what makes a cross-database
// statement checkable rather than refused unread (stokaro/ptah#2975).
type mysqlTransactionalCatalog struct {
	unsafeRelations          map[string]struct{}
	routines                 map[string]struct{}
	qualifiedUnsafeRelations map[string]struct{}
	qualifiedRoutines        map[string]struct{}
}

func (m *Migrator) requireTransactionalTargetIsolation(
	ctx context.Context,
	migration *Migration,
	direction MigrationDirection,
) error {
	if !implicitCommitDialect(m.connectionDialect()) {
		return nil
	}
	statements := splitSQLStatementsForConnection(m.conn, migrationSQLForDirection(migration, direction))
	statementTokens := make([][]lexer.Token, 0, len(statements))
	for _, statement := range statements {
		statementTokens = append(statementTokens, significantSQLTokens(statement, m.connectionDialect()))
	}
	// The databases a statement names are inspected rather than refused. A
	// cross-database statement is not what makes tx-mode file non-atomic --
	// MySQL commits DDL implicitly either way -- and refusing it rejected
	// directories the pinned community binary applies. What the refusal was
	// really standing in for is that the catalog covered one database, so a view
	// or a routine in another one was invisible; loading their catalogs is what
	// removes the need to guess (stokaro/ptah#2975).
	external := m.referencedExternalSchemas(statementTokens)
	for _, schema := range external {
		if err := m.requireInnoDBTablesIn(ctx, schema); err != nil {
			return err
		}
	}
	catalog, err := m.loadMySQLTransactionalCatalog(ctx, external)
	if err != nil {
		return err
	}
	for i, tokens := range statementTokens {
		if relation, referenced := mysqlReferencedQualifiedCatalogName(
			tokens, catalog.qualifiedUnsafeRelations,
		); referenced {
			return transactionalTargetRefusal(
				"migration %d cannot run tx-mode file statement %d because relation %s has indirect behavior "+
					"that Ptah cannot tie to the transaction witness; use direct InnoDB tables or tx-mode none",
				m.versionText(migration.Version),
				i+1,
				relation,
			)
		}
		if routine, invoked := mysqlInvokedQualifiedRoutine(tokens, catalog.qualifiedRoutines); invoked {
			return transactionalTargetRefusal(
				"migration %d cannot run tx-mode file statement %d because routine %s can execute SQL outside "+
					"Ptah's transaction witness; use direct SQL or tx-mode none",
				m.versionText(migration.Version),
				i+1,
				routine,
			)
		}
		if relation, referenced := mysqlReferencedCatalogName(tokens, catalog.unsafeRelations); referenced {
			return transactionalTargetRefusal(
				"migration %d cannot run tx-mode file statement %d because relation %s has indirect behavior "+
					"that Ptah cannot tie to the transaction witness; use direct InnoDB tables or tx-mode none",
				m.versionText(migration.Version),
				i+1,
				relation,
			)
		}
		if routine, invoked := mysqlInvokedRoutine(tokens, catalog.routines); invoked {
			return transactionalTargetRefusal(
				"migration %d cannot run tx-mode file statement %d because routine %s can execute SQL outside "+
					"Ptah's transaction witness; use direct SQL or tx-mode none",
				m.versionText(migration.Version),
				i+1,
				routine,
			)
		}
	}
	return nil
}

func (m *Migrator) loadMySQLTransactionalCatalog(
	ctx context.Context,
	external []string,
) (mysqlTransactionalCatalog, error) {
	schema := m.connectionSchemaName()
	catalog := mysqlTransactionalCatalog{
		unsafeRelations:          make(map[string]struct{}),
		routines:                 make(map[string]struct{}),
		qualifiedUnsafeRelations: make(map[string]struct{}),
		qualifiedRoutines:        make(map[string]struct{}),
	}
	// Every named database is inspected, and a database Ptah cannot inspect
	// fails the run rather than passing unread: the point of loading these is
	// that nothing in them is invisible.
	for _, other := range external {
		if err := m.collectMySQLSchemaCatalog(ctx, other, &catalog); err != nil {
			return mysqlTransactionalCatalog{}, err
		}
	}
	// A connection to a whole server selected no database, so no statement
	// can name an object without its database, and the server refuses one
	// that tries. There is no connected database to read, and asking for the
	// privilege on it would refuse an account holding every privilege on the
	// databases the migration names (stokaro/ptah#3789).
	if schema == "" {
		return catalog, nil
	}
	if err := m.collectMySQLSchemaCatalog(ctx, schema, &catalog); err != nil {
		return mysqlTransactionalCatalog{}, err
	}
	return catalog, nil
}

// collectMySQLSchemaCatalog records one database's views, triggered tables and
// routines under their qualified names, and under their bare names when the
// database is the connected one.
func (m *Migrator) collectMySQLSchemaCatalog(
	ctx context.Context,
	schema string,
	catalog *mysqlTransactionalCatalog,
) error {
	connected := schema == m.connectionSchemaName()
	relation := func(name string) {
		catalog.qualifiedUnsafeRelations[qualifiedCatalogKey(schema, name)] = struct{}{}
		if connected {
			catalog.unsafeRelations[strings.ToLower(name)] = struct{}{}
		}
	}
	routine := func(name string) {
		catalog.qualifiedRoutines[qualifiedCatalogKey(schema, name)] = struct{}{}
		if connected {
			catalog.routines[strings.ToLower(name)] = struct{}{}
		}
	}
	if m.services().TriggerGrant {
		if err := m.requireMySQLTriggerCatalogVisibility(ctx, schema); err != nil {
			return err
		}
	}
	objects, err := mysqlobjects.Read(ctx, m.conn, schema)
	if err != nil {
		return err
	}
	for _, name := range objects.Relations {
		relation(name)
	}
	for _, name := range objects.Routines {
		routine(name)
	}
	return nil
}

// qualifiedCatalogKey is the one spelling a qualified catalog entry is stored
// and looked up under, so the writer and the reader cannot fold case
// differently.
func qualifiedCatalogKey(schema, name string) string {
	return strings.ToLower(schema) + "." + strings.ToLower(name)
}

// requireMySQLTriggerCatalogVisibility refuses a run on an account the catalog
// hides a table's triggers from. What the session holds on schema is read by the
// rules the server applies, so a privilege a wildcard row carries counts and a row
// a more specific one hides does not, as it does not on the server.
//
// Only an engine whose services state TriggerGrant reaches this, and that engine
// prints an active role's rows as the account's own.
func (m *Migrator) requireMySQLTriggerCatalogVisibility(ctx context.Context, schema string) error {
	grants, err := mysqlgrants.Read(ctx, m.conn, mysqlgrants.Server{Version: m.conn.Info().Version})
	if err != nil {
		return fmt.Errorf("failed to prove MySQL-family trigger catalog visibility: %w", err)
	}
	if !grants.OnDatabase(schema).Holds("TRIGGER") {
		return transactionalTargetRefusal(
			"tx-mode file requires the TRIGGER privilege at database or global scope on MySQL " +
				"so Ptah can prove that target tables have no hidden indirect writers",
		)
	}
	return nil
}

// referencedExternalSchemas names every database the statements reference other
// than the connected one, in first-seen order.
//
// The order is the statements' own so that a refusal names the first database
// the reader would look at, and the set is deduplicated because one database
// named by ten statements is one catalog to load.
func (m *Migrator) referencedExternalSchemas(statements [][]lexer.Token) []string {
	selected := m.connectionSchemaName()
	seen := make(map[string]struct{})
	schemas := make([]string, 0)
	for _, tokens := range statements {
		for _, schema := range mysqlReferencedExternalSchemas(tokens, selected) {
			key := strings.ToLower(schema)
			if _, repeated := seen[key]; repeated {
				continue
			}
			seen[key] = struct{}{}
			schemas = append(schemas, schema)
		}
	}
	return schemas
}

// mysqlReferencedExternalSchemas names every database one statement qualifies a
// relation or a routine with, other than the selected one.
func mysqlReferencedExternalSchemas(tokens []lexer.Token, selectedSchema string) []string {
	schemas := make([]string, 0)
	for i := range tokens {
		schema, referenced := mysqlQualifiedReferenceSchema(tokens, i)
		if !referenced || schema == selectedSchema {
			continue
		}
		schemas = append(schemas, schema)
	}
	return schemas
}

// mysqlQualifiedReferenceSchema reads the database a qualified relation or
// routine reference names, at the index of its schema token.
func mysqlQualifiedReferenceSchema(tokens []lexer.Token, i int) (string, bool) {
	name, identifier := mysqlMigrationIdentifierValue(tokens[i])
	if !identifier || i+2 >= len(tokens) || tokens[i+1].Value != "." {
		return "", false
	}
	_, referencedIdentifier := mysqlMigrationIdentifierValue(tokens[i+2])
	privilegeWildcard := tokens[i+2].Value == "*" && mysqlFollowsPrivilegeTargetPrefix(tokens[:i])
	if !referencedIdentifier && !privilegeWildcard {
		return "", false
	}
	relationReference := mysqlDirectRelationReference(tokens, i) || privilegeWildcard
	routineReference := referencedIdentifier && i+3 < len(tokens) && tokens[i+3].Value == "("
	if !relationReference && !routineReference {
		return "", false
	}
	return name, true
}

// mysqlReferencedQualifiedCatalogName finds a qualified relation reference the
// witness cannot follow, in any database the catalog covers.
func mysqlReferencedQualifiedCatalogName(
	tokens []lexer.Token,
	names map[string]struct{},
) (string, bool) {
	for i := range tokens {
		schema, referenced := mysqlQualifiedReferenceSchema(tokens, i)
		if !referenced {
			continue
		}
		name, identifier := mysqlMigrationIdentifierValue(tokens[i+2])
		if !identifier {
			continue
		}
		if _, known := names[qualifiedCatalogKey(schema, name)]; !known {
			continue
		}
		if !mysqlRelationReference(tokens, i+2) {
			continue
		}
		return schema + "." + name, true
	}
	return "", false
}

// mysqlInvokedQualifiedRoutine finds a qualified routine call, in any database
// the catalog covers.
func mysqlInvokedQualifiedRoutine(tokens []lexer.Token, routines map[string]struct{}) (string, bool) {
	for i := range tokens {
		schema, identifier := mysqlMigrationIdentifierValue(tokens[i])
		if !identifier || i+3 >= len(tokens) || tokens[i+1].Value != "." || tokens[i+3].Value != "(" {
			continue
		}
		name, named := mysqlMigrationIdentifierValue(tokens[i+2])
		if !named {
			continue
		}
		if _, known := routines[qualifiedCatalogKey(schema, name)]; !known || mysqlRelationReference(tokens, i+2) {
			continue
		}
		return schema + "." + name, true
	}
	return "", false
}

func mysqlReferencedCatalogName(tokens []lexer.Token, names map[string]struct{}) (string, bool) {
	for i, token := range tokens {
		name, identifier := mysqlMigrationIdentifierValue(token)
		if !identifier {
			continue
		}
		_, known := names[strings.ToLower(name)]
		if !known || !mysqlRelationReference(tokens, i) {
			continue
		}
		return name, true
	}
	return "", false
}

func (m *Migrator) mysqlReferencesMigrationMetadata(tokens []lexer.Token) bool {
	metadataSchema := configuredOrConnectionSchema(m.metadataTableSchemaName(), m.connectionSchemaName())
	return mysqlReferencesNamedRelation(
		tokens,
		m.connectionSchemaName(),
		metadataSchema,
		m.migrationsTableName(),
	)
}

func mysqlReferencesNamedRelation(
	tokens []lexer.Token,
	selectedSchema,
	targetSchema,
	targetName string,
) bool {
	for i, token := range tokens {
		name, identifier := mysqlMigrationIdentifierValue(token)
		if !identifier || !strings.EqualFold(name, targetName) || !mysqlRelationReference(tokens, i) {
			continue
		}
		referencedSchema := selectedSchema
		if i >= 2 && tokens[i-1].Value == "." {
			schema, schemaIdentifier := mysqlMigrationIdentifierValue(tokens[i-2])
			if !schemaIdentifier {
				continue
			}
			referencedSchema = schema
		}
		if strings.EqualFold(referencedSchema, targetSchema) {
			return true
		}
	}
	return false
}

func mysqlRelationReference(tokens []lexer.Token, index int) bool {
	if index >= 2 && tokens[index-1].Value == "." {
		return mysqlDirectRelationReference(tokens, index-2)
	}
	return mysqlDirectRelationReference(tokens, index)
}

func mysqlDirectRelationReference(tokens []lexer.Token, index int) bool {
	// UPDATE (t) and JOIN ((t)) introduce the same target as the bare name.
	for index > 0 && tokens[index-1].MatchOperatorValue("(") {
		index--
	}
	// ON DUPLICATE KEY UPDATE introduces assignments. The qualifier of
	// the first column names the target table, not a second database.
	if index >= 4 && tokens[index-1].MatchIdentifierValue("UPDATE") &&
		tokens[index-2].MatchIdentifierValue("KEY") && tokens[index-3].MatchIdentifierValue("DUPLICATE") &&
		tokens[index-4].MatchIdentifierValue("ON") {
		return false
	}
	if index > 0 && matchesAnyKeyword(
		tokens[index-1],
		"FROM",
		"JOIN", "STRAIGHT_JOIN",
		"INTO",
		"REFERENCES",
		"TRUNCATE",
		"UPDATE",
		"TABLE",
		"USING",
	) {
		return true
	}
	if index > 0 && tokens[index-1].Value == "," {
		return mysqlCommaContinuesRelationList(tokens[:index-1]) ||
			mysqlCommaContinuesDropObjectList(tokens[:index-1])
	}
	return mysqlFollowsDMLTargetPrefix(tokens[:index]) ||
		mysqlFollowsIndexTargetPrefix(tokens[:index]) ||
		mysqlFollowsRenameTargetPrefix(tokens[:index]) ||
		mysqlFollowsAlterTableRenameTargetPrefix(tokens[:index]) ||
		mysqlFollowsDropObjectPrefix(tokens[:index]) ||
		mysqlFollowsPrivilegeTargetPrefix(tokens[:index]) ||
		mysqlFollowsTableTargetPrefix(tokens[:index])
}

func mysqlCommaContinuesRelationList(tokens []lexer.Token) bool {
	depth := 0
	for _, v := range slices.Backward(tokens) {
		switch v.Value {
		case ")":
			depth++
		case "(":
			if depth == 0 {
				continue
			}
			depth--
		}
		if depth != 0 || v.Type != lexer.TokenIdentifier {
			continue
		}
		if matchesAnyKeyword(v, "FROM", "UPDATE", "USING", "TABLE") {
			return true
		}
		if matchesAnyKeyword(v, "SELECT", "SET", "VALUES", "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT") {
			return false
		}
	}
	return false
}

func mysqlFollowsIndexTargetPrefix(tokens []lexer.Token) bool {
	if len(tokens) < 3 || !tokens[len(tokens)-1].MatchIdentifierValue("ON") ||
		!matchesAnyKeyword(tokens[0], "CREATE", "DROP") {
		return false
	}
	return slices.ContainsFunc(tokens[1:len(tokens)-1], func(token lexer.Token) bool {
		return token.MatchIdentifierValue("INDEX")
	})
}

func mysqlFollowsRenameTargetPrefix(tokens []lexer.Token) bool {
	return len(tokens) >= 3 && tokens[0].MatchIdentifierValue("RENAME") &&
		tokens[1].MatchIdentifierValue("TABLE") && tokens[len(tokens)-1].MatchIdentifierValue("TO")
}

func mysqlFollowsAlterTableRenameTargetPrefix(tokens []lexer.Token) bool {
	if len(tokens) < 4 || !tokens[0].MatchIdentifierValue("ALTER") {
		return false
	}
	tableKeyword := mysqlTableKeyword(tokens)
	if tableKeyword < 0 {
		return false
	}
	optionStart := mysqlTableNameEnd(tokens, tableKeyword+1)
	if optionStart < 0 || optionStart >= len(tokens) || !tokens[optionStart].MatchIdentifierValue("RENAME") {
		return false
	}
	renamePrefix := tokens[optionStart+1:]
	return len(renamePrefix) == 0 ||
		(len(renamePrefix) == 1 && matchesAnyKeyword(renamePrefix[0], "TO", "AS"))
}

func mysqlFollowsDropObjectPrefix(tokens []lexer.Token) bool {
	return len(tokens) >= 2 && tokens[0].MatchIdentifierValue("DROP") &&
		matchesAnyKeyword(tokens[1], "VIEW", "TRIGGER", "PROCEDURE", "FUNCTION", "EVENT")
}

func mysqlCommaContinuesDropObjectList(tokens []lexer.Token) bool {
	return len(tokens) >= 2 && tokens[0].MatchIdentifierValue("DROP") &&
		matchesAnyKeyword(tokens[1], "VIEW", "TRIGGER", "PROCEDURE", "FUNCTION", "EVENT")
}

func mysqlFollowsPrivilegeTargetPrefix(tokens []lexer.Token) bool {
	if len(tokens) < 2 || !matchesAnyKeyword(tokens[0], "GRANT", "REVOKE") {
		return false
	}
	if tokens[len(tokens)-1].MatchIdentifierValue("ON") {
		return true
	}
	return len(tokens) >= 3 && tokens[len(tokens)-2].MatchIdentifierValue("ON") &&
		matchesAnyKeyword(tokens[len(tokens)-1], "TABLE", "FUNCTION", "PROCEDURE")
}

func mysqlFollowsTableTargetPrefix(tokens []lexer.Token) bool {
	if len(tokens) < 3 || !matchesAnyKeyword(tokens[0], "CREATE", "ALTER", "DROP") {
		return false
	}
	tableIndex := slices.IndexFunc(tokens[1:], func(token lexer.Token) bool {
		return token.MatchIdentifierValue("TABLE")
	})
	if tableIndex < 0 {
		return false
	}
	tableIndex++
	return !slices.ContainsFunc(tokens[tableIndex+1:], func(token lexer.Token) bool {
		return !matchesAnyKeyword(token, "IF", "NOT", "EXISTS")
	})
}

func mysqlFollowsDMLTargetPrefix(tokens []lexer.Token) bool {
	for _, v := range slices.Backward(tokens) {
		token := v
		if matchesAnyKeyword(token, "LOW_PRIORITY", "DELAYED", "HIGH_PRIORITY", "IGNORE", "INTO") {
			continue
		}
		return matchesAnyKeyword(token, "INSERT", "REPLACE", "UPDATE")
	}
	return false
}

func mysqlInvokedRoutine(tokens []lexer.Token, routines map[string]struct{}) (string, bool) {
	for i, token := range tokens {
		name, identifier := mysqlMigrationIdentifierValue(token)
		if !identifier || i+1 >= len(tokens) || tokens[i+1].Value != "(" {
			continue
		}
		if _, known := routines[strings.ToLower(name)]; known && !mysqlRelationReference(tokens, i) {
			return name, true
		}
	}
	return "", false
}

func mysqlIdentifierValue(token lexer.Token) (string, bool) {
	if token.Type != lexer.TokenIdentifier {
		return "", false
	}
	value := token.Value
	if len(value) >= 2 && value[0] == '`' && value[len(value)-1] == '`' {
		return strings.ReplaceAll(value[1:len(value)-1], "``", "`"), true
	}
	return value, true
}

func mysqlMigrationIdentifierValue(token lexer.Token) (string, bool) {
	if value, identifier := mysqlIdentifierValue(token); identifier {
		return value, true
	}
	if token.Type != lexer.TokenString || len(token.Value) < 2 ||
		token.Value[0] != '"' || token.Value[len(token.Value)-1] != '"' {
		return "", false
	}
	return strings.ReplaceAll(token.Value[1:len(token.Value)-1], `""`, `"`), true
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

func configuredOrConnectionSchema(configured, connection string) string {
	if configured != "" {
		return configured
	}
	return connection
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
	if err := m.conn.QueryRowContext(ctx, sqlutil.Rebind(m.connectionDialect(), query), args...).Scan(&count); err != nil {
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
