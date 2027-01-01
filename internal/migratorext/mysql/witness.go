package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"

	"ptah.run/internal/lexer"
	"ptah.run/internal/migratorext"
	"ptah.run/internal/mysqlgrants"
	"ptah.run/internal/mysqlobjects"
)

// witness checks that the progress row InnoDB keeps in a migration's
// transaction tells what the server committed of the body. MySQL and MariaDB
// commit the open transaction before a schema statement, and the row with it,
// and a rollback undoes the row with the rest.
type witness struct {
	dialect string
	// triggerGrant is set where information_schema shows a table's triggers
	// only to an account holding TRIGGER on it, so a run that has to prove a
	// table has no hidden writer proves the privilege first.
	triggerGrant bool
}

// RefuseBody refuses the first statement of body that acts outside the
// transaction, hides what it does, or changes how the rest of the body is read.
func (w witness) RefuseBody(body migratorext.WitnessBody) error {
	for i, statement := range body.Statements {
		if err := w.refuseStatement(body, i+1, statement); err != nil {
			return err
		}
	}
	return nil
}

func (w witness) refuseStatement(body migratorext.WitnessBody, number int, statement string) error {
	tokens := significantTokens(statement, w.dialect)
	if referencesRelation(tokens, body.Record.ConnectionSchema, body.Record.ConfiguredOrConnectionSchema(), body.Record.Name) {
		return fmt.Errorf(
			"migration %d cannot run tx-mode file statement %d because it references Ptah's migration "+
				"metadata table %s, which is reserved for transaction-witness bookkeeping; choose another relation name",
			body.Version,
			number,
			body.Record.Qualified,
		)
	}
	if reason := unwitnessedReason(body, statement, tokens); reason != "" {
		return fmt.Errorf("migration %d cannot run tx-mode file statement %d because %s", body.Version, number, reason)
	}
	engine, selected := storageEngineSelection(tokens)
	if !selected || strings.EqualFold(engine, "InnoDB") {
		return nil
	}
	if strings.EqualFold(engine, "DEFAULT") {
		return fmt.Errorf(
			"migration %d statement %d selects storage engine DEFAULT, whose effective engine can differ "+
				"from the verified session default; select InnoDB explicitly or use tx-mode none",
			body.Version,
			number,
		)
	}
	return fmt.Errorf(
		"migration %d statement %d selects non-transactional storage engine %s; "+
			"tx-mode file requires InnoDB on MySQL-family databases",
		body.Version,
		number,
		engine,
	)
}

// unwitnessedReason says why the witness cannot follow a statement, and what to
// do instead, or is empty for one it can.
func unwitnessedReason(body migratorext.WitnessBody, statement string, tokens []lexer.Token) string {
	switch {
	case executableComment(tokens):
		return "MySQL-family executable comments " +
			"can bypass transaction-witness validation; use ordinary SQL or tx-mode none"
	case unsafeSQLModeChange(tokens):
		return "changing sql_mode can make " +
			"the MySQL-family server disagree with Ptah's prevalidated statement boundaries; " +
			"configure a stable session mode before migration or use tx-mode none"
	case len(tokens) > 0 && tokens[0].MatchIdentifierValue("USE"):
		return "it changes the target database; " +
			"select the database in the connection URL so Ptah can verify its storage engines"
	case unwitnessedStateChange(tokens):
		return "it changes state outside " +
			"Ptah's migration transaction; use a session-scoped setting or tx-mode none"
	case unwitnessedFilesystemWrite(tokens):
		return "it writes a file outside " +
			"Ptah's migration transaction; use tx-mode none"
	case opaqueExecution(tokens):
		return "nested or dynamic SQL cannot be " +
			"tied to Ptah's transaction witness; use direct SQL or tx-mode none"
	case definesIndirectWriter(tokens):
		return "it defines an indirect database " +
			"writer that Ptah cannot validate before execution; use tx-mode none"
	case body.ControlsTransaction(statement):
		return "it controls transaction state; " +
			"remove the transaction control and let Ptah manage the file transaction"
	case createTableLike(tokens):
		return "CREATE TABLE LIKE inherits " +
			"a storage engine that Ptah cannot prove is InnoDB; declare the table explicitly or use tx-mode none"
	default:
		return ""
	}
}

// RequireRecord refuses a revision table that is not InnoDB.
func (witness) RequireRecord(ctx context.Context, q migratorext.Queryer, record migratorext.Table) error {
	var engine string
	err := q.QueryRowContext(ctx, `SELECT engine
FROM information_schema.tables
WHERE table_schema = ? AND table_name = ? AND table_type = 'BASE TABLE'`,
		record.ConfiguredOrConnectionSchema(), record.Name).Scan(&engine)
	if err != nil {
		return fmt.Errorf("failed to inspect migrations metadata storage engine: %w", err)
	}
	if !strings.EqualFold(engine, "InnoDB") {
		return fmt.Errorf(
			"migrations metadata table %s must use InnoDB to track MySQL-family implicit commits; found %s",
			record.Qualified,
			engine,
		)
	}
	return nil
}

// RefuseShadow detects session state that would redirect revision reads and
// writes away from the permanent InnoDB witness. MySQL and MariaDB let a
// temporary table shadow a same-named permanent table even when the reference
// is schema-qualified. The migrator discards the pinned session after this
// refusal, so the stale temporary object cannot reach a retry.
func (w witness) RefuseShadow(ctx context.Context, q migratorext.Queryer, record migratorext.Table) error {
	var table, createSQL string
	if err := q.QueryRowContext(ctx, "SHOW CREATE TABLE "+record.Qualified).Scan(&table, &createSQL); err != nil {
		return fmt.Errorf("failed to inspect the pinned-session migration metadata table: %w", err)
	}
	if createsTemporaryTable(significantTokens(createSQL, w.dialect)) {
		return fmt.Errorf(
			"pinned MySQL-family session contains temporary table %s that shadows Ptah's migration metadata; retry on a clean session",
			record.Qualified,
		)
	}
	return nil
}

// RestoreSession turns autocommit back on, which a body may have turned off in
// the session and a rollback does not undo.
func (witness) RestoreSession(ctx context.Context, q migratorext.Queryer) error {
	if _, err := q.ExecContext(ctx, "SET autocommit = 1"); err != nil {
		return fmt.Errorf("failed to restore MySQL-family autocommit before recording migration recovery state: %w", err)
	}
	return nil
}

// RequireTarget asks for the session's storage engines and then for the
// catalog of every database the statements name.
func (w witness) RequireTarget(ctx context.Context, q migratorext.Queryer, body migratorext.WitnessBody) error {
	if err := w.requireEngines(ctx, q, body.Record.ConnectionSchema); err != nil {
		return err
	}
	return w.requireIsolation(ctx, q, body)
}

func targetRefusal(format string, args ...any) error {
	return &migratorext.TargetRefusal{Reason: fmt.Sprintf(format, args...)}
}

func (w witness) requireEngines(ctx context.Context, q migratorext.Queryer, selected string) error {
	var sqlMode string
	if err := q.QueryRowContext(ctx, "SELECT @@SESSION.sql_mode").Scan(&sqlMode); err != nil {
		return fmt.Errorf("failed to inspect MySQL-family session sql_mode: %w", err)
	}
	if mode, parserChanging := parserChangingSQLMode(sqlMode); parserChanging {
		return targetRefusal(
			"tx-mode file cannot validate MySQL-family statement boundaries while session sql_mode contains parser-changing mode %s; use tx-mode none",
			mode,
		)
	}
	var defaultEngine string
	if err := q.QueryRowContext(ctx, "SELECT @@SESSION.default_storage_engine").Scan(&defaultEngine); err != nil {
		return fmt.Errorf("failed to inspect MySQL-family default storage engine: %w", err)
	}
	if !strings.EqualFold(defaultEngine, "InnoDB") {
		return targetRefusal(
			"tx-mode file requires InnoDB on MySQL-family databases; default storage engine is %s",
			defaultEngine,
		)
	}
	return requireInnoDBTablesIn(ctx, q, selected)
}

// requireInnoDBTablesIn refuses a database holding a table the witness cannot
// follow.
//
// It is per database rather than per connection because a statement may name
// another one, and a non-InnoDB table there breaks the witness exactly as it
// would here (stokaro/ptah#2975).
func requireInnoDBTablesIn(ctx context.Context, q migratorext.Queryer, schema string) error {
	var table, engine string
	err := q.QueryRowContext(ctx, `SELECT table_name, engine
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
	return targetRefusal(
		"tx-mode file requires InnoDB target tables on MySQL-family databases; table %s.%s uses %s",
		schema,
		table,
		engine,
	)
}

// requireIsolation refuses a statement that names a relation or calls a routine
// that can write where the witness does not see it.
//
// The databases a statement names are inspected rather than refused. A
// cross-database statement is not what makes tx-mode file non-atomic -- MySQL
// commits DDL implicitly either way -- and refusing it rejected directories the
// pinned community binary applies. What the refusal was really standing in for
// is that the catalog covered one database, so a view or a routine in another
// one was invisible; loading their catalogs is what removes the need to guess
// (stokaro/ptah#2975).
func (w witness) requireIsolation(ctx context.Context, q migratorext.Queryer, body migratorext.WitnessBody) error {
	statements := make([][]lexer.Token, 0, len(body.Statements))
	for _, statement := range body.Statements {
		statements = append(statements, significantTokens(statement, w.dialect))
	}
	selected := body.Record.ConnectionSchema
	named := namedDatabases(statements, selected)
	for _, schema := range named {
		if err := requireInnoDBTablesIn(ctx, q, schema); err != nil {
			return err
		}
	}
	held, err := w.loadIndirect(ctx, q, body.ServerVersion, selected, named)
	if err != nil {
		return err
	}
	for i, tokens := range statements {
		switch kind, name := held.named(tokens); kind {
		case indirectRelation:
			return targetRefusal(
				"migration %d cannot run tx-mode file statement %d because relation %s has indirect behavior "+
					"that Ptah cannot tie to the transaction witness; use direct InnoDB tables or tx-mode none",
				body.Version,
				i+1,
				name,
			)
		case indirectRoutine:
			return targetRefusal(
				"migration %d cannot run tx-mode file statement %d because routine %s can execute SQL outside "+
					"Ptah's transaction witness; use direct SQL or tx-mode none",
				body.Version,
				i+1,
				name,
			)
		}
	}
	return nil
}

// indirectKind is what a statement names that can write out of the witness's
// sight.
type indirectKind uint8

const (
	// indirectNone is a statement that names no such object.
	indirectNone indirectKind = iota
	// indirectRelation is a view or a table with a trigger.
	indirectRelation
	// indirectRoutine is a stored function or procedure.
	indirectRoutine
)

// indirectObjects holds what the witness cannot be tied to.
//
// The bare maps answer for the connected database, where a statement may name a
// relation without qualifying it. The qualified maps answer for every database
// the migration names, connected or not, and are what makes a cross-database
// statement checkable rather than refused unread (stokaro/ptah#2975).
type indirectObjects struct {
	relations          map[string]struct{}
	routines           map[string]struct{}
	qualifiedRelations map[string]struct{}
	qualifiedRoutines  map[string]struct{}
}

// named is the first object of o that a statement names, as the statement
// spells it.
func (o indirectObjects) named(tokens []lexer.Token) (indirectKind, string) {
	if name, found := referencedQualifiedName(tokens, o.qualifiedRelations); found {
		return indirectRelation, name
	}
	if name, found := invokedQualifiedRoutine(tokens, o.qualifiedRoutines); found {
		return indirectRoutine, name
	}
	if name, found := referencedName(tokens, o.relations); found {
		return indirectRelation, name
	}
	if name, found := invokedRoutine(tokens, o.routines); found {
		return indirectRoutine, name
	}
	return indirectNone, ""
}

// loadIndirect reads the indirect objects of the databases in named and of
// selected, the connected one.
//
// Every named database is inspected, and a database Ptah cannot inspect fails
// the run rather than passing unread: the point of loading these is that
// nothing in them is invisible.
//
// A connection to a whole server selected no database, so no statement can name
// an object without its database, and the server refuses one that tries. There
// is no connected database to read, and asking for the privilege on it would
// refuse an account holding every privilege on the databases the migration
// names (stokaro/ptah#3789).
func (w witness) loadIndirect(
	ctx context.Context,
	q migratorext.Queryer,
	serverVersion, selected string,
	named []string,
) (indirectObjects, error) {
	held := indirectObjects{
		relations:          make(map[string]struct{}),
		routines:           make(map[string]struct{}),
		qualifiedRelations: make(map[string]struct{}),
		qualifiedRoutines:  make(map[string]struct{}),
	}
	databases := named
	if selected != "" {
		databases = append(slices.Clone(named), selected)
	}
	for _, schema := range databases {
		if w.triggerGrant {
			if err := requireTriggerVisibility(ctx, q, serverVersion, schema); err != nil {
				return indirectObjects{}, err
			}
		}
		objects, err := mysqlobjects.Read(ctx, q, schema)
		if err != nil {
			return indirectObjects{}, err
		}
		for _, name := range objects.Relations {
			held.qualifiedRelations[qualifiedCatalogKey(schema, name)] = struct{}{}
			if schema == selected {
				held.relations[strings.ToLower(name)] = struct{}{}
			}
		}
		for _, name := range objects.Routines {
			held.qualifiedRoutines[qualifiedCatalogKey(schema, name)] = struct{}{}
			if schema == selected {
				held.routines[strings.ToLower(name)] = struct{}{}
			}
		}
	}
	return held, nil
}

// requireTriggerVisibility refuses a run on an account the catalog hides a
// table's triggers from. What the session holds on schema is read by the rules
// the server applies, so a privilege a wildcard row carries counts and a row a
// more specific one hides does not, as it does not on the server.
//
// Only MySQL reaches this, and MySQL prints an active role's rows as the
// account's own.
func requireTriggerVisibility(ctx context.Context, q migratorext.Queryer, serverVersion, schema string) error {
	grants, err := mysqlgrants.Read(ctx, q, mysqlgrants.Server{Version: serverVersion})
	if err != nil {
		return fmt.Errorf("failed to prove MySQL-family trigger catalog visibility: %w", err)
	}
	if !grants.OnDatabase(schema).Holds("TRIGGER") {
		return targetRefusal(
			"tx-mode file requires the TRIGGER privilege at database or global scope on MySQL " +
				"so Ptah can prove that target tables have no hidden indirect writers",
		)
	}
	return nil
}

// namedDatabases names every database the statements reference other than the
// selected one, in first-seen order.
//
// The order is the statements' own so that a refusal names the first database
// the reader would look at, and the set is deduplicated because one database
// named by ten statements is one catalog to load.
func namedDatabases(statements [][]lexer.Token, selected string) []string {
	seen := make(map[string]struct{})
	schemas := make([]string, 0)
	for _, tokens := range statements {
		for _, schema := range externalSchemas(tokens, selected) {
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
