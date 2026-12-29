package migrator

import (
	"fmt"
	"strings"

	"ptah.run/internal/ddltx"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlmode"
	"ptah.run/internal/txcontrol"
)

// implicitCommitDialect reports whether the server commits an open transaction
// on its own, without the client asking, before certain statements run.
//
// Only the MySQL family does. Everywhere else a migration body that ran inside
// one transaction either survives whole or leaves nothing behind, so "did the
// rollback undo this statement?" has a single answer for the whole file. On
// MySQL and MariaDB the answer differs statement by statement, and a resume
// that assumes otherwise either repeats committed SQL or skips SQL that never
// ran.
//
// The dialect set lives in internal/ddltx rather than in a switch here. Writing
// the distinction down only in this function lets a target whose DDL
// transaction contract nobody decided read as "not MySQL" and inherit the
// transactional answer without anyone choosing it. ddltx.ClassOf has no
// catch-all arm and a guard test over every dialect core/platform/capability
// knows, so that omission fails a test instead.
func implicitCommitDialect(dialect string) bool {
	return ddltx.ClassOf(dialect) == ddltx.ImplicitCommit
}

func (m *Migrator) validateTransactionalProgressSQL(
	migration *Migration,
	direction MigrationDirection,
) error {
	if !implicitCommitDialect(m.connectionDialect()) {
		return nil
	}
	if !migration.hasSQLExecutor(direction) {
		return fmt.Errorf(
			"migration %d cannot run an opaque %s function in tx-mode file on a MySQL-family database; "+
				"use a SQL-backed migration or tx-mode none",
			m.versionText(migration.Version),
			direction,
		)
	}
	statements := splitSQLStatementsForConnection(m.conn, migrationSQLForDirection(migration, direction))
	if err := m.refuseInterceptedStatements(migration, direction, statements); err != nil {
		return err
	}
	for i, statement := range statements {
		tokens := significantSQLTokens(statement, m.connectionDialect())
		if m.mysqlReferencesMigrationMetadata(tokens) {
			return fmt.Errorf(
				"migration %d cannot run tx-mode file statement %d because it references Ptah's migration "+
					"metadata table %s, which is reserved for transaction-witness bookkeeping; choose another relation name",
				m.versionText(migration.Version),
				i+1,
				m.qualifiedMigrationsTable(),
			)
		}
		if mysqlExecutableComment(tokens) {
			return fmt.Errorf(
				"migration %d cannot run tx-mode file statement %d because MySQL-family executable comments "+
					"can bypass transaction-witness validation; use ordinary SQL or tx-mode none",
				m.versionText(migration.Version),
				i+1,
			)
		}
		if mysqlUnsafeSQLModeChange(tokens) {
			return fmt.Errorf(
				"migration %d cannot run tx-mode file statement %d because changing sql_mode can make "+
					"the MySQL-family server disagree with Ptah's prevalidated statement boundaries; "+
					"configure a stable session mode before migration or use tx-mode none",
				m.versionText(migration.Version),
				i+1,
			)
		}
		if len(tokens) > 0 && tokens[0].MatchIdentifierValue("USE") {
			return fmt.Errorf(
				"migration %d cannot run tx-mode file statement %d because it changes the target database; "+
					"select the database in the connection URL so Ptah can verify its storage engines",
				m.versionText(migration.Version),
				i+1,
			)
		}
		if mysqlUnwitnessedStateChange(tokens) {
			return fmt.Errorf(
				"migration %d cannot run tx-mode file statement %d because it changes state outside "+
					"Ptah's migration transaction; use a session-scoped setting or tx-mode none",
				m.versionText(migration.Version),
				i+1,
			)
		}
		if mysqlUnwitnessedFilesystemWrite(tokens) {
			return fmt.Errorf(
				"migration %d cannot run tx-mode file statement %d because it writes a file outside "+
					"Ptah's migration transaction; use tx-mode none",
				m.versionText(migration.Version),
				i+1,
			)
		}
		if mysqlOpaqueExecution(tokens) {
			return fmt.Errorf(
				"migration %d cannot run tx-mode file statement %d because nested or dynamic SQL cannot be "+
					"tied to Ptah's transaction witness; use direct SQL or tx-mode none",
				m.versionText(migration.Version),
				i+1,
			)
		}
		if mysqlDefinesIndirectWriter(tokens) {
			return fmt.Errorf(
				"migration %d cannot run tx-mode file statement %d because it defines an indirect database "+
					"writer that Ptah cannot validate before execution; use tx-mode none",
				m.versionText(migration.Version),
				i+1,
			)
		}
		if txcontrol.Controls(statement, m.connectionDialect()) {
			return fmt.Errorf(
				"migration %d cannot run tx-mode file statement %d because it controls transaction state; "+
					"remove the transaction control and let Ptah manage the file transaction",
				m.versionText(migration.Version),
				i+1,
			)
		}
		if mysqlCreateTableLike(tokens) {
			return fmt.Errorf(
				"migration %d cannot run tx-mode file statement %d because CREATE TABLE LIKE inherits "+
					"a storage engine that Ptah cannot prove is InnoDB; declare the table explicitly or use tx-mode none",
				m.versionText(migration.Version),
				i+1,
			)
		}
		engine, selected := mysqlStorageEngineSelection(statement, m.connectionDialect())
		if !selected || strings.EqualFold(engine, "InnoDB") {
			continue
		}
		if strings.EqualFold(engine, "DEFAULT") {
			return fmt.Errorf(
				"migration %d statement %d selects storage engine DEFAULT, whose effective engine can differ "+
					"from the verified session default; select InnoDB explicitly or use tx-mode none",
				m.versionText(migration.Version),
				i+1,
			)
		}
		return fmt.Errorf(
			"migration %d statement %d selects non-transactional storage engine %s; "+
				"tx-mode file requires InnoDB on MySQL-family databases",
			m.versionText(migration.Version),
			i+1,
			engine,
		)
	}
	return nil
}

// mysqlUnsafeSQLModeChange rejects assignments that can make later statements
// use grammar or quoting rules different from those that established Ptah's
// statement boundaries. File mode validates the complete body before executing
// it, so changing the parser contract part-way through is never safe.
func mysqlUnsafeSQLModeChange(tokens []lexer.Token) bool {
	if len(tokens) == 0 || !tokens[0].MatchIdentifierValue("SET") {
		return false
	}
	assignmentStart := 1
	for assignmentStart < len(tokens) {
		assignmentEnd := len(tokens)
		for i := assignmentStart; i < len(tokens); i++ {
			if tokens[i].Value == "," {
				assignmentEnd = i
				break
			}
		}
		if mysqlUnsafeSQLModeAssignment(tokens[assignmentStart:assignmentEnd]) {
			return true
		}
		assignmentStart = assignmentEnd + 1
	}
	return false
}

func mysqlUnsafeSQLModeAssignment(tokens []lexer.Token) bool {
	atSigns := 0
	for _, token := range tokens {
		if token.Value == "=" {
			return false
		}
		atSigns += strings.Count(token.Value, "@")
		identifier, isIdentifier := mysqlMigrationIdentifierValue(token)
		if isIdentifier && strings.EqualFold(identifier, "SQL_MODE") {
			return atSigns != 1
		}
	}
	return false
}

func mysqlParserChangingSQLMode(sqlMode string) (string, bool) {
	for _, mode := range []string{"MSSQL", "ANSI_QUOTES", sqlmode.NoBackslashEscapes} {
		if sqlmode.Has(sqlMode, mode) {
			return mode, true
		}
	}
	return "", false
}

func (m *Migration) hasSQLExecutor(direction MigrationDirection) bool {
	if direction == MigrationDirectionDown {
		return m.downSQLFunc != nil
	}
	return m.upSQLFunc != nil
}

func (m *Migration) interceptorFor(direction MigrationDirection) StatementInterceptor {
	if direction == MigrationDirectionDown {
		return m.downInterceptor
	}
	return m.upInterceptor
}

// refuseInterceptedStatements refuses a tx-mode file body on a MySQL-family
// database when its interceptor would take a statement over.
//
// The interceptor is the problem only when it acts. It executes through a tool
// of its own, outside the transaction Ptah opened, so a rollback cannot undo
// what it did and the witness would claim otherwise. An interceptor that would
// take nothing over leaves the body exactly as it would be without one.
//
// Refusing on the interceptor's presence instead made every migration on this
// family unrunnable in the default mode, including bodies with no ALTER in
// them, because `ptah migrations up` installs an online-DDL interceptor on
// every run whether or not anything routes through it (stokaro/ptah#3359).
//
// An interceptor that cannot answer is refused as before: a caller that does
// not know what it would do may not assume it does nothing.
func (m *Migrator) refuseInterceptedStatements(
	migration *Migration,
	direction MigrationDirection,
	statements []string,
) error {
	interceptor := migration.interceptorFor(direction)
	if interceptor == nil {
		return nil
	}
	claimer, answers := interceptor.(StatementClaimer)
	if !answers {
		return fmt.Errorf(
			"migration %d cannot run a statement interceptor for the %s direction in tx-mode file on a MySQL-family database; "+
				"an interceptor can execute SQL outside Ptah's transaction witness, so use tx-mode none",
			m.versionText(migration.Version),
			direction,
		)
	}
	directives, err := observedFileDirectives(m.conn, migrationSQLForDirection(migration, direction), statementExecutionHooks{interceptor: interceptor})
	if err != nil {
		return err
	}
	for i, statement := range statements {
		if !claimer.ClaimsStatement(m.conn, statement, directives) {
			continue
		}
		return fmt.Errorf(
			"migration %d cannot run tx-mode file statement %d because a statement interceptor would execute it "+
				"outside Ptah's transaction witness on a MySQL-family database; use tx-mode none for this migration",
			m.versionText(migration.Version),
			i+1,
		)
	}
	return nil
}

func mysqlExecutableComment(tokens []lexer.Token) bool {
	for _, token := range tokens {
		if token.Type != lexer.TokenUnknown {
			continue
		}
		value := strings.TrimSpace(token.Value)
		if strings.HasPrefix(value, "/*!") || strings.HasPrefix(value, "/*M!") {
			return true
		}
	}
	return false
}

func mysqlOpaqueExecution(tokens []lexer.Token) bool {
	if len(tokens) == 0 {
		return false
	}
	return matchesAnyKeyword(tokens[0], "CALL", "PREPARE", "EXECUTE", "DEALLOCATE", "LOCK", "UNLOCK")
}

func mysqlDefinesIndirectWriter(tokens []lexer.Token) bool {
	if len(tokens) == 0 || !matchesAnyKeyword(tokens[0], "CREATE", "ALTER") {
		return false
	}
	for _, token := range tokens[1:] {
		if matchesAnyKeyword(token, "VIEW", "TRIGGER", "PROCEDURE", "FUNCTION", "EVENT") {
			return true
		}
		if matchesAnyKeyword(
			token,
			"TABLE",
			"INDEX",
			"DATABASE",
			"SCHEMA",
			"USER",
			"ROLE",
			"SERVER",
			"TABLESPACE",
			"LOGFILE",
			"RESOURCE",
			"SPATIAL",
		) {
			return false
		}
	}
	return false
}

// mysqlUnwitnessedStateChange identifies MySQL-family statements whose effects
// are not session-local and are not tied to the InnoDB transaction containing
// the revision witness. Replaying one after the witness rolls back can repeat a
// durable server change, while skipping it can lose a change that never took
// effect. File mode therefore refuses these statements before any body SQL.
func mysqlUnwitnessedStateChange(tokens []lexer.Token) bool {
	if len(tokens) == 0 {
		return false
	}
	if mysqlDatabaseCatalogChange(tokens) {
		return true
	}
	if tokens[0].MatchIdentifierValue("RESET") {
		return true
	}
	if !tokens[0].MatchIdentifierValue("SET") {
		return false
	}

	assignmentStart := true
	for i, token := range tokens[1:] {
		if token.Value == "," {
			assignmentStart = true
			continue
		}
		if !assignmentStart || token.Type != lexer.TokenIdentifier {
			continue
		}
		assignmentStart = false
		// In SET @name the name belongs to a user variable. @@global
		// still names server state.
		if tokens[i].Value == "@" && (i == 0 || tokens[i-1].Value != "@") {
			continue
		}
		if matchesAnyKeyword(
			token,
			"GLOBAL",
			"PERSIST",
			"PERSIST_ONLY",
			"PASSWORD",
			"DEFAULT",
			"RESOURCE",
			"STATEMENT",
		) {
			return true
		}
	}
	return false
}

func mysqlDatabaseCatalogChange(tokens []lexer.Token) bool {
	if len(tokens) == 0 || !matchesAnyKeyword(tokens[0], "CREATE", "ALTER", "DROP") {
		return false
	}
	for _, token := range tokens[1:] {
		if token.Type != lexer.TokenIdentifier {
			continue
		}
		if matchesAnyKeyword(token, "OR", "REPLACE", "IF", "NOT", "EXISTS") {
			continue
		}
		return matchesAnyKeyword(token, "DATABASE", "SCHEMA")
	}
	return false
}

func mysqlUnwitnessedFilesystemWrite(tokens []lexer.Token) bool {
	for i, token := range tokens {
		if !token.MatchIdentifierValue("INTO") || i+2 >= len(tokens) {
			continue
		}
		if matchesAnyKeyword(tokens[i+1], "OUTFILE", "DUMPFILE") && tokens[i+2].Type == lexer.TokenString {
			return true
		}
	}
	return false
}

func mysqlCreateTableLike(tokens []lexer.Token) bool {
	if len(tokens) < 3 || !tokens[0].MatchIdentifierValue("CREATE") {
		return false
	}
	tableKeyword := mysqlTableKeyword(tokens)
	if tableKeyword < 0 {
		return false
	}

	depth := 0
	for _, token := range tokens[tableKeyword+1:] {
		switch token.Value {
		case "(":
			depth++
			continue
		case ")":
			depth = max(depth-1, 0)
			continue
		}
		if depth == 0 && token.MatchIdentifierValue("LIKE") {
			return true
		}
	}
	return false
}

func mysqlCreatesTemporaryTable(tokens []lexer.Token) bool {
	if len(tokens) < 3 || !tokens[0].MatchIdentifierValue("CREATE") {
		return false
	}
	tableKeyword := mysqlTableKeyword(tokens)
	if tableKeyword < 0 {
		return false
	}
	for _, token := range tokens[1:tableKeyword] {
		if token.MatchIdentifierValue("TEMPORARY") {
			return true
		}
	}
	return false
}

func mysqlStorageEngineSelection(statement, dialect string) (string, bool) {
	tokens := significantSQLTokens(statement, dialect)
	if len(tokens) == 0 {
		return "", false
	}
	if tokens[0].MatchIdentifierValue("SET") {
		return mysqlStorageEngineSetting(tokens)
	}
	if tokens[0].MatchIdentifierValue("CREATE") {
		return mysqlCreateTableStorageEngine(tokens)
	}
	if tokens[0].MatchIdentifierValue("ALTER") {
		return mysqlAlterTableStorageEngine(tokens)
	}
	return "", false
}

func mysqlStorageEngineSetting(tokens []lexer.Token) (string, bool) {
	assignmentStart := 1
	for assignmentStart < len(tokens) {
		assignmentEnd := len(tokens)
		for i := assignmentStart; i < len(tokens); i++ {
			if tokens[i].Value == "," {
				assignmentEnd = i
				break
			}
		}
		if engine, selected := mysqlStorageEngineAssignment(tokens[assignmentStart:assignmentEnd]); selected {
			return engine, true
		}
		assignmentStart = assignmentEnd + 1
	}
	return "", false
}

func mysqlStorageEngineAssignment(tokens []lexer.Token) (string, bool) {
	equals := -1
	storageEngineTarget := false
	for i, token := range tokens {
		if token.Value == "=" {
			equals = i
			break
		}
		if matchesAnyKeyword(token, "STORAGE_ENGINE", "DEFAULT_STORAGE_ENGINE") {
			storageEngineTarget = true
		}
	}
	if !storageEngineTarget || equals < 0 {
		return "", false
	}
	return mysqlStorageEngineValue(tokens, equals+1)
}

func mysqlCreateTableStorageEngine(tokens []lexer.Token) (string, bool) {
	tableKeyword := mysqlTableKeyword(tokens)
	if tableKeyword < 0 {
		return "", false
	}
	optionStart := mysqlTableNameEnd(tokens, tableKeyword+1)
	if optionStart < 0 {
		return "", false
	}
	depth := 0
	for i := optionStart; i < len(tokens); i++ {
		token := tokens[i]
		switch token.Value {
		case "(":
			depth++
			continue
		case ")":
			depth = max(depth-1, 0)
			continue
		}
		if depth != 0 {
			continue
		}
		if matchesAnyKeyword(token, "AS", "SELECT") {
			return "", false
		}
		if token.MatchIdentifierValue("ENGINE") {
			return mysqlStorageEngineValue(tokens, i+1)
		}
	}
	return "", false
}

func mysqlAlterTableStorageEngine(tokens []lexer.Token) (string, bool) {
	tableKeyword := mysqlTableKeyword(tokens)
	if tableKeyword < 0 {
		return "", false
	}
	optionStart := mysqlTableNameEnd(tokens, tableKeyword+1)
	if optionStart < 0 {
		return "", false
	}
	depth := 0
	atOptionStart := true
	tableOptions := false
	for i := optionStart; i < len(tokens); i++ {
		token := tokens[i]
		switch token.Value {
		case "(":
			depth++
			continue
		case ")":
			depth = max(depth-1, 0)
			continue
		case ",":
			if depth == 0 {
				atOptionStart = true
			}
			continue
		}
		if depth != 0 {
			continue
		}
		// Adjacent table options need no comma. An ADD, CHANGE or
		// MODIFY clause, on the other hand, can name a column engine.
		if atOptionStart {
			tableOptions = !matchesAnyKeyword(token, "ADD", "ALTER", "CHANGE", "CONVERT", "DISABLE", "DISCARD", "DROP", "ENABLE", "IMPORT", "MODIFY", "ORDER", "RENAME")
			atOptionStart = false
		}
		if !tableOptions {
			continue
		}
		if token.MatchIdentifierValue("ENGINE") {
			return mysqlStorageEngineValue(tokens, i+1)
		}
		if token.MatchIdentifierValue("STORAGE") &&
			i+1 < len(tokens) &&
			tokens[i+1].MatchIdentifierValue("ENGINE") {
			return mysqlStorageEngineValue(tokens, i+2)
		}
	}
	return "", false
}

func mysqlTableKeyword(tokens []lexer.Token) int {
	for i, token := range tokens[1:min(len(tokens), 6)] {
		if token.MatchIdentifierValue("TABLE") {
			return i + 1
		}
	}
	return -1
}

func mysqlTableNameEnd(tokens []lexer.Token, start int) int {
	for start < len(tokens) && matchesAnyKeyword(tokens[start], "IF", "NOT", "EXISTS") {
		start++
	}
	if start >= len(tokens) {
		return -1
	}
	if _, identifier := mysqlMigrationIdentifierValue(tokens[start]); !identifier {
		return -1
	}
	start++
	if start+1 < len(tokens) && tokens[start].Value == "." {
		if _, identifier := mysqlMigrationIdentifierValue(tokens[start+1]); identifier {
			start += 2
		}
	}
	return start
}

func mysqlStorageEngineValue(tokens []lexer.Token, start int) (string, bool) {
	for _, token := range tokens[start:] {
		if token.Value == "=" {
			continue
		}
		if token.Value == "," || token.Type == lexer.TokenSemicolon {
			return "", false
		}
		return strings.Trim(token.Value, "`\"'"), true
	}
	return "", false
}
