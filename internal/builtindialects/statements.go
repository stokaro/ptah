package builtindialects

import (
	"ptah.run/core/platform/descriptor"
)

// The statements each engine's server takes, as the shared parser reads them, beside
// the DDL it reads on every engine. Each form and each DROP clause is what the release
// CI runs accepted, on a schema holding the objects it names, and what is left out of
// one is what that server answered with a syntax error, or refused as unimplemented
// whichever objects exist. Measured on PostgreSQL 18, YugabyteDB 2026.1, CockroachDB
// 26.3, MySQL 26.10, MariaDB 12.3, ClickHouse 26.10, SQL Server 2025 and SQLite 3.51.
// Oracle is not measured and states none.

// The forms more than one engine writes alike.
const (
	postgresTruncate = "TRUNCATE [TABLE] [ONLY] <names> [RESTART IDENTITY|CONTINUE IDENTITY] [CASCADE|RESTRICT]"
	postgresLock     = "LOCK [TABLE] [ONLY] <names> " +
		"[IN {ACCESS {SHARE|EXCLUSIVE}|ROW {SHARE|EXCLUSIVE}|SHARE [UPDATE EXCLUSIVE|ROW EXCLUSIVE]|EXCLUSIVE} MODE] [NOWAIT]"
	savepointForm    = "SAVEPOINT <name>"
	releaseForm      = "RELEASE [SAVEPOINT] <name>"
	mysqlReleaseForm = "RELEASE SAVEPOINT <name>"
)

// postgresStatementForms is PostgreSQL's.
func postgresStatementForms() descriptor.StatementForms {
	return descriptor.StatementForms{
		Drops: []descriptor.Drop{
			{Kind: descriptor.DropKindView, IfExists: true, List: true, Behavior: true},
			{Kind: descriptor.DropKindMaterializedView, IfExists: true, List: true, Behavior: true},
			{Kind: descriptor.DropKindTrigger, IfExists: true, OnTable: true, Behavior: true},
			{Kind: descriptor.DropKindFunction, IfExists: true, List: true, Behavior: true, Arguments: true},
			{Kind: descriptor.DropKindProcedure, IfExists: true, List: true, Behavior: true, Arguments: true},
			{Kind: descriptor.DropKindSequence, IfExists: true, List: true, Behavior: true},
			{Kind: descriptor.DropKindType, IfExists: true, List: true, Behavior: true},
		},
		Operations: []string{postgresTruncate, savepointForm, releaseForm, postgresLock},
		Carriers:   postgresCarriers(),
		OwnerTo: []string{
			descriptor.OwnerKindTable, descriptor.OwnerKindSchema, descriptor.OwnerKindType, descriptor.OwnerKindDomain,
			descriptor.OwnerKindFunction, descriptor.OwnerKindProcedure, descriptor.OwnerKindSequence,
			descriptor.OwnerKindView, descriptor.OwnerKindMaterializedView, descriptor.OwnerKindPublication,
			descriptor.OwnerKindAggregate,
		},
		// A publication's owner is managed on PostgreSQL alone, the one target
		// whose publications Ptah models.
		ManagedOwners: append(viewOwnerKinds(), descriptor.OwnerKindPublication),
	}
}

// postgresCarriers are the statements of the PostgreSQL family that run
// another: EXPLAIN ANALYZE DELETE removes the rows, and PREPARE holds the
// statement an EXECUTE runs.
func postgresCarriers() []string {
	return []string{descriptor.CarrierExplainAnalyze, descriptor.CarrierPrepareAs}
}

// plannedOwnerKinds are the kinds of [viewOwnerKinds] and the two of a routine. A
// kind left out here is refused in a schema file, and a plan's statement of it is
// not checked before the plan runs.
func plannedOwnerKinds() []string {
	return append(viewOwnerKinds(), descriptor.OwnerKindFunction, descriptor.OwnerKindProcedure)
}

// viewOwnerKinds are the kinds whose owner the PostgreSQL family manages: each server
// changes the owner of a view and a materialized view with ALTER ... OWNER TO and
// reports it in pg_class.relowner.
func viewOwnerKinds() []string {
	return []string{descriptor.OwnerKindView, descriptor.OwnerKindMaterializedView}
}

// yugabyteStatementForms is PostgreSQL's, without a list of views, materialized views
// or sequences: YugabyteDB 2026.1 answers `DROP multiple objects not supported yet`.
// Of the OWNER TO forms it reads the ones Ptah writes, of the kinds whose owner it
// manages and of a routine, which a plan gives back to its owner, and the one a dump
// writes after an aggregate.
func yugabyteStatementForms() descriptor.StatementForms {
	return descriptor.StatementForms{
		Drops: []descriptor.Drop{
			{Kind: descriptor.DropKindView, IfExists: true, Behavior: true},
			{Kind: descriptor.DropKindMaterializedView, IfExists: true, Behavior: true},
			{Kind: descriptor.DropKindTrigger, IfExists: true, OnTable: true, Behavior: true},
			{Kind: descriptor.DropKindFunction, IfExists: true, List: true, Behavior: true, Arguments: true},
			{Kind: descriptor.DropKindProcedure, IfExists: true, List: true, Behavior: true, Arguments: true},
			{Kind: descriptor.DropKindSequence, IfExists: true, Behavior: true},
			{Kind: descriptor.DropKindType, IfExists: true, List: true, Behavior: true},
		},
		Operations:    []string{postgresTruncate, savepointForm, releaseForm, postgresLock},
		Carriers:      postgresCarriers(),
		OwnerTo:       append(plannedOwnerKinds(), descriptor.OwnerKindAggregate),
		ManagedOwners: viewOwnerKinds(),
	}
}

// cockroachStatementForms is PostgreSQL's less what CockroachDB 26.3 refuses:
// CASCADE on a routine or a type answers `unimplemented`, TRUNCATE takes no IDENTITY
// clause, and LOCK TABLE answers `is not supported`. Of the OWNER TO forms it reads
// the ones YugabyteDB's reads, other than an aggregate's, which CockroachDB does not
// have; CockroachDB 26.4 takes them too.
func cockroachStatementForms() descriptor.StatementForms {
	return descriptor.StatementForms{
		Drops: []descriptor.Drop{
			{Kind: descriptor.DropKindView, IfExists: true, List: true, Behavior: true},
			{Kind: descriptor.DropKindMaterializedView, IfExists: true, List: true, Behavior: true},
			{Kind: descriptor.DropKindTrigger, IfExists: true, OnTable: true, Behavior: true},
			{Kind: descriptor.DropKindFunction, IfExists: true, List: true, Arguments: true},
			{Kind: descriptor.DropKindProcedure, IfExists: true, List: true, Arguments: true},
			{Kind: descriptor.DropKindSequence, IfExists: true, List: true, Behavior: true},
			{Kind: descriptor.DropKindType, IfExists: true, List: true},
		},
		Operations:       []string{"TRUNCATE [TABLE] [ONLY] <names> [CASCADE|RESTRICT]", savepointForm, releaseForm},
		UnreadStatements: []string{"UPSERT"},
		Carriers:         postgresCarriers(),
		OwnerTo:          plannedOwnerKinds(),
		ManagedOwners:    viewOwnerKinds(),
	}
}

// mysqlOperations are what MySQL and MariaDB share, with the form of LOCK that tells
// them apart. RELEASE needs its SAVEPOINT there.
func mysqlOperations(lock string) []string {
	return []string{
		"TRUNCATE [TABLE] <name>",
		savepointForm,
		mysqlReleaseForm,
		lock,
		"UNLOCK {TABLE|TABLES}",
		"OPTIMIZE [NO_WRITE_TO_BINLOG|LOCAL] {TABLE|TABLES} <names>",
	}
}

// mysqlStatementForms is MySQL's. CASCADE and RESTRICT on a view are parsed and
// ignored there, a routine takes neither an argument list nor a second name,
// the privileges of more than one word are [mysqlMultiWordPrivileges], and
// GRANT reads the words of [mysqlPrivilegeKeywords] as privileges.
func mysqlStatementForms() descriptor.StatementForms {
	return descriptor.StatementForms{
		RenameTable: true,
		// Measured on MySQL 8.4 and MariaDB 11.8: DROP TABLES, DROP TEMPORARY
		// TABLES and RENAME TABLES run as their singular forms do.
		PluralTables:        true,
		MultiWordPrivileges: mysqlMultiWordPrivileges(),
		PrivilegeKeywords:   mysqlPrivilegeKeywords(),
		// Measured on MySQL 26.10 and MariaDB 12.3: GRANT SELECT ON t TO
		// 'u'@'%', `u`@`%`, "u"@"%" and u@'%' each grant to the account
		// u@%, as TO u does. 'u'@ '%' answers Error 1064, and on MariaDB
		// 'r'@'' names no role (Error 1133).
		AccountGrantees: true,
		Drops: []descriptor.Drop{
			{Kind: descriptor.DropKindView, IfExists: true, List: true, Behavior: true},
			{Kind: descriptor.DropKindTrigger, IfExists: true},
			{Kind: descriptor.DropKindFunction, IfExists: true},
			{Kind: descriptor.DropKindProcedure, IfExists: true},
		},
		Operations:       mysqlOperations("LOCK {TABLE|TABLES} (<name> [AS <name>] {READ [LOCAL]|WRITE}),..."),
		UnreadStatements: []string{"REPLACE"},
		Carriers:         []string{descriptor.CarrierExplainAnalyze, descriptor.CarrierPrepareFrom},
	}
}

// mariaDBStatementForms is MySQL's with a sequence, with the LOW_PRIORITY MySQL
// 26.10 answers with a syntax error, and with MariaDB's own privileges of more
// than one word: DELETE HISTORY, and SHOW CREATE ROUTINE, which MariaDB 11.4
// and later grant on a database and 10.11 does not, measured on MariaDB
// 10.11.19, 11.8.9 and 12.3.3.
func mariaDBStatementForms() descriptor.StatementForms {
	grammar := mysqlStatementForms()
	grammar.MultiWordPrivileges = append(grammar.MultiWordPrivileges, "DELETE HISTORY", "SHOW CREATE ROUTINE")
	grammar.Drops = append(grammar.Drops, descriptor.Drop{Kind: descriptor.DropKindSequence, IfExists: true, List: true})
	grammar.Operations = mysqlOperations("LOCK {TABLE|TABLES} (<name> [AS <name>] {READ [LOCAL]|WRITE|LOW_PRIORITY WRITE}),...")
	grammar.Carriers = []string{
		descriptor.CarrierAnalyze, descriptor.CarrierPrepareFrom, descriptor.CarrierExecuteImmediate,
		descriptor.CarrierSetStatement, descriptor.CarrierCompound,
	}
	return grammar
}

// clickHouseStatementForms is ClickHouse's. It has no DROP MATERIALIZED VIEW: DROP
// VIEW removes one.
func clickHouseStatementForms() descriptor.StatementForms {
	return descriptor.StatementForms{
		Dictionaries:        true,
		MultiWordPrivileges: clickHouseMultiWordPrivileges(),
		RenameTable:         true,
		Drops: []descriptor.Drop{
			{Kind: descriptor.DropKindTable, Sync: true},
			{Kind: descriptor.DropKindView, IfExists: true, List: true, Sync: true},
			{Kind: descriptor.DropKindFunction, IfExists: true},
		},
		Operations: []string{
			"TRUNCATE [TABLE] [IF EXISTS] <name> [SYNC]",
			"OPTIMIZE TABLE <name> [FINAL] [DEDUPLICATE]",
		},
		Carriers: []string{descriptor.CarrierParallelWith},
	}
}

// sqlServerStatementForms is T-SQL's. TRUNCATE needs its TABLE there, a savepoint
// has no RELEASE, and no DROP takes CASCADE.
func sqlServerStatementForms() descriptor.StatementForms {
	return descriptor.StatementForms{AliasAndTableTypes: true,
		// The permissions of more than one word on an object and on a
		// schema, as sys.fn_builtin_permissions lists them for the OBJECT
		// and SCHEMA classes on SQL Server 2025.
		MultiWordPrivileges: []string{"CREATE SEQUENCE", "TAKE OWNERSHIP", "VIEW CHANGE TRACKING", "VIEW DEFINITION"},
		// The reader reads a permission on a schema, which a GRANT names
		// ON SCHEMA::app.
		GrantClasses: []string{"SCHEMA"},
		// The reader reads a DENY row of sys.database_permissions as one.
		Deny: true, AlterRoleMember: true, DatabaseUsers: true,
		Drops: []descriptor.Drop{
			{Kind: descriptor.DropKindView, IfExists: true, List: true},
			{Kind: descriptor.DropKindTrigger, IfExists: true, List: true},
			{Kind: descriptor.DropKindFunction, IfExists: true, List: true},
			{Kind: descriptor.DropKindProcedure, IfExists: true, List: true},
			{Kind: descriptor.DropKindProc, IfExists: true, List: true},
			{Kind: descriptor.DropKindSequence, IfExists: true, List: true},
			{Kind: descriptor.DropKindType, IfExists: true},
		},
		Operations: []string{"TRUNCATE TABLE <name>", "SAVE {TRANSACTION|TRAN} <name>"},
	}
}

// sqliteStatementForms is SQLite's, whose DROP names one object.
func sqliteStatementForms() descriptor.StatementForms {
	return descriptor.StatementForms{
		Drops: []descriptor.Drop{
			{Kind: descriptor.DropKindTable},
			{Kind: descriptor.DropKindView, IfExists: true},
			{Kind: descriptor.DropKindTrigger, IfExists: true},
		},
		Operations:       []string{savepointForm, releaseForm},
		UnreadStatements: []string{"REPLACE"},
	}
}

// mysqlPrivilegeKeywords are the words MySQL's grammar reads as a static
// privilege where GRANT takes a privilege or a role, the first word of each
// privilege its role_or_privilege rule spells with a keyword. Unquoted, such a
// word names a privilege, and `GRANT SELECT TO r` names no object for it; a
// role of that name is written quoted.
func mysqlPrivilegeKeywords() []string {
	return []string{
		"ALTER", "CREATE", "DELETE", "DROP", "EVENT", "EXECUTE", "FILE", "GRANT", "INDEX", "INSERT",
		"LOCK", "PROCESS", "REFERENCES", "RELOAD", "REPLICATION", "SELECT", "SHOW", "SHUTDOWN",
		"SUPER", "TRIGGER", "UPDATE", "USAGE",
	}
}
