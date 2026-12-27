package builtindialects

// SQLiteUserName filters catalog rows by the literal prefix, independent of the
// connection's case_sensitive_like setting. Both prefixes include the underscore.
const SQLiteUserName = "lower(substr(name, 1, 7))" + sqliteUserPrefixes

// SQLiteUserTable applies SQLiteUserName to sqlite_schema aliased as m in a pragma join.
const SQLiteUserTable = "lower(substr(m.name, 1, 7))" + sqliteUserPrefixes

const sqliteUserPrefixes = " NOT IN ('sqlite_', 'libsql_')"

// The catalog queries a clean check lists a dev database's base tables with,
// on the engines whose URL selects no schema. None binds a parameter.
const (
	// rowid is the catalog's order, the order the tables were created in,
	// and the first table in it is the one the pinned binary names when it
	// refuses a dev database: with `zzz_t` created before `aaa_t` it names
	// `zzz_t`.
	sqliteCleanTables = "\n\t\t\tSELECT name" +
		"\n\t\t\tFROM sqlite_master" +
		"\n\t\t\tWHERE type = 'table'" +
		"\n\t\t\t  AND " + SQLiteUserName +
		"\n\t\t\tORDER BY rowid"
	// sqliteSeedTables is the table list a seed's --protected-table fence
	// reads. SQLite has no information_schema, so without it the fence fails
	// with "no such table" before it can refuse anything.
	sqliteSeedTables = "SELECT name FROM sqlite_master WHERE type = 'table' AND " + SQLiteUserName
	// oracleSeedTables is the same list on Oracle, which has no
	// information_schema either: without it a fenced seed run fails with
	// ORA-00942 before it can refuse anything. It reads the session's current
	// schema, the one the connection reports, and leaves out what the schema
	// reader leaves out: a table in the recycle bin, the container table of a
	// materialized view, and a table Oracle keeps for another object.
	oracleSeedTables = "SELECT t.table_name FROM all_tables t" +
		" WHERE t.owner = SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA') AND t.dropped = 'NO'" +
		" AND NOT " + OracleViewContainer + " AND NOT " + OracleKeptTable
	// sqlServerCleanTables reads sys.tables. A replay and a rehearsal each empty
	// every user schema of a SQL Server dev database, so the probe reads them
	// all and returns the first table in byte order. is_ms_shipped leaves the
	// server's own out.
	sqlServerCleanTables = "\n\t\t\tSELECT TOP 1 s.name, t.name" +
		"\n\t\t\tFROM sys.tables t" +
		"\n\t\t\tJOIN sys.schemas s ON s.schema_id = t.schema_id" +
		"\n\t\t\tWHERE t.is_ms_shipped = 0" +
		"\n\t\t\tORDER BY s.name COLLATE Latin1_General_BIN2, t.name COLLATE Latin1_General_BIN2"
	// clickHouseCleanTables reads system.tables. A view and a dictionary
	// keep no rows of their own. A table whose name begins with `.inner` is
	// left out so that the refusal names a materialized view, not the
	// storage table the server named for it, `.inner_id.<uuid>` or
	// `.inner.<name>`, which holds the view's rows. Leaving it out hides
	// nothing: the dev check then reads the reset's own listing of what it
	// drops, which names a view with storage, and a user's table under such
	// a name, so the database is refused either way.
	clickHouseCleanTables = "\n\t\t\tSELECT database, name" +
		"\n\t\t\tFROM system.tables" +
		"\n\t\t\tWHERE database = currentDatabase()" +
		"\n\t\t\t  AND is_temporary = 0" +
		"\n\t\t\t  AND engine NOT IN ('View', 'MaterializedView', 'LiveView', 'WindowView', 'Dictionary')" +
		"\n\t\t\t  AND NOT startsWith(name, '.inner')" +
		"\n\t\t\tORDER BY name"
	// oracleCleanTables lists the tables the Oracle reset drops: every table
	// the connected account owns that Oracle did not generate, does not keep
	// for another object and has not put in the recycle bin. The list is the
	// reset's own, so an
	// account that owns tables Oracle maintains, such as SYSTEM, is refused
	// rather than emptied.
	oracleCleanTables = "\n\t\t\tSELECT USER, o.object_name" +
		"\n\t\t\tFROM user_objects o" +
		"\n\t\t\tWHERE o.object_type = 'TABLE'" +
		"\n\t\t\t  AND o.object_name NOT LIKE 'BIN$%'" +
		"\n\t\t\t  AND o.generated = 'N'" +
		"\n\t\t\t  AND NOT EXISTS (SELECT 1 FROM all_tables t WHERE t.owner = USER AND t.table_name = o.object_name" +
		"\n\t\t\t    AND " + OracleKeptTable + ")" +
		"\n\t\t\tORDER BY o.object_name"
)

// mysqlSchemaAttributes reads the character set and the collation a MySQL or
// MariaDB database carries. The pinned binary prints both for an empty
// database: measured on MySQL 9.7,
// `{"name":"…","charset":"utf8mb4","collate":"utf8mb4_0900_ai_ci"}`.
const mysqlSchemaAttributes = "\n\t\t\tSELECT default_character_set_name, default_collation_name" +
	"\n\t\t\tFROM information_schema.schemata" +
	"\n\t\t\tWHERE schema_name = ?"
