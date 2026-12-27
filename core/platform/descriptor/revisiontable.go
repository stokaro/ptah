package descriptor

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

// RevisionTable states how the migrator keeps its own tables on an engine:
// the revision table in Ptah's layout and in Atlas's, the tag table and the
// operation log, and the shape of the statements that read and write them.
// migration/migrator reads it and checks the enumerated values when it does.
//
// The zero value describes no revision table, and the migrator then writes
// the generic statements it writes for an engine it has no description of.
// A built-in engine states every field, including those whose value is the
// generic one, so that its description can be read on its own.
//
// A statement template names what the migrator fills in with a placeholder
// in braces:
//
//   - {table}: the table's name, schema-qualified and quoted;
//   - {table_escaped}: the same name with every single quote doubled, for a
//     statement that carries the CREATE TABLE inside a string literal;
//   - {object}: the table's unquoted, schema-qualified name as a national
//     string literal, N'schema.table';
//   - {engine}: the table-engine clause: nothing when EngineClause is empty,
//     else " ENGINE = <name>" when the caller names an engine, and
//     EngineClause otherwise;
//   - {schema}, {schema_escaped} and {schema_object}: the same three forms of
//     a schema name, in CreateSchema;
//   - {assignments}: the SET list of an Update;
//   - {file} and {recorded}: the version a directory's file spells and the
//     version a revision row records, both decimal digits, in Respell.
type RevisionTable struct {
	// Create creates the revision table in Ptah's layout when it is absent.
	Create string `json:"create"`
	// CreateAtlas creates the revision table in Atlas's layout when it is
	// absent.
	CreateAtlas string `json:"create_atlas"`
	// CreateTags creates the table that maps a tag to a schema version.
	CreateTags string `json:"create_tags"`
	// CreateLog creates the append-only operation log.
	CreateLog string `json:"create_log"`
	// CreateApplyLog creates the append-only log `ptah schema apply` keeps of
	// the plans it applied.
	CreateApplyLog string `json:"create_apply_log"`
	// CreateRepeatables creates the table that records repeatable migrations:
	// one row per identity with the digest of the content that last applied
	// and the outcome of the last attempt. Empty means the migrator runs no
	// repeatable migration on the engine and refuses a directory that holds
	// one. The template takes {table}, {table_escaped} for a CREATE TABLE
	// carried in a string literal such as Oracle's EXECUTE IMMEDIATE,
	// {engine}, and {object}, the record's name as a string literal for an
	// existence guard such as SQL Server's OBJECT_ID.
	CreateRepeatables string `json:"create_repeatables,omitempty"`
	// LogInsertPrefix is the SQL before INTO when the migrator appends an
	// operation log entry. Empty uses INSERT. An engine can use this prefix to
	// make only the log write strict without changing the migration session.
	LogInsertPrefix string `json:"log_insert_prefix,omitempty"`
	// CreateSchema creates the schema a configured revision table lives in
	// when it is absent. Empty means the migrator creates no schema: the
	// engine has none, a schema is something the migrator must not create,
	// or creating the table creates its schema.
	CreateSchema string `json:"create_schema,omitempty"`
	// EngineClause is what {engine} expands to when the caller names no
	// table engine, such as " ENGINE=InnoDB". Empty means the engine's tables
	// take no engine clause: {engine} expands to nothing, and a configured
	// engine is refused before any statement runs.
	EngineClause string `json:"engine_clause,omitempty"`
	// DatabaseEngineQuery reads, as one string, the engine of the database
	// the schema apply log is created in, with that database's name bound
	// as its one argument, or an empty string for the database an
	// unqualified name resolves to. Empty means the engine's databases do not
	// decide a table's engine. It is stated together with
	// DatabaseEngineClauses or not at all.
	DatabaseEngineQuery string `json:"database_engine_query,omitempty"`
	// DatabaseEngineClauses is what {engine} expands to in the schema apply
	// log in place of EngineClause, keyed by the database engine
	// DatabaseEngineQuery reports, for a database whose engine refuses or
	// splits a table of EngineClause, such as ClickHouse's Replicated. A
	// database engine it does not list keeps EngineClause. The other tables
	// take the engine the caller names, else EngineClause, in every
	// database. Each clause is non-empty, and the map needs EngineClause.
	DatabaseEngineClauses map[string]string `json:"database_engine_clauses,omitempty"`
	// RequiredEngine is the one table engine a configured engine may name,
	// compared without regard to case, such as "InnoDB". Empty means any.
	RequiredEngine string `json:"required_engine,omitempty"`
	// QualifiedByDefault makes the migrator always qualify its tables: by the
	// configured schema, else the connection's metadata schema
	// (catalog.ServerInfo.MetadataSchema) or its schema, else DefaultSchema.
	// It then creates no schema named like DefaultSchema, which always
	// exists.
	QualifiedByDefault bool `json:"qualified_by_default,omitempty"`
	// AddedColumns are the definitions the migrator gives a column it adds
	// to a revision table or an operation log an older layout created, keyed
	// by column. A column it lists no definition for takes the generic one.
	AddedColumns map[string]string `json:"added_columns,omitempty"`
	// AddColumn is the clause of ALTER TABLE that adds such a column:
	// "ADD COLUMN" where the engine requires the word COLUMN, as ClickHouse
	// does. Empty uses ADD, which Oracle and SQL Server require.
	AddColumn string `json:"add_column,omitempty"`
	// FirstRow is how a read limits itself to its first row: "limit"
	// (LIMIT 1), "fetch" (FETCH FIRST 1 ROWS ONLY) or "top" (SELECT TOP (1)).
	FirstRow string `json:"first_row"`
	// EmptyStringIsNull reports that the engine stores a zero-length string
	// as NULL and keeps revision text in a type that refuses COALESCE with an
	// empty string.
	EmptyStringIsNull bool `json:"empty_string_is_null,omitempty"`
	// EmptyBinary is the expression that stores a zero-length value in the
	// repeatable record's binary body column, on an engine that stores a
	// bound empty value as NULL. Empty binds the value.
	EmptyBinary string `json:"empty_binary,omitempty"`
	// RepeatableUpdate changes the repeatable record's row of one identity.
	// It takes {table}, {assignments} and {where}, the condition that selects
	// the row: the identity, bound after the assignments' values, and any
	// condition an attempt's claim adds. Empty uses UPDATE {table} SET
	// {assignments} WHERE {where}; an engine that changes rows through
	// mutations states its own. A template missing any of the three is
	// refused with [ErrInvalidDescriptor].
	RepeatableUpdate string `json:"repeatable_update,omitempty"`
	// UncountedUpdates reports that an UPDATE reports no count of the rows
	// it matched, as a ClickHouse mutation does. A repeatable migration's
	// attempt is then not a claim: the row is updated by its key, and two
	// runs that read the same record both run the body.
	UncountedUpdates bool `json:"uncounted_updates,omitempty"`
	// CountedWritePrefix is the SQL before a write whose row count decides
	// something, on an engine where a setting of the session or the server can
	// hide the count, such as "SET NOCOUNT OFF; " on SQL Server. A migration
	// file changes the session that its record is written on, and a server
	// default applies to every session. Empty means that nothing hides a count.
	CountedWritePrefix string `json:"counted_write_prefix,omitempty"`
	// QuerySizeLimit reads, as one integer, the longest statement text in
	// bytes that the server parses. It is set where the driver writes bound
	// values into the statement text, as clickhouse-go does, so the
	// statement that records a repeatable migration's body is as long as the
	// body escaped. The migrator refuses, before anything runs, a body whose
	// statement would be longer. Empty means bound values travel apart from
	// the text.
	QuerySizeLimit string `json:"query_size_limit,omitempty"`
	// QuerySizeSetting names the server setting QuerySizeLimit reads, for
	// the refusal to name. The two are stated together or not at all; a
	// descriptor with one of them is refused with [ErrInvalidDescriptor].
	QuerySizeSetting string `json:"query_size_setting,omitempty"`
	// RowLock is how a read of every revision locks the rows it read until
	// its transaction ends: "for-update" (a FOR UPDATE suffix),
	// "table-hint" (WITH (UPDLOCK, HOLDLOCK) after the table), or empty for
	// none.
	RowLock string `json:"row_lock,omitempty"`
	// Update rewrites one revision row, chosen by version. Its placeholders
	// are {table} and {assignments}.
	Update string `json:"update"`
	// Respell gives a revision row of Ptah's layout the version spelling its
	// file has, in one or more statements run in order. Its placeholders are
	// {table}, {file} and {recorded}.
	Respell []string `json:"respell"`
	// Mutations reports that the engine changes a stored row only through an
	// asynchronous mutation and runs no transaction around revision writes,
	// so a revision row cannot be rewritten atomically.
	Mutations bool `json:"mutations,omitempty"`
	// Upserts reports that the engine has an UPSERT statement, which writes a
	// row whether or not its key exists.
	Upserts bool `json:"upserts,omitempty"`
	// Conflict is the clause that turns the INSERT of a forced revision in
	// Ptah's layout into a write that replaces the row its version has.
	// Empty means the engine has none.
	Conflict string `json:"conflict,omitempty"`
	// ConflictAtlas is Conflict for Atlas's layout.
	ConflictAtlas string `json:"conflict_atlas,omitempty"`
	// UpsertTag points a tag at a version whether or not the tag exists. It
	// binds the tag, the version and, unless TagServerTime is set, the time.
	// Its one template placeholder is {table}.
	UpsertTag string `json:"upsert_tag"`
	// TagMatch is the exact comparison of the tag column with one bound
	// name. Empty uses tag = ?. A table with a case-insensitive collation
	// needs this for lookups and deletes even if new tables use binary keys.
	TagMatch string `json:"tag_match,omitempty"`

	// TagServerTime makes tag writes and tombstones take their ordering time
	// from the server. It avoids client clock skew when a replacing table
	// decides which write is current. The SQL binds no time in this mode.
	TagServerTime bool `json:"tag_server_time,omitempty"`
	// TagReadSuffix follows the tag table name in lookup and list queries.
	// ReplacingMergeTree uses FINAL to return one current row before merges run.
	TagReadSuffix string `json:"tag_read_suffix,omitempty"`
	// TagTombstone records a deletion in an append-only tag table. Empty uses
	// DELETE instead. The statement binds the tag and, unless TagServerTime
	// is set, the deletion time. It expands {table}.
	TagTombstone string `json:"tag_tombstone,omitempty"`
	// VersionCast is the type an Atlas version token is cast to for numeric
	// comparison, such as "BIGINT".
	VersionCast string `json:"version_cast"`
	// VersionLiteral is how a revision version is written as a literal whose
	// bytes do not depend on a session setting: "standard" ('...' with
	// doubled quotes), "dollar" (standard, or dollar-quoted when the value
	// holds a backslash), "hex" (X'...'), "backslash" (standard with each
	// backslash doubled), "national" (N'...') or "yql" (a typed YQL Utf8
	// literal).
	VersionLiteral string `json:"version_literal"`
	// LiteralRowSource follows each literal of a SELECT that names no table,
	// such as " FROM dual" where the engine takes no SELECT without FROM.
	LiteralRowSource string `json:"literal_row_source,omitempty"`
	// DerivedTableAs is the keyword before a derived table's alias, " AS",
	// or empty where the engine refuses one.
	DerivedTableAs string `json:"derived_table_as,omitempty"`
	// UnionByName reports that UNION ALL pairs columns by name rather than
	// by position, so every branch names its column.
	UnionByName bool `json:"union_by_name,omitempty"`
	// JSONAsText reports that the revision table keeps a JSON document in a
	// text column, so the migrator binds it as a string rather than as
	// bytes.
	JSONAsText bool `json:"json_as_text,omitempty"`
	// TimeAsText reports that the migrator binds a revision timestamp as
	// RFC 3339 text rather than as a time value.
	TimeAsText bool `json:"time_as_text,omitempty"`
	// TypedNulls reports that the engine refuses an untyped NULL argument,
	// so an absent text value is bound as a typed nil.
	TypedNulls bool `json:"typed_nulls,omitempty"`
	// SerializableInSQL reports that the driver refuses a serializable
	// isolation level by name, so the migrator asks for it in SQL, as the
	// first statement of the transaction.
	SerializableInSQL bool `json:"serializable_in_sql,omitempty"`
	// DeleteCountsKeys reports that a DELETE by key reports a row affected
	// whether or not a row held the key, so the migrator counts the row and
	// deletes it in one serializable transaction to learn whether it existed.
	DeleteCountsKeys bool `json:"delete_counts_keys,omitempty"`
	// AtlasSchema is when Atlas keeps its revision table in a schema of its
	// own, atlas_schema_revisions: "database" when the URL names no
	// database, "search-path" when the URL pins no search_path, or empty for
	// never.
	AtlasSchema string `json:"atlas_schema,omitempty"`
}

// DatabaseEngineClause is what {engine} expands to in the schema apply log in
// a database of engine, as DatabaseEngineQuery reports it: the clause
// DatabaseEngineClauses states for engine, compared exactly, else
// EngineClause.
func (t RevisionTable) DatabaseEngineClause(engine string) string {
	if clause, found := t.DatabaseEngineClauses[engine]; found {
		return clause
	}
	return t.EngineClause
}

// repeatableUpdatePlaceholders are the placeholders a RepeatableUpdate
// template must carry: without one, the statement updates another table,
// sets nothing the attempt wrote, or updates every row.
var repeatableUpdatePlaceholders = []string{"{table}", "{assignments}", "{where}"}

// validateRevisionTable refuses a revision table whose statements the
// migrator cannot fill in or whose refusal would name no setting.
func (d Dialect) validateRevisionTable() error {
	table := d.RevisionTable
	if table.RepeatableUpdate != "" {
		for _, placeholder := range repeatableUpdatePlaceholders {
			if !strings.Contains(table.RepeatableUpdate, placeholder) {
				return fmt.Errorf("%w: dialect %q: the repeatable update %q has no %s",
					ErrInvalidDescriptor, d.Name, table.RepeatableUpdate, placeholder)
			}
		}
	}
	if table.RequiredEngine != "" && table.EngineClause == "" {
		return fmt.Errorf("%w: dialect %q: a required engine needs an engine clause, or every engine is refused",
			ErrInvalidDescriptor, d.Name)
	}
	if (table.QuerySizeLimit == "") != (table.QuerySizeSetting == "") {
		return fmt.Errorf("%w: dialect %q: a query size limit and the setting it reads are stated together",
			ErrInvalidDescriptor, d.Name)
	}
	return d.validateDatabaseEngineClauses()
}

// validateDatabaseEngineClauses refuses database engine clauses that no query
// selects, a query that selects none, and a clause that would leave a table
// with no engine where every other table has one.
func (d Dialect) validateDatabaseEngineClauses() error {
	table := d.RevisionTable
	if (table.DatabaseEngineQuery == "") != (len(table.DatabaseEngineClauses) == 0) {
		return fmt.Errorf("%w: dialect %q: a database engine query and the clauses it selects are stated together",
			ErrInvalidDescriptor, d.Name)
	}
	if len(table.DatabaseEngineClauses) > 0 && table.EngineClause == "" {
		return fmt.Errorf("%w: dialect %q: database engine clauses need an engine clause for the other databases",
			ErrInvalidDescriptor, d.Name)
	}
	for _, engine := range slices.Sorted(maps.Keys(table.DatabaseEngineClauses)) {
		if strings.TrimSpace(table.DatabaseEngineClauses[engine]) == "" {
			return fmt.Errorf("%w: dialect %q: the database engine %q has an empty engine clause",
				ErrInvalidDescriptor, d.Name, engine)
		}
	}
	return nil
}
