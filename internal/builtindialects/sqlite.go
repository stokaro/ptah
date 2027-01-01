package builtindialects

import "ptah.run/core/platform/descriptor"

// sqlite is SQLite. libsql, libsql+ws and libsql+wss reach a libSQL server,
// which keeps SQLite's schema semantics over its own transport (#1615).
// libsql+file names a local file, which Ptah opens with SQLite's own driver.
// They are the four forms the Atlas community binary opens.
func sqlite() descriptor.Dialect {
	return descriptor.Dialect{
		DiffClauses:   descriptor.DiffClauses{AddTableIfNotExists: true, AddIndexIfNotExists: true, DropTableIfExists: true},
		Name:          "sqlite",
		Aliases:       []string{"sqlite3", "libsql", "libsql+ws", "libsql+wss", "libsql+file"},
		DefaultSchema: "main",
		// Measured on sqlite3 3.54.0: after CREATE TABLE temp.t, TEMP.t,
		// "temp".t or [TEMP].t, sqlite_schema is empty and sqlite_temp_schema
		// holds t. CREATE TRIGGER temp.g ON t puts a trigger on the table t
		// in sqlite_temp_schema. temporary.t answers "unknown database
		// temporary".
		TemporarySchema: "temp",
		Identifiers: descriptor.Identifiers{
			IndexNamespace: "schema",
			// Measured on SQLite 3.54: a table, a view or an index under a name
			// another of them holds answers "already exists". IF NOT EXISTS
			// skips a table over a view and an index over an index, and
			// refuses a table over an index ("there is already an index named
			// i1") and an index over a view ("there is already a table named
			// v1").
			TableNamespace: descriptor.TableNamespace{Views: true, Indexes: true, IndexGuardsApart: true},
			IndexNames:     "ascii_case_insensitive",
			TableNames:     "ascii_case_insensitive",
			ColumnNames:    "ascii_case_insensitive",
			// Measured on sqlite3 3.54.0: CREATE TRIGGER h on u after a trigger
			// h on t answers "trigger h already exists", and so does a trigger
			// H. CREATE TRIGGER IF NOT EXISTS h on u creates nothing.
			Triggers: descriptor.TriggerNames{Namespace: "schema"},
		},
		// sqlite_schema holds the statement, with the names in its header and
		// not in the query.
		ViewColumnNames: descriptor.ViewColumnNames{ListedApart: true},
		Placeholder:     descriptor.PlaceholderQuestion,

		// sqlite_version() answers a bare dotted version, so no banner names
		// SQLite. RENAME COLUMN arrived in 3.25, renaming tables started
		// updating unenforced foreign-key references in 3.26, and ALTER
		// COLUMN ... SET NOT NULL arrived in 3.53. Every version is credited to its line and none is
		// past the top: the matrix declares one SQLite cell, with no container
		// to measure a newest line on (stokaro/ptah#916). Ptah models no
		// identifier limit for SQLite.
		Capabilities: descriptor.Capabilities{
			DefaultPreset: "SQLite3",
			Versions: descriptor.Versions{
				Scheme: "dotted",
				Floor:  "SQLite324",
				Steps: []descriptor.VersionStep{
					{Min: "3.25", Preset: "SQLite325"},
					{Min: "3.26", Preset: "SQLite326"},
					{Min: "3.31", Preset: "SQLite331"},
					{Min: "3.35", Preset: "SQLite352"},
					{Min: "3.53", Preset: "SQLite3"},
				},
				Attribution: "through-newest",
			},
		},

		// How a connection reaches the server.
		Driver: "sqlite",

		// SQLite gained RIGHT and FULL [OUTER] JOIN only in 3.39 (2022), and
		// Ptah cannot assume a release that new, so both are refused. OFFSET
		// is accepted only after a LIMIT, and -1 is the documented "no limit".
		Query: descriptor.Query{
			UnsupportedJoins: []descriptor.Join{descriptor.JoinRight, descriptor.JoinFull},
			OffsetOnlyLimit:  "-1",
			Upsert:           descriptor.UpsertOnConflict, InsertSelectWhere: true,
		},
		Scripts: descriptor.Scripts{ClientDelimiters: true, Bodies: descriptor.BodiesTriggerBlock},

		// Migrations: what the migrator reads.
		DDLTransactions: "transactional",
		RevisionTable:   sqliteRevisionTable(),

		Schemas: descriptor.Schemas{Selection: descriptor.SchemaSelectionSingle, Implicit: true},
		// SQLite stores a timestamp's text verbatim, offset included.
		Literals: descriptor.Literals{
			BinaryPrefix:    "X'",
			BinarySuffix:    "'",
			TimestampOffset: true,
		},
		Seeds: descriptor.Seeds{
			Transactional: true,
			TablesQuery:   sqliteSeedTables,
		},

		// How an identifier is written, and how a column's own key is named.
		Quoting: descriptor.Quoting{Style: descriptor.QuoteDouble, Keywords: sqliteKeywords()},

		// Lexing: what internal/dialectlexer reads. A bracket pair quotes a
		// name: SQLite 3.51 creates and reads tables named [a;b], [a--b],
		// [a/*b] and [it's], so nothing between the brackets ends a statement
		// or opens a comment or a string.
		//
		// A line comment ends at a line feed alone. SQLite 3.54 runs `CREATE
		// TABLE k(id int); -- retired:\rDROP TABLE users;\nCREATE TABLE z(id
		// int);` and keeps users: the text after the carriage return is part of
		// the comment.
		Lexical: descriptor.Lexical{BracketIdentifiers: true, LineCommentsEndAtLineFeed: true},

		// Cleanup: what a development database cleanup reads.
		// The writer reads pragma_table_list and drops tables and views. The
		// reader hides schema_migrations and the writer keeps it, so the
		// revision tables stay out of the plan.
		Cleanup: descriptor.Cleanup{Views: true},

		// Lint: what migration lint reads.
		Lint: descriptor.Lint{
			Analyzed:                   true,
			SetNotNullRebuilds:         true,
			AtlasRebuildColumnDiff:     true,
			TrackPendingRebuildColumns: true,
			RebuildSequenceTable:       "sqlite_sequence",
			// The community binary v1.4.0 prints VARCHAR(255) as varchar
			// and decimal(10,2) as decimal: SQLite keeps the declared name.
			AtlasDeclaredTypes: true,
			// The read lists every view and trigger of the main database.
			ListedObjects: []string{"view", "trigger"},
		},

		// How a schema file's names are read, and how unnamed indexes and CHECKs are named.
		Names: descriptor.Names{Lookup: "ascii_case_insensitive"},
		// A column's COLLATE is written after its type. sqlite3 3.51.0 finds
		// a collation by its name in any case and quoted or not: NOCASE,
		// "NoCase" and nocase compare alike, and a column without one
		// compares as BINARY.
		Columns: descriptor.Columns{Collations: true, InheritedCollation: "BINARY"},
		TableOptions: []descriptor.TableOption{
			{Option: "STRICT", Words: []string{"STRICT"}, Property: "strict"},
			{Option: "WITHOUT_ROWID", Words: []string{"WITHOUT", "ROWID"}, Property: "without_rowid"},
		},

		// Dev databases. The database is a file, named by its identity on disk.
		DevRealm: descriptor.DevRealm{
			Identity: "file",
			Query:    "SELECT file FROM pragma_database_list WHERE name = 'main'",
			FileLock: "local",
		},

		// How the common model is lowered for the engine.
		GeneratedColumnDefault:   "VIRTUAL",
		ForeignKeysInCreateTable: true,
		// No rounding condition: a column's declared size is not enforced, and a
		// change of it alone plans no statement.
		// Comparison: what comparing a declaration with a catalog reads.
		// SQLite keeps a table's name as the bytes it was given, names its
		// own backing structures sqlite_autoindex_*, which no statement can
		// refer to, and stores no comment on a table or a column. A foreign
		// key may list its parent key's columns in any order.
		Comparison: descriptor.Comparison{
			ForeignKeyChecksSetNullAtWrite: true,

			DeclaredRenames:                true,
			ConstraintChangesRebuild:       true,
			TypeAttributes:                 descriptor.TypeAttributes{Collation: true, Nullability: true},
			ForeignKeyMatchesKeyInAnyOrder: true,
			VerbatimTableNames:             true,
			InternalIndexPrefix:            "sqlite_autoindex_",
			DefaultGeneratedKind:           "VIRTUAL",
			AutoIncrementFlag:              true,
			PrimaryKeyNullable:             true,
			RowidTables:                    true,
			TypeAffinity:                   true,
			NoTableComments:                true,
			ViewChangeDropsTriggers:        true,
			// A column key under a COLLATE of its own reads one way however the
			// name and the collation are quoted, as sqlite3 3.51.0 reports one
			// column and one collation in pragma_index_xinfo for each spelling.
			CollatedKeysRespelled: true,
		},

		// SQLite has no enum type, so an enum column is TEXT with a CHECK.
		Conversion: descriptor.Conversion{
			PortableTypes:    sqlitePortableTypes(),
			CurrentTimeWords: []string{"CURRENT_TIMESTAMP"},
		},
		Preparation: descriptor.Preparation{
			TypelessColumns:       true,
			Enums:                 descriptor.EnumCheck,
			EnumCheckType:         "TEXT",
			EnumCheckQuotesColumn: true,
		},

		// Database URLs and the Atlas contract: what internal/atlasurl, the
		// Atlas reports and the Atlas HCL reader and writer read. The other
		// libsql schemes name a server, so they are no file schemes.
		URLs: descriptor.URLs{FileSchemes: []string{"sqlite", "sqlite3", "file", "libsql+file"}},
		Atlas: descriptor.Atlas{
			CatalogForm: descriptor.SQLiteCatalogForm,
			Schema:      "main",
			ChangeWords: descriptor.SQLiteDriverChangeWords,
			HCL: descriptor.AtlasHCL{
				TableProperties: []string{"strict", "without_rowid"},
				ColumnTypes:     sqliteAtlasColumnTypes(),
				TypeAliases: map[string]string{
					"character_varying": "character varying",
					"double_precision":  "double precision",
					"native_character":  "native character",
					"unsigned_big_int":  "unsigned big int",
					"varying_character": "varying character",
				},
			},
		},

		// Grammar: how the shared DDL parser reads the engine's DDL.
		// SQLite 3.51 accepts MATCH and records NONE, takes a deferral clause
		// after a foreign key alone and INITIALLY only after [NOT] DEFERRABLE,
		// and reserves INDEX in a table body. SQLite 3.54 takes CREATE VIEW
		// IF NOT EXISTS, and skips it over a table or a view.
		Grammar: descriptor.Grammar{
			ReferencesPrimaryKey: true,
			Statements:           descriptor.StatementGrammar{ViewIfNotExists: true, TriggerIfNotExists: true, TriggerDefaultsBefore: true},
			Constraints: descriptor.ConstraintGrammar{
				Match: descriptor.Match{
					Clause: true,
					Refusal: "SQLite 3.51 accepts the clause and records NONE, so the key it builds is MATCH " +
						"SIMPLE; declare the key without the clause",
				},
				Deferral: descriptor.Deferral{
					KeyRefusal:           "SQLite takes one only after a foreign key",
					LoneInitiallyRefusal: "SQLite takes it only after [NOT] DEFERRABLE",
				},
			},
			Keys: descriptor.KeyGrammar{IndexKeywords: []string{"INDEX"}},
			// SQLite answers `near "(": syntax error` to CURRENT_TIMESTAMP() in a
			// DEFAULT clause, so the parser keeps the keyword as written.
			Columns: descriptor.ColumnGrammar{
				NotNullWins: true, HexStringDefaults: true,
				CurrentTimeKeywords: true,
				// SQLite 3.55 reads `CREATE TABLE a (LIKE b)` as a column
				// named LIKE of type b.
				LikeNamesColumn: true,
				// Measured on SQLite 3.55: DEFAULT "new", `new`, [new] and
				// new each insert the string 'new'.
				QuotedNameStrings: true,
				DefaultOperatorRefusal: "SQLite 3.54 takes an expression default only in parentheses and answers " +
					"a syntax error at an operator outside them",
			},
			Forms: sqliteStatementForms(),
			// SQLite 3.54 creates `CREATE TRIGGER aux.trg ... ON u` on aux.u
			// and answers `trigger trg cannot reference objects in database
			// aux` to `CREATE TRIGGER main.trg ... ON aux.u`.
			Routines: descriptor.RoutineGrammar{TriggerNameSchema: true},
			// SQLite 3.54 creates `CREATE INDEX main.i ON t` on main.t, and
			// answers `cannot create a TEMP index on non-TEMP table "t"` to
			// `CREATE INDEX temp.i ON t` where only main holds t.
			Indexes: descriptor.IndexGrammar{NameSchema: true, KeyCalls: true},
		},

		// Clean checks: what internal/migrateclean reads. Measured against
		// the pinned community binary on 2026-08-07, `migrate apply` refuses
		// a database that holds a table with a count that includes the
		// revision table and excludes SQLite's own sqlite_* tables: one
		// unrelated table reads `found multiple tables: 2`. A dev refusal
		// names the first table in the order the tables were created in.
		CleanCheck: descriptor.CleanCheck{
			Adoption:       true,
			AdoptionCounts: true,
			Dev:            true,
			Tables:         sqliteCleanTables,
			CatalogOrder:   true,
		},
		// What a schema qualifier on a planned migration, as `migrate diff
		// --qualifier` writes one, would need on SQLite.
		QualifierRefusal: "SQLite's qualified form names an ATTACHed database rather than a schema inside one, " +
			"so a qualifier would have to be established as an attachment before any statement referencing it runs; " +
			"nothing here does that",

		// Migrations: the engine's reading decides a migration file's
		// directives when its dialect is unknown. A migration that rebuilds a
		// table turns foreign key enforcement off around the rebuild, and the
		// setting belongs to the session, so a replay sets it back to what it
		// was before the replay ran. VACUUM, with or without INTO, is refused
		// inside a transaction (`cannot VACUUM from within a transaction`,
		// measured with sqlite3 3.51); REINDEX is accepted there.
		Migration: descriptor.Migration{
			DirectivesWithoutDialect: true,
			RefusedInTransaction: []descriptor.TransactionRefusal{
				{Statement: "VACUUM", StartsWith: []string{"VACUUM"}},
			},
			ReplayedSession: []descriptor.SessionSetting{{
				Name:  "SQLite foreign key state",
				Query: "PRAGMA foreign_keys",
				On:    "PRAGMA foreign_keys = ON",
				Off:   "PRAGMA foreign_keys = OFF",
			}},
		},

		// Reach: the constructs of SQLite that reach outside the database,
		// which a scan refuses on every engine.
		Reach: descriptor.Reach{Everywhere: sqliteEverywhere()},

		// Transactions: what migration/seeder and internal/schemaclean read.
		Savepoint: descriptor.Savepoint{Create: "SAVEPOINT", Rollback: "ROLLBACK TO SAVEPOINT", Release: "RELEASE SAVEPOINT"},
	}
}

// sqliteRevisionTable is how SQLite keeps the migrator's tables. A schema
// there is an attached database file, which the migrator does not create, and
// a revision timestamp is bound as RFC 3339 text. Its DDL joins the
// transaction, which the SQLite case of the revision-completion matrix
// measures in process.
func sqliteRevisionTable() descriptor.RevisionTable {
	return descriptor.RevisionTable{
		Create:         createRevisions,
		CreateAtlas:    createAtlasRevisions,
		CreateTags:     createTags,
		CreateLog:      createLog,
		CreateApplyLog: createApplyLog,
		// Measured in process by the migrator's repeatable tests.
		CreateRepeatables: sqliteCreateRepeatables,
		FirstRow:          descriptor.FirstRowLimit,
		Update:            updateRevision,
		Respell:           respellRevision(),
		UpsertTag:         upsertTagOnConflict,
		VersionCast:       "BIGINT",
		VersionLiteral:    descriptor.VersionLiteralStandard,
		DerivedTableAs:    " AS",
		TimeAsText:        true,
	}
}

// sqliteKeywords are the words SQLite parses as syntax where an identifier
// stands. SQLite publishes one exhaustive list for every supported build.
// Virtual table module names occupy an identifier position after USING, so a
// module named `select` must render as `"select"`; the bare form is a syntax
// error.
func sqliteKeywords() []string {
	return []string{
		"abort", "action", "add", "after", "all", "alter", "always", "analyze", "and", "as", "asc",
		"attach", "autoincrement", "before", "begin", "between", "by", "cascade", "case", "cast",
		"check", "collate", "column", "commit", "conflict", "constraint", "create", "cross",
		"current", "current_date", "current_time", "current_timestamp", "database", "default",
		"deferrable", "deferred", "delete", "desc", "detach", "distinct", "do", "drop", "each",
		"else", "end", "escape", "except", "exclude", "exclusive", "exists", "explain", "fail",
		"filter", "first", "following", "for", "foreign", "from", "full", "generated", "glob",
		"group", "groups", "having", "if", "ignore", "immediate", "in", "index", "indexed",
		"initially", "inner", "insert", "instead", "intersect", "into", "is", "isnull", "join",
		"key", "last", "left", "like", "limit", "match", "materialized", "natural", "no", "not",
		"nothing", "notnull", "null", "nulls", "of", "offset", "on", "or", "order", "others",
		"outer", "over", "partition", "plan", "pragma", "preceding", "primary", "query", "raise",
		"range", "recursive", "references", "regexp", "reindex", "release", "rename", "replace",
		"restrict", "returning", "right", "rollback", "row", "rows", "savepoint", "select", "set",
		"table", "temp", "temporary", "then", "ties", "to", "transaction", "trigger", "unbounded",
		"union", "unique", "update", "using", "vacuum", "values", "view", "virtual", "when", "where",
		"window", "with", "without",
	}
}

// sqliteAtlasColumnTypes are the column type names the pinned Atlas community
// binary v1.3.0 models as a bare HCL type for SQLite. timestamp is absent: it
// is an ordinary type name Ptah models, and that binary answers `type =
// timestamp` for SQLite with `There is no type named "timestamp"`. The Atlas
// CE oracle job re-measures every entry.
func sqliteAtlasColumnTypes() []string {
	return []string{
		"bigint", "blob", "bool", "boolean", "character", "date", "datetime", "decimal", "double", "float",
		"int", "integer", "json", "jsonb", "numeric", "real", "smallint", "text", "uuid", "varchar",
	}
}
