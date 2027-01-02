package lint_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/lintext"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/sqlserverexec"
	"ptah.run/migration/lint"
	"ptah.run/migration/migrationfile"
)

// analyzeAddedBackOptions lints change as version 2 of a two-version
// directory under options, and returns the constraint-drop rule codes it
// reports.
func analyzeAddedBackOptions(c *qt.C, change string, options lint.Options) []string {
	c.Helper()
	options.DirFormat = migrationfile.DirFormatAtlas
	options.Selection = lint.VersionSelection{Versions: []int64{2}, Restricted: true}
	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(map[string]string{
		"1_base.sql":   "SELECT 1;",
		"2_change.sql": change,
	}), options)
	c.Assert(err, qt.IsNil)
	return constraintDropRules(rulesOf(analysis.Findings()))
}

// readIn is the options of a run whose dev database read state for version
// 2 over a connection whose default schema is schema.
func readIn(dialect, schema string, state ...lintext.BaselineConstraint) lint.Options {
	return lint.Options{
		Dialect:               dialect,
		BaselineConstraints:   state,
		BaselineDefaultSchema: schema,
		BaselineRead:          []lintext.BaselineRead{{Version: 2}},
	}
}

// targetIn is the options of an apply gate that read state from a target
// whose default schema is schema.
func targetIn(dialect, schema string, state ...lintext.BaselineConstraint) lint.Options {
	return lint.Options{Dialect: dialect, ConstraintsAtStart: state, DefaultSchemaAtStart: schema}
}

var (
	// unscopedCheckAB is a CHECK of dbo.t as a SQL Server read that names no
	// schema writes it: without the schema.
	unscopedCheckAB = lintext.BaselineConstraint{
		Version: 2, Table: "t", Name: "ck_ab", Kind: lintext.BaselineCheck, Check: "([a]<[b])",
	}
	// appCheckAB is a CHECK of the same name on app.t, beside dbo.t's.
	appCheckAB = lintext.BaselineConstraint{
		Version: 2, Schema: "app", Table: "t", Name: "ck_ab", Kind: lintext.BaselineCheck, Check: "([a]>[b])",
	}
	// unscopedKey is the primary key of dbo.t, named pk_t, as a SQL Server
	// read that names no schema writes it.
	unscopedKey = lintext.BaselineConstraint{
		Version: 2, Table: "t", Name: "pk_t", Kind: lintext.BaselinePrimaryKey, Columns: []string{"id", "k"},
	}
	// publicKey is the primary key of public.t, named t_pkey, as a
	// PostgreSQL read writes it.
	publicKey = lintext.BaselineConstraint{
		Version: 2, Schema: "public", Table: "t", Name: "t_pkey", Kind: lintext.BaselinePrimaryKey, Columns: []string{"id"},
	}
	// unscopedForeignKey is the foreign key of the example in
	// stokaro/ptah#7484 as a SQL Server read that names no schema writes it.
	unscopedForeignKey = lintext.BaselineConstraint{
		Version: 2, Table: "c", Name: "fk_c_p", Kind: lintext.BaselineForeignKey, Columns: []string{"p_id"},
		ForeignTable: "p", ForeignColumns: []string{"id"},
	}
	unscopedCascadingKey = lintext.BaselineConstraint{
		Version: 2, Table: "c", Name: "fk_c_p", Kind: lintext.BaselineForeignKey, Columns: []string{"p_id"},
		ForeignTable: "p", ForeignColumns: []string{"id"}, OnDelete: "CASCADE", OnUpdate: "NO_ACTION",
	}
	unscopedUntrustedKey = lintext.BaselineConstraint{
		Version: 2, Table: "c", Name: "fk_c_p", Kind: lintext.BaselineForeignKey, Columns: []string{"p_id"},
		ForeignTable: "p", ForeignColumns: []string{"id"}, NotValid: true,
	}
	mysqlForeignKey = lintext.BaselineConstraint{
		Version: 2, Table: "c", Name: "fk_c_p", Kind: lintext.BaselineForeignKey, Columns: []string{"p_id"},
		ForeignTable: "p", ForeignColumns: []string{"id"}, OnDelete: "SET NULL",
	}
	// appKey and appSessionKey are a key of app.c to p: of app on MySQL,
	// which reads a bare reference in the referencing table's schema, and of
	// dbo on SQL Server and of the connected user on Oracle, which read it in the
	// session's default schema.
	appKey = lintext.BaselineConstraint{
		Version: 2, Schema: "app", Table: "c", Name: "fk_c_p", Kind: lintext.BaselineForeignKey, Columns: []string{"p_id"},
		ForeignSchema: "app", ForeignTable: "p", ForeignColumns: []string{"id"},
	}
	appSessionKey = lintext.BaselineConstraint{
		Version: 2, Schema: "app", Table: "c", Name: "fk_c_p", Kind: lintext.BaselineForeignKey, Columns: []string{"p_id"},
		ForeignTable: "p", ForeignColumns: []string{"id"},
	}
	// unscopedKeyOfP and publicKeyOfP are the primary key of p that the keys
	// above reference, as SQL Server and PostgreSQL reads write it. A
	// reference written without a schema resolves to the first schema of the
	// search path that holds the table.
	unscopedKeyOfP = lintext.BaselineConstraint{
		Version: 2, Table: "p", Name: "pk_p", Kind: lintext.BaselinePrimaryKey, Columns: []string{"id"},
	}
	publicKeyOfP = lintext.BaselineConstraint{
		Version: 2, Schema: "public", Table: "p", Name: "p_pkey", Kind: lintext.BaselinePrimaryKey, Columns: []string{"id"},
	}
	postgresUntrustedKey = lintext.BaselineConstraint{
		Version: 2, Schema: "public", Table: "c", Name: "fk_c_p", Kind: lintext.BaselineForeignKey,
		Columns: []string{"p_id"}, ForeignSchema: "public", ForeignTable: "p", ForeignColumns: []string{"id"}, NotValid: true,
	}
	postgresTrustedKey = lintext.BaselineConstraint{
		Version: 2, Schema: "public", Table: "c", Name: "fk_c_p", Kind: lintext.BaselineForeignKey,
		Columns: []string{"p_id"}, ForeignSchema: "public", ForeignTable: "p", ForeignColumns: []string{"id"},
	}
)

// The add-back of stokaro/ptah#7379 written as Ptah plans it on SQL Server,
// every table qualified by its schema.
const qualifiedCheckAddBack = "ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck_ab];\n" +
	"ALTER TABLE [dbo].[t] ALTER COLUMN [a] bigint NULL;\n" +
	"ALTER TABLE [dbo].[t] ADD CONSTRAINT [ck_ab] CHECK (([a]<[b]));"

// TestAnalyzeFS_AddedBackInDefaultSchema_HappyPath pins that a table of the
// file and a table of the starting state are keyed by one identity, a name
// without a schema resolving in the connection's default schema. A SQL Server
// read that names no schema writes the tables of dbo without one, and Ptah
// plans every table with its schema, so [dbo].[t] in the file and t in the
// state are one table (stokaro/ptah#7485), in the dev database's state and in
// the target's alike, and so are [dbo].[t] and t within the file. A bare t
// reads the default schema's table where another schema holds a t too. A
// primary key dropped by its name comes back under that name on the same
// columns.
func TestAnalyzeFS_AddedBackInDefaultSchema_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		options lint.Options
		sql     string
	}{
		{
			name:    "the dev database's state written without the schema",
			options: readIn("sqlserver", "dbo", unscopedCheckAB),
			sql:     qualifiedCheckAddBack,
		},
		{
			name:    "the target's state written without the schema",
			options: targetIn("sqlserver", "dbo", unscopedCheckAB),
			sql:     qualifiedCheckAddBack,
		},
		{
			name:    "dropped qualified and added back without the schema",
			options: readIn("sqlserver", "dbo", unscopedCheckAB),
			sql: "ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck_ab];\n" +
				"ALTER TABLE t ADD CONSTRAINT ck_ab CHECK ([a] < [b]);",
		},
		{
			name:    "a primary key dropped by its name",
			options: readIn("sqlserver", "dbo", unscopedKey),
			sql: "ALTER TABLE [dbo].[t] DROP CONSTRAINT [pk_t];\n" +
				"ALTER TABLE [dbo].[t] ALTER COLUMN [k] bigint NOT NULL;\n" +
				"ALTER TABLE [dbo].[t] ADD CONSTRAINT [pk_t] PRIMARY KEY CLUSTERED ([id], [k]);",
		},
		{
			name:    "a PostgreSQL primary key dropped by its name",
			options: readIn("postgres", "public", publicKey),
			sql: "ALTER TABLE t DROP CONSTRAINT t_pkey;\n" +
				"ALTER TABLE t ADD CONSTRAINT t_pkey PRIMARY KEY (id);",
		},
		{
			name:    "a bare name a second schema also holds",
			options: targetIn("sqlserver", "dbo", heldCheckAB, appCheckAB),
			sql: "ALTER TABLE t DROP CONSTRAINT ck_ab;\n" +
				"ALTER TABLE t ADD CONSTRAINT ck_ab CHECK ([a] < [b]);",
		},
		{
			name:    "dropped without the schema from a state that names it",
			options: targetIn("sqlserver", "dbo", heldCheckAB),
			sql: "ALTER TABLE t DROP CONSTRAINT ck_ab;\n" +
				"ALTER TABLE [dbo].[t] ADD CONSTRAINT [ck_ab] CHECK ([a] < [b]);",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := analyzeAddedBackOptions(c, test.sql, test.options)

			c.Assert(got, qt.IsNil)
		})
	}
}

// TestAnalyzeFS_AddedBackInDefaultSchema_FailurePath pins the qualified
// references the default schema does not join to a state written without a
// schema: one read by a host that does not say its default schema, one
// qualified by another schema than the default one, and an add-back on a table
// of another schema. A primary key dropped by its name and added back on other
// columns, or under another name, stays reported too, and so does one dropped
// with CASCADE, which drops the foreign keys that reference it.
func TestAnalyzeFS_AddedBackInDefaultSchema_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		options lint.Options
		sql     string
	}{
		{
			name:    "a state whose default schema is not known",
			options: readIn("sqlserver", "", unscopedCheckAB),
			sql:     qualifiedCheckAddBack,
		},
		{
			name:    "a state whose default schema is another one",
			options: targetIn("sqlserver", "app", unscopedCheckAB),
			sql:     qualifiedCheckAddBack,
		},
		{
			name:    "a primary key dropped by its name, added back on other columns",
			options: readIn("sqlserver", "dbo", unscopedKey),
			sql: "ALTER TABLE [dbo].[t] DROP CONSTRAINT [pk_t];\n" +
				"ALTER TABLE [dbo].[t] ADD CONSTRAINT [pk_t] PRIMARY KEY ([id]);",
		},
		{
			name:    "a primary key dropped by its name, added back under another",
			options: readIn("sqlserver", "dbo", unscopedKey),
			sql: "ALTER TABLE [dbo].[t] DROP CONSTRAINT [pk_t];\n" +
				"ALTER TABLE [dbo].[t] ADD CONSTRAINT [pk_t2] PRIMARY KEY ([id], [k]);",
		},
		{
			name:    "a primary key dropped with CASCADE",
			options: readIn("postgres", "public", publicKey),
			sql: "ALTER TABLE t DROP CONSTRAINT t_pkey CASCADE;\n" +
				"ALTER TABLE t ADD CONSTRAINT t_pkey PRIMARY KEY (id);",
		},
		{
			name:    "added back to the table of another schema",
			options: readIn("sqlserver", "dbo", unscopedCheckAB),
			sql: "ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck_ab];\n" +
				"ALTER TABLE [app].[t] ADD CONSTRAINT [ck_ab] CHECK (([a]<[b]));",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := analyzeAddedBackOptions(c, test.sql, test.options)

			c.Assert(got, qt.DeepEquals, []string{"integrity/drop-untyped-constraint"})
		})
	}
}

// TestAnalyzeFS_ForeignKeyAddedBack_HappyPath pins the foreign keys a file
// adds back as the starting state holds them: the same columns, the same
// referenced table and columns, and the same ON DELETE and ON UPDATE actions,
// NO ACTION written or left out alike. A key the state holds unchecked may
// come back unchecked (stokaro/ptah#7484). A referenced table written without
// a schema is in the session's default schema on SQL Server and in the
// referencing table's schema on MySQL.
func TestAnalyzeFS_ForeignKeyAddedBack_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		options lint.Options
		sql     string
	}{
		{
			name:    "the SQL Server example of the issue",
			options: readIn("sqlserver", "dbo", unscopedForeignKey),
			sql: "ALTER TABLE [dbo].[c] DROP CONSTRAINT [fk_c_p];\n" +
				"ALTER TABLE [dbo].[c] ALTER COLUMN [p_id] bigint NULL;\n" +
				"ALTER TABLE [dbo].[c] ADD CONSTRAINT [fk_c_p] FOREIGN KEY ([p_id]) REFERENCES [dbo].[p] ([id]);",
		},
		{
			name:    "a SQL Server reference written without the schema",
			options: targetIn("sqlserver", "dbo", unscopedForeignKey, unscopedKeyOfP),
			sql: "ALTER TABLE [dbo].[c] DROP CONSTRAINT [fk_c_p];\n" +
				"ALTER TABLE [dbo].[c] ADD CONSTRAINT [fk_c_p] FOREIGN KEY ([p_id]) REFERENCES p ([id]) ON UPDATE NO ACTION;",
		},
		{
			name:    "the same actions in another order",
			options: readIn("sqlserver", "dbo", unscopedCascadingKey),
			sql: "ALTER TABLE [dbo].[c] DROP CONSTRAINT [fk_c_p];\n" +
				"ALTER TABLE [dbo].[c] ADD CONSTRAINT [fk_c_p] FOREIGN KEY ([p_id]) REFERENCES [dbo].[p] ([id]) " +
				"ON UPDATE NO ACTION ON DELETE CASCADE;",
		},
		{
			name:    "a key held unchecked, added back unchecked",
			options: readIn("sqlserver", "dbo", unscopedUntrustedKey),
			sql: "ALTER TABLE [dbo].[c] DROP CONSTRAINT [fk_c_p];\n" +
				"ALTER TABLE [dbo].[c] WITH NOCHECK ADD CONSTRAINT [fk_c_p] FOREIGN KEY ([p_id]) REFERENCES [dbo].[p] ([id]);",
		},
		{
			name:    "a MySQL key dropped by kind",
			options: readIn("mysql", "", mysqlForeignKey),
			sql: "ALTER TABLE c DROP FOREIGN KEY fk_c_p;\n" +
				"ALTER TABLE c ADD CONSTRAINT fk_c_p FOREIGN KEY (p_id) REFERENCES p (id) ON DELETE SET NULL;",
		},
		{
			name:    "a MySQL reference without the schema, in the referencing table's",
			options: readIn("mysql", "", appKey),
			sql: "ALTER TABLE app.c DROP FOREIGN KEY fk_c_p;\n" +
				"ALTER TABLE app.c ADD CONSTRAINT fk_c_p FOREIGN KEY (p_id) REFERENCES p (id);",
		},
		{
			name:    "a SQL Server reference without the schema, in the session's",
			options: readIn("sqlserver", "dbo", appSessionKey, unscopedKeyOfP),
			sql: "ALTER TABLE [app].[c] DROP CONSTRAINT [fk_c_p];\n" +
				"ALTER TABLE [app].[c] ADD CONSTRAINT [fk_c_p] FOREIGN KEY ([p_id]) REFERENCES p ([id]);",
		},
		{
			name:    "an Oracle reference without the schema, in the connected user's",
			options: readIn("oracle", "ptah", appSessionKey, unscopedKeyOfP),
			sql: "ALTER TABLE app.c DROP CONSTRAINT fk_c_p;\n" +
				"ALTER TABLE app.c ADD CONSTRAINT fk_c_p FOREIGN KEY (p_id) REFERENCES p (id);",
		},
		{
			name:    "a PostgreSQL key held and added back NOT VALID",
			options: readIn("postgres", "public", postgresUntrustedKey, publicKeyOfP),
			sql: "ALTER TABLE c DROP CONSTRAINT fk_c_p;\n" +
				"ALTER TABLE c ADD CONSTRAINT fk_c_p FOREIGN KEY (p_id) REFERENCES p (id) NOT VALID;",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := analyzeAddedBackOptions(c, test.sql, test.options)

			c.Assert(got, qt.IsNil)
		})
	}
}

// TestAnalyzeFS_ForeignKeyAddedBack_FailurePath pins the foreign key
// add-backs that do not restore the key the starting state holds, each of
// which leaves the drop reported: another referenced table, schema or
// column, another action, other columns, a definition with a part the
// reading does not know, and a key added back unchecked over a trusted one.
func TestAnalyzeFS_ForeignKeyAddedBack_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		options lint.Options
		sql     string
		want    []string
	}{
		{
			name:    "another referenced table",
			options: readIn("sqlserver", "dbo", unscopedForeignKey),
			sql: "ALTER TABLE [dbo].[c] DROP CONSTRAINT [fk_c_p];\n" +
				"ALTER TABLE [dbo].[c] ADD CONSTRAINT [fk_c_p] FOREIGN KEY ([p_id]) REFERENCES [dbo].[q] ([id]);",
			want: []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "the referenced table of another schema",
			options: readIn("sqlserver", "dbo", unscopedForeignKey),
			sql: "ALTER TABLE [dbo].[c] DROP CONSTRAINT [fk_c_p];\n" +
				"ALTER TABLE [dbo].[c] ADD CONSTRAINT [fk_c_p] FOREIGN KEY ([p_id]) REFERENCES [app].[p] ([id]);",
			want: []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "another referenced column",
			options: readIn("sqlserver", "dbo", unscopedForeignKey),
			sql: "ALTER TABLE [dbo].[c] DROP CONSTRAINT [fk_c_p];\n" +
				"ALTER TABLE [dbo].[c] ADD CONSTRAINT [fk_c_p] FOREIGN KEY ([p_id]) REFERENCES [dbo].[p] ([code]);",
			want: []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "another column",
			options: readIn("sqlserver", "dbo", unscopedForeignKey),
			sql: "ALTER TABLE [dbo].[c] DROP CONSTRAINT [fk_c_p];\n" +
				"ALTER TABLE [dbo].[c] ADD CONSTRAINT [fk_c_p] FOREIGN KEY ([q_id]) REFERENCES [dbo].[p] ([id]);",
			want: []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "an ON DELETE the state does not hold",
			options: readIn("sqlserver", "dbo", unscopedForeignKey),
			sql: "ALTER TABLE [dbo].[c] DROP CONSTRAINT [fk_c_p];\n" +
				"ALTER TABLE [dbo].[c] ADD CONSTRAINT [fk_c_p] FOREIGN KEY ([p_id]) REFERENCES [dbo].[p] ([id]) ON DELETE CASCADE;",
			want: []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "no ON DELETE where the state holds one",
			options: readIn("sqlserver", "dbo", unscopedCascadingKey),
			sql: "ALTER TABLE [dbo].[c] DROP CONSTRAINT [fk_c_p];\n" +
				"ALTER TABLE [dbo].[c] ADD CONSTRAINT [fk_c_p] FOREIGN KEY ([p_id]) REFERENCES [dbo].[p] ([id]);",
			want: []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "an ON UPDATE the state does not hold",
			options: readIn("sqlserver", "dbo", unscopedForeignKey),
			sql: "ALTER TABLE [dbo].[c] DROP CONSTRAINT [fk_c_p];\n" +
				"ALTER TABLE [dbo].[c] ADD CONSTRAINT [fk_c_p] FOREIGN KEY ([p_id]) REFERENCES [dbo].[p] ([id]) ON UPDATE SET NULL;",
			want: []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "a trusted key added back unchecked",
			options: readIn("sqlserver", "dbo", unscopedForeignKey),
			sql: "ALTER TABLE [dbo].[c] DROP CONSTRAINT [fk_c_p];\n" +
				"ALTER TABLE [dbo].[c] WITH NOCHECK ADD CONSTRAINT [fk_c_p] FOREIGN KEY ([p_id]) REFERENCES [dbo].[p] ([id]);",
			want: []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "a key added back NOT FOR REPLICATION",
			options: readIn("sqlserver", "dbo", unscopedForeignKey),
			sql: "ALTER TABLE [dbo].[c] DROP CONSTRAINT [fk_c_p];\n" +
				"ALTER TABLE [dbo].[c] ADD CONSTRAINT [fk_c_p] FOREIGN KEY ([p_id]) REFERENCES [dbo].[p] ([id]) NOT FOR REPLICATION;",
			want: []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "a MySQL key added back with another action",
			options: readIn("mysql", "", mysqlForeignKey),
			sql: "ALTER TABLE c DROP FOREIGN KEY fk_c_p;\n" +
				"ALTER TABLE c ADD CONSTRAINT fk_c_p FOREIGN KEY (p_id) REFERENCES p (id) ON DELETE CASCADE;",
			want: []string{"integrity/drop-foreign-key"},
		},
		{
			name:    "a trusted PostgreSQL key added back NOT VALID",
			options: readIn("postgres", "public", postgresTrustedKey),
			sql: "ALTER TABLE c DROP CONSTRAINT fk_c_p;\n" +
				"ALTER TABLE c ADD CONSTRAINT fk_c_p FOREIGN KEY (p_id) REFERENCES p (id) NOT VALID;",
			want: []string{"integrity/drop-untyped-constraint"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := analyzeAddedBackOptions(c, test.sql, test.options)

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// The batches SQL Server writes to drop a constraint the server named: the
// CHECK ([n]>(0)) of dbo.t, one of two such twins, the primary key, and the
// foreign key on u_id, enabled and disabled.
var (
	generatedCheckN = sqlserverexec.GeneratedDrop{
		Table: []string{"dbo", "t"}, Name: "CK__t__n__4AB81AF0", Definition: "([n]>(0))",
	}.Statement()
	generatedTwinN = sqlserverexec.GeneratedDrop{
		Table: []string{"dbo", "t"}, Definition: "([n]>(0))", Twins: 1,
	}.Statement()
	generatedDisabledN = sqlserverexec.GeneratedDrop{
		Table: []string{"dbo", "t"}, Definition: "([n]>(0))", State: &sqlserverexec.ConstraintState{Disabled: true, Untrusted: true},
	}.Statement()
	generatedKey    = sqlserverexec.GeneratedDrop{Table: []string{"dbo", "t"}, PrimaryKey: true}.Statement()
	generatedUnique = sqlserverexec.GeneratedDrop{Table: []string{"dbo", "t"}, Columns: []string{"n"}, Unique: true}.Statement()
	disableN        = sqlserverexec.GeneratedState{Table: []string{"dbo", "t"}, Definition: "([n]>(0))", Added: true}.Statement()

	generatedForeignKey = sqlserverexec.GeneratedDrop{
		Table: []string{"dbo", "t"}, Name: "FK__t__u_id__4AB81AF0", Columns: []string{"u_id"}, Referenced: []string{"dbo", "u"},
	}.Statement()
	generatedDisabledForeignKey = sqlserverexec.GeneratedDrop{
		Table: []string{"dbo", "t"}, Columns: []string{"u_id"}, Referenced: []string{"dbo", "u"},
		State: &sqlserverexec.ConstraintState{Disabled: true, Untrusted: true},
	}.Statement()
	disableForeignKey = sqlserverexec.GeneratedState{
		Table: []string{"dbo", "t"}, Columns: []string{"u_id"}, Referenced: []string{"dbo", "u"}, Added: true,
	}.Statement()

	heldUnscopedTrustedN = lintext.BaselineConstraint{
		Version: 2, Table: "t", Name: "CK__t__n__4AB81AF0", Kind: lintext.BaselineCheck, Check: "([n]>(0))", GeneratedName: true,
	}
	heldUnscopedUncheckedN = lintext.BaselineConstraint{
		Version: 2, Table: "t", Name: "CK__t__n__4AB81AF0", Kind: lintext.BaselineCheck, Check: "([n]>(0))",
		GeneratedName: true, NotValid: true,
	}
	heldUnscopedKey = lintext.BaselineConstraint{
		Version: 2, Table: "t", Name: "PK__t__3213E83F", Kind: lintext.BaselinePrimaryKey, Columns: []string{"id"}, GeneratedName: true,
	}
	heldUnscopedUnique = lintext.BaselineConstraint{
		Version: 2, Table: "t", Name: "UQ__t__3BD0198E", Kind: lintext.BaselineUnique, Columns: []string{"n"}, GeneratedName: true,
	}
	heldServerNamedForeignKey = lintext.BaselineConstraint{
		Version: 2, Table: "t", Name: "FK__t__u_id__4AB81AF0", Kind: lintext.BaselineForeignKey, Columns: []string{"u_id"},
		ForeignSchema: "dbo", ForeignTable: "u", ForeignColumns: []string{"id"}, OnDelete: "NO ACTION", OnUpdate: "NO ACTION",
		GeneratedName: true,
	}
	// heldServerNamedForeignKeyToV is a second foreign key the server named
	// on t.u_id, which references dbo.v.
	heldServerNamedForeignKeyToV = lintext.BaselineConstraint{
		Version: 2, Table: "t", Name: "FK__t__u_id__5BC9C9F1", Kind: lintext.BaselineForeignKey, Columns: []string{"u_id"},
		ForeignSchema: "dbo", ForeignTable: "v", ForeignColumns: []string{"id"}, OnDelete: "NO ACTION", OnUpdate: "NO ACTION",
		GeneratedName: true,
	}
)

// TestAnalyzeFS_GeneratedDropAddedBack_HappyPath pins the drops SQL Server
// writes for a constraint the server named, by a lookup when the batch runs,
// that the file adds back. The starting state identifies the constraint,
// and the add-back can match its definition under any name or none. A CHECK
// the batch selects disabled, or the state holds
// unchecked, may come back unchecked. A primary key comes back on the columns
// the state holds for it, and a foreign key, found by its columns, comes back
// on them with the referenced table and columns the state holds for it, and
// unchecked where the batch selects it disabled or the state holds it so.
func TestAnalyzeFS_GeneratedDropAddedBack_HappyPath(t *testing.T) {
	disabledKey := heldServerNamedForeignKey
	disabledKey.NotValid = true
	tests := []struct {
		name    string
		options lint.Options
		sql     string
	}{
		{
			name:    "a CHECK added back under the name the target declares",
			options: targetIn("sqlserver", "dbo", heldUnscopedTrustedN),
			sql: generatedCheckN + "\nALTER TABLE [dbo].[t] ALTER COLUMN [n] bigint NULL;\n" +
				"ALTER TABLE [dbo].[t] ADD CONSTRAINT [t_n_check] CHECK (([n]>(0)));",
		},
		{
			name:    "a CHECK added back unnamed",
			options: targetIn("sqlserver", "dbo", heldUnscopedTrustedN),
			sql:     generatedCheckN + "\nALTER TABLE [dbo].[t] ADD CHECK (([n]>(0)));",
		},
		{
			name:    "a CHECK the batch selects disabled, added back unchecked and disabled",
			options: targetIn("sqlserver", "dbo", heldUnscopedUncheckedN),
			sql:     generatedDisabledN + "\nALTER TABLE [dbo].[t] WITH NOCHECK ADD CHECK (([n]>(0)));\n" + disableN,
		},
		{
			name:    "a CHECK the state holds unchecked, added back unchecked",
			options: readIn("sqlserver", "dbo", heldUnscopedUncheckedN),
			sql:     generatedCheckN + "\nALTER TABLE [dbo].[t] WITH NOCHECK ADD CHECK (([n]>(0)));",
		},
		{
			name:    "a primary key added back on the columns the state holds",
			options: targetIn("sqlserver", "dbo", heldUnscopedKey),
			sql:     generatedKey + "\nALTER TABLE [dbo].[t] ADD CONSTRAINT [pk_t] PRIMARY KEY CLUSTERED ([id]);",
		},
		{
			name:    "a UNIQUE added back on the columns the state holds",
			options: targetIn("sqlserver", "dbo", heldUnscopedUnique),
			sql:     generatedUnique + "\nALTER TABLE [dbo].[t] ADD CONSTRAINT [uq_n] UNIQUE ([n]);",
		},
		{
			name:    "a foreign key added back unnamed around a column change",
			options: readIn("sqlserver", "dbo", heldServerNamedForeignKey),
			sql: generatedForeignKey + "\nALTER TABLE [dbo].[t] ALTER COLUMN [u_id] bigint NULL;\n" +
				"ALTER TABLE [dbo].[t] ADD FOREIGN KEY ([u_id]) REFERENCES [dbo].[u] ([id]);",
		},
		{
			name:    "a foreign key the batch selects disabled, added back unchecked and disabled",
			options: readIn("sqlserver", "dbo", disabledKey),
			sql: generatedDisabledForeignKey + "\nALTER TABLE [dbo].[t] WITH NOCHECK ADD FOREIGN KEY ([u_id]) REFERENCES [dbo].[u] ([id]);\n" +
				disableForeignKey,
		},
		{
			name: "a foreign key the state holds unchecked, added back unchecked",
			options: readIn("sqlserver", "dbo", lintext.BaselineConstraint{
				Version: 2, Table: "t", Name: "FK__t__u_id__4AB81AF0", Kind: lintext.BaselineForeignKey, Columns: []string{"u_id"},
				ForeignSchema: "dbo", ForeignTable: "u", ForeignColumns: []string{"id"}, OnDelete: "NO ACTION", OnUpdate: "NO ACTION",
				GeneratedName: true, NotValid: true,
			}),
			sql: generatedForeignKey + "\nALTER TABLE [dbo].[t] WITH NOCHECK ADD FOREIGN KEY ([u_id]) REFERENCES [dbo].[u] ([id]);",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := analyzeAddedBackOptions(c, test.sql, test.options)

			c.Assert(got, qt.IsNil)
		})
	}
}

// TestAnalyzeFS_GeneratedDropAddedBack_FailurePath pins the add-backs that
// leave a drop SQL Server writes for a constraint the server named reported:
// a CHECK of another condition, one added back unchecked over a CHECK whose
// trust nothing read, one added before the drop, twins of which one comes back, a CHECK added under a
// name the file drops, which is that drop's add-back, a primary key whose
// columns no state carries or the state holds otherwise, and a foreign key
// that no state carries, that comes back referencing another table, that
// comes back unchecked where the state holds it trusted, or that the state
// cannot tell from a second server-named key on its columns that references
// another table, which the batch may drop instead.
func TestAnalyzeFS_GeneratedDropAddedBack_FailurePath(t *testing.T) {
	twin := heldUnscopedTrustedN
	twin.Name = "CK__t__n__5BC9C9F1"
	tests := []struct {
		name    string
		options lint.Options
		sql     string
		want    []string
	}{
		{
			name:    "a CHECK of another condition",
			options: targetIn("sqlserver", "dbo", heldUnscopedTrustedN),
			sql:     generatedCheckN + "\nALTER TABLE [dbo].[t] ADD CHECK (([n]>=(0)));",
			want:    []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "a CHECK restored as written without a starting read",
			options: lint.Options{Dialect: "sqlserver"},
			sql:     generatedCheckN + "\nALTER TABLE [dbo].[t] ADD CHECK (([n]>(0)));",
			want:    []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "a CHECK added back unchecked with no state read",
			options: lint.Options{Dialect: "sqlserver"},
			sql:     generatedCheckN + "\nALTER TABLE [dbo].[t] WITH NOCHECK ADD CHECK (([n]>(0)));",
			want:    []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "a CHECK added back to another table",
			options: targetIn("sqlserver", "dbo", heldUnscopedTrustedN),
			sql:     generatedCheckN + "\nALTER TABLE [dbo].[u] ADD CHECK (([n]>(0)));",
			want:    []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "a CHECK added before the drop",
			options: targetIn("sqlserver", "dbo", heldUnscopedTrustedN),
			sql:     "ALTER TABLE [dbo].[t] ADD CHECK (([n]>(0)));\n" + generatedCheckN,
			want:    []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "a CHECK with two eligible twins",
			options: targetIn("sqlserver", "dbo", heldUnscopedTrustedN, twin),
			sql:     generatedTwinN + "\nALTER TABLE [dbo].[t] ADD CHECK (([n]>(0)));",
			want:    []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "a CHECK added under a name the file drops",
			options: targetIn("sqlserver", "dbo", heldUnscopedTrustedN),
			sql: generatedCheckN + "\nALTER TABLE [dbo].[t] DROP CONSTRAINT [t_n_check];\n" +
				"ALTER TABLE [dbo].[t] ADD CONSTRAINT [t_n_check] CHECK (([n]>(0)));",
			want: []string{"integrity/drop-untyped-constraint", "integrity/drop-untyped-constraint"},
		},
		{
			name:    "a primary key with no state read",
			options: lint.Options{Dialect: "sqlserver"},
			sql:     generatedKey + "\nALTER TABLE [dbo].[t] ADD CONSTRAINT [pk_t] PRIMARY KEY ([id]);",
			want:    []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "a primary key on other columns",
			options: targetIn("sqlserver", "dbo", heldUnscopedKey),
			sql:     generatedKey + "\nALTER TABLE [dbo].[t] ADD CONSTRAINT [pk_t] PRIMARY KEY ([id], [n]);",
			want:    []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "a foreign key with no state read",
			options: lint.Options{Dialect: "sqlserver"},
			sql:     generatedForeignKey + "\nALTER TABLE [dbo].[t] ADD FOREIGN KEY ([u_id]) REFERENCES [dbo].[u] ([id]);",
			want:    []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "a foreign key added back referencing another table",
			options: readIn("sqlserver", "dbo", heldServerNamedForeignKey),
			sql:     generatedForeignKey + "\nALTER TABLE [dbo].[t] ADD FOREIGN KEY ([u_id]) REFERENCES [dbo].[v] ([id]);",
			want:    []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "a trusted foreign key added back unchecked",
			options: readIn("sqlserver", "dbo", heldServerNamedForeignKey),
			sql:     generatedForeignKey + "\nALTER TABLE [dbo].[t] WITH NOCHECK ADD FOREIGN KEY ([u_id]) REFERENCES [dbo].[u] ([id]);",
			want:    []string{"integrity/drop-untyped-constraint"},
		},
		{
			name:    "one of two foreign keys on its columns that reference different tables",
			options: readIn("sqlserver", "dbo", heldServerNamedForeignKey, heldServerNamedForeignKeyToV),
			sql:     generatedForeignKey + "\nALTER TABLE [dbo].[t] ADD FOREIGN KEY ([u_id]) REFERENCES [dbo].[u] ([id]);",
			want:    []string{"integrity/drop-untyped-constraint"},
		},
		{
			name: "a foreign key twin of a trusted one added back unchecked",
			options: readIn("sqlserver", "dbo", lintext.BaselineConstraint{
				Version: 2, Table: "t", Name: "FK__t__u_id__5BC9C9F1", Kind: lintext.BaselineForeignKey, Columns: []string{"u_id"},
				ForeignSchema: "dbo", ForeignTable: "u", ForeignColumns: []string{"id"}, OnDelete: "NO ACTION", OnUpdate: "NO ACTION",
				GeneratedName: true, NotValid: true,
			}, heldServerNamedForeignKey),
			sql:  generatedForeignKey + "\nALTER TABLE [dbo].[t] WITH NOCHECK ADD FOREIGN KEY ([u_id]) REFERENCES [dbo].[u] ([id]);",
			want: []string{"integrity/drop-untyped-constraint"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := analyzeAddedBackOptions(c, test.sql, test.options)

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestAnalyzeFS_GeneratedDropSubject_HappyPath pins the subject of the
// finding on a drop SQL Server writes for a constraint the server named. The
// batch names no constraint, since the name is looked up when it runs, so
// the subject carries the table and the kind the batch finds: a CHECK by its
// definition, the primary key, or a foreign key or a UNIQUE by its columns.
func TestAnalyzeFS_GeneratedDropSubject_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want lintext.BaselineConstraintKind
	}{
		{name: "a CHECK", sql: generatedCheckN, want: lintext.BaselineCheck},
		{name: "a primary key", sql: generatedKey, want: lintext.BaselinePrimaryKey},
		{name: "a foreign key", sql: generatedForeignKey, want: lintext.BaselineForeignKey},
		{name: "a UNIQUE", sql: generatedUnique, want: lintext.BaselineUnique},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(map[string]string{
				"1_base.sql":   "SELECT 1;",
				"2_change.sql": test.sql,
			}), lint.Options{
				Dialect: "sqlserver", DirFormat: migrationfile.DirFormatAtlas,
				Selection: lint.VersionSelection{Versions: []int64{2}, Restricted: true},
			})
			c.Assert(err, qt.IsNil)
			var subjects []lint.Subject
			for _, finding := range analysis.Findings() {
				subjects = append(subjects, finding.Context.Subjects...)
			}

			c.Assert(subjects, qt.DeepEquals, []lint.Subject{{Kind: lint.SubjectConstraint, Parent: "[dbo].[t]", ConstraintType: test.want}})
		})
	}
}
