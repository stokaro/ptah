package lint_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/lintext"
	"ptah.run/internal/sqlserverexec"
	"ptah.run/migration/lint"
)

var (
	// postgresMatchFullKey is a foreign key of public.c declared MATCH FULL.
	postgresMatchFullKey = lintext.BaselineConstraint{
		Version: 2, Schema: "public", Table: "c", Name: "c_ab_fkey", Kind: lintext.BaselineForeignKey,
		Columns: []string{"a", "b"}, ForeignSchema: "public", ForeignTable: "p", ForeignColumns: []string{"a", "b"}, Match: "FULL",
	}
	// postgresNullsNotDistinctKey is a unique constraint of public.u declared
	// NULLS NOT DISTINCT.
	postgresNullsNotDistinctKey = lintext.BaselineConstraint{
		Version: 2, Schema: "public", Table: "u", Name: "u_k_key", Kind: lintext.BaselineUnique,
		Columns: []string{"k"}, NullsNotDistinct: true,
	}
	// postgresDeferrableKey is a unique constraint of public.u whose check a
	// transaction may defer.
	postgresDeferrableKey = lintext.BaselineConstraint{
		Version: 2, Schema: "public", Table: "u", Name: "u_k_key", Kind: lintext.BaselineUnique,
		Columns: []string{"k"}, Deferrable: true,
	}
	// sqlServerUniqueK is a unique constraint of dbo.u as a SQL Server read
	// that names no schema writes it.
	sqlServerUniqueK = lintext.BaselineConstraint{
		Version: 2, Table: "u", Name: "uq_k", Kind: lintext.BaselineUnique, Columns: []string{"k"},
	}
	// sqlServerSpacedCheck is a CHECK of dbo.t that reads the column [my col].
	sqlServerSpacedCheck = lintext.BaselineConstraint{
		Version: 2, Table: "t", Name: "ck_m", Kind: lintext.BaselineCheck, Check: "([my col]>(0))",
	}
	// userNamedUncheckedN and serverNamedTrustedN are two CHECKs of one
	// definition on dbo.t: one a user named, held unchecked, and one the
	// server named, held trusted.
	userNamedUncheckedN = lintext.BaselineConstraint{
		Version: 2, Table: "t", Name: "a_ck", Kind: lintext.BaselineCheck, Check: "([n]>(0))", NotValid: true,
	}
	serverNamedTrustedN = lintext.BaselineConstraint{
		Version: 2, Table: "t", Name: "CK__t__n__4AB81AF0", Kind: lintext.BaselineCheck, Check: "([n]>(0))", GeneratedName: true,
	}
	// generatedUnrecordedN drops the CHECK of dbo.t the server named, with
	// no name recorded for it.
	generatedUnrecordedN = sqlserverexec.GeneratedDrop{Table: []string{"dbo", "t"}, Definition: "([n]>(0))"}.Statement()
)

// TestAnalyzeFS_AddedBackWithEveryPart_HappyPath pins the add-backs that
// restore a key with a part beyond its columns: a MATCH FULL foreign key
// added back MATCH FULL, a NULLS NOT DISTINCT unique constraint added back
// NULLS NOT DISTINCT, and a CHECK whose column name holds a space added back
// with the same name. A drop SQL Server writes for a CHECK the server named
// takes the trust of the server-named CHECKs alone, so a trusted CHECK of the
// definition that a user named does not keep an unchecked add-back reported.
func TestAnalyzeFS_AddedBackWithEveryPart_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		options lint.Options
		sql     string
	}{
		{
			name:    "a MATCH FULL foreign key added back MATCH FULL",
			options: readIn("postgres", "public", postgresMatchFullKey, publicKeyOfP),
			sql: "ALTER TABLE c DROP CONSTRAINT c_ab_fkey;\n" +
				"ALTER TABLE c ADD CONSTRAINT c_ab_fkey FOREIGN KEY (a, b) REFERENCES p (a, b) MATCH FULL;",
		},
		{
			name:    "a NULLS NOT DISTINCT unique constraint added back NULLS NOT DISTINCT",
			options: readIn("postgres", "public", postgresNullsNotDistinctKey),
			sql: "ALTER TABLE u DROP CONSTRAINT u_k_key;\n" +
				"ALTER TABLE u ADD CONSTRAINT u_k_key UNIQUE NULLS NOT DISTINCT (k);",
		},
		{
			name:    "a CHECK whose column name holds a space",
			options: readIn("sqlserver", "dbo", sqlServerSpacedCheck),
			sql: "ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck_m];\n" +
				"ALTER TABLE [dbo].[t] ADD CONSTRAINT [ck_m] CHECK (([my col]>(0)));",
		},
		{
			name: "a server-named CHECK held unchecked beside a trusted one a user named",
			options: readIn("sqlserver", "dbo",
				lintext.BaselineConstraint{Version: 2, Table: "t", Name: "a_ck", Kind: lintext.BaselineCheck, Check: "([n]>(0))"},
				lintext.BaselineConstraint{
					Version: 2, Table: "t", Name: "CK__t__n__4AB81AF0", Kind: lintext.BaselineCheck, Check: "([n]>(0))",
					GeneratedName: true, NotValid: true,
				}),
			sql: generatedUnrecordedN + "\nALTER TABLE [dbo].[t] WITH NOCHECK ADD CHECK (([n]>(0)));",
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

// TestAnalyzeFS_AddedBackWithoutAPart_FailurePath pins the add-backs that
// lose a part of the key the state holds, or add one this reading does not
// compare: MATCH FULL left out, NULLS NOT DISTINCT left out, a DEFERRABLE key
// added back, SQL Server's WITH (IGNORE_DUP_KEY = ON) after the column list,
// and a CHECK whose bracketed column name loses its space. A drop SQL Server
// writes for a CHECK the server named, held trusted, stays reported when it
// comes back unchecked, whatever name an unchecked CHECK of the same
// definition beside it carries.
func TestAnalyzeFS_AddedBackWithoutAPart_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		options lint.Options
		sql     string
	}{
		{
			name:    "a MATCH FULL foreign key added back without MATCH FULL",
			options: readIn("postgres", "public", postgresMatchFullKey, publicKeyOfP),
			sql: "ALTER TABLE c DROP CONSTRAINT c_ab_fkey;\n" +
				"ALTER TABLE c ADD CONSTRAINT c_ab_fkey FOREIGN KEY (a, b) REFERENCES p (a, b);",
		},
		{
			name:    "a NULLS NOT DISTINCT unique constraint added back without it",
			options: readIn("postgres", "public", postgresNullsNotDistinctKey),
			sql: "ALTER TABLE u DROP CONSTRAINT u_k_key;\n" +
				"ALTER TABLE u ADD CONSTRAINT u_k_key UNIQUE (k);",
		},
		{
			name:    "a deferrable unique constraint",
			options: readIn("postgres", "public", postgresDeferrableKey),
			sql: "ALTER TABLE u DROP CONSTRAINT u_k_key;\n" +
				"ALTER TABLE u ADD CONSTRAINT u_k_key UNIQUE (k) DEFERRABLE;",
		},
		{
			name:    "a deferrable unique constraint added back without DEFERRABLE",
			options: readIn("postgres", "public", postgresDeferrableKey),
			sql: "ALTER TABLE u DROP CONSTRAINT u_k_key;\n" +
				"ALTER TABLE u ADD CONSTRAINT u_k_key UNIQUE (k);",
		},
		{
			name:    "a unique constraint added back WITH IGNORE_DUP_KEY",
			options: readIn("sqlserver", "dbo", sqlServerUniqueK),
			sql: "ALTER TABLE [dbo].[u] DROP CONSTRAINT [uq_k];\n" +
				"ALTER TABLE [dbo].[u] ADD CONSTRAINT [uq_k] UNIQUE ([k]) WITH (IGNORE_DUP_KEY = ON);",
		},
		{
			name:    "a CHECK whose bracketed column name loses its space",
			options: readIn("sqlserver", "dbo", sqlServerSpacedCheck),
			sql: "ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck_m];\n" +
				"ALTER TABLE [dbo].[t] ADD CONSTRAINT [ck_m] CHECK (([mycol]>(0)));",
		},
		{
			name:    "a trusted server-named CHECK, an unchecked one named first beside it",
			options: readIn("sqlserver", "dbo", userNamedUncheckedN, serverNamedTrustedN),
			sql:     generatedUnrecordedN + "\nALTER TABLE [dbo].[t] WITH NOCHECK ADD CHECK (([n]>(0)));",
		},
		{
			name: "a trusted server-named CHECK, an unchecked one named last beside it",
			options: readIn("sqlserver", "dbo", serverNamedTrustedN, lintext.BaselineConstraint{
				Version: 2, Table: "t", Name: "zz_ck", Kind: lintext.BaselineCheck, Check: "([n]>(0))", NotValid: true,
			}),
			sql: generatedUnrecordedN + "\nALTER TABLE [dbo].[t] WITH NOCHECK ADD CHECK (([n]>(0)));",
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

// TestAnalyzeFS_AddedBackAfterTheTableIsReplaced_FailurePath pins that an
// add-back after a statement that may put another table under the name
// restores nothing: the table renamed and created again, renamed by
// sp_rename, moved to another schema, or dropped and created again. The
// constraint is gone from the table it was dropped from.
func TestAnalyzeFS_AddedBackAfterTheTableIsReplaced_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		options lint.Options
		sql     string
	}{
		{
			name:    "renamed and created again on PostgreSQL",
			options: readIn("postgres", "public", publicKey),
			sql: "ALTER TABLE t DROP CONSTRAINT t_pkey;\nALTER TABLE t RENAME TO t_old;\n" +
				"CREATE TABLE t (id int NOT NULL);\nALTER TABLE t ADD CONSTRAINT t_pkey PRIMARY KEY (id);",
		},
		{
			name:    "renamed by sp_rename on SQL Server",
			options: readIn("sqlserver", "dbo", unscopedCheckAB),
			sql: "ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck_ab];\nEXEC sp_rename 'dbo.t', 't_old';\n" +
				"CREATE TABLE [dbo].[t] ([a] int NULL, [b] int NULL);\nALTER TABLE [dbo].[t] ADD CONSTRAINT [ck_ab] CHECK (([a]<[b]));",
		},
		{
			name:    "moved to another schema on SQL Server",
			options: readIn("sqlserver", "dbo", unscopedCheckAB),
			sql: "ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck_ab];\nALTER SCHEMA [app] TRANSFER [dbo].[t];\n" +
				"ALTER TABLE [dbo].[t] ADD CONSTRAINT [ck_ab] CHECK (([a]<[b]));",
		},
		{
			name:    "moved to another schema on PostgreSQL",
			options: readIn("postgres", "public", publicKey),
			sql: "ALTER TABLE t DROP CONSTRAINT t_pkey;\nALTER TABLE t SET SCHEMA app;\n" +
				"ALTER TABLE t ADD CONSTRAINT t_pkey PRIMARY KEY (id);",
		},
		{
			name:    "dropped and created again",
			options: readIn("postgres", "public", publicKey),
			sql: "ALTER TABLE t DROP CONSTRAINT t_pkey;\nDROP TABLE t;\n" +
				"CREATE TABLE t (id int NOT NULL);\nALTER TABLE t ADD CONSTRAINT t_pkey PRIMARY KEY (id);",
		},
		{
			name:    "a CHECK the server named, the table renamed in between",
			options: lint.Options{Dialect: "sqlserver"},
			sql: generatedCheckN + "\nEXEC sp_rename 'dbo.t', 't_old';\n" +
				"CREATE TABLE [dbo].[t] ([n] int NULL);\nALTER TABLE [dbo].[t] ADD CHECK (([n]>(0)));",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := analyzeAddedBackOptions(c, test.sql, test.options)

			c.Assert(got, qt.Contains, "integrity/drop-untyped-constraint")
		})
	}
}

// TestAnalyzeFS_AddedBackBesideAnotherTable_FailurePath pins that a table
// created between the drop and the add-back keeps the drop reported, whatever
// its name: CREATE TABLE is not on the list of statements an add-back may
// follow, since a table created in a schema the search path reads first takes
// the bare name over.
func TestAnalyzeFS_AddedBackBesideAnotherTable_FailurePath(t *testing.T) {
	c := qt.New(t)

	got := analyzeAddedBackOptions(c, "ALTER TABLE t DROP CONSTRAINT t_pkey;\nCREATE TABLE audit (id int);\n"+
		"ALTER TABLE t ADD CONSTRAINT t_pkey PRIMARY KEY (id);", readIn("postgres", "public", publicKey))

	c.Assert(got, qt.DeepEquals, []string{"integrity/drop-untyped-constraint"})
}

// The drop and the add-back of the primary key of t that the allowed and
// refused statements below stand between, on PostgreSQL (publicKey) and on
// SQL Server (unscopedKey).
const (
	postgresKeyDrop  = "ALTER TABLE t DROP CONSTRAINT t_pkey;\n"
	postgresKeyAdd   = "\nALTER TABLE t ADD CONSTRAINT t_pkey PRIMARY KEY (id);"
	sqlServerKeyDrop = "ALTER TABLE t DROP CONSTRAINT pk_t;\n"
	sqlServerKeyAdd  = "\nALTER TABLE t ADD CONSTRAINT pk_t PRIMARY KEY (id, k);"
)

// TestAnalyzeFS_AddedBackAfterAnAllowedStatement_HappyPath pins the
// statements an add-back may follow and still restore the drop: an ALTER
// TABLE, an index created or dropped, a comment set, and on SQL Server the
// lookup batch Ptah writes. Built-ins, type modifiers, column lists and index
// methods are not calls of an unknown function, and the add-back's own
// expressions run after its names resolve.
func TestAnalyzeFS_AddedBackAfterAnAllowedStatement_HappyPath(t *testing.T) {
	postgres, sqlServer := readIn("postgres", "public", publicKey), readIn("sqlserver", "dbo", unscopedKey)
	tests := []struct {
		name    string
		options lint.Options
		sql     string
	}{
		{name: "an ALTER TABLE", options: postgres, sql: postgresKeyDrop + "ALTER TABLE t ALTER COLUMN id TYPE bigint;" + postgresKeyAdd},
		{name: "a CREATE UNIQUE INDEX", options: postgres, sql: postgresKeyDrop + "CREATE UNIQUE INDEX t_n ON t (n);" + postgresKeyAdd},
		{name: "a DROP INDEX", options: postgres, sql: postgresKeyDrop + "DROP INDEX t_n;" + postgresKeyAdd},
		{name: "a COMMENT ON", options: postgres, sql: postgresKeyDrop + "COMMENT ON TABLE t IS 'kept';" + postgresKeyAdd},
		{
			name: "a SQL Server comment", options: sqlServer,
			sql: sqlServerKeyDrop + "EXEC sp_addextendedproperty @name = N'MS_Description', @value = N'kept', @level0type = N'SCHEMA', " +
				"@level0name = N'dbo', @level1type = N'TABLE', @level1name = N't';" + sqlServerKeyAdd,
		},
		{
			name: "a SQL Server comment on a table without a schema", options: sqlServer,
			sql: sqlServerKeyDrop + sqlserverexec.ResolvedSchemaCall{
				Table: "t",
				Call: "EXEC sp_addextendedproperty @name = N'MS_Description', @value = N'kept', @level0type = N'SCHEMA', " +
					"@level0name = @ptah_schema, @level1type = N'TABLE', @level1name = N't';",
			}.Statement() + sqlServerKeyAdd,
		},
		{
			name: "a SQL Server CREATE UNIQUE NONCLUSTERED INDEX", options: sqlServer,
			sql: sqlServerKeyDrop + "CREATE UNIQUE NONCLUSTERED INDEX ix_n ON t (n);" + sqlServerKeyAdd,
		},
		{
			name: "a SQL Server lookup batch", options: sqlServer,
			sql: sqlServerKeyDrop + sqlserverexec.GeneratedState{Table: []string{"dbo", "t"}, Definition: "([n]>(0))", Enable: true}.Statement() + sqlServerKeyAdd,
		},
		{
			name: "a column type changed through built-ins", options: postgres,
			sql: postgresKeyDrop + "ALTER TABLE t ALTER COLUMN n TYPE bigint USING coalesce(n, 0) + length('x');" + postgresKeyAdd,
		},
		{
			name: "a default of a cast value", options: postgres,
			sql: postgresKeyDrop + "ALTER TABLE public.t ALTER COLUMN n SET DEFAULT CAST('2' AS numeric(10,2));" + postgresKeyAdd,
		},
		{
			name: "an exclusion constraint with a method", options: postgres,
			sql: postgresKeyDrop + "ALTER TABLE t ADD CONSTRAINT t_n_excl EXCLUDE USING gist (n WITH =);" + postgresKeyAdd,
		},
		{name: "an ADD COLUMN with a type modifier", options: postgres, sql: postgresKeyDrop + "ALTER TABLE t ADD COLUMN v varchar(10);" + postgresKeyAdd},
		{name: "a CREATE INDEX with a method", options: postgres, sql: postgresKeyDrop + "CREATE INDEX t_n ON t USING btree (lower(n));" + postgresKeyAdd},
		{
			name: "an add-back that calls a function itself", options: postgres,
			sql: postgresKeyDrop + "ALTER TABLE t ADD CONSTRAINT t_pkey PRIMARY KEY (id), ADD CONSTRAINT t_n_check CHECK (reshape(n) > 0);",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := analyzeAddedBackOptions(c, test.sql, test.options)

			c.Assert(got, qt.Not(qt.Contains), "integrity/drop-untyped-constraint")
		})
	}
}

// TestAnalyzeFS_MySQLKeyAddedBackAfterAnUpdate_FailurePath pins that a row
// written between a MySQL foreign key's drop and its add-back keeps the drop
// reported, as on the other engines: an UPDATE fires the table's triggers.
// The same file without the UPDATE restores the key
// (TestAnalyzeFS_ForeignKeyAddedBack_HappyPath, "a MySQL key dropped by
// kind").
func TestAnalyzeFS_MySQLKeyAddedBackAfterAnUpdate_FailurePath(t *testing.T) {
	c := qt.New(t)

	got := analyzeAddedBackOptions(c, "ALTER TABLE c DROP FOREIGN KEY fk_c_p;\nUPDATE c SET p_id = NULL;\n"+
		"ALTER TABLE c ADD CONSTRAINT fk_c_p FOREIGN KEY (p_id) REFERENCES p (id) ON DELETE SET NULL;", readIn("mysql", "", mysqlForeignKey))

	c.Assert(got, qt.Contains, "integrity/drop-foreign-key")
}

// TestAnalyzeFS_AddedBackAfterAnotherStatement_FailurePath pins that a
// statement off the list keeps the drop reported, since it may change where
// the add-back's bare name resolves or whether the add-back runs at all, and
// that an ALTER TABLE ONLY adds nothing back: on a partitioned table it
// leaves the partitions without the constraint. A statement on the list that
// calls a function the list does not know keeps it reported too, since the
// function may set the search path, and so does a drop statement that calls
// one, and a change of partitions or parents, which changes the tables the
// constraint covers. A statement that reads or writes rows is off the list
// on every engine, with or without a call in its text: each row below that
// carries none ran user code on PostgreSQL 17 that moved the add-back to
// s1.t, through what its comment names.
func TestAnalyzeFS_AddedBackAfterAnotherStatement_FailurePath(t *testing.T) {
	postgres, sqlServer := readIn("postgres", "public", publicKey), readIn("sqlserver", "dbo", unscopedKey)
	tests := []struct {
		name    string
		options lint.Options
		sql     string
	}{
		{name: "a SET LOCAL search_path", options: postgres, sql: postgresKeyDrop + "SET LOCAL search_path TO s1;" + postgresKeyAdd},
		{name: "a CREATE SCHEMA with a table", options: postgres, sql: postgresKeyDrop + "CREATE SCHEMA postgres CREATE TABLE t (id int);" + postgresKeyAdd},
		{name: "an ALTER SCHEMA RENAME", options: postgres, sql: postgresKeyDrop + "ALTER SCHEMA s9 RENAME TO postgres;" + postgresKeyAdd},
		{name: "a SELECT that sets the search path", options: postgres, sql: postgresKeyDrop + "SELECT set_config('search_path', 's1', true);" + postgresKeyAdd},
		{name: "an ALTER TABLE ONLY between", options: postgres, sql: postgresKeyDrop + "ALTER TABLE ONLY t ALTER COLUMN n SET NOT NULL;" + postgresKeyAdd},
		{name: "an add-back with ONLY", options: postgres, sql: postgresKeyDrop + "ALTER TABLE ONLY t ADD CONSTRAINT t_pkey PRIMARY KEY (id);"},
		{name: "an add-back with IF EXISTS ONLY", options: postgres, sql: postgresKeyDrop + "ALTER TABLE IF EXISTS ONLY t ADD CONSTRAINT t_pkey PRIMARY KEY (id);"},
		{name: "an EXECUTE AS USER", options: sqlServer, sql: sqlServerKeyDrop + "EXECUTE AS USER = 'rp2u';" + sqlServerKeyAdd},
		{name: "a SET NOEXEC ON", options: sqlServer, sql: sqlServerKeyDrop + "SET NOEXEC ON;" + sqlServerKeyAdd},
		{name: "an EXEC of another procedure", options: sqlServer, sql: sqlServerKeyDrop + "EXEC dbo.reshape;" + sqlServerKeyAdd},
		{
			name: "a resolved-schema batch that runs another procedure", options: sqlServer,
			sql: sqlServerKeyDrop + sqlserverexec.ResolvedSchemaCall{Table: "t", Call: "EXEC dbo.reshape @schema = @ptah_schema;"}.Statement() +
				sqlServerKeyAdd,
		},
		{
			name: "an UPDATE that sets the search path", options: postgres,
			sql: postgresKeyDrop + "UPDATE t SET n = n WHERE set_config('search_path', 's1', true) IS NOT NULL;" + postgresKeyAdd,
		},
		{
			name: "an INSERT SELECT that sets the search path", options: postgres,
			sql: postgresKeyDrop + "INSERT INTO t (id) SELECT id + 100 FROM t WHERE set_config('search_path', 's1', true) IS NOT NULL;" + postgresKeyAdd,
		},
		{name: "an UPDATE through a function", options: postgres, sql: postgresKeyDrop + "UPDATE t SET n = reshape(n);" + postgresKeyAdd},
		{name: "an UPDATE through a built-in's name in a schema", options: postgres, sql: postgresKeyDrop + "UPDATE t SET n = s1.lower(n);" + postgresKeyAdd},
		{name: "a DETACH PARTITION", options: postgres, sql: postgresKeyDrop + "ALTER TABLE pt DETACH PARTITION pt_p1;" + postgresKeyAdd},
		{
			name: "an ATTACH PARTITION", options: postgres,
			sql: postgresKeyDrop + "ALTER TABLE pt ATTACH PARTITION pt_p2 FOR VALUES FROM (1) TO (10);" + postgresKeyAdd,
		},
		{name: "a NO INHERIT", options: postgres, sql: postgresKeyDrop + "ALTER TABLE c NO INHERIT t;" + postgresKeyAdd},
		{name: "an INHERIT", options: postgres, sql: postgresKeyDrop + "ALTER TABLE c INHERIT t;" + postgresKeyAdd},
		// A BEFORE INSERT trigger, a rule DO ALSO SELECT set_config(...), or
		// a column DEFAULT f().
		{name: "an INSERT", options: postgres, sql: postgresKeyDrop + "INSERT INTO t VALUES (2, 2);" + postgresKeyAdd},
		{name: "an UPDATE", options: postgres, sql: postgresKeyDrop + "UPDATE t SET n = 1;" + postgresKeyAdd},
		{name: "a DELETE", options: postgres, sql: postgresKeyDrop + "DELETE FROM t WHERE n IS NULL;" + postgresKeyAdd},
		{name: "a MERGE", options: postgres, sql: postgresKeyDrop + "MERGE INTO t USING u ON t.id = u.id WHEN MATCHED THEN DELETE;" + postgresKeyAdd},
		// A view whose query calls set_config.
		{name: "an UPDATE from a view", options: postgres, sql: postgresKeyDrop + "UPDATE t SET n = v.n FROM v WHERE t.id = v.id;" + postgresKeyAdd},
		// A user operator === whose function calls set_config.
		{name: "an UPDATE through an operator", options: postgres, sql: postgresKeyDrop + "UPDATE t SET n = n WHERE n === 1;" + postgresKeyAdd},
		// public.lower(int), which a bare lower on an int column resolves to.
		{name: "an UPDATE through a built-in's name", options: postgres, sql: postgresKeyDrop + "UPDATE t SET n = lower(n);" + postgresKeyAdd},
		// A function setsp(t), which attribute notation calls.
		{name: "a DELETE through attribute notation", options: postgres, sql: postgresKeyDrop + "DELETE FROM t WHERE t.setsp IS NOT NULL;" + postgresKeyAdd},
		{
			name: "an UPDATE that calls a function in a JOIN condition", options: postgres,
			sql: postgresKeyDrop + "UPDATE t SET n = t.n FROM t AS t2 JOIN t AS t3 ON set_config('search_path', 's1', true) IS NOT NULL " +
				"WHERE t.id = t2.id;" + postgresKeyAdd,
		},
		{
			name: "a DELETE that calls a function in USING", options: postgres,
			sql: postgresKeyDrop + "DELETE FROM t USING set_config('search_path', 's1', true) AS s WHERE t.id < 0;" + postgresKeyAdd,
		},
		{
			name: "a drop that calls a function in its own clauses", options: postgres,
			sql: "ALTER TABLE t DROP CONSTRAINT t_pkey, ALTER COLUMN n TYPE bigint USING (n + length(set_config('search_path', 's1', true)) * 0);" +
				postgresKeyAdd,
		},
		{
			name: "a column type changed through a function", options: postgres,
			sql: postgresKeyDrop + "ALTER TABLE t ALTER COLUMN n TYPE text USING set_config('search_path', 's1', true);" + postgresKeyAdd,
		},
		// A trigger, which on SQL Server may run DDL.
		{name: "a SQL Server INSERT", options: sqlServer, sql: sqlServerKeyDrop + "INSERT INTO t (id, k) VALUES (1, 1);" + sqlServerKeyAdd},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := analyzeAddedBackOptions(c, test.sql, test.options)

			c.Assert(got, qt.Contains, "integrity/drop-untyped-constraint")
		})
	}
}
