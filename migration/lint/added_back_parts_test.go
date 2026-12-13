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

// TestAnalyzeFS_AddedBackBesideAnotherTable_HappyPath pins that a table of
// another name created between the drop and the add-back leaves the add-back
// in effect.
func TestAnalyzeFS_AddedBackBesideAnotherTable_HappyPath(t *testing.T) {
	c := qt.New(t)

	got := analyzeAddedBackOptions(c, "ALTER TABLE t DROP CONSTRAINT t_pkey;\nCREATE TABLE audit (id int);\n"+
		"ALTER TABLE t ADD CONSTRAINT t_pkey PRIMARY KEY (id);", readIn("postgres", "public", publicKey))

	c.Assert(got, qt.IsNil)
}
