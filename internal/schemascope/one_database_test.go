package schemascope_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/mysqlname"
	"ptah.run/internal/schemascope"
	"ptah.run/internal/sqlschema"
)

// TestRefuseOutsideDatabase_FailurePath refuses each kind of object a
// document puts in a database other than the one the URL names. On a server
// that keeps names apart by case, another case of the URL's database is another
// database; on one that folds names, another name still is.
func TestRefuseOutsideDatabase_FailurePath(t *testing.T) {
	rows := []struct {
		name    string
		folds   bool
		desired schemamodel.Database
		wantErr string
	}{
		{
			name:    "a table",
			desired: schemamodel.Database{Tables: []schemamodel.Table{{Name: "u", Schema: "other"}}},
			wantErr: `table "other.u" is in database "other", but the target URL is limited to database "app"; ` +
				`name no database in the URL to reach the whole server, or leave the database out of the name`,
		},
		{
			name:    "a declared database",
			desired: schemamodel.Database{Schemas: []schemamodel.Schema{{Name: "other"}}},
			wantErr: `the document declares database "other", but the target URL is limited to database "app"; .*`,
		},
		{
			name:    "a view",
			desired: schemamodel.Database{Views: []schemamodel.View{{Name: "other.v"}}},
			wantErr: `view "other.v" is in database "other", .*`,
		},
		{
			name:    "a view with a dot in its name",
			desired: schemamodel.Database{Views: []schemamodel.View{{Name: `other."v.x"`}}},
			wantErr: `view "other.\\"v.x\\"" is in database "other", .*`,
		},
		{
			name:    "a routine",
			desired: schemamodel.Database{Functions: []schemamodel.Function{{Name: "other.f"}}},
			wantErr: `routine "other.f" is in database "other", .*`,
		},
		{
			name:    "a trigger's table",
			desired: schemamodel.Database{Triggers: []schemamodel.Trigger{{Name: "tr", Table: "other.t"}}},
			wantErr: `trigger table "other.t" is in database "other", .*`,
		},
		{
			name:    "a sequence",
			desired: schemamodel.Database{Sequences: []schemamodel.Sequence{{Name: "s", Schema: "other"}}},
			wantErr: `sequence "other.s" is in database "other", .*`,
		},
		{
			name:    "a grant on another database",
			desired: schemamodel.Database{Grants: []schemamodel.Grant{{Role: "r", Privileges: []string{"SELECT"}, OnSchema: "other"}}},
			wantErr: `grant on "other.\*" is in database "other", but the target URL is limited to database "app"; ` +
				`name no database in the URL and select "app" and "other" with --schemas \(--schema in ptah-compat\), ` +
				`which reads the grants on each`,
		},
		{
			name:    "a grant on a table of another database",
			desired: schemamodel.Database{Grants: []schemamodel.Grant{{Role: "r", Privileges: []string{"SELECT"}, OnTable: "other.t"}}},
			wantErr: `grant on "other.t" is in database "other", .*`,
		},
		{
			name: "a grant on a table of a database whose name holds a dot",
			desired: schemamodel.Database{Grants: []schemamodel.Grant{
				{Role: "r", Privileges: []string{"SELECT"}, OnTable: `"app.x".t`},
			}},
			wantErr: `grant on "\\"app\.x\\"\.t" is in database "app\.x", .*`,
		},
		{
			name:    "a grant on a sequence of another database",
			desired: schemamodel.Database{Grants: []schemamodel.Grant{{Role: "r", Privileges: []string{"USAGE"}, OnSequence: "other.s"}}},
			wantErr: `grant on "other.s" is in database "other", .*`,
		},
		{
			name: "a grant on a routine of another database",
			desired: schemamodel.Database{Grants: []schemamodel.Grant{
				{Role: "r", Privileges: []string{"EXECUTE"}, OnRoutine: "other.p", RoutineKind: "PROCEDURE"},
			}},
			wantErr: `grant on "other.p" is in database "other", .*`,
		},
		{
			name:    "a revoke on another database",
			desired: schemamodel.Database{RevokedGrants: []schemamodel.Grant{{Role: "r", Privileges: []string{"INSERT"}, OnSchema: "other"}}},
			wantErr: `revoke on "other.\*" is in database "other", but the target URL is limited to database "app"; ` +
				`name no database in the URL and select "app" and "other" with --schemas \(--schema in ptah-compat\), ` +
				`which reads the grants on each`,
		},
		{
			name:    "a table in the URL's database spelled in another case, on a server that keeps case apart",
			desired: schemamodel.Database{Tables: []schemamodel.Table{{Name: "u", Schema: "APP"}}},
			wantErr: `table "APP.u" is in database "APP", but the target URL is limited to database "app"; .*`,
		},
		{
			name:    "a view in the URL's database spelled in another case, on a server that keeps case apart",
			desired: schemamodel.Database{Views: []schemamodel.View{{Name: "App.v"}}},
			wantErr: `view "App.v" is in database "App", .*`,
		},
		{
			name:    "a table in another database, on a server that folds names",
			folds:   true,
			desired: schemamodel.Database{Tables: []schemamodel.Table{{Name: "u", Schema: "OTHER"}}},
			wantErr: `table "OTHER.u" is in database "OTHER", but the target URL is limited to database "app"; .*`,
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			err := schemascope.RefuseOutsideDatabase(platform.MariaDB, "app", mysqlname.NamesOf(row.folds), "the target URL", &row.desired)

			c.Assert(err, qt.ErrorMatches, row.wantErr)
			c.Assert(err, qt.ErrorAs, new(*schemascope.OutsideDatabaseError))
		})
	}
}

// TestRefuseOutsideDatabase_HappyPath is the control: a name left unqualified
// or qualified with the URL's own database, any spelling of it on a server that
// folds names, a whole server, and another dialect's schema are not refused.
func TestRefuseOutsideDatabase_HappyPath(t *testing.T) {
	inOther := schemamodel.Database{Tables: []schemamodel.Table{{Name: "u", Schema: "other"}}}
	rows := []struct {
		name    string
		dialect string
		limit   string
		folds   bool
		desired schemamodel.Database
	}{
		{name: "a dot in an unqualified view", dialect: platform.MySQL, limit: "app",
			desired: schemamodel.Database{Views: []schemamodel.View{{Name: `"other.rep"`}}}},
		{name: "an unqualified table", dialect: platform.MySQL, limit: "app",
			desired: schemamodel.Database{Tables: []schemamodel.Table{{Name: "t"}}}},
		{name: "a table and a database named for the URL's database", dialect: platform.MySQL, limit: "app",
			desired: schemamodel.Database{
				Schemas: []schemamodel.Schema{{Name: "app"}},
				Tables:  []schemamodel.Table{{Name: "t", Schema: "app"}},
			}},
		{name: "every object in the URL's database spelled in another case, on a server that folds names",
			dialect: platform.MySQL, limit: "app", folds: true,
			desired: schemamodel.Database{
				Schemas:   []schemamodel.Schema{{Name: "APP"}},
				Tables:    []schemamodel.Table{{Name: "t", Schema: "App"}},
				Sequences: []schemamodel.Sequence{{Name: "s", Schema: "aPP"}},
				Views:     []schemamodel.View{{Name: "APP.v"}},
				Functions: []schemamodel.Function{{Name: "APP.f"}},
				Triggers:  []schemamodel.Trigger{{Name: "tr", Table: "APP.t"}},
				Grants: []schemamodel.Grant{
					{Role: "r", Privileges: []string{"SELECT"}, OnSchema: "APP"},
					{Role: "r", Privileges: []string{"SELECT"}, OnTable: "App.t"},
				},
				RevokedGrants: []schemamodel.Grant{{Role: "r", Privileges: []string{"INSERT"}, OnSchema: "aPP"}},
			}},
		{name: "grants on the URL's database, its objects and the database a statement runs in", dialect: platform.MariaDB, limit: "app",
			desired: schemamodel.Database{
				Grants: []schemamodel.Grant{
					{Role: "r", Privileges: []string{"SELECT"}, OnSchema: "app"},
					{Role: "r", Privileges: []string{"SELECT"}, OnTable: "t"},
					{Role: "r", Privileges: []string{"SELECT"}, OnTable: "`app`.`t`"},
					{Role: "r", Privileges: []string{"USAGE"}, OnSequence: "app.s"},
					{Role: "r", Privileges: []string{"EXECUTE"}, OnRoutine: "p", RoutineKind: "PROCEDURE"},
					{Role: "r", Privileges: []string{"SELECT"}, OnDatabase: true},
				},
				RevokedGrants: []schemamodel.Grant{{Role: "r", Privileges: []string{"INSERT"}, OnTable: "app.t"}},
			}},
		{name: "names that hold a dot", dialect: platform.MySQL, limit: "app",
			desired: schemamodel.Database{
				Tables:    []schemamodel.Table{{Name: "t.x"}},
				Views:     []schemamodel.View{{Name: `"v.x"`}},
				Functions: []schemamodel.Function{{Name: `"f.x"`}, {Name: `app."g.x"`}},
				Triggers:  []schemamodel.Trigger{{Name: "tr.x", Table: `"t.x"`}},
				Grants:    []schemamodel.Grant{{Role: "r", Privileges: []string{"SELECT"}, OnTable: `"t.x"`}},
			}},
		{name: "a grant on another database over a whole server", dialect: platform.MySQL, limit: "",
			desired: schemamodel.Database{Grants: []schemamodel.Grant{{Role: "r", Privileges: []string{"SELECT"}, OnSchema: "other"}}}},
		{name: "a whole server", dialect: platform.MySQL, limit: "", desired: inOther},
		{name: "a PostgreSQL schema", dialect: platform.Postgres, limit: "public", desired: inOther},
		{name: "ClickHouse, a table and a database named for the URL's database", dialect: platform.ClickHouse, limit: "app",
			desired: schemamodel.Database{
				Schemas: []schemamodel.Schema{{Name: "app"}},
				Tables:  []schemamodel.Table{{Name: "t", Schema: "app"}},
			}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(schemascope.RefuseOutsideDatabase(row.dialect, row.limit, mysqlname.NamesOf(row.folds), "the target URL", &row.desired), qt.IsNil)
		})
	}
}

// TestRefuseOutsideDatabase_ClickHouse refuses what a read of the URL's database
// cannot find, and names the wider scope.
func TestRefuseOutsideDatabase_ClickHouse(t *testing.T) {
	const remedy = "name no database in the URL to reach the whole server, or leave the database out of the name"
	const grantRemedy = `name no database in the URL and select "app" and "other" with --schemas .*`
	rows := []struct {
		name    string
		desired schemamodel.Database
		wantErr string
	}{
		{
			name:    "a declared database",
			desired: schemamodel.Database{Schemas: []schemamodel.Schema{{Name: "other"}}},
			wantErr: `the document declares database "other", but the target URL is limited to database "app"; ` + remedy,
		},
		{name: "materialized view", desired: schemamodel.Database{MaterializedViews: []schemamodel.MaterializedView{{Name: "other.mv"}}}, wantErr: `materialized view "other.mv" is in database "other", but the target URL is limited to database "app"; ` + remedy},
		{name: "grant on", desired: schemamodel.Database{Grants: []schemamodel.Grant{{OnTable: "other.t"}}}, wantErr: `grant on "other.t" is in database "other", but the target URL is limited to database "app"; ` + grantRemedy},
		{name: "revoke on", desired: schemamodel.Database{RevokedGrants: []schemamodel.Grant{{OnSchema: "other"}}}, wantErr: `revoke on "other.\*" is in database "other", but the target URL is limited to database "app"; ` + grantRemedy},
		{
			name:    "a table",
			desired: schemamodel.Database{Tables: []schemamodel.Table{{Name: "u", Schema: "other"}}},
			wantErr: `table "other.u" is in database "other", but the target URL is limited to database "app"; ` + remedy,
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			err := schemascope.RefuseOutsideDatabase(platform.ClickHouse, "app", mysqlname.Names{}, "the target URL", &row.desired)

			c.Assert(err, qt.ErrorMatches, row.wantErr)
		})
	}
}

// TestRefuseOutsideTargetDatabase holds the connection's scope to the same rule.
// A whole server reaches every database, and a connection names the rest. The
// connection says whether its server folds database names.
func TestRefuseOutsideTargetDatabase(t *testing.T) {
	desired := &schemamodel.Database{Schemas: []schemamodel.Schema{{Name: "other"}}}
	inAnotherCase := &schemamodel.Database{Tables: []schemamodel.Table{{Name: "t", Schema: "APP"}}}

	t.Run("one database", func(t *testing.T) {
		c := qt.New(t)

		err := schemascope.RefuseOutsideTargetDatabase(catalog.ServerInfo{Dialect: platform.MySQL, Schema: "app"}, desired)

		c.Assert(err, qt.ErrorMatches, `the document declares database "other", but the target URL is limited to database "app"; .*`)
	})
	t.Run("a whole server", func(t *testing.T) {
		c := qt.New(t)

		err := schemascope.RefuseOutsideTargetDatabase(catalog.ServerInfo{Dialect: platform.MySQL, Schema: "app", WholeServer: true}, desired)

		c.Assert(err, qt.IsNil)
	})
	t.Run("another case on a server that folds names", func(t *testing.T) {
		c := qt.New(t)

		err := schemascope.RefuseOutsideTargetDatabase(
			catalog.ServerInfo{Dialect: platform.MySQL, Schema: "app", NameFolding: catalog.NameFoldingFolds}, inAnotherCase,
		)

		c.Assert(err, qt.IsNil)
	})
	t.Run("another case on a server that keeps case apart", func(t *testing.T) {
		c := qt.New(t)

		err := schemascope.RefuseOutsideTargetDatabase(
			catalog.ServerInfo{Dialect: platform.MySQL, Schema: "app", NameFolding: catalog.NameFoldingExact}, inAnotherCase,
		)

		c.Assert(err, qt.ErrorMatches, `table "APP.t" is in database "APP", but the target URL is limited to database "app"; .*`)
	})
	t.Run("another case where no connection read the folding", func(t *testing.T) {
		c := qt.New(t)

		err := schemascope.RefuseOutsideTargetDatabase(catalog.ServerInfo{Dialect: platform.MySQL, Schema: "app"}, inAnotherCase)

		c.Assert(err, qt.ErrorMatches, `table "APP.t" is in database "APP", but the target URL is limited to database "app"; .*`)
	})
}

func TestMySQLParsedDottedObjects(t *testing.T) {
	for _, sql := range []string{
		"CREATE VIEW `v.one` AS SELECT 1 AS x;",
		"CREATE FUNCTION `f.one`() RETURNS INT DETERMINISTIC RETURN 1;",
		"CREATE TABLE `a.b`(id int); CREATE TRIGGER tr BEFORE INSERT ON `a.b` FOR EACH ROW SET NEW.id = 1;",
	} {
		t.Run(sql, func(t *testing.T) {
			c := qt.New(t)
			db, _, err := sqlschema.Read([]byte(sql), platform.MySQL)
			c.Assert(err, qt.IsNil)
			c.Assert(schemascope.RefuseOutsideDatabase(platform.MySQL, "app", mysqlname.NamesOf(false), "the target URL", &db), qt.IsNil)
		})
	}
}
