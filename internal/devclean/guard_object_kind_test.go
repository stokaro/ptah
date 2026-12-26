package devclean_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/internal/devclean"
)

// A guard reads the kind of object a statement acts on where the grammar puts
// it. An account, table or column name spelled like a kind, or a kind word in
// an expression, is not the kind, however early in the statement it stands.

func TestReplayGuardObjectKind_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		dialect   string
		statement string
	}{
		{name: "policy on the table user", dialect: platform.Postgres, statement: `CREATE POLICY own ON "user" USING (id = 1)`},
		{name: "policy over the column role", dialect: platform.Postgres, statement: `CREATE POLICY own ON docs USING (role = 'x')`},
		{name: "policy over the column server", dialect: platform.Postgres, statement: `CREATE POLICY own ON docs USING (server = 'x')`},
		{name: "policy over the column language", dialect: platform.Postgres, statement: `CREATE POLICY own ON docs USING (language = 'en')`},
		{name: "policy over a claim named role", dialect: platform.Postgres, statement: `CREATE POLICY p ON docs USING ((claims ->> 'role') = 'x')`},
		{
			name:      "long policy over a claim named role",
			dialect:   platform.Postgres,
			statement: `CREATE POLICY p ON docs AS PERMISSIVE FOR SELECT TO PUBLIC USING (id > 0 AND (claims ->> 'role') = 'x')`,
		},
		{name: "changed policy over the column role", dialect: platform.Postgres, statement: `ALTER POLICY own ON docs USING (role = 'x')`},
		{name: "drop of a policy on the table user", dialect: platform.Postgres, statement: `DROP POLICY IF EXISTS zz ON "user"`},
		{name: "statistics over the column role", dialect: platform.Postgres, statement: `CREATE STATISTICS st ON role, city FROM docs`},
		{name: "aggregate named role", dialect: platform.Postgres, statement: `CREATE AGGREGATE role (int) (sfunc = int4pl, stype = int)`},
		{name: "collation named user", dialect: platform.Postgres, statement: `CREATE COLLATION "user" (provider = icu, locale = 'und')`},
		{name: "table named if", dialect: platform.Postgres, statement: `CREATE TABLE if (id int)`},
		{name: "cockroach policy over the column role", dialect: platform.CockroachDB, statement: `CREATE POLICY p ON docs USING (role = 'x')`},
		{name: "yugabyte policy over the column role", dialect: platform.YugabyteDB, statement: `CREATE POLICY p ON docs USING (role = 'x')`},

		{name: "definer named user", dialect: platform.MySQL, statement: "CREATE DEFINER=`user`@`%` VIEW v AS SELECT id FROM users"},
		{name: "definer named role", dialect: platform.MariaDB, statement: "CREATE DEFINER=`role`@`%` VIEW v AS SELECT id FROM users"},
		{name: "definer named temp", dialect: platform.MySQL, statement: "CREATE DEFINER=`temp`@`%` VIEW v AS SELECT id FROM users"},
		{
			name:      "definer on a dotted host",
			dialect:   platform.MySQL,
			statement: "CREATE OR REPLACE ALGORITHM = MERGE DEFINER = app@db1.eu.internal.example SQL SECURITY INVOKER VIEW v AS SELECT id FROM users",
		},
		{name: "drop of tables named user", dialect: platform.MySQL, statement: "DROP TABLES IF EXISTS user"},
		{name: "drop of tables named role", dialect: platform.MariaDB, statement: "DROP TABLES role, users"},
		{name: "table named only", dialect: platform.MySQL, statement: "CREATE TABLE only LIKE users"},
		{name: "rename of a table named only", dialect: platform.MariaDB, statement: "ALTER TABLE only RENAME only_archive"},

		{name: "statistics over the column login", dialect: platform.SQLServer, statement: `CREATE STATISTICS st ON dbo.accounts (login)`},
		{name: "table moved into another schema", dialect: platform.Postgres, statement: `ALTER TABLE app.t SET SCHEMA archive`},

		{name: "clickhouse definer named table", dialect: platform.ClickHouse, statement: "CREATE DEFINER = `table` VIEW v AS SELECT 1"},
		{name: "clickhouse definer named user", dialect: platform.ClickHouse, statement: "CREATE DEFINER = user SQL SECURITY DEFINER VIEW v AS SELECT 1"},
		{name: "clickhouse definer without the equals sign", dialect: platform.ClickHouse, statement: "CREATE DEFINER user VIEW v AS SELECT 1"},
	}

	for _, test := range tests {
		t.Run(test.dialect+"/"+test.name, func(t *testing.T) {
			c := qt.New(t)
			guard := devclean.NewReplayGuard(objectKindDev(test.dialect), devclean.ReplayRealmDatabase)
			c.Assert(guard.ValidateStatement(test.statement), qt.IsNil)
		})
	}
}

func TestReplayGuardObjectKind_FailurePath(t *testing.T) {
	tests := []struct {
		name      string
		dialect   string
		statement string
		wantErr   string
	}{
		{name: "role", dialect: platform.Postgres, statement: `CREATE ROLE app_user`, wantErr: reachRefusal("postgres", "CREATE ROLE")},
		{name: "user", dialect: platform.Postgres, statement: `CREATE USER app_user`, wantErr: reachRefusal("postgres", "CREATE USER")},
		{
			name:      "server",
			dialect:   platform.Postgres,
			statement: `CREATE SERVER remote FOREIGN DATA WRAPPER postgres_fdw`,
			wantErr:   reachRefusal("postgres", "CREATE SERVER"),
		},
		{
			name:      "trusted procedural language",
			dialect:   platform.Postgres,
			statement: `CREATE OR REPLACE TRUSTED PROCEDURAL LANGUAGE plx HANDLER plx_handler`,
			wantErr:   reachRefusal("postgres", "CREATE LANGUAGE"),
		},
		{
			name:      "index named on over a catalog table",
			dialect:   platform.Postgres,
			statement: `CREATE INDEX "on" ON information_schema.sql_features (feature_id)`,
			wantErr:   reachRefusal("postgres", `protected namespace "information_schema" mutation`),
		},

		{
			name:      "table moved into information_schema",
			dialect:   platform.Postgres,
			statement: `ALTER TABLE app.t SET SCHEMA information_schema`,
			wantErr:   reachRefusal("postgres", `protected namespace "information_schema" mutation`),
		},
		{
			name:      "view moved into the catalog",
			dialect:   platform.Postgres,
			statement: `ALTER VIEW app.v SET SCHEMA "pg_catalog"`,
			wantErr:   reachRefusal("postgres", `protected namespace "pg_catalog" mutation`),
		},
		{
			name:      "aggregate moved into the catalog",
			dialect:   platform.Postgres,
			statement: `ALTER AGGREGATE app.f(int) SET SCHEMA pg_catalog`,
			wantErr:   reachRefusal("postgres", `protected namespace "pg_catalog" mutation`),
		},
		{
			name:      "statistics moved into the catalog",
			dialect:   platform.CockroachDB,
			statement: `ALTER STATISTICS app.s SET SCHEMA pg_catalog`,
			wantErr:   reachRefusal("cockroachdb", `protected namespace "pg_catalog" mutation`),
		},

		{
			name:      "view behind a definer named table",
			dialect:   platform.MySQL,
			statement: "CREATE DEFINER=`table`@`%` SQL SECURITY INVOKER VIEW v AS SELECT id,v FROM other1.t",
			wantErr:   reachRefusal("mysql", `view "v" over cross-database table "other1.t"`),
		},
		{
			name:      "view behind a definer on a dotted host",
			dialect:   platform.MariaDB,
			statement: "CREATE OR REPLACE ALGORITHM = MERGE DEFINER = app@db1.eu.internal.example SQL SECURITY INVOKER VIEW v AS SELECT id,v FROM other1.t",
			wantErr:   reachRefusal("mariadb", `view "v" over cross-database table "other1.t"`),
		},
		{
			name:      "account table view behind a definer on a dotted host",
			dialect:   platform.MySQL,
			statement: "CREATE OR REPLACE ALGORITHM = MERGE DEFINER = app@db1.eu.internal.example SQL SECURITY INVOKER VIEW v AS SELECT * FROM mysql.user",
			wantErr:   reachRefusal("mysql", `view "v" over account table "mysql.user"`),
		},
		{
			name:      "view behind the current user as definer",
			dialect:   platform.MySQL,
			statement: "CREATE DEFINER = CURRENT_USER() SQL SECURITY INVOKER VIEW v AS SELECT id FROM other1.t",
			wantErr:   reachRefusal("mysql", `view "v" over cross-database table "other1.t"`),
		},
		{
			name:      "copy of another database into a table named if",
			dialect:   platform.MySQL,
			statement: "CREATE TABLE `if` LIKE other1.t",
			wantErr:   reachRefusal("mysql", `cross-database target "other1.t"`),
		},
		{
			name:      "copy of another database into a table named only",
			dialect:   platform.MySQL,
			statement: "CREATE TABLE only LIKE other1.t",
			wantErr:   reachRefusal("mysql", `cross-database target "other1.t"`),
		},
		{
			name:      "rename of a table named only into another database",
			dialect:   platform.MySQL,
			statement: "ALTER TABLE only RENAME other1.moved",
			wantErr:   reachRefusal("mysql", `cross-database target "other1.moved"`),
		},
		{
			name:      "rename of a table named concurrently into another database",
			dialect:   platform.MariaDB,
			statement: "ALTER TABLE concurrently RENAME other1.moved",
			wantErr:   reachRefusal("mariadb", `cross-database target "other1.moved"`),
		},
		{
			name:      "view of another database behind a definer whose host begins with only",
			dialect:   platform.MySQL,
			statement: "CREATE DEFINER = app@only.example VIEW other1.v AS SELECT 1",
			wantErr:   reachRefusal("mysql", `cross-database target "other1.v"`),
		},
		{
			name:      "mysql database",
			dialect:   platform.MySQL,
			statement: "CREATE DATABASE other1",
			wantErr:   reachRefusal("mysql", "CREATE DATABASE"),
		},
		{
			name:      "mysql user",
			dialect:   platform.MySQL,
			statement: "CREATE USER app",
			wantErr:   `mysql migration replay rejects CREATE USER.*`,
		},

		{name: "sql server database", dialect: platform.SQLServer, statement: `CREATE DATABASE other1`, wantErr: reachRefusal("sqlserver", "CREATE DATABASE")},
		{name: "sql server login", dialect: platform.SQLServer, statement: `CREATE LOGIN app WITH PASSWORD = 'x'`, wantErr: reachRefusal("sqlserver", "CREATE LOGIN")},
		{
			name:      "sql server owner of a database",
			dialect:   platform.SQLServer,
			statement: `ALTER AUTHORIZATION ON DATABASE::other1 TO owner_name`,
			wantErr:   reachRefusal("sqlserver", "ALTER DATABASE"),
		},
		{
			name:      "sql server owner of a server role",
			dialect:   platform.SQLServer,
			statement: `ALTER AUTHORIZATION ON SERVER ROLE::ops TO owner_name`,
			wantErr:   reachRefusal("sqlserver", "ALTER SERVER"),
		},
		{
			name:      "sql server aggregate of an assembly",
			dialect:   platform.SQLServer,
			statement: `CREATE AGGREGATE dbo.total (@x int) RETURNS int EXTERNAL NAME asm.total`,
			wantErr:   reachRefusal("sqlserver", "CREATE AGGREGATE"),
		},
		{name: "clickhouse user", dialect: platform.ClickHouse, statement: `CREATE USER app`, wantErr: reachRefusal("clickhouse", "CREATE USER")},
		{
			name:      "clickhouse view into another database behind a definer without the equals sign",
			dialect:   platform.ClickHouse,
			statement: `CREATE DEFINER CURRENT_USER MATERIALIZED VIEW mv TO other1.t AS SELECT 1`,
			wantErr:   reachRefusal("clickhouse", `cross-database target "other1.t"`),
		},
		{
			name:      "clickhouse hypothetical index on another database",
			dialect:   platform.ClickHouse,
			statement: `CREATE HYPOTHETICAL INDEX i ON other1.t (x) TYPE minmax`,
			wantErr:   reachRefusal("clickhouse", `cross-database target "other1.t"`),
		},
		{
			name:      "cockroach replicated table in the catalog",
			dialect:   platform.CockroachDB,
			statement: `CREATE LOGICALLY REPLICATED TABLE pg_catalog.t FROM TABLE s ON 'x'`,
			wantErr:   reachRefusal("cockroachdb", `protected namespace "pg_catalog" mutation`),
		},
	}

	for _, test := range tests {
		t.Run(test.dialect+"/"+test.name, func(t *testing.T) {
			c := qt.New(t)
			guard := devclean.NewReplayGuard(objectKindDev(test.dialect), devclean.ReplayRealmDatabase)
			c.Assert(guard.ValidateStatement(test.statement), qt.ErrorMatches, test.wantErr)
		})
	}
}

// objectKindDev is a dev database of dialect named dev1.
func objectKindDev(dialect string) catalog.ServerInfo {
	return catalog.ServerInfo{Dialect: dialect, Schema: "dev1"}
}
