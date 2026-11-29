package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/core/sqlext"
	"ptah.run/internal/sqlschema"
)

// A schema on a trigger's name is the trigger's schema, and the schema model
// puts a trigger in its table's. MySQL, MariaDB and SQLite put `CREATE TRIGGER
// q1.t ... ON u` in q1 and read u there, and refuse a table in another schema:
// MySQL with ERROR 1435, SQLite with `trigger t cannot reference objects in
// database q2`. SQLite compares the schemas in either ASCII letter case. A
// MySQL or MariaDB server compares them so only when it folds database names,
// which a connection says and a file read before connecting does not know, so
// they compare as written without that answer: MySQL 26.10.0 with
// lower_case_table_names=0, holding Q1 and q1, refuses `CREATE TRIGGER Q1.trg
// ... ON q1.u` with ERROR 1435, and MySQL 26.10.0 and MariaDB 12.3.3 with 1
// create it as q1.trg (stokaro/ptah#6861). PostgreSQL
// refuses a schema on a trigger's name with a syntax error. Read as one name, the qualified spelling became a trigger whose name
// holds a dot (stokaro/ptah#6850).

// TestRead_TriggerNameSchema_HappyPath reads the schema on the name as the
// table's.
func TestRead_TriggerNameSchema_HappyPath(t *testing.T) {
	tests := []struct {
		name, dialect, sql string
		wantTable          string
	}{
		{
			name: "mysql, qualified table", dialect: "mysql",
			sql:       "CREATE TRIGGER `nm_db`.`trg_q` BEFORE INSERT ON `nm_db`.`u` FOR EACH ROW SET NEW.c = 1;",
			wantTable: "nm_db.u",
		},
		{
			name: "mysql, unqualified table", dialect: "mysql",
			sql:       "CREATE TRIGGER `nm_db`.`trg_q` BEFORE INSERT ON u FOR EACH ROW SET NEW.c = 1;",
			wantTable: "nm_db.u",
		},
		{
			name: "mariadb, unqualified table", dialect: "mariadb",
			sql:       "CREATE TRIGGER nm_db.trg_q BEFORE INSERT ON u FOR EACH ROW SET NEW.c = 1;",
			wantTable: "nm_db.u",
		},
		{
			name: "sqlite, the default schema in upper case", dialect: "sqlite",
			sql:       "CREATE TABLE u (id INTEGER PRIMARY KEY, c INTEGER);\nCREATE TRIGGER MAIN.trg_q AFTER INSERT ON u BEGIN SELECT 1; END;",
			wantTable: "u",
		},
		{
			name: "sqlite, the default schema", dialect: "sqlite",
			sql:       "CREATE TABLE u (id INTEGER PRIMARY KEY, c INTEGER);\nCREATE TRIGGER main.trg_q AFTER INSERT ON u BEGIN SELECT 1; END;",
			wantTable: "u",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(test.sql), test.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(database.Triggers, qt.HasLen, 1)
			c.Assert(database.Triggers[0].Name, qt.Equals, "trg_q")
			c.Assert(database.Triggers[0].Table, qt.Equals, test.wantTable)
		})
	}
}

// TestRead_TriggerNameSchema_FailurePath refuses what the server refuses: a
// table in another schema than the trigger's, and on PostgreSQL any schema on
// the name.
func TestRead_TriggerNameSchema_FailurePath(t *testing.T) {
	tests := []struct {
		name, dialect, sql, wantErr string
	}{
		{
			name: "mysql, table in another schema", dialect: "mysql",
			sql: "CREATE TRIGGER q1.t BEFORE INSERT ON q2.u FOR EACH ROW SET NEW.c = 1;",
			wantErr: `(?s).*trigger q1\.t is in schema q1 and its table q2\.u in schema q2; a trigger has to be in its table's schema, ` +
				`so write the trigger's name alone or qualify it with q2.*`,
		},
		{
			name: "mysql, the schema in another letter case", dialect: "mysql",
			sql: "CREATE TRIGGER Q1.trg_q BEFORE INSERT ON q1.u FOR EACH ROW SET NEW.c = 1;",
			wantErr: `(?s).*trigger Q1\.trg_q is in schema Q1 and its table q1\.u in schema q1; a trigger has to be in its table's schema, ` +
				`so write the trigger's name alone or qualify it with q1; the two differ only in letter case, which a server that ` +
				`folds names reads as one, and no connection said whether this one does.*`,
		},
		{
			name: "mariadb, the schema in another letter case", dialect: "mariadb",
			sql:     "CREATE TRIGGER Q1.trg_q BEFORE INSERT ON q1.u FOR EACH ROW SET NEW.c = 1;",
			wantErr: `(?s).*trigger Q1\.trg_q is in schema Q1 and its table q1\.u in schema q1.*`,
		},
		{
			name: "sqlite, a schema that matches only past ASCII", dialect: "sqlite",
			sql:     "CREATE TRIGGER ÄUX.t AFTER INSERT ON äux.u BEGIN SELECT 1; END;",
			wantErr: `(?s).*trigger ÄUX\.t is in schema ÄUX and its table äux\.u in schema äux.*`,
		},
		{
			name: "sqlite, table in another schema", dialect: "sqlite",
			sql:     "CREATE TRIGGER main.t AFTER INSERT ON aux.u BEGIN SELECT 1; END;",
			wantErr: `(?s).*trigger main\.t is in schema main and its table aux\.u in schema aux.*`,
		},
		{
			name: "postgres", dialect: "postgres",
			sql: "CREATE TABLE tq.u (id int PRIMARY KEY);\n" +
				"CREATE TRIGGER tq.trg BEFORE INSERT ON tq.u FOR EACH ROW EXECUTE FUNCTION tq.f();",
			wantErr: `(?s).*trigger name tq\.trg names a schema, and a trigger here is in its table's schema; ` +
				`write the trigger's name alone and qualify its table.*`,
		},
		{
			name: "mysql, a database prefix too", dialect: "mysql",
			sql:     "CREATE TRIGGER a.b.t BEFORE INSERT ON u FOR EACH ROW SET NEW.c = 1;",
			wantErr: `(?s).*trigger name a\.b\.t names a schema.*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(test.sql), test.dialect)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(database, qt.DeepEquals, schemamodel.Database{})
		})
	}
}

// TestReadWith_TriggerNameSchemaFolding_HappyPath reads a trigger whose schema
// differs from its table's only in letter case on a server a connection said
// folds names, as MySQL 26.10.0 and MariaDB 12.3.3 started with
// lower_case_table_names=1 create it: in the table's schema.
func TestReadWith_TriggerNameSchemaFolding_HappyPath(t *testing.T) {
	tests := []struct {
		name, dialect, sql string
		wantTable          string
	}{
		{
			name: "mysql, qualified table", dialect: "mysql",
			sql:       "CREATE TRIGGER `NM_DB`.`trg_q` BEFORE INSERT ON `nm_db`.`u` FOR EACH ROW SET NEW.c = 1;",
			wantTable: "nm_db.u",
		},
		{
			name: "mariadb, qualified table", dialect: "mariadb",
			sql:       "CREATE TRIGGER NM_DB.trg_q BEFORE INSERT ON nm_db.u FOR EACH ROW SET NEW.c = 1;",
			wantTable: "nm_db.u",
		},
		{
			name: "mysql, a dotted capital I the server lowers", dialect: "mysql",
			sql:       "CREATE TRIGGER `\u0130X`.`trg_q` BEFORE INSERT ON `ix`.`u` FOR EACH ROW SET NEW.c = 1;",
			wantTable: "ix.u",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.ReadWith(c.Context(), []byte(test.sql), test.dialect, nil,
				sqlschema.Options{Owners: sqlext.None(), NameFolding: catalog.NameFoldingFolds})

			c.Assert(err, qt.IsNil)
			c.Assert(database.Triggers, qt.HasLen, 1)
			c.Assert(database.Triggers[0].Name, qt.Equals, "trg_q")
			c.Assert(database.Triggers[0].Table, qt.Equals, test.wantTable)
		})
	}
}

// TestReadWith_TriggerNameSchemaFolding_FailurePath refuses what a folding
// server refuses, and on a server a connection said keeps names apart, the
// letter case too, saying so. ẞ (U+1E9E) is a letter the server does not lower
// although Go does, so ẞX and ßx are two databases on a folding server.
func TestReadWith_TriggerNameSchemaFolding_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		folding catalog.NameFolding
		sql     string
		wantErr string
	}{
		{
			name: "a folding server, another schema", folding: catalog.NameFoldingFolds,
			sql:     "CREATE TRIGGER q1.t BEFORE INSERT ON q2.u FOR EACH ROW SET NEW.c = 1;",
			wantErr: `(?s).*trigger q1\.t is in schema q1 and its table q2\.u in schema q2; a trigger has to be in its table's schema, so write the trigger's name alone or qualify it with q2.*`,
		},
		{
			name: "a folding server, a letter it does not lower", folding: catalog.NameFoldingFolds,
			sql:     "CREATE TRIGGER `\u1E9EX`.t BEFORE INSERT ON `\u00DFx`.u FOR EACH ROW SET NEW.c = 1;",
			wantErr: `(?s).*trigger .*\.t is in schema \x{1E9E}X and its table .*\.u in schema \x{DF}x; a trigger has to be in its table's schema.*`,
		},
		{
			name: "a server that keeps names apart", folding: catalog.NameFoldingExact,
			sql: "CREATE TRIGGER Q1.trg_q BEFORE INSERT ON q1.u FOR EACH ROW SET NEW.c = 1;",
			wantErr: `(?s).*trigger Q1\.trg_q is in schema Q1 and its table q1\.u in schema q1; a trigger has to be in its table's schema, ` +
				`so write the trigger's name alone or qualify it with q1; the two differ only in letter case, and this server keeps such names apart.*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.ReadWith(c.Context(), []byte(test.sql), "mysql", nil,
				sqlschema.Options{Owners: sqlext.None(), NameFolding: test.folding})

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(database, qt.DeepEquals, schemamodel.Database{})
		})
	}
}
