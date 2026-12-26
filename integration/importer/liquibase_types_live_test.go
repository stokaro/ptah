//go:build integration

package importer_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/platform/capability"
	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/dbtarget"
	"ptah.run/migration/importer"
	"ptah.run/migration/migrator"
)

// liquibaseStandardTypeNames are the type names of Liquibase's vocabulary that
// every engine below has a type for, with arguments where some engine wants
// them.
var liquibaseStandardTypeNames = []string{
	"bigint", "bigint(20)", "int8", "int", "int(11)", "integer", "int4", "smallint", "int2", "tinyint", "tinyint(3)",
	"decimal(10,2)", "number(10,2)", "numeric(10,2)", "currency", "money", "smallmoney",
	"double", "double precision", "java.sql.Types.DOUBLE", "float", "real", "java.sql.Types.REAL",
	"boolean", "java.sql.Types.BOOLEAN", "bit",
	"char(3)", "nchar(5)", "varchar(20)", "varchar2(20)", "varchar(20 char)", "nvarchar(20)", "character varying(20)",
	"clob", "clob(100)", "java.sql.Types.CLOB", "longvarchar", "longtext", "text", "tinytext", "nclob", "varchar(max)",
	"blob", "java.sql.Types.BLOB(100)", "longblob", "longvarbinary", "binary(16)", "varbinary(20)",
	"date", "datetime", "datetime2", "smalldatetime", "timestamp", "timestamp(3)", "timestamp without time zone",
	"timestamptz", "timestamp(3) with time zone", "java.sql.Types.TIMESTAMP_WITH_TIMEZONE",
	"uuid", "uniqueidentifier",
}

// importLiquibaseChanges imports a changelog of one changeset for dialect and
// applies it through conn.
func importLiquibaseChanges(c *qt.C, conn *dbschema.DatabaseConnection, dialect, changes string) *migrator.Migrator {
	c.Helper()
	source := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(source, "changelog.xml"), []byte(
		`<databaseChangeLog><changeSet id="1" author="simon">`+changes+`</changeSet></databaseChangeLog>`), 0o600), qt.IsNil)
	parser, err := importer.ParserByName("liquibase")
	c.Assert(err, qt.IsNil)
	parser, err = importer.WithRendering(parser, dialect, capability.ForDialect(dialect), must.Must(builtin.New()))
	c.Assert(err, qt.IsNil)
	out := c.TempDir()
	_, err = importer.Import(c.Context(), os.DirFS(source), parser, out, importer.Options{})
	c.Assert(err, qt.IsNil)
	migrations, err := migrator.NewFSMigrator(conn, os.DirFS(out))
	c.Assert(err, qt.IsNil)
	migrations = migrations.WithMigrationsTable("", "lq_types_migrations")
	c.Assert(migrations.MigrateUp(c.Context()), qt.IsNil)
	return migrations
}

const (
	dropTableIfExists = "DROP TABLE IF EXISTS %s"
	// Oracle 19c has no IF EXISTS. The import writes a bare name, which Oracle
	// folds to upper case, and the migrator quotes the names of its own tables,
	// so a table may exist under either spelling.
	dropOracleTable = `BEGIN
  FOR found IN (SELECT table_name FROM user_tables WHERE UPPER(table_name) = UPPER('%s')) LOOP
    EXECUTE IMMEDIATE 'DROP TABLE "' || found.table_name || '" PURGE';
  END LOOP;
END;`
)

// connectForLiquibaseTypes opens the engine and drops table, and the tables the
// migrator keeps, now and after the test. drop is the statement that drops one.
func connectForLiquibaseTypes(c *qt.C, engine dbtarget.Engine, drop, table string) *dbschema.DatabaseConnection {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), dbtarget.URL(c, engine))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	dropAll := func() {
		for _, name := range []string{table, "lq_types_migrations", "lq_types_migrations_log"} {
			_, err := conn.ExecContext(context.Background(), fmt.Sprintf(drop, name))
			c.Assert(err, qt.IsNil)
		}
	}
	dropAll()
	c.Cleanup(dropAll)
	return conn
}

// TestLiquibaseTypesImport_ServerHasEveryType declares one column of every
// standard type and applies the import. Offline, the statement reads correctly
// with a type the server has never heard of; only the server refuses it.
//
// The types read back are the ones Liquibase 5.0.4 writes for the same
// declaration.
func TestLiquibaseTypesImport_ServerHasEveryType(t *testing.T) {
	tests := []struct {
		name    string
		engine  dbtarget.Engine
		dialect string
		drop    string
		// also names standard types this engine has and another one lacks.
		also []string
		// typeQuery reads the type of one column of lq_types.
		typeQuery string
		want      map[string]string
	}{
		{
			name: "postgres", engine: dbtarget.PostgreSQL, dialect: "postgres", drop: dropTableIfExists,
			also:      []string{"xml", "xmltype", "time", "timetz", "bit(8)"},
			typeQuery: "SELECT data_type FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'lq_types' AND column_name = '%s'",
			want: map[string]string{
				"clob": "text", "datetime": "timestamp without time zone", "blob": "oid", "tinyint": "smallint",
				"java.sql.Types.TIMESTAMP_WITH_TIMEZONE": "timestamp with time zone", "currency": "numeric",
			},
		},
		{
			name: "cockroachdb", engine: dbtarget.CockroachDB, dialect: "cockroachdb", drop: dropTableIfExists,
			also:      []string{"time", "timetz", "bit(8)"},
			typeQuery: "SELECT data_type FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'lq_types' AND column_name = '%s'",
			want:      map[string]string{"clob": "text", "datetime": "timestamp without time zone", "blob": "bytea"},
		},
		{
			name: "mysql", engine: dbtarget.MySQL, dialect: "mysql", drop: dropTableIfExists,
			also: []string{
				"xml", "time", "timetz", "bit(8)", "mediumint", "int(10) unsigned", "datetime2(7)", "double(10)", "double(10,2)", "geometry",
			},
			typeQuery: "SELECT column_type FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = 'lq_types' AND column_name = '%s'",
			want: map[string]string{
				"clob": "longtext", "number(10,2)": "decimal(10,2)", "uuid": "char(36)", "bit": "tinyint(1)", "xml": "longtext",
				"datetime2(7)": "datetime(6)", "double(10)": "double", "double(10,2)": "double(10,2)",
			},
		},
		{
			name: "mariadb", engine: dbtarget.MariaDB, dialect: "mariadb", drop: dropTableIfExists,
			also: []string{
				"xml", "time", "timetz", "bit(8)", "mediumint", "int(10) unsigned", "datetime(7)", "double precision(10)", "geometry",
			},
			typeQuery: "SELECT column_type FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = 'lq_types' AND column_name = '%s'",
			want: map[string]string{
				"clob": "longtext", "number(10,2)": "decimal(10,2)", "uuid": "uuid", "bit": "bit(1)",
				"datetime(7)": "datetime(6)", "double precision(10)": "double",
			},
		},
		{
			name: "sqlserver", engine: dbtarget.SQLServer, dialect: "sqlserver", drop: dropTableIfExists,
			also: []string{
				"xml", "time", "timetz", "mediumint", "geometry(Point,4326)", "geography(Point,4326)", "timestamp(3) with local time zone",
			},
			typeQuery: "SELECT data_type FROM information_schema.columns WHERE table_name = 'lq_types' AND column_name = '%s'",
			want: map[string]string{
				"clob": "nvarchar", "currency": "money", "uuid": "uniqueidentifier", "longblob": "varbinary",
				"geometry(Point,4326)": "geometry", "timestamp(3) with local time zone": "datetime2",
			},
		},
		{
			name: "oracle", engine: dbtarget.Oracle, dialect: "oracle", drop: dropOracleTable,
			also: []string{
				"xmltype", "time", "timetz", "mediumint", "binary", "varbinary", "bigint unsigned", "timestamp(3) with local time zone",
			},
			typeQuery: "SELECT data_type FROM user_tab_columns WHERE table_name = 'LQ_TYPES' AND column_name = UPPER('%s')",
			want: map[string]string{
				"clob": "CLOB", "nclob": "NCLOB", "binary(16)": "RAW", "currency": "NUMBER", "time": "DATE",
				"binary": "BLOB", "varbinary": "BLOB", "xmltype": "XMLTYPE", "bigint unsigned": "NUMBER",
				"timestamp(3) with local time zone": "TIMESTAMP(3) WITH LOCAL TIME ZONE",
			},
		},
		{
			name: "clickhouse", engine: dbtarget.ClickHouse, dialect: "clickhouse", drop: dropTableIfExists,
			also:      []string{"mediumint"},
			typeQuery: "SELECT type FROM system.columns WHERE database = currentDatabase() AND table = 'lq_types' AND name = '%s'",
			want:      map[string]string{"clob": "Nullable(String)", "number(10,2)": "Nullable(Decimal(10, 2))", "uuid": "Nullable(UUID)"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			conn := connectForLiquibaseTypes(c, test.engine, test.drop, "lq_types")
			columns := make(map[string]string)
			var changes strings.Builder
			changes.WriteString(`<createTable tableName="lq_types"><column name="k" type="int"><constraints primaryKey="true"/></column>`)
			for i, declared := range slices.Concat(liquibaseStandardTypeNames, test.also) {
				columns[declared] = fmt.Sprintf("c%d", i)
				fmt.Fprintf(&changes, `<column name="c%d" type="%s"/>`, i, declared)
			}
			changes.WriteString(`</createTable>`)

			importLiquibaseChanges(c, conn, test.dialect, changes.String())

			got := make(map[string]string)
			for declared := range test.want {
				var read string
				c.Assert(columns[declared], qt.Not(qt.Equals), "", qt.Commentf("%s is not in the table", declared))
				c.Assert(conn.QueryRowContext(c.Context(), fmt.Sprintf(test.typeQuery, columns[declared])).Scan(&read), qt.IsNil,
					qt.Commentf("%s", declared))
				got[declared] = read
			}
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestLiquibaseDefaultImport_ServerEvaluatesAFunction inserts two rows and reads
// the default back. Written as text, now() is evaluated once, when the table is
// created, and both rows take that moment.
func TestLiquibaseDefaultImport_ServerEvaluatesAFunction(t *testing.T) {
	c := qt.New(t)
	conn := connectForLiquibaseTypes(c, dbtarget.PostgreSQL, dropTableIfExists, "lq_defaults")

	importLiquibaseChanges(c, conn, "postgres", `<createTable tableName="lq_defaults">
      <column name="k" type="int"><constraints primaryKey="true"/></column>
      <column name="at" type="datetime" defaultValueDate="now()"/>
      <column name="fixed" type="date" defaultValueDate="2024-01-02"/>
      <column name="n" type="bigint" defaultValueNumeric="abs(-7)"/>
    </createTable>`)

	for _, key := range []int{1, 2} {
		_, err := conn.ExecContext(c.Context(), fmt.Sprintf("INSERT INTO lq_defaults (k) VALUES (%d)", key))
		c.Assert(err, qt.IsNil)
	}
	var moments, fixed, sum int
	c.Assert(conn.QueryRowContext(c.Context(),
		"SELECT count(DISTINCT at), count(*) FILTER (WHERE fixed = DATE '2024-01-02'), sum(n) FROM lq_defaults",
	).Scan(&moments, &fixed, &sum), qt.IsNil)
	c.Assert(moments, qt.Equals, 2)
	c.Assert(fixed, qt.Equals, 2)
	c.Assert(sum, qt.Equals, 14)
}

// TestLiquibaseDateDefaultImport_OracleReadsTheLiteral covers the engine that
// reads bare text through a session format: DEFAULT '2024-01-02' answers
// ORA-01861 there.
func TestLiquibaseDateDefaultImport_OracleReadsTheLiteral(t *testing.T) {
	c := qt.New(t)
	conn := connectForLiquibaseTypes(c, dbtarget.Oracle, dropOracleTable, "lq_defaults")

	importLiquibaseChanges(c, conn, "oracle", `<createTable tableName="lq_defaults">
      <column name="k" type="int"><constraints primaryKey="true"/></column>
      <column name="d" type="date" defaultValueDate="2024-01-02"/>
      <column name="t" type="datetime" defaultValueDate="2024-01-02T03:04:05"/>
    </createTable>`)

	_, err := conn.ExecContext(c.Context(), "INSERT INTO lq_defaults (k) VALUES (1)")
	c.Assert(err, qt.IsNil)
	var date, moment string
	c.Assert(conn.QueryRowContext(c.Context(),
		"SELECT TO_CHAR(d, 'YYYY-MM-DD'), TO_CHAR(t, 'YYYY-MM-DD HH24:MI:SS') FROM lq_defaults").Scan(&date, &moment), qt.IsNil)
	c.Assert(date, qt.Equals, "2024-01-02")
	c.Assert(moment, qt.Equals, "2024-01-02 03:04:05")
}

// TestLiquibaseDefaultImport_ServerStoresTheValue inserts a row that names no
// value and reads each default back. The statement Ptah writes may be accepted and
// still hold another value: without the quotes the text of a changelog has around
// it, without the blanks at its ends, or under the session's zone.
func TestLiquibaseDefaultImport_ServerStoresTheValue(t *testing.T) {
	// The columns every engine below reads the same way.
	const shared = `<column name="quoted" type="varchar(20)" defaultValue="'a\b'"/>
      <column name="blanks" type="varchar(20)" defaultValue=" a "/>
      <column name="n" type="int" defaultValueNumeric="0x1F"/>
      <column name="big" type="decimal(12,1)" defaultValueNumeric="1_000_000"/>
      <column name="flag" type="smallint" defaultValueBoolean="true"/>`
	tests := []struct {
		name    string
		engine  dbtarget.Engine
		dialect string
		drop    string
		columns string
		// read are the expressions read back as text, after quoted and blanks.
		read string
		want []string
	}{
		{
			name: "postgres", engine: dbtarget.PostgreSQL, dialect: "postgres", drop: dropTableIfExists,
			columns: `<column name="at" type="timestamptz" defaultValueDate="2024-01-02T03:04+02:00"/>
				<column name="one_bit" type="bit" defaultValueBoolean="true"/>`,
			read: `n::text, floor(big)::text, flag::text, to_char(at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI'), one_bit::text`,
			want: []string{"31", "1000000", "1", "2024-01-02 01:04", "1"},
		},
		{
			name: "cockroachdb", engine: dbtarget.CockroachDB, dialect: "cockroachdb", drop: dropTableIfExists,
			columns: `<column name="at" type="timestamptz" defaultValueDate="2024-01-02T03:04:05Z"/>`,
			read:    `n::text, floor(big)::int::text, flag::text, to_char(at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI')`,
			want:    []string{"31", "1000000", "1", "2024-01-02 03:04"},
		},
		{
			name: "mysql", engine: dbtarget.MySQL, dialect: "mysql", drop: dropTableIfExists,
			columns: `<column name="flag1" type="tinyint(1)" defaultValueBoolean="false"/>
				<column name="at" type="datetime" defaultValueDate="2024-01-02T03:04"/>`,
			read: `CAST(n AS CHAR), CAST(FLOOR(big) AS CHAR), CAST(flag AS CHAR), CAST(flag1 AS CHAR), DATE_FORMAT(at, '%Y-%m-%d %H:%i')`,
			want: []string{"31", "1000000", "1", "0", "2024-01-02 03:04"},
		},
		{
			name: "mariadb", engine: dbtarget.MariaDB, dialect: "mariadb", drop: dropTableIfExists,
			columns: `<column name="u" type="uuid" defaultValue="d290f1ee-6c54-4b01-90e6-d701748f0851"/>
				<column name="made" type="uuid" defaultValue="uuid()"/>`,
			read: `CAST(n AS CHAR), CAST(FLOOR(big) AS CHAR), CAST(flag AS CHAR), CAST(u AS CHAR), CAST(LENGTH(CAST(made AS CHAR)) AS CHAR)`,
			want: []string{"31", "1000000", "1", "d290f1ee-6c54-4b01-90e6-d701748f0851", "36"},
		},
		{
			name: "sqlserver", engine: dbtarget.SQLServer, dialect: "sqlserver", drop: dropTableIfExists,
			columns: `<column name="flag1" type="tinyint(1)" defaultValueBoolean="true"/>
				<column name="at" type="timestamp with time zone" defaultValueDate="2024-01-02T03:04+02:00"/>`,
			read: `CAST(n AS varchar(20)), CAST(CAST(big AS int) AS varchar(20)), CAST(flag AS varchar(20)), CAST(flag1 AS varchar(20)),
				CONVERT(varchar(16), SWITCHOFFSET(at, '+00:00'), 120)`,
			want: []string{"31", "1000000", "1", "1", "2024-01-02 01:04"},
		},
		{
			name: "oracle", engine: dbtarget.Oracle, dialect: "oracle", drop: dropOracleTable,
			columns: `<column name="wide" type="bigint unsigned" defaultValueNumeric="18446744073709551615"/>
				<column name="at" type="timestamp with time zone" defaultValueDate="2024-01-02T03:04+02:00"/>
				<column name="made" type="timestamp" defaultValue="SYSTIMESTAMP"/>`,
			read: `TO_CHAR(n), TO_CHAR(big), TO_CHAR(flag), TO_CHAR(wide), TO_CHAR(SYS_EXTRACT_UTC(at), 'YYYY-MM-DD HH24:MI'),
				CASE WHEN made > DATE '2024-01-02' THEN 'now' END`,
			want: []string{"31", "1000000", "1", "18446744073709551615", "2024-01-02 01:04", "now"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			conn := connectForLiquibaseTypes(c, test.engine, test.drop, "lq_defaults")

			importLiquibaseChanges(c, conn, test.dialect, `<createTable tableName="lq_defaults">
      <column name="k" type="int"><constraints primaryKey="true"/></column>`+shared+test.columns+`</createTable>`)

			_, err := conn.ExecContext(c.Context(), "INSERT INTO lq_defaults (k) VALUES (1)")
			c.Assert(err, qt.IsNil)
			got := make([]string, 2+len(test.want))
			targets := make([]any, len(got))
			for i := range got {
				targets[i] = &got[i]
			}
			c.Assert(conn.QueryRowContext(c.Context(), "SELECT quoted, blanks, "+test.read+" FROM lq_defaults").Scan(targets...), qt.IsNil)
			c.Assert(got, qt.DeepEquals, slices.Concat([]string{`'a\b'`, " a "}, test.want))
		})
	}
}

// TestLiquibaseDefaultImport_ServerChangesTheTime updates a row whose changelog
// gives the column a time that follows each change. In parentheses the server
// refuses the clause.
func TestLiquibaseDefaultImport_ServerChangesTheTime(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "mysql", engine: dbtarget.MySQL},
		{name: "mariadb", engine: dbtarget.MariaDB},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			conn := connectForLiquibaseTypes(c, test.engine, dropTableIfExists, "lq_defaults")

			importLiquibaseChanges(c, conn, test.name, `<createTable tableName="lq_defaults">
      <column name="k" type="int"><constraints primaryKey="true"/></column>
      <column name="n" type="int"/>
      <column name="changed" type="datetime" defaultValueDate="CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP"/>
      <column name="exact" type="timestamp(3)" defaultValueComputed="CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3)"/>
    </createTable>`)

			_, err := conn.ExecContext(c.Context(),
				"INSERT INTO lq_defaults (k, n, changed, exact) VALUES (1, 1, '2001-01-01', '2001-01-01')")
			c.Assert(err, qt.IsNil)
			_, err = conn.ExecContext(c.Context(), "UPDATE lq_defaults SET n = 2")
			c.Assert(err, qt.IsNil)
			var followed int
			c.Assert(conn.QueryRowContext(c.Context(),
				"SELECT count(*) FROM lq_defaults WHERE changed > '2001-01-01' AND exact > '2001-01-01'").Scan(&followed), qt.IsNil)
			c.Assert(followed, qt.Equals, 1)
		})
	}
}

// TestLiquibaseRenameTableImport_KeepsTheDatabase renames a table of a database
// the session does not use. A bare new name moves the table into the session's
// database on both servers.
func TestLiquibaseRenameTableImport_KeepsTheDatabase(t *testing.T) {
	for _, test := range []struct {
		name    string
		engine  dbtarget.Engine
		dialect string
	}{
		{name: "mysql", engine: dbtarget.MySQLAdmin, dialect: "mysql"},
		{name: "mariadb", engine: dbtarget.MariaDBAdmin, dialect: "mariadb"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			adminURL := dbtarget.URL(c, test.engine)
			admin, err := dbschema.ConnectToDatabase(c.Context(), adminURL)
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() { dbschema.CloseAndWarn(admin) })
			dropDatabases := func() {
				for _, database := range []string{"lq_rename_session", "lq_rename_other"} {
					_, err := admin.ExecContext(context.Background(), "DROP DATABASE IF EXISTS "+database)
					c.Assert(err, qt.IsNil)
				}
			}
			dropDatabases()
			c.Cleanup(dropDatabases)
			for _, statement := range []string{
				"CREATE DATABASE lq_rename_session",
				"CREATE DATABASE lq_rename_other",
				"CREATE TABLE lq_rename_other.lq_old (k int PRIMARY KEY)",
			} {
				_, err := admin.ExecContext(c.Context(), statement)
				c.Assert(err, qt.IsNil)
			}
			conn, err := dbschema.ConnectToDatabase(c.Context(), adminURL[:strings.LastIndex(adminURL, "/")+1]+"lq_rename_session")
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
			databaseOf := func(table string) (database string) {
				c.Assert(conn.QueryRowContext(c.Context(),
					"SELECT table_schema FROM information_schema.tables WHERE table_name = '"+table+"'").Scan(&database), qt.IsNil)
				return database
			}

			migrations := importLiquibaseChanges(c, conn, test.dialect,
				`<renameTable schemaName="lq_rename_other" oldTableName="lq_old" newTableName="lq_new"/>`)
			c.Assert(databaseOf("lq_new"), qt.Equals, "lq_rename_other")

			c.Assert(migrations.MigrateDownTo(c.Context(), 0), qt.IsNil)
			c.Assert(databaseOf("lq_old"), qt.Equals, "lq_rename_other")
		})
	}
}
