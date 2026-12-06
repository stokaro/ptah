package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/sqlschema"
)

// TestRead_SchemaAttributes_HappyPath reads the default character set and
// collation a MySQL-family CREATE SCHEMA or CREATE DATABASE states into the
// schema it declares. Each spelling was measured on MySQL 26.10 and MariaDB
// 12.3, which both accept it. The first row is what `schema inspect --format
// sql` writes for a whole server; without the option read, the reader refuses
// it with `unsupported SQL statement: DEFAULT`.
func TestRead_SchemaAttributes_HappyPath(t *testing.T) {
	rows := []struct {
		name    string
		dialect string
		sql     string
		want    schemamodel.Schema
	}{
		{
			name: "as inspect writes it", dialect: platform.MySQL,
			sql:  "CREATE SCHEMA IF NOT EXISTS `app` DEFAULT CHARACTER SET latin1 COLLATE latin1_swedish_ci;\n",
			want: schemamodel.Schema{Name: "app", Charset: "latin1", Collate: "latin1_swedish_ci"},
		},
		{
			name: "mariadb, as inspect writes it", dialect: platform.MariaDB,
			sql:  "CREATE SCHEMA IF NOT EXISTS `app` DEFAULT CHARACTER SET latin1 COLLATE latin1_swedish_ci;\n",
			want: schemamodel.Schema{Name: "app", Charset: "latin1", Collate: "latin1_swedish_ci"},
		},
		{
			name: "CREATE DATABASE with an equals sign", dialect: platform.MySQL,
			sql:  "CREATE DATABASE app CHARACTER SET = utf8mb4;\n",
			want: schemamodel.Schema{Name: "app", Charset: "utf8mb4"},
		},
		{
			name: "CHARSET", dialect: platform.MariaDB,
			sql:  "CREATE DATABASE app DEFAULT CHARSET=latin1;\n",
			want: schemamodel.Schema{Name: "app", Charset: "latin1"},
		},
		{
			name: "a collation alone", dialect: platform.MySQL,
			sql:  "CREATE DATABASE app COLLATE latin1_bin;\n",
			want: schemamodel.Schema{Name: "app", Collate: "latin1_bin"},
		},
		{
			name: "the collation first", dialect: platform.MySQL,
			sql:  "CREATE SCHEMA app DEFAULT COLLATE = utf8mb4_bin DEFAULT CHARACTER SET utf8mb4;\n",
			want: schemamodel.Schema{Name: "app", Charset: "utf8mb4", Collate: "utf8mb4_bin"},
		},
		{
			name: "quoted names", dialect: platform.MySQL,
			sql:  "CREATE DATABASE app CHARACTER SET 'latin1' COLLATE \"latin1_bin\";\n",
			want: schemamodel.Schema{Name: "app", Charset: "latin1", Collate: "latin1_bin"},
		},
		{
			name: "backquoted names", dialect: platform.MariaDB,
			sql:  "CREATE DATABASE app CHARACTER SET `latin1` COLLATE `latin1_bin`;\n",
			want: schemamodel.Schema{Name: "app", Charset: "latin1", Collate: "latin1_bin"},
		},
		{
			name: "one character set written twice", dialect: platform.MySQL,
			sql:  "CREATE DATABASE app CHARACTER SET latin1 CHARSET LATIN1;\n",
			want: schemamodel.Schema{Name: "app", Charset: "LATIN1"},
		},
		{
			name: "one collation written twice", dialect: platform.MariaDB,
			sql:  "CREATE DATABASE app COLLATE latin1_bin COLLATE LATIN1_BIN;\n",
			want: schemamodel.Schema{Name: "app", Collate: "LATIN1_BIN"},
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(row.sql), row.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(database.Schemas, qt.DeepEquals, []schemamodel.Schema{row.want})
		})
	}
}

// TestRead_SchemaAttributes_FailurePath refuses what the model cannot hold.
// Measured on MySQL 26.10 and MariaDB 12.3: both refuse two character sets
// (Error 1302) and a comma between options (Error 1064). MariaDB refuses two
// collations (Error 1302), where MySQL keeps the last and drops the first,
// which the reader would repeat without saying so. MariaDB's COMMENT and
// MySQL's ENCRYPTION are each accepted by one server, and the model holds
// neither. On PostgreSQL, whose schema carries no character set, the words
// after the name stay a statement of their own.
func TestRead_SchemaAttributes_FailurePath(t *testing.T) {
	rows := []struct {
		name    string
		dialect string
		sql     string
		want    string
	}{
		{
			name: "two character sets", dialect: platform.MySQL,
			sql:  "CREATE DATABASE app CHARACTER SET latin1 CHARACTER SET utf8mb4;\n",
			want: `line 1, column 42: CREATE DATABASE states CHARACTER SET twice, as latin1 and utf8mb4, and the schema has one`,
		},
		{
			name: "two collations", dialect: platform.MySQL,
			sql:  "CREATE SCHEMA app COLLATE latin1_bin COLLATE latin1_swedish_ci;\n",
			want: `line 1, column 38: CREATE SCHEMA states COLLATE twice, as latin1_bin and latin1_swedish_ci, and the schema has one`,
		},
		{
			name: "a comment", dialect: platform.MariaDB,
			sql:  "CREATE DATABASE app COMMENT 'x';\n",
			want: `line 1, column 21: unsupported CREATE DATABASE option: COMMENT`,
		},
		{
			name: "encryption", dialect: platform.MySQL,
			sql:  "CREATE DATABASE app DEFAULT ENCRYPTION 'N';\n",
			want: `line 1, column 29: unsupported CREATE DATABASE option: ENCRYPTION`,
		},
		{
			name: "a comma between options", dialect: platform.MySQL,
			sql:  "CREATE DATABASE app CHARACTER SET latin1, COLLATE latin1_bin;\n",
			want: `line 1, column 41: unsupported CREATE DATABASE option: ,`,
		},
		{
			name: "DEFAULT alone", dialect: platform.MariaDB,
			sql:  "CREATE DATABASE app DEFAULT;\n",
			want: `line 1, column 28: expected CHARACTER SET or COLLATE after DEFAULT in CREATE DATABASE`,
		},
		{
			name: "no name after the option", dialect: platform.MySQL,
			sql:  "CREATE DATABASE app CHARACTER SET;\n",
			want: `line 1, column 34: expected a name after CHARACTER SET in CREATE DATABASE, got ;`,
		},
		{
			name: "postgresql", dialect: platform.Postgres,
			sql:  "CREATE SCHEMA app DEFAULT CHARACTER SET latin1;\n",
			want: `line 1, column 19: unsupported SQL statement: DEFAULT`,
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(row.sql), row.dialect)

			c.Assert(err, qt.ErrorMatches, row.want)
			c.Assert(database.Schemas, qt.HasLen, 0)
		})
	}
}
