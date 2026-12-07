package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/sqlschema"
)

// TestRead_MySQLDumpCreateDatabase_HappyPath reads the defaults a dump writes
// inside the executable comments of its CREATE DATABASE. The first two rows
// are the lines `mysqldump --databases` writes on MySQL 26.10 and
// `mariadb-dump --databases` on MariaDB 12.3 for a latin1 database. MySQL's
// ENCRYPTION comment is gated after 50700, so it is stepped over as any such
// comment is: the server's version decides whether it runs. With the comments
// stepped over, the database lost its character set and collation.
func TestRead_MySQLDumpCreateDatabase_HappyPath(t *testing.T) {
	rows := []struct {
		name    string
		dialect string
		sql     string
		want    schemamodel.Schema
	}{
		{
			name: "mysqldump", dialect: platform.MySQL,
			sql: "CREATE DATABASE /*!32312 IF NOT EXISTS*/ `dv` /*!40100 DEFAULT CHARACTER SET latin1 */ " +
				"/*!80016 DEFAULT ENCRYPTION='N' */;\n",
			want: schemamodel.Schema{Name: "dv", Charset: "latin1"},
		},
		{
			name: "mariadb-dump", dialect: platform.MariaDB,
			sql:  "CREATE DATABASE /*!32312 IF NOT EXISTS*/ `dv` /*!40100 DEFAULT CHARACTER SET latin1 COLLATE latin1_swedish_ci */;\n",
			want: schemamodel.Schema{Name: "dv", Charset: "latin1", Collate: "latin1_swedish_ci"},
		},
		{
			name: "a comment MariaDB does not run", dialect: platform.MariaDB,
			sql:  "CREATE DATABASE `dv` /*!40100 DEFAULT CHARACTER SET latin1 */ /*!80016 DEFAULT ENCRYPTION='N' */;\n",
			want: schemamodel.Schema{Name: "dv", Charset: "latin1"},
		},
		{
			name: "CREATE SCHEMA", dialect: platform.MySQL,
			sql:  "CREATE SCHEMA `dv` /*!40100 COLLATE latin1_bin */;\n",
			want: schemamodel.Schema{Name: "dv", Collate: "latin1_bin"},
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

// TestRead_MySQLDumpCreateDatabase_FailurePath refuses two character sets
// stated in two executable comments the server runs, as both servers refuse
// them with Error 1302 (MySQL 26.10 and MariaDB 12.3). The refusal shows that
// what the comments hold reaches the reader of the options.
func TestRead_MySQLDumpCreateDatabase_FailurePath(t *testing.T) {
	rows := []struct {
		name    string
		dialect string
	}{
		{name: "mysql", dialect: platform.MySQL},
		{name: "mariadb", dialect: platform.MariaDB},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			sql := "CREATE DATABASE `dv` /*!40100 DEFAULT CHARACTER SET latin1 */ /*!40100 DEFAULT CHARACTER SET utf8mb4 */;\n"

			database, _, err := sqlschema.Read([]byte(sql), row.dialect)

			c.Assert(err, qt.ErrorMatches, `line 1, column 72: CREATE DATABASE states CHARACTER SET twice, as latin1 and utf8mb4, and the schema has one`)
			c.Assert(database.Schemas, qt.HasLen, 0)
		})
	}
}
