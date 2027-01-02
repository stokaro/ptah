package mysql_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/migratorext"
	"ptah.run/internal/migratorext/mysql"
)

// The first statement ran in a session that is gone, and the second is to run
// in a new one.
func TestSessionReads_UnrestorableRead(t *testing.T) {
	for _, test := range []struct {
		name, first, next string
		want              int
	}{
		{"remember generated key", "SET @pid=LAST_INSERT_ID()", "INSERT INTO children SELECT @pid", 0},
		{"read committed key", "INSERT INTO parent VALUES (NULL)", "INSERT INTO children SELECT LAST_INSERT_ID()", 1},
		{"status from old session", "UPDATE t SET v=1", "INSERT INTO audit SELECT ROW_COUNT()", 1},
		{"result size", "INSERT INTO t VALUES (1)", "INSERT INTO audit SELECT FOUND_ROWS()", 1},
		{"computed variable", "SET @pid = RAND()", "INSERT INTO children SELECT @pid", 0},
		{"insert writes a variable", "INSERT INTO parent(id) VALUES (@pid := 42)", "INSERT INTO child VALUES (@pid)", 0},
		{"quoted variable", "UPDATE t SET id=(@`parent.key`:=42)", "INSERT INTO child VALUES (@`parent.key`)", 0},
		{"variable comparison", "UPDATE t SET active=(@pid=42)", "INSERT INTO log VALUES (1)", -1},
		{"select into variable", "SELECT id INTO @pid FROM parent", "INSERT INTO child VALUES (@pid)", 0},
		{"system read in insert", "INSERT INTO flags SELECT @@SESSION.sql_mode", "INSERT INTO log VALUES (1)", -1},
		{"assignment in literal", "INSERT INTO notes VALUES ('@pid := 42')", "INSERT INTO log VALUES (1)", -1},
		{"literal variable", "SET @pid=7", "INSERT INTO children SELECT @pid", -1},
		{"system variable", "SET @m=@@SESSION.sql_mode", "SET SESSION sql_mode=@m", -1},
		{"sql mode", "SET SESSION sql_mode='STRICT_ALL_TABLES'", "INSERT INTO audit VALUES ('LAST_INSERT_ID()')", -1},
		{"names", "SET NAMES utf8mb4", "UPDATE users SET name='x'", -1},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			for _, services := range []migratorext.Services{mysql.MySQL(), mysql.MariaDB()} {
				c.Assert(services.SessionReads.UnrestorableRead([]string{test.first, test.next}, 1), qt.Equals, test.want, qt.Commentf("%s", services.Dialects))
			}
		})
	}
}

func TestSessionReads_UnrestorableReadAfterAnOverwrittenVariable(t *testing.T) {
	c := qt.New(t)
	statements := []string{
		"SET @pid=1",
		"INSERT INTO parent(id) VALUES (@pid := 42)",
		"INSERT INTO child(parent_id) VALUES (@pid)",
	}
	for _, services := range []migratorext.Services{mysql.MySQL(), mysql.MariaDB()} {
		c.Assert(services.SessionReads.UnrestorableRead(statements, 2), qt.Equals, 1, qt.Commentf("%s", services.Dialects))
	}
}
