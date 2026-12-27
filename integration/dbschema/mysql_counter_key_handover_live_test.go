//go:build integration

package dbschema_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/sqlschema"
)

func TestMySQLFamilyCounterPrimaryKeyHandoversApplyInBothDirections(t *testing.T) {
	for _, target := range []dbtarget.Engine{dbtarget.MySQLAdmin, dbtarget.MariaDBAdmin} {
		t.Run(target.String(), func(t *testing.T) {
			c := qt.New(t)
			name, server := scratchServerDatabase(c, dbtarget.URL(c, target))
			url, err := atlasurl.WithDatabaseName(server, name)
			c.Assert(err, qt.IsNil)
			conn, err := dbschema.ConnectToDatabase(c.Context(), url)
			c.Assert(err, qt.IsNil)
			defer dbschema.CloseAndWarn(conn)

			const counterKey = `CREATE TABLE t(id int NOT NULL AUTO_INCREMENT PRIMARY KEY, code varchar(20) NOT NULL);`
			const codeKey = `CREATE TABLE t(id int NOT NULL, code varchar(20) NOT NULL, PRIMARY KEY (code));`
			_, err = conn.ExecContext(c.Context(), counterKey)
			c.Assert(err, qt.IsNil)
			_, err = conn.ExecContext(c.Context(), `INSERT INTO t(code) VALUES ('preserved')`)
			c.Assert(err, qt.IsNil)

			for _, source := range []string{codeKey, counterKey} {
				desired, _, err := sqlschema.ReadWith(c.Context(), []byte(source), conn.Info().Dialect, nil, sqlschema.Options{Owners: builtintest.Runtime().SQL()})
				c.Assert(err, qt.IsNil)
				statements := planDocumentAgainstLive(c, conn, &desired, name)
				c.Assert(statements, qt.HasLen, 1)
				c.Assert(strings.Count(statements[0], "DROP PRIMARY KEY"), qt.Equals, 1)
				_, err = conn.ExecContext(c.Context(), statements[0])
				c.Assert(err, qt.IsNil, qt.Commentf("statement:\n%s", statements[0]))
				c.Assert(planDocumentAgainstLive(c, conn, &desired, name), qt.HasLen, 0)
			}
			var code string
			err = conn.QueryRowContext(c.Context(), `SELECT code FROM t WHERE id = 1`).Scan(&code)
			c.Assert(err, qt.IsNil)
			c.Assert(code, qt.Equals, "preserved")
		})
	}
}
