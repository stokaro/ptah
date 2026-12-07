//go:build integration

package dbschema_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/schemadiff"
)

// TestPostgresLiveCommentOnInlineConstraint reads a file that comments a
// primary key, a column's CHECK, UNIQUE and foreign key under the names the
// server gives them, creates what it read, and asks the server which comment
// each constraint holds. A comparison with the same file then plans no
// constraint and no comment change: the constraints the reader moved onto the
// table pair with the ones the server built.
func TestPostgresLiveCommentOnInlineConstraint(t *testing.T) {
	dbURL := dbtarget.URL(t, dbtarget.PostgreSQL)
	c := qt.New(t)
	ctx := t.Context()

	conn, err := dbschema.ConnectToDatabase(ctx, dbURL)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)

	schemaName := fmt.Sprintf("ptah_concmt_%d", time.Now().UnixNano())
	defer func() {
		_, _ = conn.ExecContext(context.Background(), `DROP SCHEMA IF EXISTS "`+schemaName+`" CASCADE`)
	}()
	file := strings.ReplaceAll("CREATE SCHEMA app;\n"+
		"CREATE TABLE app.users (id int PRIMARY KEY, n int CHECK (n > 0), e text UNIQUE);\n"+
		"CREATE TABLE app.orders (id int, user_id int REFERENCES app.users (id));\n"+
		"COMMENT ON CONSTRAINT users_pkey ON app.users IS 'k';\n"+
		"COMMENT ON CONSTRAINT users_n_check ON app.users IS 'c';\n"+
		"COMMENT ON CONSTRAINT users_e_key ON app.users IS 'u';\n"+
		"COMMENT ON CONSTRAINT orders_user_id_fkey ON app.orders IS 'f';\n", "app", schemaName)
	declared, _, err := sqlschema.ReadWith(ctx, []byte(file), platform.Postgres, nil, sqlschema.Options{Owners: builtintest.Runtime().SQL()})
	c.Assert(err, qt.IsNil)

	statements, err := builtin.GetOrderedCreateStatements(&declared, platform.Postgres)
	c.Assert(err, qt.IsNil)
	for _, statement := range statements {
		_, execErr := conn.ExecContext(ctx, statement)
		c.Assert(execErr, qt.IsNil, qt.Commentf("statement:\n%s", statement))
	}

	rows, err := conn.QueryContext(ctx, `SELECT conname, COALESCE(obj_description(oid, 'pg_constraint'), '') FROM pg_constraint
		WHERE connamespace = $1::regnamespace AND contype <> 'n' ORDER BY 1`, schemaName)
	c.Assert(err, qt.IsNil)
	defer rows.Close()
	stored := make(map[string]string)
	for rows.Next() {
		var name, comment string
		c.Assert(rows.Scan(&name, &comment), qt.IsNil)
		stored[name] = comment
	}
	c.Assert(rows.Err(), qt.IsNil)
	c.Assert(stored, qt.DeepEquals, map[string]string{"orders_user_id_fkey": "f", "users_e_key": "u", "users_n_check": "c", "users_pkey": "k"})

	current, err := dbschema.ReadSchemaWithSchemasContext(ctx, conn, []string{schemaName})
	c.Assert(err, qt.IsNil)
	diff, err := schemadiff.CompareWithDatabase(ctx, conn, &declared, current, nil, builtintest.Runtime())
	c.Assert(err, qt.IsNil)
	c.Assert(diff.ConstraintsAdded, qt.HasLen, 0)
	c.Assert(diff.ConstraintsRemoved, qt.HasLen, 0)
	c.Assert(diff.ConstraintCommentsChanged, qt.HasLen, 0)
}
