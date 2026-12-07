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
	"ptah.run/internal/builtintest"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/schemadiff"
)

// TestPostgresLiveSearchPathOfSeveralSchemas runs a file that sets a search
// path of two schemas on the server, as psql runs it, and compares what the
// server built with what the reader reads from the same file. The server
// decides which schema each name of one part is created in and which table
// each key references, so a reader that put a table or a key's table in
// another schema reports a table or a constraint to add and one to remove.
func TestPostgresLiveSearchPathOfSeveralSchemas(t *testing.T) {
	dbURL := dbtarget.URL(t, dbtarget.PostgreSQL)
	c := qt.New(t)
	ctx := t.Context()

	conn, err := dbschema.ConnectToDatabase(ctx, dbURL)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)

	suffix := time.Now().UnixNano()
	first, second := fmt.Sprintf("ptah_spa_%d", suffix), fmt.Sprintf("ptah_spb_%d", suffix)
	defer func() {
		_, _ = conn.ExecContext(context.Background(), `DROP SCHEMA IF EXISTS "`+first+`", "`+second+`" CASCADE`)
	}()
	file := strings.NewReplacer("sa", first, "sb", second).Replace("CREATE SCHEMA sb;\n" +
		"CREATE TABLE sb.users (id int PRIMARY KEY);\n" +
		"CREATE SCHEMA sa;\n" +
		"SET search_path TO sa, sb;\n" +
		"CREATE TABLE orders (id int PRIMARY KEY, user_id int REFERENCES users (id));\n" +
		"CREATE TABLE users (id int PRIMARY KEY);\n" +
		"CREATE TABLE items (id int PRIMARY KEY, user_id int REFERENCES users (id), order_id int REFERENCES orders (id));\n" +
		"CREATE SEQUENCE ticket;\n" +
		"CREATE TABLE tickets (id bigint PRIMARY KEY DEFAULT nextval('ticket'));\n")
	declared, _, err := sqlschema.ReadWith(ctx, []byte(file), platform.Postgres, nil, sqlschema.Options{Owners: builtintest.Runtime().SQL()})
	c.Assert(err, qt.IsNil)

	_, err = conn.ExecContext(ctx, file+"RESET search_path;\n")
	c.Assert(err, qt.IsNil)

	current, err := dbschema.ReadSchemaWithSchemasContext(ctx, conn, []string{first, second})
	c.Assert(err, qt.IsNil)
	diff, err := schemadiff.CompareWithDatabase(ctx, conn, &declared, current, nil, builtintest.Runtime())
	c.Assert(err, qt.IsNil)
	c.Assert(diff.TablesAdded, qt.HasLen, 0)
	c.Assert(diff.TablesRemoved, qt.HasLen, 0)
	c.Assert(diff.ConstraintsAdded, qt.HasLen, 0)
	c.Assert(diff.ConstraintsRemoved, qt.HasLen, 0)
	c.Assert(diff.SequencesAdded, qt.HasLen, 0)
	c.Assert(diff.SequencesRemoved, qt.HasLen, 0)
	c.Assert(diff.HasChanges(), qt.IsFalse, qt.Commentf("%+v", diff))
}
