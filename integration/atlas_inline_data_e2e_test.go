//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	_ "github.com/jackc/pgx/v5/stdlib" // register pgx for database/sql

	"ptah.run/internal/dbtarget"
)

func TestPostgresSchemaInlineDataE2E(t *testing.T) {
	raw := dbtarget.URL(t, dbtarget.PostgreSQL)
	c := qt.New(t)
	admin, err := sql.Open("pgx", raw)
	c.Assert(err, qt.IsNil)
	defer admin.Close()
	name := fmt.Sprintf("ptah_inline_%d", time.Now().UnixNano())
	createE2EDatabase(c, t.Context(), admin, name)
	defer dropE2EDatabase(c, context.Background(), admin, name)
	scoped := replaceDatabaseName(c, raw, name)
	conn, err := sql.Open("pgx", scoped)
	c.Assert(err, qt.IsNil)
	defer conn.Close()
	t.Chdir(t.TempDir())
	t.Setenv("DATA_TARGET_URL", scoped)
	t.Setenv("DATA_DEV_URL", raw)
	c.Assert(os.WriteFile("atlas.hcl", []byte(`env "ci" {
 url=getenv("DATA_TARGET_URL")
 dev=getenv("DATA_DEV_URL")
 src="file://schema.sql"
 data {
 mode=SYNC
 max_rows=5
 include=["public.countries"]
 }
 }`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("schema.sql", []byte("CREATE TABLE countries(id int primary key,code text); INSERT INTO countries VALUES (1,'US');"), 0o600), qt.IsNil)
	for range 2 {
		out, err := runCompatVerb("schema", "apply", "--env", "ci", "--auto-approve")
		c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
		var got string
		c.Assert(conn.QueryRowContext(t.Context(), "SELECT string_agg(code,'/' ORDER BY id) FROM countries").Scan(&got), qt.IsNil)
		c.Assert(got, qt.Equals, "US")
		_, err = conn.ExecContext(t.Context(), "UPDATE countries SET code='CA'; INSERT INTO countries VALUES (2,'IL');")
		c.Assert(err, qt.IsNil)
	}
}
