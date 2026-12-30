// Package locktest runs PostgreSQL wire checks shared by schema and migration lock tests.
package locktest

import (
	"context"
	"net/url"

	qt "github.com/frankban/quicktest"
	"github.com/jackc/pgx/v5"

	"ptah.run/internal/atlasurl"
)

// CockroachURL rewrites a wire address to the scheme that names the
// product, and asserts that the rewrite did name it.
func CockroachURL(c *qt.C, wireURL string) string {
	c.Helper()

	parsed, err := url.Parse(wireURL)
	c.Assert(err, qt.IsNil)
	parsed.Scheme = "cockroachdb"
	aliasURL := parsed.String()

	urlDialect, err := atlasurl.DialectFromURL(aliasURL)
	c.Assert(err, qt.IsNil)
	c.Assert(urlDialect, qt.Equals, "cockroachdb")
	return aliasURL
}

// Exec runs one statement through a driver of its own, so the setup and
// the read-back never pass through the reader the command used.
func Exec(c *qt.C, ctx context.Context, dsn, statement string) {
	c.Helper()

	conn, err := pgx.Connect(ctx, dsn)
	c.Assert(err, qt.IsNil)
	defer func() { _ = conn.Close(ctx) }()

	_, err = conn.Exec(ctx, statement)
	c.Assert(err, qt.IsNil)
}

// Tables lists what the target database holds, sorted, so an empty answer
// and a one-table answer are both assertable values.
func Tables(c *qt.C, ctx context.Context, dsn string) []string {
	c.Helper()

	conn, err := pgx.Connect(ctx, dsn)
	c.Assert(err, qt.IsNil)
	defer func() { _ = conn.Close(ctx) }()

	rows, err := conn.Query(ctx,
		`SELECT table_name FROM information_schema.tables `+
			`WHERE table_schema = 'public' ORDER BY table_name`)
	c.Assert(err, qt.IsNil)
	defer rows.Close()

	names := make([]string, 0)
	for rows.Next() {
		var name string
		c.Assert(rows.Scan(&name), qt.IsNil)
		names = append(names, name)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return names
}
