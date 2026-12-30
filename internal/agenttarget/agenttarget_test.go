package agenttarget_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/agentpolicy"
	"ptah.run/internal/agenttarget"
)

// TestDefaultName names a target after the database its URL selects. A
// MySQL-family URL is read by the parser the connection uses: in a +unix URL
// the path is the socket, and read from the path the target would be named
// run/mysqld/mysqld.sock.
func TestDefaultName(t *testing.T) {
	tests := []struct {
		name string
		url  string
		want string
	}{
		{name: "PostgreSQL", url: "postgres://app@db.internal/shop", want: "shop"},
		{name: "MySQL URL form", url: "mysql://app@db.internal:3306/shop", want: "shop"},
		{name: "MySQL driver form", url: "mariadb://app:secret@tcp(db.internal:3306)/shop", want: "shop"},
		{name: "socket URL", url: "mysql+unix://app:secret@/run/mysqld/mysqld.sock?database=shop", want: "shop"},
		{name: "socket URL naming no database", url: "maria+unix://app@/run/mysqld/mysqld.sock", want: "database"},
		{name: "PostgreSQL URL naming no database", url: "postgres://app@db.internal", want: "database"},
		{name: "a URL that cannot be read", url: "postgres://app@db.internal:notaport/shop", want: "database"},
		// net/url reads host app, port 12345 and a path that is the rest of the
		// password, and the name is read from what the display shows instead.
		{name: "a / in a password", url: "postgres://app:12345/Xk9Lm@db.internal/shop", want: "shop"},
		{name: "a / in a MySQL password", url: "mysql://app:12345/Xk9Lm@db.internal/shop", want: "shop"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(agenttarget.DefaultName(test.url), qt.Equals, test.want)
		})
	}
}

// TestTargetDisplay_WithholdsTheCredential renders what an approval prompt
// shows. A socket URL shows its database, which is the `database` parameter;
// without it the prompt would name a socket and no database.
func TestTargetDisplay_WithholdsTheCredential(t *testing.T) {
	tests := []struct {
		name string
		url  string
		want string
	}{
		// #nosec G101 -- fixture URL with a made-up password, not a credential
		{
			name: "PostgreSQL",
			url:  "postgres://app:secret@db.internal/shop?sslmode=disable",
			want: "postgres://app@db.internal:5432/shop",
		},
		{
			// net/url reads host app, port 12345 and a path that is the rest of
			// the password.
			name: "a / in a password",
			url:  "postgres://app:12345/Xk9Lm@db.internal/shop",
			want: "postgres://app@db.internal:5432/shop",
		},
		{
			name: "a / in a MySQL password",
			url:  "mysql://app:12345/Xk9Lm@db.internal:3307/shop",
			want: "mysql://app@db.internal:3307/shop",
		},
		// #nosec G101 -- fixture URL with a made-up password, not a credential
		{
			name: "MySQL URL form",
			url:  "mysql://app:secret@db.internal:3307/shop?parseTime=true",
			want: "mysql://app@db.internal:3307/shop",
		},
		{
			name: "MySQL driver form",
			url:  "mariadb://app:secret@tcp(db.internal:3307)/shop",
			want: "mariadb://app@db.internal:3307/shop",
		},
		{
			name: "socket URL",
			url:  "mysql+unix://app:secret@/run/mysqld/mysqld.sock?database=shop&parseTime=true",
			want: "mysql+unix://app@/run/mysqld/mysqld.sock?database=shop",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			target, err := agenttarget.New(agenttarget.Config{Name: "live", URL: test.url, Class: agentpolicy.ClassDev})

			c.Assert(err, qt.IsNil)
			c.Assert(target.Display(), qt.Equals, test.want)
		})
	}
}

// TestTargetID_LeavesOutTheCredential holds the identity to the URL without
// its password. The identity is written to the audit record, and a digest over
// the password would let a reader of the record test guesses at it, so two
// URLs that differ only by the password give one identity.
func TestTargetID_LeavesOutTheCredential(t *testing.T) {
	tests := []struct {
		name    string
		url     string
		rotated string
	}{
		// #nosec G101 -- fixture URLs with made-up passwords, not credentials
		{
			name:    "PostgreSQL URL",
			url:     "postgres://app:first-secret@db.internal/shop?sslmode=disable",
			rotated: "postgres://app:second-secret@db.internal/shop?sslmode=disable",
		},
		{
			name:    "MySQL driver form",
			url:     "mariadb://app:first-secret@tcp(db.internal:3307)/shop",
			rotated: "mariadb://app:second-secret@tcp(db.internal:3307)/shop",
		},
		{
			name:    "SQL Server password parameter",
			url:     "sqlserver://app@db.internal:1433?database=shop&password=first-secret",
			rotated: "sqlserver://app@db.internal:1433?database=shop&password=second-secret",
		},
		{
			name:    "libpq keyword/value string",
			url:     "host=db.internal user=app password=first-secret dbname=shop",
			rotated: "host=db.internal user=app password=second-secret dbname=shop",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			first, err := agenttarget.New(agenttarget.Config{Name: "live", URL: test.url, Class: agentpolicy.ClassDev})
			c.Assert(err, qt.IsNil)
			second, err := agenttarget.New(agenttarget.Config{Name: "live", URL: test.rotated, Class: agentpolicy.ClassDev})
			c.Assert(err, qt.IsNil)

			c.Assert(second.ID(), qt.Equals, first.ID())
		})
	}
}

// TestTargetID_FollowsTheDatabase is the control for the test above: what the
// URL says apart from the credential still takes part in the identity, so a
// name repointed at another host, user or database is another target.
func TestTargetID_FollowsTheDatabase(t *testing.T) {
	const url = "postgres://app@db.internal/shop"
	tests := []struct {
		name  string
		other string
	}{
		{name: "another host", other: "postgres://app@db.other/shop"},
		{name: "another user", other: "postgres://admin@db.internal/shop"},
		{name: "another database", other: "postgres://app@db.internal/books"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			first, err := agenttarget.New(agenttarget.Config{Name: "live", URL: url, Class: agentpolicy.ClassDev})
			c.Assert(err, qt.IsNil)
			second, err := agenttarget.New(agenttarget.Config{Name: "live", URL: test.other, Class: agentpolicy.ClassDev})
			c.Assert(err, qt.IsNil)

			c.Assert(second.ID(), qt.Not(qt.Equals), first.ID())
		})
	}
}

func TestDriverSelectedTarget(t *testing.T) {
	for _, test := range []struct {
		url, name, label string
	}{
		{"postgres://app:secret@decoy/other?host=db.internal&port=5433&dbname=shop", "shop", "postgres://app@db.internal:5433/shop"},
		{"postgres://app:secret@db.internal/other?database=shop", "shop", "postgres://app@db.internal:5432/shop"},
		{"sqlserver://app:secret@db.internal:1433?database=shop", "shop", "sqlserver://app@db.internal:1433/shop"},
		{"sqlserver://app:secret@db.internal/SQLEXPRESS?database=shop", "shop", "sqlserver://app@db.internal\\sqlexpress/shop"},
		{"clickhouse://app:secret@db.internal:9000?database=shop", "shop", "clickhouse://app@db.internal:9000/shop"},
		{"postgres://app:secret@decoy/other?port=invalid", "database", "(server and database unknown)"},
	} {
		t.Run(test.label, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(agenttarget.DefaultName(test.url), qt.Equals, test.name)
			target, err := agenttarget.New(agenttarget.Config{Name: "custom", URL: test.url})
			c.Assert(err, qt.IsNil)
			c.Assert(target.Display(), qt.Equals, test.label)
		})
	}
}
