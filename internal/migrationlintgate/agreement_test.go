package migrationlintgate_test

import (
	"context"
	"strings"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
	"ptah.run/engine/builtin"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/migrationlintgate"
	"ptah.run/internal/migrationlintreport"
	"ptah.run/migration/lint"
)

// This file is the completion criterion for stokaro/ptah#270: `ptah migrations
// lint` and `ptah migrations up` must accept exactly the same policy files.
//
// The two commands ask the same question through different code. `up` resolves
// the policy against the dialect the connection reports
// (migrationlintgate.LoadPolicy); `lint` resolves it against the dialect its
// --dev-url names (migrationlintreport.Build). They were written as two
// comparisons and drifted: after #1317 the gate compared raw strings while lint
// compared its own, so a directory `lint` reported clean at exit 0 was refused
// by `up` at exit 2. Testing them side by side is what keeps one predicate
// answering for both.

// unreachableDevPort is a port nothing listens on, so an accepted policy fails
// at the connection instead of running a replay. The refusal path never gets
// this far, which is what makes the two outcomes distinguishable without a
// database.
const unreachableDevPort = "127.0.0.1:1"

// devURLs are directly connectable URLs whose scheme names each database
// dialect the agreement rows exercise.
var devURLs = map[string]string{
	"postgres":    "postgres://ptah:ptah@" + unreachableDevPort + "/ptah?sslmode=disable",
	"mariadb":     "mariadb://ptah:ptah@" + unreachableDevPort + "/ptah",
	"mysql":       "mysql://ptah:ptah@" + unreachableDevPort + "/ptah",
	"cockroachdb": "cockroachdb://ptah:ptah@" + unreachableDevPort + "/ptah?sslmode=disable",
	"sqlserver":   "sqlserver://ptah:ptah@" + unreachableDevPort + "?database=ptah",
}

// policyDirectory is a minimal well-formed migration directory carrying the
// policy under test. The SQL is deliberately unremarkable: this file measures
// which policies are accepted, not which findings they produce.
func policyDirectory(policy string) fstest.MapFS {
	return fstest.MapFS{
		lint.ConfigFileName:                {Data: []byte(policy)},
		"0000000001_create_users.up.sql":   {Data: []byte("CREATE TABLE users (id INT PRIMARY KEY);\n")},
		"0000000001_create_users.down.sql": {Data: []byte("DROP TABLE users;\n")},
	}
}

// refusedForDialect classifies an error as "this command rejected the policy's
// dialect". Every other outcome -- success, or the connection failure an
// accepted policy reaches on an unreachable dev URL -- counts as acceptance.
func refusedForDialect(err error) bool {
	messages := []string{
		"does not match database dialect",
		"does not match --dev-url dialect",
		"unsupported lint dialect",
		"invalid dialect",
		"invalid --dialect value",
	}
	for _, message := range messages {
		if err != nil && strings.Contains(err.Error(), message) {
			return true
		}
	}
	return false
}

// upRefuses reports whether `ptah migrations up` would refuse this policy
// against a database whose wire dialect is databaseDialect.
func upRefuses(fsys fstest.MapFS, databaseDialect string) bool {
	_, err := migrationlintgate.LoadPolicy(builtintest.Runtime(), fsys, databaseDialect)
	return refusedForDialect(err)
}

// lintRefuses reports whether `ptah migrations lint` would refuse this policy
// against a dev database of the same dialect.
func lintRefuses(c *qt.C, fsys fstest.MapFS, databaseDialect string) bool {
	devURL, known := devURLs[databaseDialect]
	c.Assert(known, qt.IsTrue, qt.Commentf("no dev URL for dialect %q", databaseDialect))

	runtime, err := builtin.New()
	c.Assert(err, qt.IsNil)
	_, err = migrationlintreport.Build(context.Background(), migrationlintreport.Options{
		Runtime:   runtime,
		FS:        fsys,
		Dir:       "migrations",
		DirFormat: "auto",
		DevURL:    devURL,
		FailOn:    migrationlintreport.FailOnNone,
	}, projectconfig.Config{})
	return refusedForDialect(err)
}

// TestLintAndUpAgree_OnEveryPolicyShape asserts the two commands reach the same
// verdict on each policy file, and -- separately -- that the verdict is the
// expected one. Agreement alone would be satisfied by both commands refusing
// everything, so each row also pins which way they agree.
func TestLintAndUpAgree_OnEveryPolicyShape(t *testing.T) {
	tests := []struct {
		name     string
		policy   string
		database string
		// wantRefused is the verdict both commands have to reach. Agreement
		// alone would be satisfied by both refusing everything.
		wantRefused bool
	}{
		{
			name:     "no policy file dialect",
			policy:   "disabled-rules:\n  - destructive/drop-column\n",
			database: "mariadb",
		},
		{
			name:     "canonical dialect naming the database exactly",
			policy:   "dialect: mariadb\n",
			database: "mariadb",
		},
		{
			name:     "documented alias of the database dialect",
			policy:   "dialect: pgx\n",
			database: "postgres",
		},
		{
			name:     "second documented alias of the database dialect",
			policy:   "dialect: postgresql\n",
			database: "postgres",
		},
		{
			name:     "MySQL policy on a MariaDB database",
			policy:   "dialect: mysql\n",
			database: "mariadb",
		},
		{
			name:     "MariaDB policy on a MySQL database",
			policy:   "dialect: mariadb\n",
			database: "mysql",
		},
		{
			name:     "PostgreSQL policy on a CockroachDB database",
			policy:   "dialect: postgres\n",
			database: "cockroachdb",
		},
		{
			name:     "CockroachDB alias on a CockroachDB database",
			policy:   "dialect: crdb\n",
			database: "cockroachdb",
		},
		{
			name:     "SQL Server policy on a SQL Server database",
			policy:   "dialect: sqlserver\n",
			database: "sqlserver",
		},
		{
			name:     "SQL Server alias on a SQL Server database",
			policy:   "dialect: mssql\n",
			database: "sqlserver",
		},
		{
			name:        "cross-family SQL Server policy on a PostgreSQL database",
			policy:      "dialect: sqlserver\n",
			database:    "postgres",
			wantRefused: true,
		},
		{
			name:        "cross-family PostgreSQL policy on a MariaDB database",
			policy:      "dialect: postgres\n",
			database:    "mariadb",
			wantRefused: true,
		},
		{
			name:        "cross-family MySQL policy on a PostgreSQL database",
			policy:      "dialect: mysql\n",
			database:    "postgres",
			wantRefused: true,
		},
		{
			name:        "cross-family SQLite policy on a MariaDB database",
			policy:      "dialect: sqlite\n",
			database:    "mariadb",
			wantRefused: true,
		},
		{
			name:        "unsupported dialect spelling",
			policy:      "dialect: otherdb\n",
			database:    "postgres",
			wantRefused: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			fsys := policyDirectory(test.policy)

			up := upRefuses(fsys, test.database)
			lintVerdict := lintRefuses(c, fsys, test.database)

			c.Assert(up, qt.Equals, lintVerdict, qt.Commentf(
				"migrations up refused=%v but migrations lint refused=%v for policy %q against %s",
				up, lintVerdict, test.policy, test.database,
			))
			c.Assert(up, qt.Equals, test.wantRefused)
		})
	}
}
