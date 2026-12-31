//go:build integration

package integration_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/capability"
	"ptah.run/internal/capabilityprobe"
	"ptah.run/internal/dbtarget"
)

// A probe run removes what it created, and no statement of its cleanup is
// refused: the report's cleanup is where a reader looks to see the server was
// left as it was found, so a refusal there is a false finding. The probe
// creates a role on ClickHouse and PostgreSQL, and removes it with the drop
// the engine has: DROP OWNED BY first on PostgreSQL, where the role's grant
// on a table of the namespace blocks DROP ROLE, and DROP ROLE IF EXISTS alone
// on ClickHouse, which refuses DROP OWNED BY with code 62 on 24.10 and 26.11.
//
// The ClickHouse rows run on the servers whose configuration limits the size
// of a dropped table, so the probe's DROP DATABASE of its namespace, which
// holds rows, has to carry the drop settings too. No other test shares those
// servers with a package running beside this one; the probe creates
// server-wide objects, and a database holding views that another test's
// realm cleanup would read as a dependency it cannot see. Each row runs in a
// scratch database, since the namespace of PostgreSQL is a schema of the
// database the URL names.
func TestCapabilityProbeCleanupRefusesNothingLive(t *testing.T) {
	tests := []struct {
		name         string
		engine       dbtarget.Engine
		dropDatabase string
		dropsOwned   bool
		leftovers    string
	}{
		{
			name: "ClickHouse 26.11", engine: dbtarget.ClickHouseDropLimit, dropDatabase: limitedDropDatabase,
			leftovers: "SELECT toInt64((SELECT count() FROM system.roles WHERE startsWith(name, 'ptah_capprobe')) + " +
				"(SELECT count() FROM system.databases WHERE startsWith(name, 'ptah_capprobe')))",
		},
		{
			name: "ClickHouse 24.10", engine: dbtarget.ClickHouse2410DropLimit, dropDatabase: limitedDropDatabase,
			leftovers: "SELECT toInt64((SELECT count() FROM system.roles WHERE startsWith(name, 'ptah_capprobe')) + " +
				"(SELECT count() FROM system.databases WHERE startsWith(name, 'ptah_capprobe')))",
		},
		{
			name: "PostgreSQL", engine: dbtarget.PostgreSQL, dropDatabase: "DROP DATABASE IF EXISTS %s WITH (FORCE)",
			dropsOwned: true,
			leftovers: "SELECT (SELECT count(*) FROM pg_roles WHERE starts_with(rolname, 'ptah_capprobe')) + " +
				"(SELECT count(*) FROM pg_namespace WHERE starts_with(nspname, 'ptah_capprobe')) + " +
				"(SELECT count(*) FROM pg_publication)",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), test.dropDatabase, renameInPath)

			report, err := capabilityprobe.Run(c.Context(), target)

			c.Assert(err, qt.IsNil)
			refused := slices.DeleteFunc(slices.Clone(report.Cleanup), func(attempt capabilityprobe.Attempt) bool { return attempt.Accepted })
			c.Assert(refused, qt.HasLen, 0, qt.Commentf("%s", refused))
			statements := make([]string, 0, len(report.Cleanup))
			for _, attempt := range report.Cleanup {
				statements = append(statements, attempt.Statement)
			}
			c.Assert(slices.Contains(statements, "DROP OWNED BY "+report.Namespace+"_role"), qt.Equals, test.dropsOwned, qt.Commentf("%q", statements))
			c.Assert(statements, qt.Contains, "DROP ROLE IF EXISTS "+report.Namespace+"_role")
			var left int64
			c.Assert(connectDevDialect(c, target).QueryRowContext(c.Context(), test.leftovers).Scan(&left), qt.IsNil)
			c.Assert(left, qt.Equals, int64(0))
		})
	}
}

func publicationAnswers(report *capabilityprobe.Report) map[capability.Capability]bool {
	answers := make(map[capability.Capability]bool)
	for _, row := range report.Rows {
		if row.Observed && (row.Capability == capability.PublicationSchemas || row.Capability == capability.PublicationGeneratedColumns) {
			answers[row.Capability] = row.ServerDoes
		}
	}
	return answers
}

func TestPostgreSQLPublicationProbeIsRepeatable(t *testing.T) {
	c := qt.New(t)
	target := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL), "DROP DATABASE IF EXISTS %s WITH (FORCE)", renameInPath)
	db := connectDevDialect(c, target)
	probe := func() map[capability.Capability]bool {
		report, err := capabilityprobe.Run(c.Context(), target)
		c.Assert(err, qt.IsNil)
		var left int64
		c.Assert(db.QueryRowContext(c.Context(), "SELECT count(*) FROM pg_publication").Scan(&left), qt.IsNil)
		c.Assert(left, qt.Equals, int64(0))
		return publicationAnswers(report)
	}
	first := probe()
	c.Assert(first, qt.HasLen, 2)
	c.Assert(probe(), qt.DeepEquals, first)
}

func TestPostgreSQLProbeIgnoresUnrelatedCatalogObjects(t *testing.T) {
	c := qt.New(t)
	target := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL), "DROP DATABASE IF EXISTS %s WITH (FORCE)", renameInPath)
	db := connectDevDialect(c, target)
	for _, stmt := range []string{
		"CREATE TABLE p (id int PRIMARY KEY)",
		"CREATE TABLE child (a int, CONSTRAINT emf2_fk FOREIGN KEY (a) REFERENCES p(id) MATCH FULL)",
		"CREATE EXTENSION fuzzystrmatch",
		"COMMENT ON EXTENSION fuzzystrmatch IS 'untouched'",
	} {
		_, err := db.ExecContext(c.Context(), stmt)
		c.Assert(err, qt.IsNil)
	}
	report, err := capabilityprobe.Run(c.Context(), target)
	c.Assert(err, qt.IsNil)
	rows := make(map[capability.Capability]capabilityprobe.Row)
	for _, row := range report.Rows {
		rows[row.Capability] = row
	}
	c.Assert(rows[capability.AdvisoryLocks].ServerDoes, qt.IsTrue)
	c.Assert(rows[capability.ForeignKeyMatchFull].ServerDoes, qt.IsTrue)
	c.Assert(rows[capability.ExtensionComments].Outcome, qt.Equals, capabilityprobe.Undecidable)
	c.Assert(rows[capability.ExtensionComments].Reason, qt.Contains, "fuzzystrmatch already exists")
	var comment string
	c.Assert(db.QueryRowContext(c.Context(), "SELECT obj_description(oid, 'pg_extension') FROM pg_extension WHERE extname='fuzzystrmatch'").Scan(&comment), qt.IsNil)
	c.Assert(comment, qt.Equals, "untouched")
}

// CockroachDB accepts the try and unlock calls but refuses pg_advisory_lock.
// A probe that asks only the first pair reports support for the missing function.
func TestCockroachDBProbeRequiresAdvisoryLock(t *testing.T) {
	c := qt.New(t)
	target := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.CockroachDB), "DROP DATABASE IF EXISTS %s CASCADE", renameInPath)
	report, err := capabilityprobe.Run(c.Context(), target)
	c.Assert(err, qt.IsNil)
	i := slices.IndexFunc(report.Rows, func(row capabilityprobe.Row) bool { return row.Capability == capability.AdvisoryLocks })
	c.Assert(i >= 0, qt.IsTrue)
	row := report.Rows[i]
	c.Assert(row.Observed, qt.IsTrue, qt.Commentf("%s", row.Reason))
	c.Assert(row.ServerDoes, qt.IsFalse, qt.Commentf("%v", row.Attempts))
}
