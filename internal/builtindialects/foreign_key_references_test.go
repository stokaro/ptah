package builtindialects_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/google/go-cmp/cmp"

	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtindialects"
	"ptah.run/internal/tablelookup"
)

// TestForeignKeyReferencesCheckedAtCreate_NamesTheMeasuredEngines pins the
// engines whose server refuses, at CREATE TABLE, a foreign key whose
// referenced columns the target's policy does not accept: PostgreSQL,
// CockroachDB, YugabyteDB, MySQL, MariaDB and SQL Server, each measured and
// stated beside its descriptor. SQLite creates such a table and refuses the
// first write to it, and Oracle and ClickHouse were not measured, so the field
// is unset there. Every built-in descriptor is listed, so a new one states its
// value here.
func TestForeignKeyReferencesCheckedAtCreate_NamesTheMeasuredEngines(t *testing.T) {
	c := qt.New(t)
	want := map[string]bool{
		platform.Postgres:    true,
		platform.CockroachDB: true,
		platform.YugabyteDB:  true,
		platform.MySQL:       true,
		platform.MariaDB:     true,
		platform.SQLServer:   true,
		platform.SQLite:      false,
		platform.Oracle:      false,
		platform.ClickHouse:  false,
	}
	got := make(map[string]bool)
	for _, described := range builtindialects.Descriptors() {
		got[described.Name] = described.ForeignKeyReferencesCheckedAtCreate
	}

	c.Assert(got, qt.DeepEquals, want)
}

// TestBareReference_FindsTheTableTheEngineReads resolves, for every built-in
// descriptor, REFERENCES users written in app.orders, beside the tables a
// document declares. With a users of its own, the session's table goes first
// where the server reads the name in the session. With app.users alone, an
// engine whose default schema has a name refuses the reference, which its server
// reads there, and Oracle, whose default schema is the connected user's, finds
// the one table of the name.
func TestBareReference_FindsTheTableTheEngineReads(t *testing.T) {
	c := qt.New(t)
	orders := schemamodel.Table{Schema: "app", Name: "orders"}
	both := []schemamodel.Table{{Schema: "app", Name: "users"}, {Name: "users"}, orders}
	other := []schemamodel.Table{{Schema: "app", Name: "users"}, orders}
	type found struct{ both, other string }
	session, owner := found{both: "users", other: "users"}, found{both: "app.users", other: "app.users"}
	want := map[string]found{
		platform.Postgres:    session,
		platform.CockroachDB: session,
		platform.YugabyteDB:  session,
		platform.SQLServer:   session,
		platform.MySQL:       owner,
		platform.MariaDB:     owner,
		platform.SQLite:      owner,
		platform.Oracle:      {both: "users", other: "app.users"},
		platform.ClickHouse:  owner,
	}
	got := make(map[string]found)
	for _, described := range builtindialects.Descriptors() {
		scope := tablelookup.ScopeOf(described.Name, "")
		got[described.Name] = found{
			both:  tablelookup.ResolveReference(both, orders, "users", scope),
			other: tablelookup.ResolveReference(other, orders, "users", scope),
		}
	}

	c.Assert(got, qt.CmpEquals(cmp.AllowUnexported(found{})), want)
}

// TestBareReferenceInSessionSchema_NamesTheMeasuredEngines pins the engines
// whose server reads a reference written without a schema in the session's
// default schema rather than in the referencing table's: SQL Server and
// PostgreSQL, measured, CockroachDB and YugabyteDB, which read names through the
// search path the same way, and Oracle, measured, in the connected user's
// schema. Every built-in descriptor is listed,
// so a new one states its value here (stokaro/ptah#7459).
func TestBareReferenceInSessionSchema_NamesTheMeasuredEngines(t *testing.T) {
	c := qt.New(t)
	want := map[string]bool{
		platform.Postgres:    true,
		platform.CockroachDB: true,
		platform.YugabyteDB:  true,
		platform.SQLServer:   true,
		platform.MySQL:       false,
		platform.MariaDB:     false,
		platform.SQLite:      false,
		platform.Oracle:      true,
		platform.ClickHouse:  false,
	}
	got := make(map[string]bool)
	for _, described := range builtindialects.Descriptors() {
		got[described.Name] = described.Schemas.BareReferenceInSessionSchema
	}

	c.Assert(got, qt.DeepEquals, want)
}
